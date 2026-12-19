import type pg from 'pg';
import type { Kafka, KafkaMessage } from 'kafkajs';
import type { Logger } from 'pino';
import type { Envelope } from './envelope.js';
import { NonRetryableError } from './errors.js';
import { dltOf } from './topics.js';

export type Handler = (env: Envelope, client: pg.PoolClient) => Promise<void>;

export interface ConsumerOptions {
  kafka: Kafka;
  pool: pg.Pool;
  logger: Logger;
  groupId: string;
  topics: string[];
  handlers: Record<string, Handler>;
  maxRetries?: number;
  baseDelayMs?: number;
}

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

function headersToStrings(headers: KafkaMessage['headers']): Record<string, string> {
  const out: Record<string, string> = {};
  for (const [k, v] of Object.entries(headers ?? {})) {
    if (v === undefined || v === null) continue;
    out[k] = Array.isArray(v) ? v.map(String).join(',') : v.toString();
  }
  return out;
}

/**
 * Idempotent, transactional consumer.
 *
 * For each message: BEGIN -> record eventId in processed_events (dedupe) ->
 * run handler in the same transaction -> COMMIT. Failures are retried with
 * exponential backoff + jitter; poison messages and exhausted retries go to
 * `<topic>.DLT` with diagnostic headers, so the partition never stalls.
 */
export async function startConsumer(opts: ConsumerOptions): Promise<{ stop(): Promise<void> }> {
  const { kafka, pool, logger, groupId, topics, handlers, maxRetries = 3, baseDelayMs = 200 } = opts;
  const consumer = kafka.consumer({ groupId, sessionTimeout: 30_000, heartbeatInterval: 3_000 });
  const dltProducer = kafka.producer();
  await Promise.all([consumer.connect(), dltProducer.connect()]);
  for (const topic of topics) await consumer.subscribe({ topic, fromBeginning: true });

  async function toDlt(topic: string, partition: number, message: KafkaMessage, error: unknown) {
    const err = error instanceof Error ? error : new Error(String(error));
    await dltProducer.send({
      topic: dltOf(topic),
      messages: [
        {
          key: message.key,
          value: message.value,
          headers: {
            ...headersToStrings(message.headers),
            error: err.message.slice(0, 1000),
            originalTopic: topic,
            originalPartition: String(partition),
            originalOffset: message.offset,
            failedAt: new Date().toISOString(),
          },
        },
      ],
    });
    logger.warn({ topic, partition, offset: message.offset, err: err.message }, 'message sent to DLT');
  }

  await consumer.run({
    autoCommit: true,
    eachMessage: async ({ topic, partition, message, heartbeat }) => {
      let env: Envelope;
      try {
        env = JSON.parse(message.value?.toString() ?? '');
        if (!env || typeof env !== 'object' || !env.eventId || !env.eventType) throw new Error('invalid envelope');
      } catch (err) {
        await toDlt(topic, partition, message, new NonRetryableError(`unparseable message: ${(err as Error).message}`));
        return;
      }

      const handler = handlers[env.eventType];
      if (!handler) {
        logger.debug({ topic, eventType: env.eventType }, 'no handler; skipping');
        return;
      }

      const log = logger.child({ eventType: env.eventType, eventId: env.eventId, orderId: env.correlationId });
      for (let attempt = 1; ; attempt++) {
        const client = await pool.connect();
        try {
          await client.query('BEGIN');
          const ins = await client.query(
            `INSERT INTO processed_events (consumer_group, event_id) VALUES ($1, $2) ON CONFLICT DO NOTHING`,
            [groupId, env.eventId],
          );
          if (ins.rowCount === 0) {
            await client.query('COMMIT');
            log.debug('duplicate event skipped');
            return;
          }
          await handler(env, client);
          await client.query('COMMIT');
          log.info({ attempt }, 'event handled');
          return;
        } catch (err) {
          await client.query('ROLLBACK').catch(() => undefined);
          if (err instanceof NonRetryableError || attempt > maxRetries) {
            await toDlt(topic, partition, message, err);
            return;
          }
          const delay = baseDelayMs * 2 ** (attempt - 1) + Math.floor(Math.random() * baseDelayMs);
          log.warn({ attempt, delay, err: (err as Error).message }, 'handler failed; retrying');
          await sleep(delay);
          await heartbeat();
        } finally {
          client.release();
        }
      }
    },
  });

  return {
    async stop() {
      await consumer.disconnect();
      await dltProducer.disconnect();
    },
  };
}
