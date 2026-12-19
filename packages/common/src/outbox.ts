import type pg from 'pg';
import type { Kafka } from 'kafkajs';
import type { Logger } from 'pino';
import type { Envelope } from './envelope.js';

/**
 * Transactional outbox: write the message in the caller's transaction so the
 * state change and the message are committed atomically.
 */
export async function enqueueOutbox(client: pg.PoolClient, topic: string, envelope: Envelope): Promise<void> {
  await client.query(
    `INSERT INTO outbox (event_id, topic, msg_key, payload) VALUES ($1, $2, $3, $4)
     ON CONFLICT (event_id) DO NOTHING`,
    [envelope.eventId, topic, envelope.correlationId, JSON.stringify(envelope)],
  );
}

export interface OutboxRelayOptions {
  pool: pg.Pool;
  kafka: Kafka;
  logger: Logger;
  intervalMs?: number;
}

/**
 * Polls the outbox and publishes pending rows in id order. Rows are locked with
 * FOR UPDATE SKIP LOCKED so several relay instances can run safely. Delivery is
 * at-least-once; consumers dedupe on eventId.
 */
export function startOutboxRelay({ pool, kafka, logger, intervalMs = 200 }: OutboxRelayOptions): { stop(): Promise<void> } {
  const producer = kafka.producer({ idempotent: true, maxInFlightRequests: 1 });
  let running = true;
  let connected = false;
  let timer: NodeJS.Timeout | undefined;
  let inFlight: Promise<void> = Promise.resolve();

  async function tick(): Promise<number> {
    if (!connected) {
      await producer.connect();
      connected = true;
    }
    const client = await pool.connect();
    try {
      await client.query('BEGIN');
      const { rows } = await client.query(
        `SELECT id, topic, msg_key, payload FROM outbox
         WHERE published_at IS NULL ORDER BY id LIMIT 100 FOR UPDATE SKIP LOCKED`,
      );
      if (rows.length === 0) {
        await client.query('COMMIT');
        return 0;
      }
      // Group by topic while preserving order within each topic.
      const byTopic = new Map<string, { key: string; value: string; headers: Record<string, string> }[]>();
      for (const row of rows) {
        const env = row.payload as Envelope;
        const list = byTopic.get(row.topic) ?? [];
        list.push({
          key: row.msg_key,
          value: JSON.stringify(env),
          headers: { eventType: env.eventType, correlationId: env.correlationId, source: env.source },
        });
        byTopic.set(row.topic, list);
      }
      await producer.sendBatch({
        topicMessages: [...byTopic.entries()].map(([topic, messages]) => ({ topic, messages })),
      });
      await client.query('UPDATE outbox SET published_at = now() WHERE id = ANY($1::bigint[])', [rows.map((r) => r.id)]);
      await client.query('COMMIT');
      logger.debug({ count: rows.length }, 'outbox relayed');
      return rows.length;
    } catch (err) {
      await client.query('ROLLBACK').catch(() => undefined);
      throw err;
    } finally {
      client.release();
    }
  }

  const loop = () => {
    if (!running) return;
    inFlight = tick()
      .then((n) => {
        if (running) timer = setTimeout(loop, n === 100 ? 0 : intervalMs);
      })
      .catch((err) => {
        logger.error({ err }, 'outbox relay failed; retrying');
        if (running) timer = setTimeout(loop, intervalMs * 5);
      });
  };
  loop();

  return {
    async stop() {
      running = false;
      if (timer) clearTimeout(timer);
      await inFlight.catch(() => undefined);
      if (connected) await producer.disconnect();
    },
  };
}
