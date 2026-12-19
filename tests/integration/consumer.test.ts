import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import type pg from 'pg';
import pino from 'pino';
import type { Kafka, KafkaMessage } from 'kafkajs';
import { COMMON_SQL, NonRetryableError, makeEnvelope, startConsumer } from '../../packages/common/src/index.js';
import type { Handler } from '../../packages/common/src/index.js';
import { hasPg, poolFor } from './helpers.js';

type EachMessage = (p: {
  topic: string;
  partition: number;
  message: KafkaMessage;
  heartbeat: () => Promise<void>;
}) => Promise<void>;

interface Sent {
  topic: string;
  messages: { key?: unknown; value: unknown; headers?: Record<string, string> }[];
}

/** Minimal kafkajs stand-in: captures the eachMessage callback and every producer send. */
function fakeKafka() {
  const state = { eachMessage: undefined as EachMessage | undefined, sent: [] as Sent[], subscribed: [] as string[] };
  const kafka = {
    consumer: () => ({
      connect: async () => undefined,
      disconnect: async () => undefined,
      subscribe: async ({ topic }: { topic: string }) => {
        state.subscribed.push(topic);
      },
      run: async ({ eachMessage }: { eachMessage: EachMessage }) => {
        state.eachMessage = eachMessage;
      },
    }),
    producer: () => ({
      connect: async () => undefined,
      disconnect: async () => undefined,
      send: async (rec: Sent) => {
        state.sent.push(rec);
      },
    }),
  } as unknown as Kafka;
  return { kafka, state };
}

let offset = 0;
function msg(value: string, key = 'k1'): KafkaMessage {
  return {
    key: Buffer.from(key),
    value: Buffer.from(value),
    headers: { traceparent: Buffer.from('00-abc-def-01') },
    offset: String(offset++),
    timestamp: String(Date.now()),
    attributes: 0,
  } as KafkaMessage;
}

const TOPIC = 'it.consumer';
const logger = pino({ level: 'silent' });

describe.skipIf(!hasPg)('startConsumer against real Postgres with fake kafkajs', () => {
  let pool: pg.Pool;
  let groupId: string;

  beforeAll(async () => {
    pool = poolFor('orders');
    await pool.query(COMMON_SQL);
    await pool.query(`CREATE TABLE IF NOT EXISTS consumer_it_effects (event_id UUID NOT NULL, note TEXT)`);
  });
  afterAll(async () => {
    await pool?.query(`DROP TABLE IF EXISTS consumer_it_effects`).catch(() => undefined);
    await pool?.end();
  });
  beforeEach(() => {
    groupId = `it-${randomUUID()}`;
  });

  async function setup(handler: Handler, extra: { maxRetries?: number } = {}) {
    const { kafka, state } = fakeKafka();
    const c = await startConsumer({
      kafka,
      pool,
      logger,
      groupId,
      topics: [TOPIC],
      handlers: { TestEvent: handler },
      baseDelayMs: 1,
      ...extra,
    });
    expect(state.subscribed).toEqual([TOPIC]);
    expect(state.eachMessage).toBeTypeOf('function');
    let heartbeats = 0;
    const deliver = (m: KafkaMessage) =>
      state.eachMessage!({ topic: TOPIC, partition: 2, message: m, heartbeat: async () => void heartbeats++ });
    return { state, deliver, stop: c.stop, heartbeats: () => heartbeats };
  }

  const effects = async (eventId: string) =>
    (await pool.query<{ n: number }>('SELECT count(*)::int AS n FROM consumer_it_effects WHERE event_id=$1', [eventId]))
      .rows[0]!.n;
  const processed = async (eventId: string) =>
    (
      await pool.query<{ n: number }>(
        'SELECT count(*)::int AS n FROM processed_events WHERE consumer_group=$1 AND event_id=$2',
        [groupId, eventId],
      )
    ).rows[0]!.n;

  const writeEffect: Handler = async (env, client) => {
    await client.query('INSERT INTO consumer_it_effects (event_id, note) VALUES ($1, $2)', [env.eventId, 'ok']);
  };

  it('processes a duplicate eventId only once', async () => {
    let calls = 0;
    const { deliver, state, stop } = await setup(async (env, client) => {
      calls++;
      await writeEffect(env, client);
    });
    const env = makeEnvelope('TestEvent', { n: 1 }, { source: 'it', correlationId: randomUUID() });
    await deliver(msg(JSON.stringify(env)));
    await deliver(msg(JSON.stringify(env)));
    expect(calls).toBe(1);
    expect(await effects(env.eventId)).toBe(1);
    expect(await processed(env.eventId)).toBe(1);
    expect(state.sent).toHaveLength(0);
    await stop();
  });

  it('retries a retryable error and commits exactly once', async () => {
    let calls = 0;
    const { deliver, state, stop, heartbeats } = await setup(async (env, client) => {
      calls++;
      // Write before throwing: the rollback must discard partial work of failed attempts.
      await writeEffect(env, client);
      if (calls <= 2) throw new Error(`transient #${calls}`);
    });
    const env = makeEnvelope('TestEvent', { n: 2 }, { source: 'it', correlationId: randomUUID() });
    await deliver(msg(JSON.stringify(env)));
    expect(calls).toBe(3);
    expect(heartbeats()).toBe(2);
    expect(await effects(env.eventId)).toBe(1);
    expect(await processed(env.eventId)).toBe(1);
    expect(state.sent).toHaveLength(0);
    await stop();
  });

  it('sends to the DLT after exhausting retries', async () => {
    let calls = 0;
    const { deliver, state, stop } = await setup(
      async () => {
        calls++;
        throw new Error('always fails');
      },
      { maxRetries: 2 },
    );
    const env = makeEnvelope('TestEvent', { n: 3 }, { source: 'it', correlationId: randomUUID() });
    await deliver(msg(JSON.stringify(env)));
    expect(calls).toBe(3); // first attempt + 2 retries
    expect(state.sent).toHaveLength(1);
    expect(state.sent[0]!.topic).toBe(`${TOPIC}.DLT`);
    expect(state.sent[0]!.messages[0]!.headers!.error).toBe('always fails');
    expect(await processed(env.eventId)).toBe(0);
    await stop();
  });

  it('routes NonRetryableError straight to <topic>.DLT with error headers', async () => {
    let calls = 0;
    const { deliver, state, stop } = await setup(async (env, client) => {
      calls++;
      await writeEffect(env, client);
      throw new NonRetryableError('bad payload');
    });
    const env = makeEnvelope('TestEvent', { n: 4 }, { source: 'it', correlationId: randomUUID() });
    const m = msg(JSON.stringify(env), 'order-42');
    await deliver(m);
    expect(calls).toBe(1);
    expect(await effects(env.eventId)).toBe(0);
    expect(await processed(env.eventId)).toBe(0);
    expect(state.sent).toHaveLength(1);
    const rec = state.sent[0]!;
    expect(rec.topic).toBe('it.consumer.DLT');
    const out = rec.messages[0]!;
    expect(String(out.key)).toBe('order-42');
    expect(String(out.value)).toBe(JSON.stringify(env));
    expect(out.headers).toMatchObject({
      error: 'bad payload',
      originalTopic: TOPIC,
      originalPartition: '2',
      originalOffset: m.offset,
      traceparent: '00-abc-def-01',
    });
    expect(Number.isNaN(Date.parse(out.headers!.failedAt!))).toBe(false);
    await stop();
  });

  it('sends invalid JSON to the DLT without calling the handler', async () => {
    let calls = 0;
    const { deliver, state, stop } = await setup(async () => {
      calls++;
    });
    await deliver(msg('{not json'));
    await deliver(msg(JSON.stringify({ hello: 'no envelope fields' })));
    expect(calls).toBe(0);
    expect(state.sent).toHaveLength(2);
    for (const rec of state.sent) {
      expect(rec.topic).toBe(`${TOPIC}.DLT`);
      expect(rec.messages[0]!.headers!.error).toMatch(/^unparseable message:/);
      expect(rec.messages[0]!.headers!.originalTopic).toBe(TOPIC);
    }
    expect(String(state.sent[0]!.messages[0]!.value)).toBe('{not json');
    await stop();
  });

  it('skips event types with no handler', async () => {
    const { deliver, state, stop } = await setup(writeEffect);
    const env = makeEnvelope('Unknown', {}, { source: 'it', correlationId: randomUUID() });
    await deliver(msg(JSON.stringify(env)));
    expect(state.sent).toHaveLength(0);
    expect(await processed(env.eventId)).toBe(0);
    await stop();
  });
});
