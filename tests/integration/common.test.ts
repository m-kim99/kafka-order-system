import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type pg from 'pg';
import { COMMON_SQL, enqueueOutbox, makeEnvelope, withTx } from '../../packages/common/src/index.js';
import { PAYMENT_SQL } from '../../services/payment-service/src/schema.js';
import { ORDER_SQL } from '../../services/order-service/src/migrations.js';
import { hasPg, poolFor } from './helpers.js';

describe.skipIf(!hasPg)('service schemas apply cleanly', () => {
  it.each([
    ['payments', PAYMENT_SQL],
    ['orders', ORDER_SQL],
  ])('%s schema runs twice without error', async (db, sql) => {
    const pool = poolFor(db);
    try {
      await pool.query(sql);
      await pool.query(sql);
      const { rows } = await pool.query(
        `SELECT count(*)::int AS n FROM information_schema.tables WHERE table_name IN ('outbox','processed_events')`,
      );
      expect(rows[0].n).toBe(2);
    } finally {
      await pool.end();
    }
  });
});

describe.skipIf(!hasPg)('common outbox + processed_events against real Postgres', () => {
  let pool: pg.Pool;

  beforeAll(async () => {
    pool = poolFor('payments');
    await pool.query(COMMON_SQL);
  });
  afterAll(async () => {
    await pool?.end();
  });

  const env = () => makeEnvelope('TestEvent', { n: 1 }, { source: 'it', correlationId: randomUUID() });
  const count = async (eventId: string) =>
    (await pool.query<{ n: number }>('SELECT count(*)::int AS n FROM outbox WHERE event_id=$1', [eventId])).rows[0]!.n;

  it('enqueueOutbox writes a row inside a committed transaction', async () => {
    const e = env();
    await withTx(pool, (c) => enqueueOutbox(c, 'test.topic', e));
    const { rows } = await pool.query('SELECT topic, msg_key, payload, published_at FROM outbox WHERE event_id=$1', [e.eventId]);
    expect(rows).toHaveLength(1);
    expect(rows[0].topic).toBe('test.topic');
    expect(rows[0].msg_key).toBe(e.correlationId);
    expect(rows[0].payload.eventType).toBe('TestEvent');
    expect(rows[0].published_at).toBeNull();
  });

  it('rolling back the transaction leaves no outbox row', async () => {
    const e = env();
    await expect(
      withTx(pool, async (c) => {
        await enqueueOutbox(c, 'test.topic', e);
        expect(await (await c.query('SELECT 1 FROM outbox WHERE event_id=$1', [e.eventId])).rowCount).toBe(1);
        throw new Error('boom');
      }),
    ).rejects.toThrow('boom');
    expect(await count(e.eventId)).toBe(0);
  });

  it('enqueueOutbox is idempotent on eventId', async () => {
    const e = env();
    await withTx(pool, (c) => enqueueOutbox(c, 'test.topic', e));
    await withTx(pool, (c) => enqueueOutbox(c, 'test.topic', e));
    expect(await count(e.eventId)).toBe(1);
  });

  it('processed_events duplicate insert is a no-op (same SQL as the consumer)', async () => {
    const id = randomUUID();
    const sql = 'INSERT INTO processed_events (consumer_group, event_id) VALUES ($1, $2) ON CONFLICT DO NOTHING';
    const a = await pool.query(sql, ['group-a', id]);
    const b = await pool.query(sql, ['group-a', id]);
    const other = await pool.query(sql, ['group-b', id]);
    expect(a.rowCount).toBe(1);
    expect(b.rowCount).toBe(0);
    expect(other.rowCount).toBe(1);
  });
});
