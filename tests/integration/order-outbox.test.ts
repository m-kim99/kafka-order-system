/**
 * Order service persistence against real Postgres, using the real functions
 * from services/order-service/src/orders.ts:
 *  - createOrder writes the order + OrderCreated + ReserveInventory atomically
 *  - startOutboxRelay (fake Kafka producer) publishes them in order
 *  - applySagaEvent / handleSagaEnvelope validation and version guard
 *  - sweepTimeouts is safe with several concurrent sweepers (SKIP LOCKED)
 */
import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type pg from 'pg';
import pino from 'pino';
import { NonRetryableError, TOPICS, makeEnvelope, startOutboxRelay, withTx } from '../../packages/common/src/index.js';
import { ORDER_SQL } from '../../services/order-service/src/migrations.js';
import {
  applySagaEvent,
  createOrder as createOrderReal,
  handleSagaEnvelope,
  sweepTimeouts,
} from '../../services/order-service/src/orders.js';
import { newOrder, reduce, type OrderItem } from '../../services/order-service/src/saga.js';
import { hasPg, poolFor } from './helpers.js';

const SERVICE = 'order-service';

const createOrder = (client: pg.PoolClient, input: { customerId: string; items: OrderItem[] }) =>
  createOrderReal(client, { ...input, paymentScenario: 'APPROVE' });

interface Sent {
  topic: string;
  key: string;
  value: string;
  headers: Record<string, string>;
}

function fakeKafka() {
  const sent: Sent[] = [];
  let connects = 0;
  let disconnects = 0;
  const producer = {
    connect: async () => {
      connects++;
    },
    disconnect: async () => {
      disconnects++;
    },
    sendBatch: async ({ topicMessages }: { topicMessages: { topic: string; messages: Omit<Sent, 'topic'>[] }[] }) => {
      for (const tm of topicMessages) for (const m of tm.messages) sent.push({ topic: tm.topic, ...m });
      return [];
    },
  };
  const kafka = { producer: () => producer } as any;
  return { kafka, sent, stats: () => ({ connects, disconnects }) };
}

async function waitFor(cond: () => Promise<boolean>, timeoutMs = 10_000) {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (await cond()) return;
    await new Promise((r) => setTimeout(r, 50));
  }
  throw new Error('waitFor timed out');
}

describe.skipIf(!hasPg)('order creation + outbox relay (real Postgres)', () => {
  let pool: pg.Pool;
  const logger = pino({ level: 'silent' });

  beforeAll(async () => {
    pool = poolFor('orders');
    // Fresh tables: the sweeper tests must not see stale orders from earlier runs.
    await pool.query('DROP TABLE IF EXISTS saga_log, orders, outbox, processed_events CASCADE');
    await pool.query(ORDER_SQL);
  });
  afterAll(async () => {
    await pool?.end();
  });

  const outboxFor = async (orderId: string) =>
    (
      await pool.query(
        `SELECT id, event_id, topic, msg_key, payload, published_at FROM outbox WHERE msg_key = $1 ORDER BY id`,
        [orderId],
      )
    ).rows;

  it('writes the order row plus OrderCreated and ReserveInventory outbox rows in one transaction', async () => {
    const items = [{ sku: 'SKU-1', quantity: 2 }, { sku: 'SKU-2', quantity: 1 }];
    const { order, created, reserve } = await withTx(pool, (c) => createOrder(c, { customerId: 'cust-it', items }));

    expect(order).toMatchObject({ customerId: 'cust-it', status: 'PENDING', version: 1, items, lines: [], totalAmount: null });
    expect(typeof order.createdAt).toBe('string');
    const { rows: orders } = await pool.query(`SELECT * FROM orders WHERE id = $1`, [order.id]);
    expect(orders).toHaveLength(1);
    expect(orders[0]).toMatchObject({
      customer_id: 'cust-it',
      status: 'PENDING',
      inventory_status: 'PENDING',
      payment_status: 'NONE',
      payment_scenario: 'APPROVE',
      version: 1,
    });
    expect(orders[0].items).toEqual(items);

    const rows = await outboxFor(order.id);
    expect(rows).toHaveLength(2);
    expect(rows.map((r) => [r.topic, r.event_id, r.published_at])).toEqual([
      [TOPICS.ORDER_EVENTS, created.eventId, null],
      [TOPICS.INVENTORY_COMMANDS, reserve.eventId, null],
    ]);
    expect(rows[0].payload.eventType).toBe('OrderCreated');
    expect(rows[1].payload.eventType).toBe('ReserveInventory');
    expect(rows[1].payload.causationId).toBe(created.eventId);
    expect(Number(rows[0].id)).toBeLessThan(Number(rows[1].id));

    const { rows: log } = await pool.query(`SELECT event_type, to_status FROM saga_log WHERE order_id = $1`, [order.id]);
    expect(log).toEqual([{ event_type: 'OrderCreated', to_status: 'PENDING' }]);
  });

  it('rolls back the order and both outbox rows when the transaction fails', async () => {
    let orderId = '';
    await expect(
      withTx(pool, async (c) => {
        const { order } = await createOrder(c, { customerId: 'cust-rollback', items: [{ sku: 'SKU-X', quantity: 1 }] });
        orderId = order.id;
        throw new Error('boom after enqueue');
      }),
    ).rejects.toThrow('boom after enqueue');
    expect(orderId).not.toBe('');
    const { rows } = await pool.query(`SELECT id FROM orders WHERE customer_id = 'cust-rollback'`);
    expect(rows).toHaveLength(0);
    expect(await outboxFor(orderId)).toHaveLength(0);
    const { rows: log } = await pool.query(`SELECT 1 FROM saga_log WHERE order_id = $1`, [orderId]);
    expect(log).toHaveLength(0);
  });

  it('saga reducer on the new order requests payment after reservation (sanity of follow-on messages)', () => {
    const o = newOrder({ id: randomUUID(), customerId: 'c', items: [{ sku: 'A', quantity: 1 }], paymentScenario: 'APPROVE' });
    const r = reduce(o, {
      type: 'InventoryReserved',
      payload: { orderId: o.id, lines: [{ sku: 'A', quantity: 1, name: 'A', unitPrice: 5 }], totalAmount: 5 },
    });
    expect(r.ignored).toBe(false);
    expect(r.order.status).toBe('AWAITING_PAYMENT');
    expect(r.commands.map((c) => [c.topic, c.eventType])).toEqual([[TOPICS.PAYMENT_COMMANDS, 'ProcessPayment']]);
  });

  it('startOutboxRelay publishes rows in id order with key/headers and sets published_at', async () => {
    const a = await withTx(pool, (c) => createOrder(c, { customerId: 'cust-relay-a', items: [{ sku: 'S1', quantity: 1 }] }));
    const b = await withTx(pool, (c) => createOrder(c, { customerId: 'cust-relay-b', items: [{ sku: 'S2', quantity: 3 }] }));
    const ours = new Set([a.order.id, b.order.id]);
    const expectedRows = [...(await outboxFor(a.order.id)), ...(await outboxFor(b.order.id))].sort(
      (x, y) => Number(x.id) - Number(y.id),
    );
    expect(expectedRows).toHaveLength(4);

    const fake = fakeKafka();
    const relay = startOutboxRelay({ pool, kafka: fake.kafka, logger, intervalMs: 20 });
    try {
      await waitFor(async () => {
        const { rows } = await pool.query(
          `SELECT count(*)::int AS n FROM outbox WHERE msg_key = ANY($1::text[]) AND published_at IS NULL`,
          [[...ours]],
        );
        return rows[0].n === 0;
      });
    } finally {
      await relay.stop();
    }

    // Every row is now marked published.
    for (const id of ours) {
      const rows = await outboxFor(id);
      expect(rows.every((r) => r.published_at instanceof Date)).toBe(true);
    }

    const mine = fake.sent.filter((m) => ours.has(m.key));
    // Exactly once each in this run.
    expect(mine).toHaveLength(4);
    const sentIds = mine.map((m) => JSON.parse(m.value).eventId);
    expect(new Set(sentIds).size).toBe(4);

    // Within each topic, publish order equals outbox id order.
    for (const topic of [TOPICS.ORDER_EVENTS, TOPICS.INVENTORY_COMMANDS]) {
      const want = expectedRows.filter((r) => r.topic === topic).map((r) => r.event_id);
      const got = mine.filter((m) => m.topic === topic).map((m) => JSON.parse(m.value).eventId);
      expect(got).toEqual(want);
    }
    // Per order (same key), OrderCreated goes out before ReserveInventory.
    for (const id of ours) {
      const types = mine.filter((m) => m.key === id).map((m) => m.headers.eventType);
      expect(types).toEqual(['OrderCreated', 'ReserveInventory']);
    }
    const first = mine.find((m) => m.key === a.order.id)!;
    expect(first.headers).toMatchObject({ eventType: 'OrderCreated', correlationId: a.order.id, source: SERVICE });

    expect(fake.stats()).toEqual({ connects: 1, disconnects: 1 });

    // A second relay run publishes nothing for these rows.
    const fake2 = fakeKafka();
    const relay2 = startOutboxRelay({ pool, kafka: fake2.kafka, logger, intervalMs: 20 });
    await new Promise((r) => setTimeout(r, 200));
    await relay2.stop();
    expect(fake2.sent.filter((m) => ours.has(m.key))).toHaveLength(0);
  });

  // ---- saga application ------------------------------------------------------------

  const reservedEnv = (orderId: string, totalAmount: unknown = 500) =>
    makeEnvelope(
      'InventoryReserved',
      { orderId, lines: [{ sku: 'S1', name: 'S1', quantity: 1, unitPrice: 500 }], totalAmount },
      { source: 'inventory-service', correlationId: orderId },
    );

  it('handleSagaEnvelope applies a reply, bumps the version and enqueues the next command', async () => {
    const { order } = await withTx(pool, (c) => createOrder(c, { customerId: 'cust-saga', items: [{ sku: 'S1', quantity: 1 }] }));
    const env = reservedEnv(order.id);
    await withTx(pool, (c) => handleSagaEnvelope(c, env));
    const { rows } = await pool.query(`SELECT status, version, total_amount FROM orders WHERE id = $1`, [order.id]);
    expect(rows[0]).toMatchObject({ status: 'AWAITING_PAYMENT', version: 2 });
    expect(Number(rows[0].total_amount)).toBe(500);
    const out = await outboxFor(order.id);
    const pay = out.find((r) => r.payload.eventType === 'ProcessPayment')!;
    expect(pay.topic).toBe(TOPICS.PAYMENT_COMMANDS);
    expect(pay.payload.causationId).toBe(env.eventId);
    expect(pay.payload.payload).toEqual({ orderId: order.id, amount: 500, scenario: 'APPROVE' });

    // Duplicate reply is ignored but recorded in the saga log.
    await withTx(pool, (c) => handleSagaEnvelope(c, reservedEnv(order.id)));
    const { rows: after } = await pool.query(`SELECT version FROM orders WHERE id = $1`, [order.id]);
    expect(after[0].version).toBe(2);
    const { rows: log } = await pool.query(`SELECT detail FROM saga_log WHERE order_id = $1 ORDER BY seq`, [order.id]);
    expect(log.at(-1).detail.ignored).toBe(true);
  });

  it('handleSagaEnvelope rejects malformed replies as non-retryable', async () => {
    const { order } = await withTx(pool, (c) => createOrder(c, { customerId: 'cust-bad', items: [{ sku: 'S1', quantity: 1 }] }));
    const bad = [
      { ...reservedEnv(order.id), payload: { orderId: 'not-a-uuid' }, correlationId: 'not-a-uuid' },
      reservedEnv(randomUUID()), // unknown order
      reservedEnv(order.id, 12.5), // fractional money
      reservedEnv(order.id, '500'), // money as a string
    ];
    for (const env of bad) {
      await expect(withTx(pool, (c) => handleSagaEnvelope(c, env as any))).rejects.toBeInstanceOf(NonRetryableError);
    }
    const { rows } = await pool.query(`SELECT status, version FROM orders WHERE id = $1`, [order.id]);
    expect(rows[0]).toEqual({ status: 'PENDING', version: 1 });
  });

  // ---- timeout sweeper ----------------------------------------------------------------

  async function staleOrders(n: number, customerId: string) {
    const ids: string[] = [];
    for (let i = 0; i < n; i++) {
      const { order } = await withTx(pool, (c) => createOrder(c, { customerId, items: [{ sku: 'S1', quantity: 1 }] }));
      ids.push(order.id);
    }
    await pool.query(`UPDATE orders SET updated_at = now() - interval '1 hour' WHERE id = ANY($1::uuid[])`, [ids]);
    return ids;
  }

  it('concurrent sweepers time out every stale order exactly once and leave fresh orders alone', async () => {
    // Everything older than 30 minutes is stale; earlier tests' orders are fresh.
    const ids = await staleOrders(12, 'cust-sweep');
    const { order: fresh } = await withTx(pool, (c) => createOrder(c, { customerId: 'cust-fresh', items: [{ sku: 'S1', quantity: 1 }] }));

    const results = await Promise.all(Array.from({ length: 4 }, () => sweepTimeouts(pool, { timeoutMs: 30 * 60_000 })));
    const handled = results.flat().map((r) => r.orderId);
    expect(handled.sort()).toEqual([...ids].sort());
    expect(results.flat().every((r) => r.event === 'Timeout')).toBe(true);

    const { rows } = await pool.query(
      `SELECT order_id, count(*)::int AS n, bool_or((detail->>'ignored')::boolean) AS ignored
         FROM saga_log WHERE event_type = 'Timeout' AND order_id = ANY($1::uuid[]) GROUP BY order_id`,
      [ids],
    );
    expect(rows).toHaveLength(12);
    for (const r of rows) expect(r).toMatchObject({ n: 1, ignored: null });
    const { rows: st } = await pool.query(`SELECT DISTINCT status FROM orders WHERE id = ANY($1::uuid[])`, [ids]);
    expect(st).toEqual([{ status: 'CANCELLING' }]);
    expect((await pool.query(`SELECT status FROM orders WHERE id = $1`, [fresh.id])).rows[0].status).toBe('PENDING');
  });

  it('the sweeper skips an order whose reply is being applied right now', async () => {
    const [id] = await staleOrders(1, 'cust-locked');
    const holder = await pool.connect();
    try {
      await holder.query('BEGIN');
      await holder.query(`SELECT 1 FROM orders WHERE id = $1 FOR UPDATE`, [id]);
      const swept = await sweepTimeouts(pool, { timeoutMs: 30 * 60_000 });
      expect(swept.map((s) => s.orderId)).not.toContain(id);
      // The reply wins: it confirms nothing here, but moves the order on.
      await holder.query(`UPDATE orders SET updated_at = now() WHERE id = $1`, [id]);
      await holder.query('COMMIT');
    } finally {
      holder.release();
    }
    expect(await sweepTimeouts(pool, { timeoutMs: 30 * 60_000 })).toEqual([]);
    expect((await pool.query(`SELECT status FROM orders WHERE id = $1`, [id])).rows[0].status).toBe('PENDING');
  });

  it('a stuck cancellation gets its compensation re-sent, an answered one does not', async () => {
    const [stuck, answered] = await staleOrders(2, 'cust-stuck');
    // Both timed out while PENDING: CANCELLING, waiting for the inventory reply.
    expect((await sweepTimeouts(pool, { timeoutMs: 30 * 60_000 })).map((s) => s.event)).toEqual(['Timeout', 'Timeout']);
    await withTx(pool, (c) =>
      handleSagaEnvelope(c, makeEnvelope('InventoryReservationFailed', { orderId: answered, reason: 'OUT_OF_STOCK:S1' }, {
        source: 'inventory-service',
        correlationId: answered!,
      })),
    );
    await pool.query(`UPDATE orders SET updated_at = now() - interval '1 hour' WHERE id = ANY($1::uuid[])`, [[stuck, answered]]);

    expect(await sweepTimeouts(pool, { timeoutMs: 30 * 60_000 })).toEqual([{ orderId: stuck, event: 'CompensationTimeout' }]);
    const resent = (await outboxFor(stuck!)).filter((r) => r.payload.eventType === 'ReleaseInventory');
    expect(resent).toHaveLength(1);
    expect((await pool.query(`SELECT status FROM orders WHERE id = $1`, [answered])).rows[0].status).toBe('CANCELLED');
  });
});
