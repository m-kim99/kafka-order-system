/**
 * End-to-end saga test WITHOUT a real broker.
 *
 * An in-memory bus plays the role of Kafka: it drains every service's outbox
 * (published_at IS NULL, ORDER BY id), marks rows published and dispatches the
 * envelopes to the consumers subscribed to that topic, looping until quiet.
 *
 * Everything else is the services' real code: order creation, the saga
 * handlers and the timeout sweeper from order-service/src/orders.ts, and the
 * handler maps exported by inventory, payment and notification. The bus mimics
 * startConsumer: processed_events + handler in one transaction, retryable
 * errors retried (up to 3 times), NonRetryableError or exhausted retries sent
 * to a dead-letter list.
 */
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import type pg from 'pg';
import { NonRetryableError, TOPICS, type Envelope } from '../../packages/common/src/index.js';
import { ORDER_SQL } from '../../services/order-service/src/migrations.js';
import { cancelOrder, createOrder, rowToOrder, sagaHandlers, sweepTimeouts } from '../../services/order-service/src/orders.js';
import type { PaymentScenario } from '../../services/order-service/src/saga.js';
import { INVENTORY_SQL } from '../../services/inventory-service/src/schema.js';
import { createInventoryHandlers } from '../../services/inventory-service/src/handlers.js';
import type { ItemRequest } from '../../services/inventory-service/src/inventory.js';
import { PAYMENT_SQL } from '../../services/payment-service/src/schema.js';
import { createPaymentHandlers } from '../../services/payment-service/src/handlers.js';
import { NOTIFICATION_SQL } from '../../services/notification-service/src/schema.js';
import { createNotificationHandlers } from '../../services/notification-service/src/handlers.js';
import { hasPg, poolFor, tx } from './helpers.js';

type Handler = (env: Envelope, client: pg.PoolClient) => Promise<void>;

interface Service {
  name: string;
  pool: pg.Pool;
  topics: string[];
  handlers: Record<string, Handler>;
}

const MAX_RETRIES = 3;

describe.skipIf(!hasPg)('order saga end to end over an in-memory bus', () => {
  let orders: pg.Pool;
  let inventory: pg.Pool;
  let payments: pg.Pool;
  let notifications: pg.Pool;
  let services: Service[];
  /** Every envelope the bus delivered, in order. */
  let delivered: { topic: string; env: Envelope }[];
  /** Messages a consumer gave up on (the DLT). */
  let deadLetters: { topic: string; consumer: string; env: Envelope; error: string }[];

  async function placeOrder(items: ItemRequest[], paymentScenario: PaymentScenario): Promise<string> {
    const { order } = await tx(orders, (c) => createOrder(c, { customerId: 'cust-e2e', items, paymentScenario }));
    return order.id;
  }

  // ---- the in-memory "Kafka" -----------------------------------------------------
  async function deliver(consumer: Service, topic: string, env: Envelope) {
    const handler = consumer.handlers[env.eventType];
    if (!handler) return;
    for (let attempt = 1; ; attempt++) {
      try {
        await tx(consumer.pool, async (client) => {
          const ins = await client.query(
            'INSERT INTO processed_events (consumer_group, event_id) VALUES ($1, $2) ON CONFLICT DO NOTHING',
            [consumer.name, env.eventId],
          );
          if (ins.rowCount === 0) return;
          await handler(env, client);
        });
        return;
      } catch (err) {
        if (err instanceof NonRetryableError || attempt > MAX_RETRIES) {
          deadLetters.push({ topic, consumer: consumer.name, env, error: (err as Error).message });
          return;
        }
      }
    }
  }

  async function drainOnce(): Promise<number> {
    let moved = 0;
    for (const producer of services) {
      const { rows } = await producer.pool.query<{ id: string; topic: string; payload: Envelope }>(
        'SELECT id, topic, payload FROM outbox WHERE published_at IS NULL ORDER BY id',
      );
      for (const row of rows) {
        await producer.pool.query('UPDATE outbox SET published_at = now() WHERE id = $1', [row.id]);
        delivered.push({ topic: row.topic, env: row.payload });
        moved++;
        for (const consumer of services.filter((s) => s.topics.includes(row.topic))) {
          await deliver(consumer, row.topic, row.payload);
        }
      }
    }
    return moved;
  }

  async function runUntilQuiet(maxRounds = 50) {
    for (let i = 0; i < maxRounds; i++) {
      if ((await drainOnce()) === 0) return;
    }
    throw new Error('bus did not go quiet');
  }

  beforeAll(async () => {
    orders = poolFor('orders');
    inventory = poolFor('inventory');
    payments = poolFor('payments');
    notifications = poolFor('notifications');
    await orders.query('DROP TABLE IF EXISTS saga_log, orders, outbox, processed_events CASCADE');
    await orders.query(ORDER_SQL);
    await inventory.query('DROP TABLE IF EXISTS reservations, products, outbox, processed_events CASCADE');
    await inventory.query(INVENTORY_SQL);
    await payments.query('DROP TABLE IF EXISTS payments, payment_attempts, outbox, processed_events CASCADE');
    await payments.query(PAYMENT_SQL);
    await notifications.query('DROP TABLE IF EXISTS notifications, outbox, processed_events CASCADE');
    await notifications.query(NOTIFICATION_SQL);

    services = [
      { name: 'order-service', pool: orders, topics: [TOPICS.INVENTORY_EVENTS, TOPICS.PAYMENT_EVENTS], handlers: sagaHandlers() },
      { name: 'inventory-service', pool: inventory, topics: [TOPICS.INVENTORY_COMMANDS], handlers: createInventoryHandlers() },
      { name: 'payment-service', pool: payments, topics: [TOPICS.PAYMENT_COMMANDS], handlers: createPaymentHandlers(payments) },
      { name: 'notification-service', pool: notifications, topics: [TOPICS.ORDER_EVENTS], handlers: createNotificationHandlers() },
    ];
  });

  afterAll(async () => {
    await Promise.all([orders?.end(), inventory?.end(), payments?.end(), notifications?.end()]);
  });

  beforeEach(async () => {
    delivered = [];
    deadLetters = [];
    // Reset stock to the seed catalog between scenarios.
    await inventory.query('DELETE FROM reservations');
    await inventory.query(`UPDATE products SET reserved = 0, stock = CASE sku
      WHEN 'KB-001' THEN 30 WHEN 'MS-002' THEN 50 WHEN 'LT-008' THEN 2 ELSE stock END`);
  });

  const getOrder = async (id: string) => rowToOrder((await orders.query('SELECT * FROM orders WHERE id = $1', [id])).rows[0]);
  const stock = async (sku: string) =>
    (await inventory.query<{ stock: number; reserved: number }>('SELECT stock, reserved FROM products WHERE sku = $1', [sku])).rows[0]!;
  const typesFor = (orderId: string) => delivered.filter((d) => d.env.correlationId === orderId).map((d) => d.env.eventType);
  const notesFor = async (orderId: string) =>
    (await notifications.query('SELECT kind, message FROM notifications WHERE order_id = $1 ORDER BY id', [orderId])).rows;

  it('APPROVE: in-stock order is CONFIRMED, stock is reduced and the customer is notified', async () => {
    const id = await placeOrder(
      [
        { sku: 'KB-001', quantity: 2 },
        { sku: 'MS-002', quantity: 1 },
      ],
      'APPROVE',
    );
    await runUntilQuiet();

    const o = await getOrder(id);
    expect(o.status).toBe('CONFIRMED');
    expect(o.inventoryStatus).toBe('RESERVED');
    expect(o.paymentStatus).toBe('PAID');
    expect(o.totalAmount).toBe(2 * 59000 + 29000);
    expect(await stock('KB-001')).toMatchObject({ stock: 28, reserved: 2 });
    expect(await stock('MS-002')).toMatchObject({ stock: 49, reserved: 1 });

    const pay = await payments.query('SELECT status, amount FROM payments WHERE order_id = $1', [id]);
    expect(pay.rows[0]).toMatchObject({ status: 'APPROVED', amount: 147000 });
    expect(typesFor(id)).toEqual(['OrderCreated', 'ReserveInventory', 'InventoryReserved', 'ProcessPayment', 'PaymentCompleted', 'OrderConfirmed']);
    expect(await notesFor(id)).toEqual([{ kind: 'ORDER_CONFIRMED', message: expect.stringContaining('₩147,000') }]);
    expect(deadLetters).toEqual([]);

    // Every outbox is fully drained.
    for (const p of [orders, inventory, payments]) {
      const { rows } = await p.query('SELECT count(*)::int AS n FROM outbox WHERE published_at IS NULL');
      expect(rows[0].n).toBe(0);
    }
  });

  it('LT-008 x5: order is CANCELLED with OUT_OF_STOCK and stock is untouched', async () => {
    const id = await placeOrder([{ sku: 'LT-008', quantity: 5 }], 'APPROVE');
    await runUntilQuiet();

    const o = await getOrder(id);
    expect(o.status).toBe('CANCELLED');
    expect(o.cancelReason).toContain('OUT_OF_STOCK');
    expect(await stock('LT-008')).toMatchObject({ stock: 2, reserved: 0 });
    const pay = await payments.query('SELECT 1 FROM payments WHERE order_id = $1', [id]);
    expect(pay.rowCount).toBe(0);
    expect(typesFor(id)).toEqual(['OrderCreated', 'ReserveInventory', 'InventoryReservationFailed', 'OrderCancelled']);
    expect(await notesFor(id)).toEqual([{ kind: 'ORDER_CANCELLED', message: expect.stringContaining('재고 부족 (LT-008)') }]);
  });

  it('DECLINE: payment fails, order is CANCELLED and stock is restored', async () => {
    const id = await placeOrder([{ sku: 'KB-001', quantity: 3 }], 'DECLINE');
    await runUntilQuiet();

    const o = await getOrder(id);
    expect(o.status).toBe('CANCELLED');
    expect(o.paymentStatus).toBe('DECLINED');
    expect(o.inventoryStatus).toBe('RELEASED');
    expect(o.cancelReason).toContain('INSUFFICIENT_FUNDS');
    expect(await stock('KB-001')).toMatchObject({ stock: 30, reserved: 0 });
    const res = await inventory.query('SELECT status FROM reservations WHERE order_id = $1', [id]);
    expect(res.rows[0].status).toBe('RELEASED');
    const pay = await payments.query('SELECT status, reason FROM payments WHERE order_id = $1', [id]);
    expect(pay.rows[0]).toMatchObject({ status: 'DECLINED', reason: 'INSUFFICIENT_FUNDS' });
    expect(typesFor(id)).toContain('ReleaseInventory');
    expect(typesFor(id).at(-1)).toBe('OrderCancelled');
  });

  it('FLAKY: transient PG failures are retried and the order is CONFIRMED', async () => {
    const id = await placeOrder([{ sku: 'MS-002', quantity: 1 }], 'FLAKY');
    await runUntilQuiet();

    expect((await getOrder(id)).status).toBe('CONFIRMED');
    const { rows } = await payments.query('SELECT attempts FROM payment_attempts WHERE order_id = $1', [id]);
    expect(rows[0].attempts).toBe(3);
    expect(deadLetters).toEqual([]);
  });

  it('POISON: payment is dead-lettered, the sweeper cancels the order and voids the payment', async () => {
    const id = await placeOrder([{ sku: 'KB-001', quantity: 1 }], 'POISON');
    await runUntilQuiet();
    expect(deadLetters.map((d) => [d.topic, d.env.eventType])).toEqual([[TOPICS.PAYMENT_COMMANDS, 'ProcessPayment']]);
    expect((await getOrder(id)).status).toBe('AWAITING_PAYMENT');

    // First stage: the saga times out, stock is released, payment is still unanswered.
    await orders.query(`UPDATE orders SET updated_at = now() - interval '1 hour' WHERE id = $1`, [id]);
    expect(await sweepTimeouts(orders, { timeoutMs: 60_000 })).toEqual([{ orderId: id, event: 'Timeout' }]);
    await runUntilQuiet();
    let o = await getOrder(id);
    expect(o).toMatchObject({ status: 'CANCELLING', inventoryStatus: 'RELEASED', paymentStatus: 'PENDING' });
    expect(await stock('KB-001')).toMatchObject({ stock: 30, reserved: 0 });

    // Second stage: compensation never got a payment reply -> RefundPayment voids it.
    await orders.query(`UPDATE orders SET updated_at = now() - interval '1 hour' WHERE id = $1`, [id]);
    expect(await sweepTimeouts(orders, { timeoutMs: 60_000 })).toEqual([{ orderId: id, event: 'CompensationTimeout' }]);
    await runUntilQuiet();
    o = await getOrder(id);
    expect(o).toMatchObject({ status: 'CANCELLED', paymentStatus: 'DECLINED' });
    expect(o.cancelReason).toMatch(/timed out/);
    expect(typesFor(id).slice(-3)).toEqual(['RefundPayment', 'PaymentFailed', 'OrderCancelled']);
    expect((await notesFor(id)).map((n) => n.kind)).toEqual(['ORDER_CANCELLED']);

    // Replaying the dead letter later cannot charge the cancelled order.
    delivered = [];
    const payment = services.find((s) => s.name === 'payment-service')!;
    await deliver(payment, TOPICS.PAYMENT_COMMANDS, deadLetters[0]!.env);
    const pay = await payments.query('SELECT status, reason FROM payments WHERE order_id = $1', [id]);
    expect(pay.rows).toEqual([{ status: 'DECLINED', reason: 'VOIDED' }]);
    await runUntilQuiet();
    expect((await getOrder(id)).status).toBe('CANCELLED');
    expect(typesFor(id)).not.toContain('PaymentCompleted');
  });

  it('customer cancel of a CONFIRMED order refunds the payment and restocks', async () => {
    const id = await placeOrder([{ sku: 'KB-001', quantity: 2 }], 'APPROVE');
    await runUntilQuiet();
    expect((await getOrder(id)).status).toBe('CONFIRMED');

    const r = await tx(orders, (c) => cancelOrder(c, id, 'changed my mind'));
    expect(r?.ignored).toBe(false);
    await runUntilQuiet();

    const o = await getOrder(id);
    expect(o).toMatchObject({ status: 'CANCELLED', inventoryStatus: 'RELEASED', paymentStatus: 'REFUNDED', cancelReason: 'changed my mind' });
    expect(await stock('KB-001')).toMatchObject({ stock: 30, reserved: 0 });
    const pay = await payments.query('SELECT status FROM payments WHERE order_id = $1', [id]);
    expect(pay.rows[0].status).toBe('REFUNDED');
    expect((await notesFor(id)).map((n) => n.kind)).toEqual(['ORDER_CONFIRMED', 'ORDER_CANCELLED']);

    // A second cancel is rejected by the reducer; an unknown order is null (404).
    expect((await tx(orders, (c) => cancelOrder(c, id, 'again')))?.ignored).toBe(true);
    expect(await tx(orders, (c) => cancelOrder(c, '00000000-0000-4000-8000-000000000000', undefined))).toBeNull();
  });

  it('redelivering an already-processed envelope changes nothing (idempotent consumers)', async () => {
    const id = await placeOrder([{ sku: 'MS-002', quantity: 4 }], 'APPROVE');
    await runUntilQuiet();
    // Re-mark everything for this order as unpublished: the bus redelivers it all.
    for (const p of [orders, inventory, payments]) {
      await p.query(`UPDATE outbox SET published_at = NULL WHERE msg_key = $1`, [id]);
    }
    await runUntilQuiet();
    expect((await getOrder(id)).status).toBe('CONFIRMED');
    expect(await stock('MS-002')).toMatchObject({ stock: 46, reserved: 4 });
    expect((await notesFor(id)).map((n) => n.kind)).toEqual(['ORDER_CONFIRMED']);
  });
});
