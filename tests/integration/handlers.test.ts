/**
 * Participant handler maps (inventory, payment, notification) against real
 * Postgres: the exact functions the services register with startConsumer.
 */
import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import type pg from 'pg';
import { NonRetryableError, makeEnvelope, type Envelope } from '../../packages/common/src/index.js';
import { PAYMENT_SQL } from '../../services/payment-service/src/schema.js';
import { createPaymentHandlers } from '../../services/payment-service/src/handlers.js';
import { INVENTORY_SQL } from '../../services/inventory-service/src/schema.js';
import { createInventoryHandlers } from '../../services/inventory-service/src/handlers.js';
import { NOTIFICATION_SQL } from '../../services/notification-service/src/schema.js';
import { createNotificationHandlers } from '../../services/notification-service/src/handlers.js';
import { hasPg, poolFor, tx } from './helpers.js';

const cmd = (eventType: string, payload: Record<string, unknown>) =>
  makeEnvelope(eventType, payload, { source: 'order-service', correlationId: String(payload.orderId ?? 'none') });

const emittedFor = async (pool: pg.Pool, orderId: string) =>
  (await pool.query(`SELECT payload FROM outbox WHERE msg_key = $1 ORDER BY id`, [orderId])).rows.map(
    (r) => r.payload as Envelope,
  );

describe.skipIf(!hasPg)('participant handlers against real Postgres', () => {
  let payments: pg.Pool;
  let inventory: pg.Pool;
  let notifications: pg.Pool;

  beforeAll(async () => {
    payments = poolFor('payments');
    inventory = poolFor('inventory');
    notifications = poolFor('notifications');
    await payments.query(PAYMENT_SQL);
    await inventory.query(INVENTORY_SQL);
    await notifications.query(NOTIFICATION_SQL);
  });
  afterAll(async () => {
    await Promise.all([payments?.end(), inventory?.end(), notifications?.end()]);
  });

  it('payment: concurrent ProcessPayment deliveries for one order charge once and replay the rest', async () => {
    const h = createPaymentHandlers(payments);
    const orderId = randomUUID();
    const results = await Promise.allSettled(
      Array.from({ length: 5 }, () =>
        tx(payments, (c) => h.ProcessPayment!(cmd('ProcessPayment', { orderId, amount: 1000, scenario: 'APPROVE' }), c)),
      ),
    );
    expect(results.map((r) => r.status)).toEqual(Array(5).fill('fulfilled'));
    const { rows } = await payments.query(`SELECT status, amount, payment_id FROM payments WHERE order_id = $1`, [orderId]);
    expect(rows).toHaveLength(1);
    expect(rows[0]).toMatchObject({ status: 'APPROVED', amount: 1000 });
    const out = await emittedFor(payments, orderId);
    expect(out.map((e) => e.eventType)).toEqual(Array(5).fill('PaymentCompleted'));
    expect(new Set(out.map((e) => e.payload.paymentId))).toEqual(new Set([rows[0].payment_id]));
  });

  it('payment: fractional or non-numeric amounts are declined as INVALID_AMOUNT, not dead-lettered', async () => {
    const h = createPaymentHandlers(payments);
    for (const amount of [12.5, '1000', null]) {
      const orderId = randomUUID();
      await tx(payments, (c) => h.ProcessPayment!(cmd('ProcessPayment', { orderId, amount, scenario: 'APPROVE' }), c));
      const { rows } = await payments.query(`SELECT status, reason, amount FROM payments WHERE order_id = $1`, [orderId]);
      expect(rows[0]).toEqual({ status: 'DECLINED', reason: 'INVALID_AMOUNT', amount: 0 });
      expect((await emittedFor(payments, orderId)).map((e) => e.payload)).toEqual([{ orderId, reason: 'INVALID_AMOUNT' }]);
    }
  });

  it('payment: RefundPayment before any charge voids the payment and answers PaymentFailed', async () => {
    const h = createPaymentHandlers(payments);
    const orderId = randomUUID();
    await tx(payments, (c) => h.RefundPayment!(cmd('RefundPayment', { orderId }), c));
    // A late ProcessPayment for the voided order replays the decline instead of charging.
    await tx(payments, (c) => h.ProcessPayment!(cmd('ProcessPayment', { orderId, amount: 1000, scenario: 'APPROVE' }), c));
    const { rows } = await payments.query(`SELECT status, reason FROM payments WHERE order_id = $1`, [orderId]);
    expect(rows).toEqual([{ status: 'DECLINED', reason: 'VOIDED' }]);
    expect((await emittedFor(payments, orderId)).map((e) => [e.eventType, e.payload.reason])).toEqual([
      ['PaymentFailed', 'VOIDED'],
      ['PaymentFailed', 'VOIDED'],
    ]);
  });

  it('payment: a refund of an approved payment is applied once and acknowledged every time', async () => {
    const h = createPaymentHandlers(payments);
    const orderId = randomUUID();
    await tx(payments, (c) => h.ProcessPayment!(cmd('ProcessPayment', { orderId, amount: 5000, scenario: 'APPROVE' }), c));
    await tx(payments, (c) => h.RefundPayment!(cmd('RefundPayment', { orderId }), c));
    await tx(payments, (c) => h.RefundPayment!(cmd('RefundPayment', { orderId }), c));
    const { rows } = await payments.query(`SELECT status FROM payments WHERE order_id = $1`, [orderId]);
    expect(rows).toEqual([{ status: 'REFUNDED' }]);
    expect((await emittedFor(payments, orderId)).map((e) => e.eventType)).toEqual([
      'PaymentCompleted',
      'PaymentRefunded',
      'PaymentRefunded',
    ]);
  });

  it('inventory: concurrent ReserveInventory for the same new order all succeed and emit the same reservation', async () => {
    await inventory.query(`INSERT INTO products (sku, name, price, stock) VALUES ('H-A', 'Handler A', 1500, 10)
      ON CONFLICT (sku) DO UPDATE SET stock = 10, reserved = 0`);
    const h = createInventoryHandlers();
    const orderId = randomUUID();
    const results = await Promise.allSettled(
      Array.from({ length: 5 }, () =>
        tx(inventory, (c) => h.ReserveInventory!(cmd('ReserveInventory', { orderId, items: [{ sku: 'H-A', quantity: 3 }] }), c)),
      ),
    );
    expect(results.map((r) => r.status)).toEqual(Array(5).fill('fulfilled'));
    const out = await emittedFor(inventory, orderId);
    expect(out.map((e) => [e.eventType, e.payload.totalAmount])).toEqual(Array(5).fill(['InventoryReserved', 4500]));
    const { rows } = await inventory.query(`SELECT stock, reserved FROM products WHERE sku = 'H-A'`);
    expect(rows[0]).toEqual({ stock: 7, reserved: 3 });
  });

  it('handlers reject commands without an orderId as non-retryable', async () => {
    const inv = createInventoryHandlers();
    const pay = createPaymentHandlers(payments);
    const note = createNotificationHandlers();
    await expect(tx(inventory, (c) => inv.ReserveInventory!(cmd('ReserveInventory', { items: [] }), c))).rejects.toBeInstanceOf(
      NonRetryableError,
    );
    await expect(tx(payments, (c) => pay.RefundPayment!(cmd('RefundPayment', {}), c))).rejects.toBeInstanceOf(NonRetryableError);
    await expect(tx(notifications, (c) => note.OrderConfirmed!(cmd('OrderConfirmed', { totalAmount: 1 }), c))).rejects.toBeInstanceOf(
      NonRetryableError,
    );
  });

  it('notification: one message per order and kind, even when replayed under a new event id', async () => {
    const h = createNotificationHandlers();
    const orderId = randomUUID();
    const ev = () => makeEnvelope('OrderConfirmed', { orderId, totalAmount: 147000 }, { source: 'order-service', correlationId: orderId });
    await tx(notifications, (c) => h.OrderConfirmed!(ev(), c));
    await tx(notifications, (c) => h.OrderConfirmed!(ev(), c));
    const { rows } = await notifications.query(`SELECT kind, message FROM notifications WHERE order_id = $1`, [orderId]);
    expect(rows).toEqual([{ kind: 'ORDER_CONFIRMED', message: `주문 ${orderId.slice(0, 8)}이 확정되었습니다. 결제 금액 ₩147,000` }]);
  });
});
