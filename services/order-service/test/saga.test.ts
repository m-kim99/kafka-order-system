import { describe, expect, it } from 'vitest';
import { newOrder, reduce, type Order, type SagaEvent } from '../src/saga.js';

const ID = '00000000-0000-4000-8000-000000000001';
const lines = [{ sku: 'KB-01', name: 'Keyboard', quantity: 2, unitPrice: 50 }];

const base = (scenario: Order['paymentScenario'] = 'APPROVE') =>
  newOrder({ id: ID, customerId: 'c-1', items: [{ sku: 'KB-01', quantity: 2 }], paymentScenario: scenario });

const ev = {
  reserved: { type: 'InventoryReserved', payload: { orderId: ID, lines, totalAmount: 100 } },
  outOfStock: { type: 'InventoryReservationFailed', payload: { orderId: ID, reason: 'OUT_OF_STOCK KB-01' } },
  released: { type: 'InventoryReleased', payload: { orderId: ID } },
  paid: { type: 'PaymentCompleted', payload: { orderId: ID, paymentId: 'pay-1', amount: 100 } },
  declined: { type: 'PaymentFailed', payload: { orderId: ID, reason: 'CARD_DECLINED' } },
  refunded: { type: 'PaymentRefunded', payload: { orderId: ID, paymentId: 'pay-1' } },
  cancel: { type: 'CancelRequested', payload: { orderId: ID } },
  timeout: { type: 'Timeout', payload: { orderId: ID } },
  compensationTimeout: { type: 'CompensationTimeout', payload: { orderId: ID } },
  voided: { type: 'PaymentFailed', payload: { orderId: ID, reason: 'VOIDED' } },
} satisfies Record<string, SagaEvent>;

/** Apply events in order, collecting every emitted message type. */
function run(order: Order, ...events: SagaEvent[]) {
  const emitted: string[] = [];
  for (const e of events) {
    const r = reduce(order, e);
    order = r.order;
    emitted.push(...r.commands.map((c) => c.eventType), ...r.events.map((c) => c.eventType));
  }
  return { order, emitted };
}

describe('order saga reducer', () => {
  it('happy path: reserve -> pay -> confirm', () => {
    const r1 = reduce(base(), ev.reserved);
    expect(r1.order.status).toBe('AWAITING_PAYMENT');
    expect(r1.order.totalAmount).toBe(100);
    expect(r1.commands).toEqual([
      { topic: 'payment.commands', eventType: 'ProcessPayment', payload: { orderId: ID, amount: 100, scenario: 'APPROVE' } },
    ]);

    const r2 = reduce(r1.order, ev.paid);
    expect(r2.order).toMatchObject({ status: 'CONFIRMED', paymentStatus: 'PAID', inventoryStatus: 'RESERVED', version: 3 });
    expect(r2.events).toEqual([{ topic: 'order.events', eventType: 'OrderConfirmed', payload: { orderId: ID, totalAmount: 100 } }]);
    expect(r2.commands).toEqual([]);
  });

  it('out of stock cancels immediately without compensation', () => {
    const r = reduce(base(), ev.outOfStock);
    expect(r.order).toMatchObject({ status: 'CANCELLED', inventoryStatus: 'REJECTED', paymentStatus: 'NONE' });
    expect(r.commands).toEqual([]);
    expect(r.events.map((e) => e.eventType)).toEqual(['OrderCancelled']);
    expect(r.events[0].payload.reason).toContain('OUT_OF_STOCK');
  });

  it('payment declined releases stock, then completes cancellation', () => {
    const r1 = reduce(reduce(base('DECLINE'), ev.reserved).order, ev.declined);
    expect(r1.order).toMatchObject({ status: 'CANCELLING', paymentStatus: 'DECLINED' });
    expect(r1.commands.map((c) => c.eventType)).toEqual(['ReleaseInventory']);
    expect(r1.events).toEqual([]);

    const r2 = reduce(r1.order, ev.released);
    expect(r2.order).toMatchObject({ status: 'CANCELLED', inventoryStatus: 'RELEASED' });
    expect(r2.events.map((e) => e.eventType)).toEqual(['OrderCancelled']);
    expect(r2.order.cancelReason).toContain('CARD_DECLINED');
  });

  it('late payment after timeout is refunded', () => {
    const { order, emitted } = run(base(), ev.reserved, ev.timeout, ev.released);
    expect(order).toMatchObject({ status: 'CANCELLING', inventoryStatus: 'RELEASED', paymentStatus: 'PENDING' });
    expect(emitted).toEqual(['ProcessPayment', 'ReleaseInventory']);

    const late = reduce(order, ev.paid);
    expect(late.order.status).toBe('CANCELLING');
    expect(late.commands.map((c) => c.eventType)).toEqual(['RefundPayment']);
    expect(late.events).toEqual([]);

    const done = reduce(late.order, ev.refunded);
    expect(done.order).toMatchObject({ status: 'CANCELLED', paymentStatus: 'REFUNDED' });
    expect(done.events.map((e) => e.eventType)).toEqual(['OrderCancelled']);
    expect(done.order.cancelReason).toMatch(/timed out/);
  });

  it('timeout while PENDING waits for the reservation reply, then releases it', () => {
    const { order, emitted } = run(base(), ev.timeout, ev.reserved, ev.released);
    expect(order.status).toBe('CANCELLED');
    expect(emitted).toEqual(['ReleaseInventory', 'OrderCancelled']);
  });

  it('user cancel of a confirmed order refunds and releases', () => {
    const confirmed = run(base(), ev.reserved, ev.paid).order;
    const r = reduce(confirmed, ev.cancel);
    expect(r.order.status).toBe('CANCELLING');
    expect(r.commands.map((c) => c.eventType).sort()).toEqual(['RefundPayment', 'ReleaseInventory']);

    // Replies may arrive in any order.
    const { order, emitted } = run(r.order, ev.released, ev.refunded);
    expect(order).toMatchObject({ status: 'CANCELLED', inventoryStatus: 'RELEASED', paymentStatus: 'REFUNDED' });
    expect(emitted).toEqual(['OrderCancelled']);
  });

  it('ignores duplicates and cancels of cancelled orders', () => {
    const r1 = reduce(base(), ev.reserved);
    const dup = reduce(r1.order, ev.reserved);
    expect(dup.ignored).toBe(true);
    expect(dup.order).toBe(r1.order);

    const cancelled = reduce(base(), ev.outOfStock).order;
    expect(reduce(cancelled, ev.cancel).ignored).toBe(true);
  });

  it('never times out a confirmed order', () => {
    const confirmed = run(base(), ev.reserved, ev.paid).order;
    expect(reduce(confirmed, ev.timeout).ignored).toBe(true);
  });

  it('POISON: a payment that never answers is voided after a compensation timeout', () => {
    // Reserved, payment requested, then no reply -> first timeout releases stock.
    const stuck = run(base('POISON'), ev.reserved, ev.timeout, ev.released).order;
    expect(stuck.status).toBe('CANCELLING');
    expect(stuck.paymentStatus).toBe('PENDING');

    // Second stage re-sends RefundPayment; the never-charged payment is voided.
    const retry = reduce(stuck, ev.compensationTimeout);
    expect(retry.ignored).toBe(false);
    expect(retry.commands.map((c) => c.eventType)).toEqual(['RefundPayment']);

    const done = run(retry.order, ev.voided);
    expect(done.order.status).toBe('CANCELLED');
    expect(done.emitted).toContain('OrderCancelled');
  });

  it('ignores a compensation timeout when nothing is outstanding', () => {
    expect(reduce(base(), ev.compensationTimeout).ignored).toBe(true);
    const cancelled = run(base(), ev.outOfStock).order;
    expect(reduce(cancelled, ev.compensationTimeout).ignored).toBe(true);
  });
});
