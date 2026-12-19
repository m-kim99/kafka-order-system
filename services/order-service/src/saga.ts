/**
 * Order saga state machine (orchestration style).
 *
 * `reduce` is a PURE function: given the current order and an incoming event it
 * returns the next order state plus the commands/events the orchestrator must
 * publish. All I/O (locking, persistence, outbox) lives in orders.ts, which makes
 * the business rules trivially unit-testable.
 */
import { TOPICS } from '../../../packages/common/src/topics.js';

export type OrderStatus = 'PENDING' | 'AWAITING_PAYMENT' | 'CONFIRMED' | 'CANCELLING' | 'CANCELLED';
export type InventoryStatus = 'PENDING' | 'RESERVED' | 'REJECTED' | 'RELEASED';
export type PaymentStatus = 'NONE' | 'PENDING' | 'PAID' | 'DECLINED' | 'REFUNDED';
export type PaymentScenario = 'APPROVE' | 'DECLINE' | 'FLAKY' | 'POISON';

export interface OrderItem {
  sku: string;
  quantity: number;
}

export interface OrderLine extends OrderItem {
  name: string;
  unitPrice: number;
}

export interface Order {
  id: string;
  customerId: string;
  status: OrderStatus;
  inventoryStatus: InventoryStatus;
  paymentStatus: PaymentStatus;
  totalAmount: number | null;
  cancelReason: string | null;
  version: number;
  items: OrderItem[];
  lines: OrderLine[];
  paymentScenario: PaymentScenario;
}

/** Events the saga reacts to: replies from participants plus internal triggers. */
export type SagaEvent =
  | { type: 'InventoryReserved'; payload: { orderId: string; lines: OrderLine[]; totalAmount: number } }
  | { type: 'InventoryReservationFailed'; payload: { orderId: string; reason: string } }
  | { type: 'InventoryReleased'; payload: { orderId: string } }
  | { type: 'PaymentCompleted'; payload: { orderId: string; paymentId: string; amount: number } }
  | { type: 'PaymentFailed'; payload: { orderId: string; reason: string } }
  | { type: 'PaymentRefunded'; payload: { orderId: string; paymentId: string } }
  | { type: 'CancelRequested'; payload: { orderId: string; reason?: string } }
  | { type: 'Timeout'; payload: { orderId: string } }
  /**
   * Internal: a cancellation has waited too long for a participant that never
   * answered (e.g. its command went to the DLT). Re-sends the compensating
   * command(s) for whatever is still PENDING; participants answer those even
   * when the original command was never applied.
   */
  | { type: 'CompensationTimeout'; payload: { orderId: string } };

export interface Outgoing {
  topic: string;
  eventType: string;
  payload: Record<string, unknown>;
}

export interface ReduceResult {
  order: Order;
  /** Commands to saga participants (inventory/payment). */
  commands: Outgoing[];
  /** Domain events published on order.events. */
  events: Outgoing[];
  /** True when the event had no effect (duplicate / out-of-order / irrelevant). */
  ignored: boolean;
  /** Human readable explanation, stored in saga_log. */
  note: string;
}

export const SAGA_EVENT_TYPES = [
  'InventoryReserved',
  'InventoryReservationFailed',
  'InventoryReleased',
  'PaymentCompleted',
  'PaymentFailed',
  'PaymentRefunded',
] as const;

/** Initial state of a freshly created order. */
export function newOrder(init: {
  id: string;
  customerId: string;
  items: OrderItem[];
  paymentScenario: PaymentScenario;
}): Order {
  return {
    id: init.id,
    customerId: init.customerId,
    status: 'PENDING',
    inventoryStatus: 'PENDING',
    paymentStatus: 'NONE',
    totalAmount: null,
    cancelReason: null,
    version: 1,
    items: init.items,
    lines: [],
    paymentScenario: init.paymentScenario,
  };
}

// ---- command / event builders ------------------------------------------------

const processPayment = (o: Order): Outgoing => ({
  topic: TOPICS.PAYMENT_COMMANDS,
  eventType: 'ProcessPayment',
  payload: { orderId: o.id, amount: o.totalAmount ?? 0, scenario: o.paymentScenario },
});
const refundPayment = (o: Order): Outgoing => ({
  topic: TOPICS.PAYMENT_COMMANDS,
  eventType: 'RefundPayment',
  payload: { orderId: o.id },
});
const releaseInventory = (o: Order): Outgoing => ({
  topic: TOPICS.INVENTORY_COMMANDS,
  eventType: 'ReleaseInventory',
  payload: { orderId: o.id },
});
const orderConfirmed = (o: Order): Outgoing => ({
  topic: TOPICS.ORDER_EVENTS,
  eventType: 'OrderConfirmed',
  payload: { orderId: o.id, totalAmount: o.totalAmount ?? 0 },
});
const orderCancelled = (o: Order): Outgoing => ({
  topic: TOPICS.ORDER_EVENTS,
  eventType: 'OrderCancelled',
  payload: { orderId: o.id, reason: o.cancelReason ?? 'cancelled' },
});

const isTerminal = (s: OrderStatus) => s === 'CANCELLING' || s === 'CANCELLED';

// ---- reducer -------------------------------------------------------------------

export function reduce(current: Order, event: SagaEvent): ReduceResult {
  const order: Order = { ...current };
  const commands: Outgoing[] = [];
  const events: Outgoing[] = [];
  let note = '';

  const ignore = (why: string): ReduceResult => ({ order: current, commands: [], events: [], ignored: true, note: why });

  /** Finish compensation once nothing is held anymore. */
  const tryCompleteCancellation = () => {
    if (
      order.status === 'CANCELLING' &&
      order.inventoryStatus !== 'PENDING' &&
      order.inventoryStatus !== 'RESERVED' &&
      order.paymentStatus !== 'PENDING' &&
      order.paymentStatus !== 'PAID'
    ) {
      order.status = 'CANCELLED';
      events.push(orderCancelled(order));
      note += ' Compensation complete.';
    }
  };

  /** Shared logic for a user cancel and a saga timeout. */
  const beginCancel = (reason: string) => {
    order.cancelReason = reason;
    if (order.status === 'CONFIRMED') {
      order.status = 'CANCELLING';
      commands.push(refundPayment(order), releaseInventory(order));
      note = `Cancelling confirmed order (${reason}); refunding and releasing stock.`;
      return;
    }
    // PENDING or AWAITING_PAYMENT: undo whatever is already held. A payment
    // still in flight is refunded when (if) its completion arrives later.
    order.status = 'CANCELLING';
    note = `Cancelling (${reason}).`;
    if (order.inventoryStatus === 'RESERVED') {
      commands.push(releaseInventory(order));
      note += ' Releasing reserved stock.';
    }
    if (order.paymentStatus === 'PAID') {
      commands.push(refundPayment(order));
      note += ' Refunding payment.';
    }
    tryCompleteCancellation();
  };

  switch (event.type) {
    case 'InventoryReserved': {
      if (order.inventoryStatus !== 'PENDING') return ignore('Duplicate reservation reply.');
      order.inventoryStatus = 'RESERVED';
      order.lines = event.payload.lines;
      order.totalAmount = event.payload.totalAmount;
      if (order.status === 'PENDING') {
        order.status = 'AWAITING_PAYMENT';
        order.paymentStatus = 'PENDING';
        commands.push(processPayment(order));
        note = `Stock reserved (${order.totalAmount}); requesting payment.`;
      } else if (isTerminal(order.status)) {
        // Reservation arrived after the order was cancelled: give the stock back.
        commands.push(releaseInventory(order));
        note = 'Late reservation for a cancelled order; releasing stock.';
      } else {
        return ignore(`Unexpected reservation in status ${order.status}.`);
      }
      break;
    }

    case 'InventoryReservationFailed': {
      if (order.inventoryStatus !== 'PENDING') return ignore('Duplicate reservation reply.');
      order.inventoryStatus = 'REJECTED';
      if (order.status === 'PENDING') {
        order.status = 'CANCELLED';
        order.cancelReason = event.payload.reason;
        events.push(orderCancelled(order));
        note = `Reservation rejected: ${event.payload.reason}.`;
      } else {
        note = 'Reservation rejected for an order already being cancelled.';
        tryCompleteCancellation();
      }
      break;
    }

    case 'InventoryReleased': {
      if (order.inventoryStatus === 'RELEASED') return ignore('Inventory already released.');
      order.inventoryStatus = 'RELEASED';
      note = 'Stock released.';
      tryCompleteCancellation();
      break;
    }

    case 'PaymentCompleted': {
      if (order.paymentStatus === 'PAID' || order.paymentStatus === 'REFUNDED') return ignore('Duplicate payment reply.');
      order.paymentStatus = 'PAID';
      if (order.status === 'AWAITING_PAYMENT') {
        order.status = 'CONFIRMED';
        events.push(orderConfirmed(order));
        note = `Payment ${event.payload.paymentId} captured; order confirmed.`;
      } else if (isTerminal(order.status)) {
        commands.push(refundPayment(order));
        note = 'Late payment for a cancelled order; refunding.';
      } else {
        return ignore(`Unexpected payment in status ${order.status}.`);
      }
      break;
    }

    case 'PaymentFailed': {
      if (order.paymentStatus !== 'PENDING') return ignore('Payment reply not expected.');
      order.paymentStatus = 'DECLINED';
      if (order.status === 'AWAITING_PAYMENT') {
        order.status = 'CANCELLING';
        order.cancelReason = `Payment failed: ${event.payload.reason}`;
        note = `Payment declined (${event.payload.reason}); releasing stock.`;
        if (order.inventoryStatus === 'RESERVED') commands.push(releaseInventory(order));
      } else {
        note = 'Payment declined for an order already being cancelled.';
      }
      tryCompleteCancellation();
      break;
    }

    case 'PaymentRefunded': {
      if (order.paymentStatus === 'REFUNDED') return ignore('Payment already refunded.');
      order.paymentStatus = 'REFUNDED';
      note = `Payment ${event.payload.paymentId} refunded.`;
      tryCompleteCancellation();
      break;
    }

    case 'CancelRequested': {
      if (isTerminal(order.status)) return ignore('Order is already cancelled.');
      beginCancel(event.payload.reason ?? 'Cancelled by customer');
      break;
    }

    case 'Timeout': {
      // Only in-flight sagas can time out; a confirmed order is never auto-cancelled.
      if (order.status !== 'PENDING' && order.status !== 'AWAITING_PAYMENT') return ignore('Saga no longer in flight.');
      beginCancel(`Saga timed out in ${order.status}`);
      break;
    }

    case 'CompensationTimeout': {
      if (order.status !== 'CANCELLING') return ignore('Not cancelling.');
      const waiting: string[] = [];
      if (order.inventoryStatus === 'PENDING') {
        commands.push(releaseInventory(order));
        waiting.push('inventory');
      }
      if (order.paymentStatus === 'PENDING') {
        commands.push(refundPayment(order));
        waiting.push('payment');
      }
      if (waiting.length === 0) return ignore('Compensation is not waiting on a participant.');
      note = `No reply from ${waiting.join(' and ')} while cancelling; re-sending compensation.`;
      break;
    }

    default:
      return ignore('Unknown event.');
  }

  order.version = current.version + 1;
  return { order, commands, events, ignored: false, note: note.trim() };
}
