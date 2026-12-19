/**
 * Order service application logic, separated from the process wiring in main.ts
 * so the integration tests can drive the exact same code against real Postgres.
 *
 *  - createOrder:     POST /orders transaction body (row + OrderCreated + ReserveInventory)
 *  - applySagaEvent:  lock the order, run the pure reducer, persist, log, enqueue
 *  - sagaHandlers:    consumer handlers for participant replies
 *  - cancelOrder:     user cancel (POST /orders/:id/cancel)
 *  - sweepTimeouts:   one pass of the timeout sweeper (safe with several instances)
 *  - listOrders / getOrderWithHistory: read models for the HTTP API
 */
import { randomUUID } from 'node:crypto';
import type pg from 'pg';
import { pino, type Logger } from 'pino';
import { z } from 'zod';
import {
  TOPICS,
  NonRetryableError,
  enqueueOutbox,
  makeEnvelope,
  withTx,
  type Envelope,
} from '../../../packages/common/src/index.js';
import {
  SAGA_EVENT_TYPES,
  newOrder,
  reduce,
  type Order,
  type OrderItem,
  type PaymentScenario,
  type ReduceResult,
  type SagaEvent,
} from './saga.js';

export const SERVICE = 'order-service';

const silent: Logger = pino({ level: 'silent' });

export type OrderView = Order & { createdAt: string; updatedAt: string };

export const ORDER_COLUMNS = `id, customer_id, status, inventory_status, payment_status, payment_scenario,
  items, lines, total_amount, cancel_reason, version, created_at, updated_at`;

export function rowToOrder(r: any): OrderView {
  return {
    id: r.id,
    customerId: r.customer_id,
    status: r.status,
    inventoryStatus: r.inventory_status,
    paymentStatus: r.payment_status,
    paymentScenario: r.payment_scenario,
    items: r.items,
    lines: r.lines,
    totalAmount: r.total_amount === null ? null : Number(r.total_amount),
    cancelReason: r.cancel_reason,
    version: r.version,
    createdAt: new Date(r.created_at).toISOString(),
    updatedAt: new Date(r.updated_at).toISOString(),
  };
}

async function logTransition(
  client: pg.PoolClient,
  orderId: string,
  eventType: string,
  from: string | null,
  to: string,
  detail: Record<string, unknown>,
) {
  await client.query(
    `INSERT INTO saga_log (order_id, event_type, from_status, to_status, detail) VALUES ($1, $2, $3, $4, $5)`,
    [orderId, eventType, from, to, JSON.stringify(detail)],
  );
}

// ---- input validation -------------------------------------------------------------

export const CreateOrderSchema = z.object({
  customerId: z.string().trim().min(1).max(100),
  items: z
    .array(z.object({ sku: z.string().trim().min(1).max(64), quantity: z.number().int().min(1).max(1000) }))
    .min(1)
    .max(50),
  paymentScenario: z.enum(['APPROVE', 'DECLINE', 'FLAKY', 'POISON']).default('APPROVE'),
});
export type CreateOrderInput = z.infer<typeof CreateOrderSchema>;

export const IdParams = z.object({ id: z.string().uuid() });
export const CancelBody = z.object({ reason: z.string().max(200).optional() }).optional();

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

// ---- order creation ---------------------------------------------------------------

/**
 * Insert a new order and enqueue OrderCreated + ReserveInventory in the
 * caller's transaction. `input` must already be validated (CreateOrderSchema).
 */
export async function createOrder(
  client: pg.PoolClient,
  input: { customerId: string; items: OrderItem[]; paymentScenario: PaymentScenario; id?: string },
): Promise<{ order: OrderView; created: Envelope; reserve: Envelope }> {
  const { customerId, items, paymentScenario } = input;
  const order = newOrder({ id: input.id ?? randomUUID(), customerId, items, paymentScenario });

  const { rows } = await client.query(
    `INSERT INTO orders (id, customer_id, status, inventory_status, payment_status, payment_scenario, items, version)
     VALUES ($1, $2, $3, $4, $5, $6, $7, $8) RETURNING ${ORDER_COLUMNS}`,
    [order.id, customerId, order.status, order.inventoryStatus, order.paymentStatus, paymentScenario, JSON.stringify(items), order.version],
  );
  const created = makeEnvelope(
    'OrderCreated',
    { orderId: order.id, customerId, items, paymentScenario },
    { source: SERVICE, correlationId: order.id },
  );
  const reserve = makeEnvelope(
    'ReserveInventory',
    { orderId: order.id, items },
    { source: SERVICE, correlationId: order.id, causationId: created.eventId },
  );
  await enqueueOutbox(client, TOPICS.ORDER_EVENTS, created);
  await enqueueOutbox(client, TOPICS.INVENTORY_COMMANDS, reserve);
  await logTransition(client, order.id, 'OrderCreated', null, 'PENDING', {
    note: 'Order accepted; reserving stock.',
    emitted: ['OrderCreated', 'ReserveInventory'],
  });
  return { order: rowToOrder(rows[0]), created, reserve };
}

// ---- saga ---------------------------------------------------------------------------

/**
 * Lock the order, run the pure reducer, persist the new state, append to the
 * saga log and enqueue every resulting message - all in the caller's transaction.
 * Returns null when the order does not exist.
 */
export async function applySagaEvent(
  client: pg.PoolClient,
  orderId: string,
  event: SagaEvent,
  causationId: string | null,
  logger: Logger = silent,
): Promise<ReduceResult | null> {
  const { rows } = await client.query(`SELECT ${ORDER_COLUMNS} FROM orders WHERE id = $1 FOR UPDATE`, [orderId]);
  if (rows.length === 0) return null;
  const before = rowToOrder(rows[0]);
  const result = reduce(before, event);

  if (result.ignored) {
    logger.info({ orderId, event: event.type, note: result.note }, 'saga event ignored');
    await logTransition(client, orderId, event.type, before.status, before.status, { ignored: true, note: result.note });
    return result;
  }

  const o = result.order;
  // The row is locked, so the version check is a belt-and-braces guard against
  // a writer that bypassed applySagaEvent (optimistic concurrency).
  const upd = await client.query(
    `UPDATE orders SET status = $2, inventory_status = $3, payment_status = $4, lines = $5,
       total_amount = $6, cancel_reason = $7, version = $8, updated_at = now()
     WHERE id = $1 AND version = $9`,
    [o.id, o.status, o.inventoryStatus, o.paymentStatus, JSON.stringify(o.lines), o.totalAmount, o.cancelReason, o.version, before.version],
  );
  if (upd.rowCount !== 1) throw new Error(`Concurrent update of order ${orderId} (expected version ${before.version})`);

  const outgoing = [...result.commands, ...result.events];
  for (const msg of outgoing) {
    const env = makeEnvelope(msg.eventType, msg.payload, { source: SERVICE, correlationId: orderId, causationId });
    await enqueueOutbox(client, msg.topic, env);
  }
  await logTransition(client, orderId, event.type, before.status, o.status, {
    note: result.note,
    inventoryStatus: o.inventoryStatus,
    paymentStatus: o.paymentStatus,
    emitted: outgoing.map((m) => m.eventType),
  });
  logger.info(
    { orderId, event: event.type, from: before.status, to: o.status, emitted: outgoing.map((m) => m.eventType) },
    'saga transition',
  );
  return result;
}

const isNonNegInt = (v: unknown) => typeof v === 'number' && Number.isSafeInteger(v) && v >= 0;

/** Reject replies whose payload the reducer cannot use; they would only poison the order row. */
function validateSagaPayload(type: (typeof SAGA_EVENT_TYPES)[number], payload: any): string | null {
  if (!payload || typeof payload !== 'object') return 'payload is not an object';
  if (type === 'InventoryReserved') {
    if (!Array.isArray(payload.lines)) return 'lines must be an array';
    if (!isNonNegInt(payload.totalAmount)) return 'totalAmount must be a non-negative integer';
  }
  return null;
}

/** Apply one participant reply (consumer handler body). */
export async function handleSagaEnvelope(client: pg.PoolClient, env: Envelope, logger: Logger = silent): Promise<void> {
  const type = env.eventType as (typeof SAGA_EVENT_TYPES)[number];
  if (!(SAGA_EVENT_TYPES as readonly string[]).includes(type)) throw new NonRetryableError(`Not a saga event: ${type}`);
  const orderId = env.payload?.orderId ?? env.correlationId;
  if (typeof orderId !== 'string' || !UUID_RE.test(orderId)) {
    throw new NonRetryableError(`${type} without a valid orderId`);
  }
  const invalid = validateSagaPayload(type, env.payload);
  if (invalid) throw new NonRetryableError(`${type}: ${invalid}`);
  const res = await applySagaEvent(client, orderId, { type, payload: env.payload } as SagaEvent, env.eventId, logger);
  if (!res) throw new NonRetryableError(`Unknown order ${orderId}`);
}

/** Handlers map for startConsumer (inventory.events + payment.events). */
export function sagaHandlers(logger: Logger = silent) {
  const handlers: Record<string, (env: Envelope, client: pg.PoolClient) => Promise<void>> = {};
  for (const type of SAGA_EVENT_TYPES) handlers[type] = (env, client) => handleSagaEnvelope(client, env, logger);
  return handlers;
}

/** Customer cancel. Returns null when the order does not exist. */
export function cancelOrder(
  client: pg.PoolClient,
  orderId: string,
  reason: string | undefined,
  logger: Logger = silent,
): Promise<ReduceResult | null> {
  return applySagaEvent(client, orderId, { type: 'CancelRequested', payload: { orderId, reason } }, null, logger);
}

// ---- timeout sweeper ------------------------------------------------------------------

/**
 * One sweeper pass. Two kinds of stale saga are handled:
 *  - in flight (PENDING / AWAITING_PAYMENT) for longer than timeoutMs -> Timeout
 *  - CANCELLING but still waiting on a participant that never answered (a
 *    PENDING inventory or payment status) for longer than timeoutMs ->
 *    CompensationTimeout, which re-sends the compensating command(s)
 *
 * Each stale order is claimed and handled in its own transaction with
 * FOR UPDATE SKIP LOCKED, so several order-service instances never block on
 * (or double-process) the same order, and an order whose reply is being
 * applied right now is simply skipped until the next pass. Applying the event
 * bumps updated_at, so an order is not picked again within the same pass.
 * Returns the ids that were handled.
 */
export async function sweepTimeouts(
  pool: pg.Pool,
  opts: { timeoutMs: number; limit?: number; logger?: Logger },
): Promise<{ orderId: string; event: 'Timeout' | 'CompensationTimeout' }[]> {
  const { timeoutMs, limit = 50, logger = silent } = opts;
  const handled: { orderId: string; event: 'Timeout' | 'CompensationTimeout' }[] = [];
  for (let i = 0; i < limit; i++) {
    const hit = await withTx(pool, async (client) => {
      const { rows } = await client.query<{ id: string; status: string }>(
        `SELECT id, status FROM orders
         WHERE (status IN ('PENDING', 'AWAITING_PAYMENT')
                OR (status = 'CANCELLING' AND (inventory_status = 'PENDING' OR payment_status = 'PENDING')))
           AND updated_at < now() - ($1::double precision * interval '1 millisecond')
         ORDER BY updated_at LIMIT 1
         FOR UPDATE SKIP LOCKED`,
        [timeoutMs],
      );
      if (rows.length === 0) return null;
      const orderId = rows[0]!.id;
      const event = rows[0]!.status === 'CANCELLING' ? ('CompensationTimeout' as const) : ('Timeout' as const);
      const res = await applySagaEvent(client, orderId, { type: event, payload: { orderId } }, null, logger);
      if (res && !res.ignored) {
        logger.warn({ orderId, timeoutMs, event }, event === 'Timeout' ? 'saga timed out' : 'compensation re-sent');
      } else {
        // Nothing to do for this row; touch it so the pass does not pick it again.
        await client.query(`UPDATE orders SET updated_at = now() WHERE id = $1`, [orderId]);
      }
      return { orderId, event };
    });
    if (!hit) break;
    handled.push(hit);
  }
  return handled;
}

// ---- read models ----------------------------------------------------------------------

export async function listOrders(pool: pg.Pool, status?: string): Promise<OrderView[]> {
  const { rows } = status
    ? await pool.query(`SELECT ${ORDER_COLUMNS} FROM orders WHERE status = $1 ORDER BY created_at DESC LIMIT 50`, [status])
    : await pool.query(`SELECT ${ORDER_COLUMNS} FROM orders ORDER BY created_at DESC LIMIT 50`);
  return rows.map(rowToOrder);
}

export async function getOrderWithHistory(pool: pg.Pool, orderId: string) {
  const { rows } = await pool.query(`SELECT ${ORDER_COLUMNS} FROM orders WHERE id = $1`, [orderId]);
  if (rows.length === 0) return null;
  const history = await pool.query(
    `SELECT seq, event_type, from_status, to_status, detail, at FROM saga_log WHERE order_id = $1 ORDER BY seq`,
    [orderId],
  );
  return {
    ...rowToOrder(rows[0]),
    history: history.rows.map((h) => ({
      seq: Number(h.seq),
      eventType: h.event_type,
      fromStatus: h.from_status,
      toStatus: h.to_status,
      detail: h.detail,
      at: new Date(h.at).toISOString(),
    })),
  };
}
