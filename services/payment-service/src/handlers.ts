/**
 * Message handlers for payment.commands, exported so the integration tests run
 * the exact code the service runs.
 */
import { randomUUID } from 'node:crypto';
import type pg from 'pg';
import { pino, type Logger } from 'pino';
import {
  TOPICS,
  NonRetryableError,
  enqueueOutbox,
  makeEnvelope,
  type Envelope,
} from '../../../packages/common/src/index.js';
import { decide } from './simulator.js';

export const SERVICE = 'payment-service';

type Handler = (env: Envelope, client: pg.PoolClient) => Promise<void>;

/**
 * Count a PG call outside the consumer transaction, so the counter survives the
 * rollback that a retryable failure triggers (that is what lets FLAKY recover).
 */
export async function recordAttempt(pool: pg.Pool, orderId: string): Promise<number> {
  const { rows } = await pool.query<{ attempts: number }>(
    `INSERT INTO payment_attempts (order_id, attempts) VALUES ($1, 1)
     ON CONFLICT (order_id) DO UPDATE
       SET attempts = payment_attempts.attempts + 1, updated_at = now()
     RETURNING attempts`,
    [orderId],
  );
  return rows[0]!.attempts;
}

/**
 * Serialise every command for one order for the rest of the transaction, so two
 * concurrent ProcessPayment deliveries cannot both pass the "no payment yet"
 * check (the loser would die on payments.order_id UNIQUE instead of replaying).
 */
async function lockOrder(client: pg.PoolClient, orderId: string): Promise<void> {
  await client.query(`SELECT pg_advisory_xact_lock(hashtextextended('payment:order:' || $1, 0))`, [orderId]);
}

function requireOrderId(env: Envelope): string {
  const orderId = env.payload?.orderId;
  if (typeof orderId !== 'string' || orderId.length === 0) {
    throw new NonRetryableError(`${env.eventType} without orderId`);
  }
  return orderId;
}

/** Integer column: anything that is not a safe int is stored as 0 on a decline. */
const storableAmount = (amount: unknown) =>
  typeof amount === 'number' && Number.isSafeInteger(amount) && Math.abs(amount) <= 2_147_483_647 ? amount : 0;

export function createPaymentHandlers(
  pool: pg.Pool,
  logger: Logger = pino({ level: 'silent' }),
): Record<string, Handler> {
  const emit = (env: Envelope, eventType: string, payload: object) =>
    makeEnvelope(eventType, payload, {
      source: SERVICE,
      correlationId: env.correlationId,
      causationId: env.eventId,
    });

  return {
    ProcessPayment: async (env, client) => {
      const orderId = requireOrderId(env);
      const { amount, scenario } = env.payload as { amount: number; scenario: string };
      await lockOrder(client, orderId);

      // Idempotency: a payment for this order already exists -> re-emit the stored outcome.
      const existing = await client.query<{ payment_id: string | null; amount: number; status: string; reason: string | null }>(
        'SELECT payment_id, amount, status, reason FROM payments WHERE order_id = $1 FOR UPDATE',
        [orderId],
      );
      if (existing.rowCount) {
        const p = existing.rows[0]!;
        logger.info({ orderId, status: p.status }, 'duplicate ProcessPayment, replaying outcome');
        if (p.status === 'DECLINED') {
          await enqueueOutbox(client, TOPICS.PAYMENT_EVENTS, emit(env, 'PaymentFailed', { orderId, reason: p.reason }));
        } else if (p.status === 'APPROVED') {
          await enqueueOutbox(
            client,
            TOPICS.PAYMENT_EVENTS,
            emit(env, 'PaymentCompleted', { orderId, paymentId: p.payment_id, amount: p.amount }),
          );
        }
        return;
      }

      const attempt = await recordAttempt(pool, orderId);
      logger.info({ orderId, amount, scenario, attempt }, 'calling simulated PG');
      const decision = decide(scenario, amount, attempt); // may throw (retry / DLT)

      if (decision.status === 'APPROVED') {
        const paymentId = `pay_${randomUUID()}`;
        await client.query(
          `INSERT INTO payments (order_id, payment_id, amount, status) VALUES ($1, $2, $3, 'APPROVED')`,
          [orderId, paymentId, amount],
        );
        logger.info({ orderId, paymentId, amount }, 'payment approved');
        await enqueueOutbox(client, TOPICS.PAYMENT_EVENTS, emit(env, 'PaymentCompleted', { orderId, paymentId, amount }));
      } else {
        await client.query(
          `INSERT INTO payments (order_id, amount, status, reason) VALUES ($1, $2, 'DECLINED', $3)`,
          [orderId, storableAmount(amount), decision.reason],
        );
        logger.warn({ orderId, reason: decision.reason }, 'payment declined');
        await enqueueOutbox(client, TOPICS.PAYMENT_EVENTS, emit(env, 'PaymentFailed', { orderId, reason: decision.reason }));
      }
    },

    RefundPayment: async (env, client) => {
      const orderId = requireOrderId(env);
      await lockOrder(client, orderId);
      const { rows } = await client.query<{ payment_id: string | null; status: string; reason: string | null }>(
        'SELECT payment_id, status, reason FROM payments WHERE order_id = $1 FOR UPDATE',
        [orderId],
      );
      const p = rows[0];
      if (!p) {
        // Compensation for a payment that was never processed (its command was
        // dead-lettered): void it so a replayed ProcessPayment cannot charge a
        // cancelled order, and answer so the saga can finish cancelling.
        await client.query(
          `INSERT INTO payments (order_id, amount, status, reason) VALUES ($1, 0, 'DECLINED', 'VOIDED')`,
          [orderId],
        );
        logger.info({ orderId }, 'refund requested before any charge; payment voided');
        await enqueueOutbox(client, TOPICS.PAYMENT_EVENTS, emit(env, 'PaymentFailed', { orderId, reason: 'VOIDED' }));
        return;
      }
      if (p.status === 'DECLINED') {
        logger.info({ orderId }, 'refund requested but nothing was charged');
        // Re-answer with the stored outcome; the saga ignores it unless it is still waiting.
        await enqueueOutbox(client, TOPICS.PAYMENT_EVENTS, emit(env, 'PaymentFailed', { orderId, reason: p.reason }));
        return;
      }
      if (p.status === 'APPROVED') {
        await client.query(`UPDATE payments SET status = 'REFUNDED', updated_at = now() WHERE order_id = $1`, [orderId]);
        logger.info({ orderId, paymentId: p.payment_id }, 'payment refunded');
      }
      // APPROVED -> just refunded; REFUNDED -> replay the acknowledgement.
      await enqueueOutbox(client, TOPICS.PAYMENT_EVENTS, emit(env, 'PaymentRefunded', { orderId, paymentId: p.payment_id }));
    },
  };
}
