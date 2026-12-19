/**
 * Message handlers for order.events, exported so the integration tests run the
 * exact code the service runs.
 */
import type pg from 'pg';
import { pino, type Logger } from 'pino';
import { NonRetryableError, type Envelope } from '../../../packages/common/src/index.js';
import { confirmedMessage, cancelledMessage } from './messages.js';

export const SERVICE = 'notification-service';

type Handler = (env: Envelope, client: pg.PoolClient) => Promise<void>;
export type NotificationKind = 'ORDER_CONFIRMED' | 'ORDER_CANCELLED';

/** Store a notification; returns false when it was already stored (replay). */
export async function storeNotification(
  client: pg.PoolClient,
  env: Envelope,
  orderId: string,
  kind: NotificationKind,
  message: string,
  logger: Logger,
): Promise<boolean> {
  // ON CONFLICT keeps this idempotent even beyond processed_events (e.g. replays with new event ids).
  const res = await client.query(
    `INSERT INTO notifications (event_id, order_id, kind, message)
     VALUES ($1, $2, $3, $4)
     ON CONFLICT DO NOTHING`,
    [env.eventId, orderId, kind, message],
  );
  if (res.rowCount) logger.info({ orderId, kind, message }, 'notification sent');
  else logger.debug({ orderId, kind }, 'duplicate notification skipped');
  return Boolean(res.rowCount);
}

function requireOrderId(env: Envelope): string {
  const orderId = env.payload?.orderId;
  if (typeof orderId !== 'string' || orderId.length === 0) {
    throw new NonRetryableError(`${env.eventType} without orderId`);
  }
  return orderId;
}

export function createNotificationHandlers(logger: Logger = pino({ level: 'silent' })): Record<string, Handler> {
  return {
    OrderConfirmed: async (env, client) => {
      const orderId = requireOrderId(env);
      const totalAmount = Number(env.payload?.totalAmount ?? 0);
      await storeNotification(client, env, orderId, 'ORDER_CONFIRMED', confirmedMessage(orderId, totalAmount), logger);
    },
    OrderCancelled: async (env, client) => {
      const orderId = requireOrderId(env);
      const reason = env.payload?.reason as string | undefined;
      await storeNotification(client, env, orderId, 'ORDER_CANCELLED', cancelledMessage(orderId, reason), logger);
    },
  };
}
