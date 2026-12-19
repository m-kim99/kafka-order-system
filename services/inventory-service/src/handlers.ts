/**
 * Message handlers for inventory.commands, exported so the integration tests
 * run the exact code the service runs.
 */
import type pg from 'pg';
import { pino, type Logger } from 'pino';
import {
  TOPICS,
  NonRetryableError,
  enqueueOutbox,
  makeEnvelope,
  type Envelope,
} from '../../../packages/common/src/index.js';
import { reserve, release, type ItemRequest } from './inventory.js';

export const SERVICE = 'inventory-service';

type Handler = (env: Envelope, client: pg.PoolClient) => Promise<void>;

function requireOrderId(env: Envelope): string {
  const orderId = env.payload?.orderId;
  if (typeof orderId !== 'string' || orderId.length === 0) {
    throw new NonRetryableError(`${env.eventType} without orderId`);
  }
  return orderId;
}

export function createInventoryHandlers(logger: Logger = pino({ level: 'silent' })): Record<string, Handler> {
  const emit = (env: Envelope, eventType: string, payload: object) =>
    makeEnvelope(eventType, payload, {
      source: SERVICE,
      correlationId: env.correlationId,
      causationId: env.eventId,
    });

  return {
    ReserveInventory: async (env, client) => {
      const orderId = requireOrderId(env);
      const items = (env.payload as { items?: ItemRequest[] }).items;
      const result = await reserve(client, orderId, Array.isArray(items) ? items : []);
      if (result.ok) {
        logger.info({ orderId, totalAmount: result.totalAmount, replay: result.replay }, 'inventory reserved');
        await enqueueOutbox(
          client,
          TOPICS.INVENTORY_EVENTS,
          emit(env, 'InventoryReserved', { orderId, lines: result.lines, totalAmount: result.totalAmount }),
        );
      } else {
        logger.warn({ orderId, reason: result.reason }, 'inventory reservation failed');
        await enqueueOutbox(
          client,
          TOPICS.INVENTORY_EVENTS,
          emit(env, 'InventoryReservationFailed', { orderId, reason: result.reason }),
        );
      }
    },
    ReleaseInventory: async (env, client) => {
      const orderId = requireOrderId(env);
      const released = await release(client, orderId);
      logger.info({ orderId, released }, released ? 'inventory released' : 'nothing to release');
      // Always acknowledge so the saga can progress even if nothing was reserved.
      await enqueueOutbox(client, TOPICS.INVENTORY_EVENTS, emit(env, 'InventoryReleased', { orderId }));
    },
  };
}
