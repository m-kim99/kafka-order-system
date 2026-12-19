import { randomUUID } from 'node:crypto';

/** Standard message envelope shared by every service. */
export interface Envelope<T = any> {
  eventId: string;
  eventType: string;
  occurredAt: string;
  source: string;
  /** Always the orderId: ties every message of one saga together. */
  correlationId: string;
  /** eventId of the message that caused this one (null for user-initiated). */
  causationId: string | null;
  payload: T;
}

export interface EnvelopeMeta {
  source: string;
  correlationId: string;
  causationId?: string | null;
}

export function makeEnvelope<T>(eventType: string, payload: T, meta: EnvelopeMeta): Envelope<T> {
  return {
    eventId: randomUUID(),
    eventType,
    occurredAt: new Date().toISOString(),
    source: meta.source,
    correlationId: meta.correlationId,
    causationId: meta.causationId ?? null,
    payload,
  };
}
