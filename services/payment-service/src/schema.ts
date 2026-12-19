import { COMMON_SQL } from '../../../packages/common/src/index.js';

/**
 * Payment schema.
 *
 * - payments:          one row per order (order_id unique => idempotent ProcessPayment).
 * - payment_attempts:  counts PG calls per order so the FLAKY scenario survives
 *                      restarts and works across consumer instances.
 */
export const PAYMENT_SQL = `
${COMMON_SQL}

CREATE TABLE IF NOT EXISTS payments (
  id          bigserial PRIMARY KEY,
  order_id    text NOT NULL UNIQUE,
  payment_id  text,
  amount      integer NOT NULL,
  status      text NOT NULL CHECK (status IN ('APPROVED','DECLINED','REFUNDED')),
  reason      text,
  created_at  timestamptz NOT NULL DEFAULT now(),
  updated_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS payment_attempts (
  order_id     text PRIMARY KEY,
  attempts     integer NOT NULL DEFAULT 0,
  last_error   text,
  updated_at   timestamptz NOT NULL DEFAULT now()
);
`;
