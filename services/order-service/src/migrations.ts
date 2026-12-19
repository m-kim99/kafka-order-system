import { COMMON_SQL } from '../../../packages/common/src/index.js';

/** Schema for the order service (idempotent DDL). */
export const ORDER_SQL = `
${COMMON_SQL}

CREATE TABLE IF NOT EXISTS orders (
  id                UUID PRIMARY KEY,
  customer_id       TEXT NOT NULL,
  status            TEXT NOT NULL,
  inventory_status  TEXT NOT NULL,
  payment_status    TEXT NOT NULL,
  payment_scenario  TEXT NOT NULL,
  items             JSONB NOT NULL,
  lines             JSONB NOT NULL DEFAULT '[]'::jsonb,
  total_amount      NUMERIC(12,2),
  cancel_reason     TEXT,
  version           INTEGER NOT NULL DEFAULT 1,
  created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS orders_created_idx ON orders (created_at DESC);
CREATE INDEX IF NOT EXISTS orders_inflight_idx ON orders (updated_at)
  WHERE status IN ('PENDING', 'AWAITING_PAYMENT');

CREATE TABLE IF NOT EXISTS saga_log (
  order_id     UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
  seq          BIGSERIAL,
  event_type   TEXT NOT NULL,
  from_status  TEXT,
  to_status    TEXT NOT NULL,
  detail       JSONB NOT NULL DEFAULT '{}'::jsonb,
  at           TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (order_id, seq)
);
`;
