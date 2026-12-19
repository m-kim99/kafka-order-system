import { COMMON_SQL } from '../../../packages/common/src/index.js';

/**
 * Notification schema. (order_id, kind) is unique so each order gets at most
 * one confirmation and one cancellation notice, even if events are replayed.
 */
export const NOTIFICATION_SQL = `
${COMMON_SQL}

CREATE TABLE IF NOT EXISTS notifications (
  id          bigserial PRIMARY KEY,
  event_id    uuid NOT NULL UNIQUE,
  order_id    text NOT NULL,
  kind        text NOT NULL CHECK (kind IN ('ORDER_CONFIRMED','ORDER_CANCELLED')),
  channel     text NOT NULL DEFAULT 'EMAIL',
  message     text NOT NULL,
  created_at  timestamptz NOT NULL DEFAULT now(),
  UNIQUE (order_id, kind)
);

CREATE INDEX IF NOT EXISTS notifications_created_at_idx ON notifications (created_at DESC);
`;
