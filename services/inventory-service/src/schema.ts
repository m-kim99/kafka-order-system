import { COMMON_SQL } from '../../../packages/common/src/index.js';

/**
 * Inventory schema.
 *
 * - products:     catalog + on-hand stock. `stock` is what is still available,
 *                 `reserved` is what is held for in-flight orders.
 * - reservations: one row per order; doubles as the idempotency guard for
 *                 ReserveInventory / ReleaseInventory commands.
 */
export const INVENTORY_SQL = `
${COMMON_SQL}

CREATE TABLE IF NOT EXISTS products (
  sku       text PRIMARY KEY,
  name      text NOT NULL,
  price     integer NOT NULL CHECK (price >= 0),       -- KRW
  stock     integer NOT NULL CHECK (stock >= 0),       -- available units
  reserved  integer NOT NULL DEFAULT 0 CHECK (reserved >= 0)
);

CREATE TABLE IF NOT EXISTS reservations (
  order_id      text PRIMARY KEY,
  lines         jsonb NOT NULL,
  total_amount  integer NOT NULL,
  status        text NOT NULL CHECK (status IN ('RESERVED','RELEASED')),
  created_at    timestamptz NOT NULL DEFAULT now(),
  updated_at    timestamptz NOT NULL DEFAULT now()
);

-- Seed catalog (only inserted once; existing stock is never overwritten).
INSERT INTO products (sku, name, price, stock) VALUES
  ('KB-001',  '무선 키보드',          59000, 30),
  ('MS-002',  '무선 마우스',          29000, 50),
  ('MN-003',  '27인치 4K 모니터',    389000, 10),
  ('HP-004',  '노이즈캔슬링 헤드폰', 279000, 12),
  ('HB-005',  'USB-C 허브',           45000, 40),
  ('WC-006',  'FHD 웹캠',             79000, 20),
  ('DS-007',  '모니터 받침대',        35000, 25),
  ('LT-008',  '한정판 기계식 키보드', 249000, 2),
  ('NB-009',  '고성능 노트북',      2490000, 3)
ON CONFLICT (sku) DO NOTHING;
`;
