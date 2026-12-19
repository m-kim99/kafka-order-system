import type { PoolClient } from 'pg';

export interface ItemRequest {
  sku: string;
  quantity: number;
}

export interface ReservedLine {
  sku: string;
  name: string;
  quantity: number;
  unitPrice: number;
}

export type ReserveResult =
  | { ok: true; lines: ReservedLine[]; totalAmount: number; replay: boolean }
  | { ok: false; reason: string };

/** Merge duplicate SKUs and sort by SKU so row locks are always acquired in the same order (no deadlocks). */
export function normalizeItems(items: ItemRequest[]): ItemRequest[] {
  const merged = new Map<string, number>();
  for (const { sku, quantity } of items) {
    if (typeof sku !== 'string' || sku.length === 0) {
      throw new Error(`invalid sku: ${String(sku)}`);
    }
    if (!Number.isSafeInteger(quantity) || quantity <= 0) {
      throw new Error(`invalid quantity for ${sku}: ${quantity}`);
    }
    merged.set(sku, (merged.get(sku) ?? 0) + quantity);
  }
  return [...merged.entries()]
    .sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0))
    .map(([sku, quantity]) => ({ sku, quantity }));
}

/** Largest amount the integer money columns (reservations / payments) can hold, in KRW. */
export const MAX_TOTAL_AMOUNT = 2_147_483_647;

/**
 * Serialise every reserve/release of one order for the rest of the transaction.
 * Without it, concurrent first-time reserves of the same order all see "no
 * reservation yet" and the losers die on the reservations primary key; with it
 * they wait, then find the winner's row and replay its result.
 */
async function lockOrder(client: PoolClient, orderId: string): Promise<void> {
  await client.query(`SELECT pg_advisory_xact_lock(hashtextextended('inventory:reservation:' || $1, 0))`, [orderId]);
}

/**
 * All-or-nothing reservation, executed inside the caller's transaction.
 * Idempotent: a second command for the same order (sequential or concurrent)
 * returns the stored result.
 */
export async function reserve(
  client: PoolClient,
  orderId: string,
  items: ItemRequest[],
): Promise<ReserveResult> {
  await lockOrder(client, orderId);
  const existing = await client.query<{ lines: ReservedLine[]; total_amount: number; status: string }>(
    'SELECT lines, total_amount, status FROM reservations WHERE order_id = $1 FOR UPDATE',
    [orderId],
  );
  if (existing.rowCount) {
    const row = existing.rows[0]!;
    if (row.status === 'RESERVED') {
      return { ok: true, lines: row.lines, totalAmount: row.total_amount, replay: true };
    }
    return { ok: false, reason: 'ALREADY_RELEASED' };
  }

  if (!Array.isArray(items) || items.length === 0) return { ok: false, reason: 'EMPTY_ORDER' };
  let wanted: ItemRequest[];
  try {
    wanted = normalizeItems(items);
  } catch {
    return { ok: false, reason: 'INVALID_QUANTITY' };
  }
  const skus = wanted.map((i) => i.sku);

  // Lock every product row involved, in SKU order.
  const { rows } = await client.query<{ sku: string; name: string; price: number; stock: number }>(
    'SELECT sku, name, price, stock FROM products WHERE sku = ANY($1::text[]) ORDER BY sku FOR UPDATE',
    [skus],
  );
  const bySku = new Map(rows.map((r) => [r.sku, r]));

  for (const item of wanted) {
    const product = bySku.get(item.sku);
    if (!product) return { ok: false, reason: `UNKNOWN_SKU:${item.sku}` };
    if (product.stock < item.quantity) return { ok: false, reason: `OUT_OF_STOCK:${item.sku}` };
  }

  const lines: ReservedLine[] = wanted.map((item) => {
    const p = bySku.get(item.sku)!;
    return { sku: p.sku, name: p.name, quantity: item.quantity, unitPrice: p.price };
  });
  const totalAmount = lines.reduce((sum, l) => sum + l.unitPrice * l.quantity, 0);
  // Fail cleanly instead of letting the integer column overflow (which would be
  // retried, dead-lettered and leave the order waiting forever).
  if (!Number.isSafeInteger(totalAmount) || totalAmount > MAX_TOTAL_AMOUNT) {
    return { ok: false, reason: 'AMOUNT_TOO_LARGE' };
  }

  for (const line of lines) {
    await client.query(
      'UPDATE products SET stock = stock - $2, reserved = reserved + $2 WHERE sku = $1',
      [line.sku, line.quantity],
    );
  }
  await client.query(
    `INSERT INTO reservations (order_id, lines, total_amount, status) VALUES ($1, $2::jsonb, $3, 'RESERVED')`,
    [orderId, JSON.stringify(lines), totalAmount],
  );
  return { ok: true, lines, totalAmount, replay: false };
}

/** Return reserved stock to the shelf. Returns true if stock was actually released by this call. */
export async function release(client: PoolClient, orderId: string): Promise<boolean> {
  await lockOrder(client, orderId);
  const res = await client.query<{ lines: ReservedLine[]; status: string }>(
    'SELECT lines, status FROM reservations WHERE order_id = $1 FOR UPDATE',
    [orderId],
  );
  if (!res.rowCount) {
    // Released before anything was reserved (the saga gave up on a reservation
    // that never answered, e.g. a dead-lettered command). Leave a RELEASED
    // tombstone so a late or replayed ReserveInventory cannot take stock that
    // nobody would ever give back; it gets ALREADY_RELEASED instead.
    await client.query(
      `INSERT INTO reservations (order_id, lines, total_amount, status) VALUES ($1, '[]'::jsonb, 0, 'RELEASED')
       ON CONFLICT (order_id) DO NOTHING`,
      [orderId],
    );
    return false;
  }
  if (res.rows[0]!.status !== 'RESERVED') return false;

  const lines = [...res.rows[0]!.lines].sort((a, b) => (a.sku < b.sku ? -1 : a.sku > b.sku ? 1 : 0));
  for (const line of lines) {
    await client.query(
      'UPDATE products SET stock = stock + $2, reserved = GREATEST(reserved - $2, 0) WHERE sku = $1',
      [line.sku, line.quantity],
    );
  }
  await client.query(
    `UPDATE reservations SET status = 'RELEASED', updated_at = now() WHERE order_id = $1`,
    [orderId],
  );
  return true;
}
