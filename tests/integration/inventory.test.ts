import { randomUUID } from 'node:crypto';
import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest';
import type pg from 'pg';
import { INVENTORY_SQL } from '../../services/inventory-service/src/schema.js';
import { reserve, release } from '../../services/inventory-service/src/inventory.js';
import { hasPg, poolFor, tx } from './helpers.js';

describe.skipIf(!hasPg)('inventory-service against real Postgres', () => {
  let pool: pg.Pool;

  beforeAll(async () => {
    pool = poolFor('inventory');
    await pool.query('DROP TABLE IF EXISTS reservations, products, outbox, processed_events CASCADE');
    await pool.query(INVENTORY_SQL);
    // Running the schema twice must be safe (idempotent DDL + seed).
    await pool.query(INVENTORY_SQL);
  });

  afterAll(async () => {
    await pool?.end();
  });

  beforeEach(async () => {
    await pool.query('DELETE FROM reservations');
    await pool.query(`DELETE FROM products WHERE sku LIKE 'T-%'`);
    await pool.query(`INSERT INTO products (sku, name, price, stock) VALUES
      ('T-A', 'Test A', 1000, 5),
      ('T-B', 'Test B', 2500, 1),
      ('T-LAST', 'Last items', 700, 2)`);
  });

  const stock = async (sku: string) =>
    (await pool.query<{ stock: number; reserved: number }>('SELECT stock, reserved FROM products WHERE sku=$1', [sku])).rows[0]!;

  it('seeds the catalog once', async () => {
    const { rows } = await pool.query(`SELECT count(*)::int AS n FROM products WHERE sku NOT LIKE 'T-%'`);
    expect(rows[0].n).toBe(9);
  });

  it('reserves all lines, merges duplicate SKUs and computes the total', async () => {
    const orderId = randomUUID();
    const r = await tx(pool, (c) =>
      reserve(c, orderId, [
        { sku: 'T-B', quantity: 1 },
        { sku: 'T-A', quantity: 1 },
        { sku: 'T-A', quantity: 2 },
      ]),
    );
    expect(r.ok).toBe(true);
    if (!r.ok) return;
    expect(r.replay).toBe(false);
    expect(r.totalAmount).toBe(3 * 1000 + 2500);
    expect(r.lines.map((l) => [l.sku, l.quantity])).toEqual([
      ['T-A', 3],
      ['T-B', 1],
    ]);
    expect(await stock('T-A')).toEqual({ stock: 2, reserved: 3 });
    expect(await stock('T-B')).toEqual({ stock: 0, reserved: 1 });
  });

  it('is all-or-nothing: one short line leaves every stock untouched', async () => {
    const orderId = randomUUID();
    const r = await tx(pool, (c) =>
      reserve(c, orderId, [
        { sku: 'T-A', quantity: 2 },
        { sku: 'T-B', quantity: 2 },
      ]),
    );
    expect(r).toEqual({ ok: false, reason: 'OUT_OF_STOCK:T-B' });
    expect(await stock('T-A')).toEqual({ stock: 5, reserved: 0 });
    expect(await stock('T-B')).toEqual({ stock: 1, reserved: 0 });
    const { rowCount } = await pool.query('SELECT 1 FROM reservations WHERE order_id=$1', [orderId]);
    expect(rowCount).toBe(0);
  });

  it('reports unknown SKUs and invalid quantities', async () => {
    expect(await tx(pool, (c) => reserve(c, randomUUID(), [{ sku: 'T-NOPE', quantity: 1 }]))).toEqual({
      ok: false,
      reason: 'UNKNOWN_SKU:T-NOPE',
    });
    expect(await tx(pool, (c) => reserve(c, randomUUID(), [{ sku: 'T-A', quantity: 0 }]))).toEqual({
      ok: false,
      reason: 'INVALID_QUANTITY',
    });
    expect(await tx(pool, (c) => reserve(c, randomUUID(), []))).toEqual({ ok: false, reason: 'EMPTY_ORDER' });
  });

  it('is idempotent: repeating the same command replays without taking more stock', async () => {
    const orderId = randomUUID();
    const first = await tx(pool, (c) => reserve(c, orderId, [{ sku: 'T-A', quantity: 2 }]));
    const second = await tx(pool, (c) => reserve(c, orderId, [{ sku: 'T-A', quantity: 2 }]));
    expect(first.ok && second.ok).toBe(true);
    if (!first.ok || !second.ok) return;
    expect(second.replay).toBe(true);
    expect(second.totalAmount).toBe(first.totalAmount);
    expect(second.lines).toEqual(first.lines);
    expect(await stock('T-A')).toEqual({ stock: 3, reserved: 2 });
  });

  it('release restores stock once; a second release and a reserve after release are no-ops', async () => {
    const orderId = randomUUID();
    await tx(pool, (c) => reserve(c, orderId, [{ sku: 'T-A', quantity: 4 }, { sku: 'T-B', quantity: 1 }]));
    expect(await stock('T-A')).toEqual({ stock: 1, reserved: 4 });

    expect(await tx(pool, (c) => release(c, orderId))).toBe(true);
    expect(await stock('T-A')).toEqual({ stock: 5, reserved: 0 });
    expect(await stock('T-B')).toEqual({ stock: 1, reserved: 0 });

    expect(await tx(pool, (c) => release(c, orderId))).toBe(false);
    expect(await stock('T-A')).toEqual({ stock: 5, reserved: 0 });

    expect(await tx(pool, (c) => reserve(c, orderId, [{ sku: 'T-A', quantity: 1 }]))).toEqual({
      ok: false,
      reason: 'ALREADY_RELEASED',
    });
    expect(await tx(pool, (c) => release(c, randomUUID()))).toBe(false);
  });

  it('concurrent reserves of the last items never oversell', async () => {
    // T-LAST has 2 units; 10 orders each want 1 at the same time.
    const results = await Promise.all(
      Array.from({ length: 10 }, () => tx(pool, (c) => reserve(c, randomUUID(), [{ sku: 'T-LAST', quantity: 1 }]))),
    );
    const ok = results.filter((r) => r.ok);
    const failed = results.filter((r) => !r.ok);
    expect(ok).toHaveLength(2);
    expect(failed).toHaveLength(8);
    for (const f of failed) expect(f).toEqual({ ok: false, reason: 'OUT_OF_STOCK:T-LAST' });
    expect(await stock('T-LAST')).toEqual({ stock: 0, reserved: 2 });
  });

  it('concurrent multi-SKU reserves in opposite orders do not deadlock or oversell', async () => {
    const results = await Promise.all(
      Array.from({ length: 8 }, (_, i) =>
        tx(pool, (c) =>
          reserve(
            c,
            randomUUID(),
            i % 2 === 0
              ? [{ sku: 'T-A', quantity: 1 }, { sku: 'T-LAST', quantity: 1 }]
              : [{ sku: 'T-LAST', quantity: 1 }, { sku: 'T-A', quantity: 1 }],
          ),
        ),
      ),
    );
    expect(results.filter((r) => r.ok)).toHaveLength(2);
    expect(await stock('T-LAST')).toEqual({ stock: 0, reserved: 2 });
    expect(await stock('T-A')).toEqual({ stock: 3, reserved: 2 });
  });

  it('concurrent duplicates of the same new order reserve once; the rest replay the stored result', async () => {
    const orderId = randomUUID();
    const results = await Promise.allSettled(
      Array.from({ length: 6 }, () => tx(pool, (c) => reserve(c, orderId, [{ sku: 'T-A', quantity: 2 }]))),
    );
    // No loser may fail on the reservations primary key.
    expect(results.map((r) => r.status)).toEqual(Array(6).fill('fulfilled'));
    const values = results.map((r) => (r as PromiseFulfilledResult<Awaited<ReturnType<typeof reserve>>>).value);
    expect(values.every((v) => v.ok)).toBe(true);
    const ok = values.filter((v): v is Extract<typeof v, { ok: true }> => v.ok);
    expect(ok.filter((v) => !v.replay)).toHaveLength(1);
    expect(ok.filter((v) => v.replay)).toHaveLength(5);
    for (const v of ok) expect(v.totalAmount).toBe(2000);
    expect(await stock('T-A')).toEqual({ stock: 3, reserved: 2 });
  });

  it('a release that arrives before any reservation leaves a tombstone: a late reserve gets ALREADY_RELEASED', async () => {
    const orderId = randomUUID();
    expect(await tx(pool, (c) => release(c, orderId))).toBe(false);
    expect(await tx(pool, (c) => reserve(c, orderId, [{ sku: 'T-A', quantity: 1 }]))).toEqual({
      ok: false,
      reason: 'ALREADY_RELEASED',
    });
    expect(await stock('T-A')).toEqual({ stock: 5, reserved: 0 });
  });

  it('fails cleanly when the order total would overflow the integer money column', async () => {
    await pool.query(`INSERT INTO products (sku, name, price, stock) VALUES ('T-PRICEY', 'Pricey', 2000000000, 5)`);
    const r = await tx(pool, (c) => reserve(c, randomUUID(), [{ sku: 'T-PRICEY', quantity: 2 }]));
    expect(r).toEqual({ ok: false, reason: 'AMOUNT_TOO_LARGE' });
    expect(await stock('T-PRICEY')).toEqual({ stock: 5, reserved: 0 });
  });
});
