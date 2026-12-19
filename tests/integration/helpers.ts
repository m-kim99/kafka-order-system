import pg from 'pg';

export const PG_BASE = process.env.PG_TEST_URL_BASE;
export const hasPg = Boolean(PG_BASE);

/** Pool against `${PG_TEST_URL_BASE}/${db}`. */
export function poolFor(db: string): pg.Pool {
  return new pg.Pool({ connectionString: `${PG_BASE}/${db}`, max: 20 });
}

export async function tx<T>(pool: pg.Pool, fn: (c: pg.PoolClient) => Promise<T>): Promise<T> {
  const c = await pool.connect();
  try {
    await c.query('BEGIN');
    const r = await fn(c);
    await c.query('COMMIT');
    return r;
  } catch (e) {
    await c.query('ROLLBACK').catch(() => undefined);
    throw e;
  } finally {
    c.release();
  }
}
