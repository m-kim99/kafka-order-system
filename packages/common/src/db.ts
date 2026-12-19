import pg from 'pg';

/** Create a connection pool. Falls back to DATABASE_URL. */
export function createPool(url?: string): pg.Pool {
  const connectionString = url ?? process.env.DATABASE_URL ?? 'postgres://app:app@localhost:5432/postgres';
  return new pg.Pool({ connectionString, max: 10 });
}

/** Run `fn` inside a transaction; commits on success, rolls back on error. */
export async function withTx<T>(pool: pg.Pool, fn: (client: pg.PoolClient) => Promise<T>): Promise<T> {
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const result = await fn(client);
    await client.query('COMMIT');
    return result;
  } catch (err) {
    await client.query('ROLLBACK').catch(() => undefined);
    throw err;
  } finally {
    client.release();
  }
}

/** Execute idempotent DDL (statements must use IF NOT EXISTS). */
export async function runMigrations(pool: pg.Pool, sql: string): Promise<void> {
  await pool.query(sql);
}

/** Tables every service needs: transactional outbox + idempotent consumer log. */
export const COMMON_SQL = `
CREATE TABLE IF NOT EXISTS outbox (
  id            BIGSERIAL PRIMARY KEY,
  event_id      UUID UNIQUE NOT NULL,
  topic         TEXT NOT NULL,
  msg_key       TEXT NOT NULL,
  payload       JSONB NOT NULL,
  created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at  TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS processed_events (
  consumer_group TEXT NOT NULL,
  event_id       UUID NOT NULL,
  processed_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (consumer_group, event_id)
);
`;
