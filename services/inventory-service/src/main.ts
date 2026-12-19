/**
 * inventory-service
 *
 * Consumes `inventory.commands` (ReserveInventory / ReleaseInventory) and
 * publishes results to `inventory.events` through the transactional outbox.
 */
import {
  TOPICS,
  createLogger,
  createPool,
  runMigrations,
  createKafka,
  ensureTopics,
  startOutboxRelay,
  startConsumer,
  buildServer,
} from '../../../packages/common/src/index.js';
import { INVENTORY_SQL } from './schema.js';
import { SERVICE, createInventoryHandlers } from './handlers.js';

const PORT = Number(process.env.PORT ?? 3002);
const logger = createLogger(SERVICE);

async function main(): Promise<void> {
  const pool = createPool(process.env.DATABASE_URL ?? 'postgres://app:app@localhost:5432/inventory');
  await runMigrations(pool, INVENTORY_SQL);
  logger.info('migrations applied');

  const kafka = createKafka(SERVICE);
  await ensureTopics(kafka);

  const relay = startOutboxRelay({ pool, kafka, logger });

  const consumer = await startConsumer({
    kafka,
    pool,
    logger,
    groupId: SERVICE,
    topics: [TOPICS.INVENTORY_COMMANDS],
    handlers: createInventoryHandlers(logger),
  });

  const app = buildServer(SERVICE);
  app.get('/products', async () => {
    const { rows } = await pool.query(
      'SELECT sku, name, price, stock, reserved FROM products ORDER BY sku',
    );
    return rows;
  });
  app.get('/reservations', async () => {
    const { rows } = await pool.query(
      `SELECT order_id AS "orderId", lines, total_amount AS "totalAmount", status,
              created_at AS "createdAt", updated_at AS "updatedAt"
         FROM reservations ORDER BY created_at DESC LIMIT 50`,
    );
    return rows;
  });
  await app.listen({ port: PORT, host: '0.0.0.0' });
  logger.info({ port: PORT }, 'http listening');

  let shuttingDown = false;
  const shutdown = async (signal: string) => {
    if (shuttingDown) return;
    shuttingDown = true;
    logger.info({ signal }, 'shutting down');
    try {
      await app.close();
      await consumer.stop();
      await relay.stop();
      await pool.end();
    } catch (err) {
      logger.error({ err }, 'error during shutdown');
    } finally {
      process.exit(0);
    }
  };
  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
}

main().catch((err) => {
  logger.fatal({ err }, 'failed to start');
  process.exit(1);
});
