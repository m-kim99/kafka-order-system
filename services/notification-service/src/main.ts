/**
 * notification-service
 *
 * Listens to `order.events` and records a customer-facing Korean message for
 * every confirmed or cancelled order. (Delivery is simulated: messages are
 * stored and exposed via GET /notifications.)
 */
import {
  TOPICS,
  createLogger,
  createPool,
  runMigrations,
  createKafka,
  ensureTopics,
  startConsumer,
  buildServer,
} from '../../../packages/common/src/index.js';
import { NOTIFICATION_SQL } from './schema.js';
import { SERVICE, createNotificationHandlers } from './handlers.js';

const PORT = Number(process.env.PORT ?? 3004);
const logger = createLogger(SERVICE);

async function main(): Promise<void> {
  const pool = createPool(process.env.DATABASE_URL ?? 'postgres://app:app@localhost:5432/notifications');
  await runMigrations(pool, NOTIFICATION_SQL);
  logger.info('migrations applied');

  const kafka = createKafka(SERVICE);
  await ensureTopics(kafka);

  const consumer = await startConsumer({
    kafka,
    pool,
    logger,
    groupId: SERVICE,
    topics: [TOPICS.ORDER_EVENTS],
    handlers: createNotificationHandlers(logger),
  });

  const app = buildServer(SERVICE);
  app.get('/notifications', async () => {
    const { rows } = await pool.query(
      `SELECT id, event_id AS "eventId", order_id AS "orderId", kind, channel, message, created_at AS "createdAt"
         FROM notifications ORDER BY created_at DESC, id DESC LIMIT 50`,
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
