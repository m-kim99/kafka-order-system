/**
 * payment-service
 *
 * Consumes `payment.commands` (ProcessPayment / RefundPayment), talks to a
 * simulated PG and publishes results to `payment.events` via the outbox.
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
import { PAYMENT_SQL } from './schema.js';
import { SERVICE, createPaymentHandlers } from './handlers.js';

const PORT = Number(process.env.PORT ?? 3003);
const logger = createLogger(SERVICE);

async function main(): Promise<void> {
  const pool = createPool(process.env.DATABASE_URL ?? 'postgres://app:app@localhost:5432/payments');
  await runMigrations(pool, PAYMENT_SQL);
  logger.info('migrations applied');

  const kafka = createKafka(SERVICE);
  await ensureTopics(kafka);
  const relay = startOutboxRelay({ pool, kafka, logger });

  const consumer = await startConsumer({
    kafka,
    pool,
    logger,
    groupId: SERVICE,
    topics: [TOPICS.PAYMENT_COMMANDS],
    handlers: createPaymentHandlers(pool, logger),
  });

  const app = buildServer(SERVICE);
  app.get('/payments', async () => {
    const { rows } = await pool.query(
      `SELECT p.order_id AS "orderId", p.payment_id AS "paymentId", p.amount, p.status, p.reason,
              COALESCE(a.attempts, 0) AS attempts, p.created_at AS "createdAt", p.updated_at AS "updatedAt"
         FROM payments p LEFT JOIN payment_attempts a USING (order_id)
        ORDER BY p.created_at DESC LIMIT 50`,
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
