/**
 * Order service: REST API + saga orchestrator.
 *
 *  - POST /orders writes the order and its first messages through the outbox
 *  - a consumer applies participant replies to the saga under a row lock
 *  - a sweeper times out sagas stuck in flight (or stuck compensating)
 *  - the outbox relay publishes everything to Kafka
 *
 * The application logic lives in orders.ts; this file is process wiring only.
 */
import {
  TOPICS,
  buildServer,
  createKafka,
  createLogger,
  createPool,
  ensureTopics,
  runMigrations,
  startConsumer,
  startOutboxRelay,
  withTx,
} from '../../../packages/common/src/index.js';
import { ORDER_SQL } from './migrations.js';
import {
  CancelBody,
  CreateOrderSchema,
  IdParams,
  SERVICE,
  cancelOrder,
  createOrder,
  getOrderWithHistory,
  listOrders,
  sagaHandlers,
  sweepTimeouts,
} from './orders.js';

const PORT = Number(process.env.PORT ?? 3001);
const SAGA_TIMEOUT_MS = Number(process.env.SAGA_TIMEOUT_MS ?? 15_000);
const SWEEP_INTERVAL_MS = Number(process.env.SWEEP_INTERVAL_MS ?? 2_000);

const logger = createLogger(SERVICE);
const pool = createPool(process.env.DATABASE_URL ?? 'postgres://app:app@localhost:5432/orders');
const kafka = createKafka(SERVICE);

// ---- HTTP API -----------------------------------------------------------------------

function buildApi() {
  const app = buildServer(SERVICE);

  app.post('/orders', async (req, reply) => {
    const parsed = CreateOrderSchema.safeParse(req.body);
    if (!parsed.success) return reply.code(400).send({ error: 'ValidationError', issues: parsed.error.issues });
    const { customerId, paymentScenario } = parsed.data;
    const { order } = await withTx(pool, (client) => createOrder(client, parsed.data));
    logger.info({ orderId: order.id, customerId, paymentScenario }, 'order created');
    return reply.code(202).send(order);
  });

  app.get('/orders', async (req) => {
    const q = req.query as { status?: unknown };
    return listOrders(pool, typeof q.status === 'string' && q.status ? q.status : undefined);
  });

  app.get('/orders/:id', async (req, reply) => {
    const params = IdParams.safeParse(req.params);
    if (!params.success) return reply.code(400).send({ error: 'Invalid order id' });
    const order = await getOrderWithHistory(pool, params.data.id);
    if (!order) return reply.code(404).send({ error: 'Order not found' });
    return order;
  });

  app.post('/orders/:id/cancel', async (req, reply) => {
    const params = IdParams.safeParse(req.params);
    if (!params.success) return reply.code(400).send({ error: 'Invalid order id' });
    const body = CancelBody.safeParse(req.body ?? undefined);
    const reason = body.success ? body.data?.reason : undefined;
    const orderId = params.data.id;

    const result = await withTx(pool, (client) => cancelOrder(client, orderId, reason, logger));
    if (!result) return reply.code(404).send({ error: 'Order not found' });
    if (result.ignored) return reply.code(409).send({ error: result.note, order: result.order });
    return reply.code(202).send(result.order);
  });

  return app;
}

// ---- timeout sweeper -------------------------------------------------------------------

function startTimeoutSweeper() {
  let running = true;
  let timer: NodeJS.Timeout | undefined;
  let inFlight: Promise<unknown> = Promise.resolve();

  const loop = () => {
    if (!running) return;
    inFlight = sweepTimeouts(pool, { timeoutMs: SAGA_TIMEOUT_MS, logger })
      .catch((err) => logger.error({ err }, 'timeout sweep failed'))
      .finally(() => {
        if (running) timer = setTimeout(loop, SWEEP_INTERVAL_MS);
      });
  };
  timer = setTimeout(loop, SWEEP_INTERVAL_MS);

  return {
    async stop() {
      running = false;
      if (timer) clearTimeout(timer);
      await inFlight;
    },
  };
}

// ---- bootstrap -------------------------------------------------------------------------

async function main() {
  await runMigrations(pool, ORDER_SQL);
  await ensureTopics(kafka);

  const relay = startOutboxRelay({ pool, kafka, logger });
  const consumer = await startConsumer({
    kafka,
    pool,
    logger,
    groupId: SERVICE,
    topics: [TOPICS.INVENTORY_EVENTS, TOPICS.PAYMENT_EVENTS],
    handlers: sagaHandlers(logger),
  });
  const sweeper = startTimeoutSweeper();
  const app = buildApi();
  await app.listen({ port: PORT, host: '0.0.0.0' });
  logger.info({ port: PORT, sagaTimeoutMs: SAGA_TIMEOUT_MS }, 'order service ready');

  let shuttingDown = false;
  const shutdown = async (signal: string) => {
    if (shuttingDown) return;
    shuttingDown = true;
    logger.info({ signal }, 'shutting down');
    const force = setTimeout(() => process.exit(1), 10_000).unref();
    try {
      await app.close();
      await sweeper.stop();
      await consumer.stop();
      await relay.stop();
      await pool.end();
      clearTimeout(force);
      process.exit(0);
    } catch (err) {
      logger.error({ err }, 'error during shutdown');
      process.exit(1);
    }
  };
  process.on('SIGINT', () => void shutdown('SIGINT'));
  process.on('SIGTERM', () => void shutdown('SIGTERM'));
}

main().catch((err) => {
  logger.fatal({ err }, 'order service failed to start');
  process.exit(1);
});
