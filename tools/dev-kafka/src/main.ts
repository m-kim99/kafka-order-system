/**
 * CLI entry for dev-kafka, the in-memory Kafka-protocol TEST DOUBLE (CI/dev only;
 * no persistence, no replication). Usage:
 *
 *   npx tsx tools/dev-kafka/src/main.ts
 *
 * Env: DEV_KAFKA_PORT (9092), DEV_KAFKA_HOST advertised host (localhost),
 *      DEV_KAFKA_BIND (0.0.0.0), DEV_KAFKA_PARTITIONS (3),
 *      DEV_KAFKA_LOG debug|info|warn|silent (info).
 */
import { DevKafkaBroker, type LogLevel } from './server.js';

const broker = new DevKafkaBroker({
  port: Number(process.env.DEV_KAFKA_PORT ?? 9092),
  advertisedHost: process.env.DEV_KAFKA_HOST ?? 'localhost',
  bindHost: process.env.DEV_KAFKA_BIND ?? '0.0.0.0',
  defaultPartitions: Number(process.env.DEV_KAFKA_PARTITIONS ?? 3),
  logLevel: (process.env.DEV_KAFKA_LOG as LogLevel | undefined) ?? 'info',
});

await broker.start();
broker.log('warn', 'dev-kafka is an in-memory TEST DOUBLE: no persistence, no replication. Do not use in production.');

const shutdown = async () => {
  await broker.stop();
  process.exit(0);
};
process.on('SIGINT', () => void shutdown());
process.on('SIGTERM', () => void shutdown());
