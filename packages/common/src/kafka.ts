import { Kafka, logLevel } from 'kafkajs';
import { ALL_TOPICS, dltOf } from './topics.js';

export function createKafka(clientId: string): Kafka {
  const brokers = (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(',').map((b) => b.trim()).filter(Boolean);
  return new Kafka({
    clientId,
    brokers,
    logLevel: logLevel.WARN,
    retry: { initialRetryTime: 300, retries: 10 },
  });
}

/** Create every topic and its DLT (3 partitions). Existing topics are left untouched. */
export async function ensureTopics(kafka: Kafka): Promise<void> {
  const admin = kafka.admin();
  await admin.connect();
  try {
    const existing = new Set(await admin.listTopics());
    const wanted = ALL_TOPICS.flatMap((t) => [t, dltOf(t)]).filter((t) => !existing.has(t));
    if (wanted.length > 0) {
      try {
        await admin.createTopics({
          waitForLeaders: true,
          topics: wanted.map((topic) => ({ topic, numPartitions: 3, replicationFactor: 1 })),
        });
      } catch (err: any) {
        // Another service may have raced us; "already exists" is fine.
        if (!/exist/i.test(String(err?.message ?? err))) throw err;
      }
    }
  } finally {
    await admin.disconnect();
  }
}
