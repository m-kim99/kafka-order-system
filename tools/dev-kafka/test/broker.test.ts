/**
 * dev-kafka tests against the real kafkajs 2.2.4 client.
 *
 *   node --import tsx --test tools/dev-kafka/test/broker.test.ts
 */
import assert from 'node:assert/strict';
import { after, before, describe, it } from 'node:test';
import { randomUUID } from 'node:crypto';
import { Kafka, logLevel, type Consumer, type EachMessagePayload } from 'kafkajs';
import { DevKafkaBroker } from '../src/index.js';

let broker: DevKafkaBroker;
let kafka: Kafka;

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

async function waitFor(cond: () => boolean, timeoutMs: number, what: string): Promise<void> {
  const until = Date.now() + timeoutMs;
  while (!cond()) {
    if (Date.now() > until) throw new Error(`timed out waiting for ${what}`);
    await sleep(50);
  }
}

before(async () => {
  broker = await new DevKafkaBroker({ port: 0, logLevel: (process.env.DEV_KAFKA_LOG as any) ?? 'warn' }).start();
  kafka = new Kafka({
    clientId: 'dev-kafka-test',
    brokers: [broker.brokerAddress],
    logLevel: logLevel.NOTHING,
    retry: { initialRetryTime: 100, retries: 8 },
  });
});

after(async () => {
  await broker.stop();
});

describe('dev-kafka with kafkajs', () => {
  it('creates topics, lists them and rejects duplicates', async () => {
    const admin = kafka.admin();
    await admin.connect();
    const topic = `t-${randomUUID()}`;
    assert.equal(await admin.createTopics({ topics: [{ topic, numPartitions: 2 }] }), true);
    assert.ok((await admin.listTopics()).includes(topic));
    const md = await admin.fetchTopicMetadata({ topics: [topic] });
    assert.equal(md.topics[0]!.partitions.length, 2);
    // kafkajs maps TOPIC_ALREADY_EXISTS to a `false` result.
    assert.equal(await admin.createTopics({ topics: [{ topic, numPartitions: 2 }] }), false);
    const offsets = await admin.fetchTopicOffsets(topic);
    assert.deepEqual(offsets.map((o) => o.offset), ['0', '0']);
    await admin.disconnect();
  });

  it('produces (plain and idempotent) and consumes with keys, headers and offsets', async () => {
    const topic = `pc-${randomUUID()}`;
    const producer = kafka.producer({ idempotent: true, maxInFlightRequests: 1 });
    await producer.connect();
    const sent = await producer.send({
      topic,
      messages: [
        { key: 'a', value: 'one', headers: { h: 'x' } },
        { key: 'a', value: 'two' },
        { key: 'a', value: 'three' },
      ],
    });
    assert.equal(sent.length, 1);
    assert.equal(sent[0]!.baseOffset, '0');
    const plain = kafka.producer();
    await plain.connect();
    const sent2 = await plain.send({ topic, messages: [{ key: 'a', value: 'four' }] });
    assert.equal(sent2[0]!.baseOffset, '3', 'second batch continues the offset sequence');

    const consumer = kafka.consumer({ groupId: `g-${randomUUID()}`, maxWaitTimeInMs: 500 });
    await consumer.connect();
    await consumer.subscribe({ topic, fromBeginning: true });
    const got: { value: string; offset: string; header?: string; key: string }[] = [];
    await consumer.run({
      eachMessage: async ({ message }) => {
        got.push({
          value: message.value!.toString(),
          offset: message.offset,
          key: message.key!.toString(),
          header: message.headers?.h?.toString(),
        });
      },
    });
    await waitFor(() => got.length >= 4, 10_000, '4 messages');
    assert.deepEqual(got.map((g) => g.value), ['one', 'two', 'three', 'four']);
    assert.deepEqual(got.map((g) => g.offset), ['0', '1', '2', '3']);
    assert.equal(got[0]!.header, 'x');
    assert.equal(got[0]!.key, 'a');

    // Long-poll wakes up on produce: latency should be far below maxWaitTime.
    const t0 = Date.now();
    await plain.send({ topic, messages: [{ key: 'a', value: 'five' }] });
    await waitFor(() => got.length >= 5, 5_000, 'live message');
    assert.ok(Date.now() - t0 < 2_000);

    await consumer.disconnect();
    await producer.disconnect();
    await plain.disconnect();
  });

  it('splits partitions between two members of one group', async () => {
    const topic = `grp-${randomUUID()}`;
    const admin = kafka.admin();
    await admin.connect();
    await admin.createTopics({ topics: [{ topic, numPartitions: 4 }] });
    await admin.disconnect();

    const groupId = `g-${randomUUID()}`;
    const seen = new Map<string, Set<number>>();
    const mk = async (name: string): Promise<Consumer> => {
      const c = kafka.consumer({ groupId, maxWaitTimeInMs: 300, heartbeatInterval: 300, sessionTimeout: 6000, rebalanceTimeout: 6000 });
      await c.connect();
      await c.subscribe({ topic, fromBeginning: true });
      seen.set(name, new Set());
      await c.run({
        eachMessage: async ({ partition }: EachMessagePayload) => {
          seen.get(name)!.add(partition);
        },
      });
      return c;
    };
    const c1 = await mk('c1');
    const c2 = await mk('c2');

    // Wait for a stable generation with both members.
    await waitFor(() => {
      const d = (broker.coordinator as any).describe(groupId);
      return d.state === 'Stable' && d.members.length === 2;
    }, 20_000, 'stable 2-member group');
    const desc = await (async () => {
      const a = kafka.admin();
      await a.connect();
      const r = await a.describeGroups([groupId]);
      await a.disconnect();
      return r.groups[0]!;
    })();
    assert.equal(desc.members.length, 2);

    const producer = kafka.producer();
    await producer.connect();
    for (let round = 0; round < 3; round++) {
      await producer.send({ topic, messages: [0, 1, 2, 3].map((p) => ({ partition: p, value: `r${round}p${p}` })) });
    }
    await waitFor(() => [...seen.values()].reduce((n, s) => n + s.size, 0) >= 4, 20_000, 'all partitions consumed');
    const s1 = seen.get('c1')!;
    const s2 = seen.get('c2')!;
    assert.ok(s1.size > 0 && s2.size > 0, `both members got partitions: c1=${[...s1]} c2=${[...s2]}`);
    for (const p of s1) assert.ok(!s2.has(p), `partition ${p} consumed by both members`);

    // One member leaves: the other takes over every partition.
    await c1.disconnect();
    await waitFor(() => {
      const d = (broker.coordinator as any).describe(groupId);
      return d.state === 'Stable' && d.members.length === 1;
    }, 20_000, 'rebalance after leave');
    seen.get('c2')!.clear();
    await producer.send({ topic, messages: [0, 1, 2, 3].map((p) => ({ partition: p, value: `after-${p}` })) });
    await waitFor(() => seen.get('c2')!.size === 4, 20_000, 'c2 owns all partitions');

    await c2.disconnect();
    await producer.disconnect();
  });

  it('resumes from committed offsets after a restart', async () => {
    const topic = `resume-${randomUUID()}`;
    const groupId = `g-${randomUUID()}`;
    const producer = kafka.producer();
    await producer.connect();
    await producer.send({ topic, messages: [1, 2, 3].map((i) => ({ key: 'k', value: `m${i}` })) });

    const run = async (target: number): Promise<string[]> => {
      const got: string[] = [];
      const c = kafka.consumer({ groupId, maxWaitTimeInMs: 300 });
      await c.connect();
      await c.subscribe({ topic, fromBeginning: true });
      await c.run({ eachMessage: async ({ message }) => void got.push(message.value!.toString()) });
      await waitFor(() => got.length >= target, 10_000, `${target} messages`);
      await sleep(300); // let the auto-commit of the last batch land
      await c.disconnect();
      return got;
    };

    assert.deepEqual(await run(3), ['m1', 'm2', 'm3']);
    await producer.send({ topic, messages: [4, 5].map((i) => ({ key: 'k', value: `m${i}` })) });
    assert.deepEqual(await run(2), ['m4', 'm5'], 'second run starts after the committed offset');

    const admin = kafka.admin();
    await admin.connect();
    const offs = await admin.fetchOffsets({ groupId, topics: [topic] });
    const total = offs[0]!.partitions.reduce((n, p) => n + Math.max(0, Number(p.offset)), 0);
    assert.equal(total, 5);
    await admin.disconnect();
    await producer.disconnect();
  });

  it('closes the connection on an unsupported API without crashing', async () => {
    const net = await import('node:net');
    const sock = net.connect(broker.port, '127.0.0.1');
    await new Promise((r) => sock.once('connect', r));
    const body = Buffer.alloc(10);
    body.writeInt16BE(57, 0); // UpdateFeatures: not implemented
    body.writeInt16BE(0, 2);
    body.writeInt32BE(1, 4);
    body.writeInt16BE(-1, 8);
    const frame = Buffer.alloc(4);
    frame.writeInt32BE(body.length);
    sock.write(Buffer.concat([frame, body]));
    await new Promise((r) => sock.once('close', r));
    // Broker still serves other clients.
    const admin = kafka.admin();
    await admin.connect();
    await admin.listTopics();
    await admin.disconnect();
  });
});
