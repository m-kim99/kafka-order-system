import Fastify, { type FastifyReply } from 'fastify';
import cors from '@fastify/cors';
import fastifyStatic from '@fastify/static';
import { Kafka, logLevel, type IHeaders, type Consumer, type Producer } from 'kafkajs';
import { existsSync } from 'node:fs';
import { randomUUID } from 'node:crypto';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const PORT = Number(process.env.PORT ?? 8080);
const BROKERS = (process.env.KAFKA_BROKERS ?? 'localhost:9092').split(',');
const SERVICES = {
  order: process.env.ORDER_URL ?? 'http://localhost:3001',
  inventory: process.env.INVENTORY_URL ?? 'http://localhost:3002',
  payment: process.env.PAYMENT_URL ?? 'http://localhost:3003',
  notification: process.env.NOTIFICATION_URL ?? 'http://localhost:3004',
} as const;

const TOPICS = ['order.events', 'inventory.commands', 'inventory.events', 'payment.commands', 'payment.events'];
const DLT_TOPICS = TOPICS.map((t) => `${t}.DLT`);
const RING_SIZE = 300;

export interface StreamEvent {
  id: string;
  topic: string;
  partition: number;
  offset: string;
  key: string | null;
  eventType: string | null;
  correlationId: string | null;
  source: string | null;
  occurredAt: string | null;
  payload: unknown;
  isDlt: boolean;
  headers: Record<string, string>;
  receivedAt: string;
  rawValue?: string | null;
}

interface DltRecord extends StreamEvent {
  rawHeaders: Record<string, string>;
  originalTopic: string | null;
  error: string | null;
  replayedAt: string | null;
}

const app = Fastify({ logger: { level: process.env.LOG_LEVEL ?? 'info' } });
await app.register(cors, { origin: true });

// ---------------------------------------------------------------- proxy
async function proxy(reply: FastifyReply, base: string, p: string, init?: { method?: string; body?: unknown }) {
  try {
    const res = await fetch(base + p, {
      method: init?.method ?? 'GET',
      headers: init?.body !== undefined ? { 'content-type': 'application/json' } : undefined,
      body: init?.body !== undefined ? JSON.stringify(init.body) : undefined,
      signal: AbortSignal.timeout(5000),
    });
    const text = await res.text();
    reply.code(res.status).header('content-type', res.headers.get('content-type') ?? 'application/json');
    return text;
  } catch (err) {
    reply.code(502);
    return { error: 'upstream_unavailable', upstream: base, message: (err as Error).message };
  }
}

const qs = (url: string) => (url.includes('?') ? url.slice(url.indexOf('?')) : '');

app.get('/api/products', (req, reply) => proxy(reply, SERVICES.inventory, '/products' + qs(req.url)));
app.get('/api/orders', (req, reply) => proxy(reply, SERVICES.order, '/orders' + qs(req.url)));
app.post('/api/orders', (req, reply) => proxy(reply, SERVICES.order, '/orders', { method: 'POST', body: req.body ?? {} }));
app.get<{ Params: { id: string } }>('/api/orders/:id', (req, reply) =>
  proxy(reply, SERVICES.order, `/orders/${encodeURIComponent(req.params.id)}`));
app.post<{ Params: { id: string } }>('/api/orders/:id/cancel', (req, reply) =>
  proxy(reply, SERVICES.order, `/orders/${encodeURIComponent(req.params.id)}/cancel`, { method: 'POST', body: req.body ?? {} }));
app.get('/api/notifications', (req, reply) => proxy(reply, SERVICES.notification, '/notifications' + qs(req.url)));
app.get('/api/payments', (req, reply) => proxy(reply, SERVICES.payment, '/payments' + qs(req.url)));

app.get('/health', async () => ({ status: 'ok', service: 'gateway' }));

app.get('/api/health', async () => {
  const entries = await Promise.all(
    Object.entries(SERVICES).map(async ([name, base]) => {
      const started = Date.now();
      try {
        const res = await fetch(base + '/health', { signal: AbortSignal.timeout(2000) });
        return [name, { status: res.ok ? 'up' : 'down', latencyMs: Date.now() - started }] as const;
      } catch {
        return [name, { status: 'down', latencyMs: null }] as const;
      }
    }),
  );
  const services: Record<string, unknown> = Object.fromEntries(entries);
  services.gateway = { status: 'up', latencyMs: 0 };
  services.kafka = { status: kafkaConnected ? 'up' : 'down', latencyMs: null };
  const allUp = Object.values(services).every((s) => (s as { status: string }).status === 'up');
  return { status: allUp ? 'ok' : 'degraded', services, checkedAt: new Date().toISOString() };
});

// ---------------------------------------------------------------- kafka monitor
const ring: StreamEvent[] = [];
const dlt = new Map<string, DltRecord>();
const sseClients = new Set<FastifyReply>();
let kafkaConnected = false;

const kafka = new Kafka({
  clientId: 'gateway',
  brokers: BROKERS,
  logLevel: logLevel.WARN,
  retry: { initialRetryTime: 500, retries: 10 },
});
let producer: Producer | null = null;
const consumers: Consumer[] = [];

function headersToObj(h: IHeaders | undefined): Record<string, string> {
  const out: Record<string, string> = {};
  if (!h) return out;
  for (const [k, v] of Object.entries(h)) {
    if (v === undefined) continue;
    const val = Array.isArray(v) ? v[v.length - 1] : v;
    out[k] = Buffer.isBuffer(val) ? val.toString('utf8') : String(val);
  }
  return out;
}

function broadcast(ev: StreamEvent) {
  const { rawValue: _omit, ...pub } = ev;
  const data = `data: ${JSON.stringify(pub)}\n\n`;
  for (const c of sseClients) {
    try { c.raw.write(data); } catch { sseClients.delete(c); }
  }
}

function record(topic: string, partition: number, message: { offset: string; key: Buffer | null; value: Buffer | null; headers?: IHeaders }) {
  const isDlt = topic.endsWith('.DLT');
  const headers = headersToObj(message.headers);
  const rawValue = message.value ? message.value.toString('utf8') : null;
  let parsed: any = null;
  try { parsed = rawValue ? JSON.parse(rawValue) : null; } catch { parsed = null; }
  const ev: StreamEvent = {
    id: `${topic}:${partition}:${message.offset}`,
    topic,
    partition,
    offset: message.offset,
    key: message.key ? message.key.toString('utf8') : null,
    eventType: parsed?.eventType ?? headers.eventType ?? null,
    correlationId: parsed?.correlationId ?? headers.correlationId ?? null,
    source: parsed?.source ?? headers.source ?? null,
    occurredAt: parsed?.occurredAt ?? null,
    payload: parsed?.payload ?? parsed ?? rawValue,
    isDlt,
    headers,
    receivedAt: new Date().toISOString(),
  };
  ring.push(ev);
  if (ring.length > RING_SIZE) ring.splice(0, ring.length - RING_SIZE);
  if (isDlt) {
    dlt.set(ev.id, {
      ...ev,
      rawValue,
      rawHeaders: headers,
      originalTopic: headers.originalTopic ?? topic.replace(/\.DLT$/, ''),
      error: headers.error ?? null,
      replayedAt: dlt.get(ev.id)?.replayedAt ?? null,
    });
  }
  broadcast(ev);
}

async function startMonitor() {
  const suffix = randomUUID().slice(0, 8);
  const live = kafka.consumer({ groupId: `gateway-monitor-${suffix}`, allowAutoTopicCreation: false });
  const dead = kafka.consumer({ groupId: `gateway-monitor-dlt-${suffix}`, allowAutoTopicCreation: false });
  for (;;) {
    try {
      await live.connect();
      await dead.connect();
      await live.subscribe({ topics: TOPICS, fromBeginning: false });
      await dead.subscribe({ topics: DLT_TOPICS, fromBeginning: true });
      const each = async ({ topic, partition, message }: any) => record(topic, partition, message);
      await live.run({ eachMessage: each });
      await dead.run({ eachMessage: each });
      consumers.push(live, dead);
      producer = kafka.producer();
      await producer.connect();
      kafkaConnected = true;
      app.log.info('kafka monitor started');
      return;
    } catch (err) {
      kafkaConnected = false;
      app.log.warn({ err: (err as Error).message }, 'kafka monitor failed to start, retrying in 3s');
      await live.disconnect().catch(() => {});
      await dead.disconnect().catch(() => {});
      await new Promise((r) => setTimeout(r, 3000));
    }
  }
}

app.get('/api/events/recent', async (req) => {
  const limit = Math.min(Number((req.query as any)?.limit ?? RING_SIZE), RING_SIZE);
  return ring.slice(-limit).map(({ rawValue: _r, ...e }) => e);
});

app.get('/api/events/stream', (req, reply) => {
  reply.raw.writeHead(200, {
    'content-type': 'text/event-stream',
    'cache-control': 'no-cache, no-transform',
    connection: 'keep-alive',
    'x-accel-buffering': 'no',
    'access-control-allow-origin': '*',
  });
  reply.raw.write(`retry: 2000\n\n`);
  sseClients.add(reply);
  const ping = setInterval(() => reply.raw.write(`: ping\n\n`), 15000);
  req.raw.on('close', () => {
    clearInterval(ping);
    sseClients.delete(reply);
  });
  reply.hijack();
});

app.get('/api/dlt', async () =>
  [...dlt.values()]
    .sort((a, b) => b.receivedAt.localeCompare(a.receivedAt))
    .map(({ rawValue: _r, ...d }) => d));

app.post<{ Params: { id: string } }>('/api/dlt/:id/replay', async (req, reply) => {
  const rec = dlt.get(req.params.id);
  if (!rec) return reply.code(404).send({ error: 'not_found', message: 'DLT record not found (gateway keeps DLT records in memory).' });
  if (!producer) return reply.code(503).send({ error: 'kafka_unavailable', message: 'Kafka broker is not connected; replay is unavailable.' });
  const target = rec.originalTopic ?? rec.topic.replace(/\.DLT$/, '');
  const skip = new Set(['error', 'originalTopic', 'originalPartition', 'originalOffset', 'failedAt']);
  const headers: Record<string, string> = {};
  for (const [k, v] of Object.entries(rec.rawHeaders)) if (!skip.has(k)) headers[k] = v;
  headers.replayedFrom = rec.id;
  headers.replayedAt = new Date().toISOString();
  await producer.send({ topic: target, messages: [{ key: rec.key, value: rec.rawValue ?? null, headers }] });
  rec.replayedAt = headers.replayedAt;
  return { ok: true, topic: target, replayedAt: rec.replayedAt };
});

// ---------------------------------------------------------------- static web
const here = path.dirname(fileURLToPath(import.meta.url));
const candidates = [path.resolve(here, '../../../web/dist'), path.resolve(process.cwd(), 'web/dist')];
const webDist = candidates.find((p) => existsSync(p));
if (webDist) {
  await app.register(fastifyStatic, { root: webDist, prefix: '/' });
  app.setNotFoundHandler((req, reply) => {
    if (req.method === 'GET' && !req.url.startsWith('/api')) return reply.sendFile('index.html');
    return reply.code(404).send({ error: 'not_found' });
  });
}

async function shutdown() {
  for (const c of sseClients) c.raw.end();
  await Promise.allSettled([...consumers.map((c) => c.disconnect()), producer?.disconnect()]);
  await app.close();
  process.exit(0);
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);

await app.listen({ port: PORT, host: '0.0.0.0' });
void startMonitor();
