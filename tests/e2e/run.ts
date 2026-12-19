/**
 * Live end-to-end test of the whole order system.
 *
 * Starts dev-kafka (the in-memory Kafka-protocol test double in tools/dev-kafka),
 * runs the five REAL services from services/<name>/dist/main.js as child
 * processes against real PostgreSQL, then drives the system over HTTP through
 * the gateway exactly like the dashboard does and checks each saga outcome.
 *
 *   node scripts/build.mjs            # (run.ts also builds unless E2E_SKIP_BUILD=1)
 *   E2E_PG_URL_BASE=postgres://app:app@localhost:5432 npx tsx tests/e2e/run.ts
 *
 * Env:
 *   E2E_PG_URL_BASE   base URL without database (default PG_TEST_URL_BASE or postgres://app:app@localhost:5432)
 *   E2E_KAFKA         use an existing broker (host:port) instead of starting dev-kafka
 *   E2E_KAFKA_PORT    dev-kafka port (default 0 = any free port)
 *   E2E_FIXED_PORTS=1 use 3001-3004/8080 instead of free ports
 *   E2E_SKIP_BUILD=1  do not run scripts/build.mjs
 *   E2E_DB_PREFIX     prefix of the databases the services use (default kos_e2e_, i.e.
 *                     kos_e2e_orders ...; created if missing so a run never touches
 *                     the dev databases). Set to an empty string to use orders/inventory/...
 *   E2E_KEEP_DB=1     do not drop the service tables first
 *   E2E_LOG_LEVEL     LOG_LEVEL for the services (default info)
 *   E2E_BROKER_LOG    dev-kafka log level (default warn)
 *
 * Unless E2E_KEEP_DB=1, every table in the public schema of the E2E databases
 * (see E2E_DB_PREFIX) is dropped first so the services start from a clean schema.
 * Exits non-zero if any check fails. Child processes are always killed.
 */
import { spawn, spawnSync, type ChildProcess } from 'node:child_process';
import { createWriteStream, existsSync, mkdtempSync, readFileSync } from 'node:fs';
import net from 'node:net';
import os from 'node:os';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import pg from 'pg';
import { DevKafkaBroker, type LogLevel } from '../../tools/dev-kafka/src/index.js';

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), '../..');
const PG_BASE = (process.env.E2E_PG_URL_BASE ?? process.env.PG_TEST_URL_BASE ?? 'postgres://app:app@localhost:5432').replace(/\/$/, '');
const SAGA_TIMEOUT_MS = 8_000;
const SWEEP_INTERVAL_MS = 1_000;
const LOG_DIR = mkdtempSync(path.join(os.tmpdir(), 'kos-e2e-'));
let DB_PREFIX = process.env.E2E_DB_PREFIX ?? 'kos_e2e_';
const DB_NAMES = ['orders', 'inventory', 'payments', 'notifications'];

interface ServiceSpec {
  name: string;
  port: number;
  db?: string;
}

/** Canonical ports; replaced by free ones unless E2E_FIXED_PORTS=1. */
const SERVICES: ServiceSpec[] = [
  { name: 'order-service', port: 3001, db: 'orders' },
  { name: 'inventory-service', port: 3002, db: 'inventory' },
  { name: 'payment-service', port: 3003, db: 'payments' },
  { name: 'notification-service', port: 3004, db: 'notifications' },
  { name: 'gateway', port: 8080 },
];
const portOf = (name: string) => SERVICES.find((s) => s.name === name)!.port;
let GW = '';

const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const color = (code: number) => (s: string) => (process.stdout.isTTY ? `\x1b[${code}m${s}\x1b[0m` : s);
const green = color(32);
const red = color(31);
const dim = color(2);
const bold = color(1);

function step(msg: string) {
  console.log(`${dim(new Date().toISOString().slice(11, 23))} ${msg}`);
}

// ---- process management ---------------------------------------------------------------

const children = new Map<string, ChildProcess>();
const expectedExit = new Set<string>();
let broker: DevKafkaBroker | undefined;
let shuttingDown = false;

function startService(spec: ServiceSpec, kafkaBrokers: string): ChildProcess {
  const entry = path.join(ROOT, 'services', spec.name, 'dist/main.js');
  if (!existsSync(entry)) throw new Error(`${entry} not found; run node scripts/build.mjs`);
  const env: NodeJS.ProcessEnv = {
    ...process.env,
    KAFKA_BROKERS: kafkaBrokers,
    PORT: String(spec.port),
    LOG_LEVEL: process.env.E2E_LOG_LEVEL ?? 'info',
    SAGA_TIMEOUT_MS: String(SAGA_TIMEOUT_MS),
    SWEEP_INTERVAL_MS: String(SWEEP_INTERVAL_MS),
    ORDER_URL: `http://localhost:${portOf('order-service')}`,
    INVENTORY_URL: `http://localhost:${portOf('inventory-service')}`,
    PAYMENT_URL: `http://localhost:${portOf('payment-service')}`,
    NOTIFICATION_URL: `http://localhost:${portOf('notification-service')}`,
  };
  if (spec.db) env.DATABASE_URL = `${PG_BASE}/${DB_PREFIX}${spec.db}`;
  else delete env.DATABASE_URL;

  const log = createWriteStream(path.join(LOG_DIR, `${spec.name}.log`), { flags: 'a' });
  const child = spawn(process.execPath, ['--enable-source-maps', entry], { cwd: ROOT, env, stdio: ['ignore', 'pipe', 'pipe'] });
  child.stdout!.pipe(log);
  child.stderr!.pipe(log);
  child.on('exit', (code, signal) => {
    children.delete(spec.name);
    if (!shuttingDown && !expectedExit.delete(spec.name)) {
      console.error(red(`!! ${spec.name} exited unexpectedly (code ${code}, signal ${signal}); log: ${path.join(LOG_DIR, `${spec.name}.log`)}`));
    }
  });
  children.set(spec.name, child);
  return child;
}

async function stopService(name: string): Promise<void> {
  const child = children.get(name);
  if (!child) return;
  expectedExit.add(name);
  const exited = new Promise((r) => child.once('exit', r));
  child.kill('SIGTERM');
  await Promise.race([exited, sleep(10_000)]);
  if (children.has(name)) child.kill('SIGKILL');
}

async function stopAll(): Promise<void> {
  shuttingDown = true;
  const alive = [...children.values()];
  for (const c of alive) c.kill('SIGTERM');
  const deadline = Date.now() + 8_000;
  while (children.size > 0 && Date.now() < deadline) await sleep(100);
  for (const c of children.values()) c.kill('SIGKILL');
  if (broker) await broker.stop().catch(() => undefined);
}

// Last-resort cleanup: never leave services running.
process.on('exit', () => {
  for (const c of children.values()) c.kill('SIGKILL');
});
for (const sig of ['SIGINT', 'SIGTERM'] as const) {
  process.on(sig, () => {
    console.error(`\n${sig} received; stopping children`);
    void stopAll().finally(() => process.exit(130));
  });
}

function tail(file: string, lines = 25): string {
  try {
    return readFileSync(file, 'utf8').trimEnd().split('\n').slice(-lines).join('\n');
  } catch {
    return '(no log)';
  }
}

async function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const s = net.createServer();
    s.once('error', reject);
    s.listen(0, '0.0.0.0', () => {
      const { port } = s.address() as net.AddressInfo;
      s.close(() => resolve(port));
    });
  });
}

async function portFree(port: number): Promise<boolean> {
  return new Promise((resolve) => {
    const s = net.createServer();
    s.once('error', () => resolve(false));
    s.listen(port, '0.0.0.0', () => s.close(() => resolve(true)));
  });
}

// ---- HTTP helpers --------------------------------------------------------------------------

async function http<T = any>(method: string, url: string, body?: unknown): Promise<{ status: number; data: T }> {
  const res = await fetch(url, {
    method,
    headers: body !== undefined ? { 'content-type': 'application/json' } : undefined,
    body: body !== undefined ? JSON.stringify(body) : undefined,
    signal: AbortSignal.timeout(10_000),
  });
  const text = await res.text();
  let data: any = text;
  try {
    data = JSON.parse(text);
  } catch {
    /* keep text */
  }
  return { status: res.status, data };
}

const get = <T = any>(p: string) => http<T>('GET', GW + p).then((r) => r.data);

async function poll<T>(what: string, fn: () => Promise<T>, ok: (v: T) => boolean, timeoutMs: number, intervalMs = 250): Promise<T> {
  const until = Date.now() + timeoutMs;
  let last: T | undefined;
  for (;;) {
    try {
      last = await fn();
      if (ok(last)) return last;
    } catch {
      /* retry until the deadline */
    }
    if (Date.now() > until) {
      const err = new Error(`timed out after ${timeoutMs}ms waiting for ${what}`);
      (err as any).last = last;
      throw err;
    }
    await sleep(intervalMs);
  }
}

// ---- domain helpers ------------------------------------------------------------------------

type Scenario = 'APPROVE' | 'DECLINE' | 'FLAKY' | 'POISON';
interface Order {
  id: string;
  status: string;
  inventoryStatus: string;
  paymentStatus: string;
  totalAmount: number | null;
  cancelReason: string | null;
  history?: { eventType: string; fromStatus: string | null; toStatus: string }[];
}

const TERMINAL = new Set(['CONFIRMED', 'CANCELLED']);

async function placeOrder(customerId: string, sku: string, quantity: number, paymentScenario: Scenario): Promise<Order> {
  const res = await http<Order>('POST', `${GW}/api/orders`, { customerId, items: [{ sku, quantity }], paymentScenario });
  if (res.status !== 202) throw new Error(`POST /api/orders -> ${res.status} ${JSON.stringify(res.data)}`);
  return res.data;
}

const getOrder = (id: string) => get<Order>(`/api/orders/${id}`);
const waitOrder = (id: string, ok: (o: Order) => boolean, what: string, timeoutMs = 20_000) =>
  poll(`order ${id.slice(0, 8)} ${what}`, () => getOrder(id), ok, timeoutMs);

async function stockOf(sku: string): Promise<number> {
  const products = await get<{ sku: string; stock: number }[]>('/api/products');
  const p = products.find((x) => x.sku === sku);
  if (!p) throw new Error(`unknown sku ${sku}`);
  return p.stock;
}

async function paymentOf(orderId: string) {
  const rows = await get<{ orderId: string; status: string; attempts: number }[]>('/api/payments');
  return rows.find((r) => r.orderId === orderId);
}

async function notificationsOf(orderId: string) {
  const rows = await get<{ orderId: string; kind: string; message: string }[]>('/api/notifications');
  return rows.filter((r) => r.orderId === orderId);
}

// ---- checks --------------------------------------------------------------------------------

interface Check {
  scenario: string;
  name: string;
  ok: boolean;
  detail: string;
}
const results: Check[] = [];

function check(scenario: string, name: string, ok: boolean, detail = ''): boolean {
  results.push({ scenario, name, ok, detail });
  step(`${ok ? green('PASS') : red('FAIL')} [${scenario}] ${name}${detail ? dim(` (${detail})`) : ''}`);
  return ok;
}

async function guarded(scenario: string, fn: () => Promise<void>): Promise<void> {
  try {
    await fn();
  } catch (err) {
    const last = (err as any).last;
    check(scenario, 'scenario completed', false, `${(err as Error).message}${last ? `; last=${JSON.stringify(last).slice(0, 300)}` : ''}`);
  }
}

// ---- setup ---------------------------------------------------------------------------------

/** Create the isolated E2E databases if needed; fall back to the shared ones without CREATEDB. */
async function ensureDatabases(): Promise<void> {
  if (!DB_PREFIX) return;
  if (!/^[a-z0-9_]+$/.test(DB_PREFIX)) throw new Error(`E2E_DB_PREFIX must match [a-z0-9_]+`);
  const admin = new pg.Client({ connectionString: `${PG_BASE}/postgres` });
  await admin.connect();
  try {
    const { rows } = await admin.query<{ datname: string }>('SELECT datname FROM pg_database');
    const existing = new Set(rows.map((r) => r.datname));
    for (const db of DB_NAMES) {
      const name = `${DB_PREFIX}${db}`;
      if (existing.has(name)) continue;
      await admin.query(`CREATE DATABASE "${name}"`);
      step(`created database ${name}`);
    }
  } catch (err) {
    step(red(`cannot create isolated E2E databases (${(err as Error).message}); falling back to the shared ones`));
    DB_PREFIX = '';
  } finally {
    await admin.end();
  }
}

async function resetDatabases(): Promise<void> {
  for (const db of DB_NAMES.map((d) => `${DB_PREFIX}${d}`)) {
    const client = new pg.Client({ connectionString: `${PG_BASE}/${db}` });
    await client.connect();
    try {
      const { rows } = await client.query<{ tablename: string }>(`SELECT tablename FROM pg_tables WHERE schemaname = 'public'`);
      if (rows.length > 0) {
        await client.query(`DROP TABLE IF EXISTS ${rows.map((r) => `"${r.tablename}"`).join(', ')} CASCADE`);
      }
      step(`reset database ${db} (${rows.length} table(s) dropped)`);
    } finally {
      await client.end();
    }
  }
}

async function waitHealthy(): Promise<void> {
  await Promise.all(
    SERVICES.map((s) =>
      poll(`${s.name} /health`, () => http('GET', `http://localhost:${s.port}/health`), (r) => r.status === 200, 45_000, 300).then(() =>
        step(`${s.name} healthy on :${s.port}`),
      ),
    ),
  );
  await poll('gateway /api/health ok (all services + kafka up)', () => get('/api/health'), (h: any) => h.status === 'ok', 30_000, 500);
  step('gateway reports every service and kafka up');
}

/** Wait until every consumer group has a stable generation (dev-kafka only). */
async function waitGroupsStable(b: DevKafkaBroker): Promise<void> {
  const expected = ['order-service', 'inventory-service', 'payment-service', 'notification-service'];
  await poll(
    'consumer groups stable',
    async () => {
      const groups = b.coordinator.list().map((g) => g.groupId);
      const monitors = groups.filter((g) => g.startsWith('gateway-monitor-'));
      const all = [...expected, ...monitors];
      const states = all.map((g) => b.coordinator.describe(g));
      return { all, monitors, stable: states.every((s) => s.state === 'Stable' && s.members.length > 0) };
    },
    (v) => v.stable && v.monitors.length === 2,
    45_000,
    300,
  );
  step('all consumer groups stable (4 services + 2 gateway monitors)');
}

// ---- scenarios ---------------------------------------------------------------------------

async function scenarioApprove(base: Map<string, number>): Promise<string | null> {
  const S = 'APPROVE';
  let orderId: string | null = null;
  await guarded(S, async () => {
    const o = await placeOrder('e2e-approve', 'KB-001', 2, 'APPROVE');
    orderId = o.id;
    check(S, 'accepted as PENDING (202)', o.status === 'PENDING', `id=${o.id.slice(0, 8)}`);
    const done = await waitOrder(o.id, (x) => TERMINAL.has(x.status), 'terminal');
    check(S, 'order CONFIRMED', done.status === 'CONFIRMED', `status=${done.status} payment=${done.paymentStatus}`);
    check(S, 'total = 2 x 59,000', done.totalAmount === 118_000, `total=${done.totalAmount}`);
    const stock = await stockOf('KB-001');
    check(S, 'stock decreased by 2', stock === base.get('KB-001')! - 2, `KB-001 ${base.get('KB-001')} -> ${stock}`);
    const pay = await paymentOf(o.id);
    check(S, 'payment APPROVED', pay?.status === 'APPROVED', `payment=${pay?.status}`);
    const notes = await poll('confirmation notification', () => notificationsOf(o.id), (n) => n.some((x) => x.kind === 'ORDER_CONFIRMED'), 10_000);
    check(S, 'ORDER_CONFIRMED notification stored', true, notes.find((n) => n.kind === 'ORDER_CONFIRMED')!.message.slice(0, 60));
    const hist = (done.history ?? []).map((h) => h.toStatus);
    check(S, 'saga log PENDING -> AWAITING_PAYMENT -> CONFIRMED', ['PENDING', 'AWAITING_PAYMENT', 'CONFIRMED'].every((s) => hist.includes(s)), hist.join(' > '));
  });
  return orderId;
}

async function scenarioOutOfStock(base: Map<string, number>): Promise<void> {
  const S = 'OUT_OF_STOCK';
  await guarded(S, async () => {
    const o = await placeOrder('e2e-oos', 'LT-008', 5, 'APPROVE');
    const done = await waitOrder(o.id, (x) => TERMINAL.has(x.status), 'terminal');
    check(S, 'order CANCELLED', done.status === 'CANCELLED', `status=${done.status} reason=${done.cancelReason}`);
    check(S, 'reservation REJECTED (out of stock)', done.inventoryStatus === 'REJECTED' && /OUT_OF_STOCK/.test(done.cancelReason ?? ''), `inventory=${done.inventoryStatus}`);
    const stock = await stockOf('LT-008');
    check(S, 'stock untouched', stock === base.get('LT-008'), `LT-008 ${base.get('LT-008')} -> ${stock}`);
    check(S, 'no payment attempted', (await paymentOf(o.id)) === undefined && done.paymentStatus === 'NONE', `payment=${done.paymentStatus}`);
    await poll('cancel notification', () => notificationsOf(o.id), (n) => n.some((x) => x.kind === 'ORDER_CANCELLED'), 10_000);
    check(S, 'ORDER_CANCELLED notification stored', true);
  });
}

async function scenarioDecline(base: Map<string, number>): Promise<void> {
  const S = 'DECLINE';
  await guarded(S, async () => {
    const o = await placeOrder('e2e-decline', 'MS-002', 1, 'DECLINE');
    const done = await waitOrder(o.id, (x) => TERMINAL.has(x.status), 'terminal');
    check(S, 'order CANCELLED', done.status === 'CANCELLED', `status=${done.status} reason=${done.cancelReason}`);
    check(S, 'payment DECLINED, stock RELEASED', done.paymentStatus === 'DECLINED' && done.inventoryStatus === 'RELEASED', `payment=${done.paymentStatus} inventory=${done.inventoryStatus}`);
    const stock = await stockOf('MS-002');
    check(S, 'stock restored', stock === base.get('MS-002'), `MS-002 ${base.get('MS-002')} -> ${stock}`);
    const pay = await paymentOf(o.id);
    check(S, 'payment row DECLINED', pay?.status === 'DECLINED', `payment=${pay?.status}`);
  });
}

async function scenarioFlaky(base: Map<string, number>): Promise<void> {
  const S = 'FLAKY';
  await guarded(S, async () => {
    const o = await placeOrder('e2e-flaky', 'HB-005', 1, 'FLAKY');
    const done = await waitOrder(o.id, (x) => TERMINAL.has(x.status), 'terminal');
    check(S, 'order CONFIRMED after retries', done.status === 'CONFIRMED', `status=${done.status}`);
    const pay = await paymentOf(o.id);
    check(S, 'payment APPROVED on attempt 3', pay?.status === 'APPROVED' && Number(pay?.attempts) === 3, `status=${pay?.status} attempts=${pay?.attempts}`);
    const stock = await stockOf('HB-005');
    check(S, 'stock decreased by 1', stock === base.get('HB-005')! - 1, `HB-005 ${base.get('HB-005')} -> ${stock}`);
  });
}

async function scenarioPoison(base: Map<string, number>): Promise<void> {
  const S = 'POISON';
  await guarded(S, async () => {
    const o = await placeOrder('e2e-poison', 'WC-006', 1, 'POISON');
    const dlt = await poll(
      'DLT entry',
      () => get<any[]>('/api/dlt'),
      (rows) => rows.some((r) => r.correlationId === o.id),
      15_000,
    );
    const rec = dlt.find((r) => r.correlationId === o.id);
    check(S, 'ProcessPayment parked in payment.commands.DLT', rec?.topic === 'payment.commands.DLT' && rec?.originalTopic === 'payment.commands', `${rec?.topic} error="${String(rec?.error).slice(0, 50)}"`);
    const t0 = Date.now();
    const after = await waitOrder(o.id, (x) => x.status !== 'PENDING' && x.status !== 'AWAITING_PAYMENT', 'timeout', SAGA_TIMEOUT_MS + 15_000);
    check(S, 'saga timed out', /timed out/i.test(after.cancelReason ?? ''), `reason=${after.cancelReason} after ~${Math.round((Date.now() - t0) / 1000)}s more`);
    const released = await waitOrder(o.id, (x) => x.inventoryStatus === 'RELEASED', 'stock released', 10_000);
    const stock = await stockOf('WC-006');
    check(S, 'reserved stock released', stock === base.get('WC-006'), `WC-006 ${base.get('WC-006')} -> ${stock}`);
    // A poisoned ProcessPayment never answers. After a second timeout the saga
    // sends CompensationTimeout: RefundPayment voids the never-charged payment
    // (PaymentFailed VOIDED) and the order completes as CANCELLED.
    const final = await waitOrder(o.id, (x) => x.status === 'CANCELLED', 'compensation finished', SAGA_TIMEOUT_MS * 2 + 15_000);
    check(S, 'order CANCELLED after compensation timeout', final.status === 'CANCELLED' && final.inventoryStatus === 'RELEASED' && released.inventoryStatus === 'RELEASED', `status=${final.status} payment=${final.paymentStatus} inventory=${final.inventoryStatus}`);
  });
}

async function scenarioUserCancel(base: Map<string, number>): Promise<void> {
  const S = 'USER_CANCEL';
  await guarded(S, async () => {
    const o = await placeOrder('e2e-cancel', 'DS-007', 1, 'APPROVE');
    const confirmed = await waitOrder(o.id, (x) => TERMINAL.has(x.status), 'confirmed');
    check(S, 'order CONFIRMED first', confirmed.status === 'CONFIRMED', `status=${confirmed.status}`);
    const res = await http<Order>('POST', `${GW}/api/orders/${o.id}/cancel`, { reason: 'e2e: customer changed mind' });
    check(S, 'cancel accepted (202)', res.status === 202, `http ${res.status} status=${res.data?.status}`);
    const done = await waitOrder(o.id, (x) => x.status === 'CANCELLED', 'cancelled');
    check(S, 'order CANCELLED', done.status === 'CANCELLED', `reason=${done.cancelReason}`);
    check(S, 'payment REFUNDED, stock RELEASED', done.paymentStatus === 'REFUNDED' && done.inventoryStatus === 'RELEASED', `payment=${done.paymentStatus} inventory=${done.inventoryStatus}`);
    const pay = await paymentOf(o.id);
    check(S, 'payment row REFUNDED', pay?.status === 'REFUNDED', `payment=${pay?.status}`);
    const stock = await stockOf('DS-007');
    check(S, 'stock restored', stock === base.get('DS-007'), `DS-007 ${base.get('DS-007')} -> ${stock}`);
    const again = await http('POST', `${GW}/api/orders/${o.id}/cancel`, {});
    check(S, 'second cancel rejected (409)', again.status === 409, `http ${again.status}`);
  });
}

/**
 * README flow 4: payment-service is down, the saga times out and releases stock;
 * when payment-service comes back it resumes from its committed offset, charges
 * the late ProcessPayment, and the saga refunds it automatically.
 */
async function scenarioLatePayment(kafkaBrokers: string): Promise<void> {
  const S = 'LATE_PAYMENT';
  await guarded(S, async () => {
    const before = await stockOf('HP-004');
    await stopService('payment-service');
    check(S, 'payment-service stopped', !children.has('payment-service'));
    const o = await placeOrder('e2e-late', 'HP-004', 1, 'APPROVE');
    const timedOut = await waitOrder(o.id, (x) => x.status === 'CANCELLING' && x.inventoryStatus === 'RELEASED', 'timed out + released', SAGA_TIMEOUT_MS + 15_000);
    check(S, 'saga timed out while payment was down', /timed out/i.test(timedOut.cancelReason ?? ''), `status=${timedOut.status} payment=${timedOut.paymentStatus}`);
    startService(SERVICES.find((x) => x.name === 'payment-service')!, kafkaBrokers);
    const port = portOf('payment-service');
    await poll('payment-service healthy again', () => http('GET', `http://localhost:${port}/health`), (r) => r.status === 200, 30_000, 300);
    check(S, 'payment-service restarted', true);
    const done = await waitOrder(o.id, (x) => x.status === 'CANCELLED', 'cancelled after late payment', 30_000);
    check(S, 'late payment refunded, order CANCELLED', done.paymentStatus === 'REFUNDED', `payment=${done.paymentStatus}`);
    const pay = await paymentOf(o.id);
    check(S, 'payment row REFUNDED', pay?.status === 'REFUNDED', `payment=${pay?.status}`);
    check(S, 'saga log shows the late payment', (done.history ?? []).some((h) => h.eventType === 'PaymentCompleted' && h.toStatus === 'CANCELLING'));
    const stock = await stockOf('HP-004');
    check(S, 'stock restored', stock === before, `HP-004 ${before} -> ${stock}`);
  });
}

async function checkEventStream(approveId: string | null): Promise<void> {
  const S = 'EVENTS';
  await guarded(S, async () => {
    if (!approveId) throw new Error('APPROVE order missing');
    const expected: [string, string][] = [
      ['order.events', 'OrderCreated'],
      ['inventory.commands', 'ReserveInventory'],
      ['inventory.events', 'InventoryReserved'],
      ['payment.commands', 'ProcessPayment'],
      ['payment.events', 'PaymentCompleted'],
      ['order.events', 'OrderConfirmed'],
    ];
    const events = await poll(
      'all saga events in /api/events/recent',
      () => get<any[]>('/api/events/recent'),
      (rows) => expected.every(([t, e]) => rows.some((r) => r.correlationId === approveId && r.topic === t && r.eventType === e)),
      10_000,
    );
    const mine = events.filter((r) => r.correlationId === approveId);
    check(S, 'gateway saw the full APPROVE saga on the right topics', true, mine.map((r) => r.eventType).join(' > '));
    const partitions = new Set(mine.map((r) => r.partition));
    check(S, 'one partition per order key (orderId)', partitions.size === 1 && mine.every((r) => r.key === approveId), `partitions=${[...partitions]}`);
    const cause = mine.find((r) => r.eventType === 'PaymentCompleted');
    check(S, 'envelopes carry source/correlation headers', cause?.headers?.source === 'payment-service' && cause?.headers?.correlationId === approveId, `source=${cause?.headers?.source}`);
  });
}

// ---- main ----------------------------------------------------------------------------------

async function main(): Promise<number> {
  console.log(bold('Kafka order system: live end-to-end run'));
  console.log(dim(`logs: ${LOG_DIR}`));

  if (process.env.E2E_SKIP_BUILD !== '1') {
    const b = spawnSync(process.execPath, ['scripts/build.mjs'], { cwd: ROOT, stdio: 'inherit' });
    if (b.status !== 0) throw new Error('service build failed');
  }

  if (process.env.E2E_FIXED_PORTS === '1') {
    for (const s of SERVICES) {
      if (!(await portFree(s.port))) throw new Error(`port ${s.port} (${s.name}) is already in use; stop whatever is running there`);
    }
  } else {
    for (const s of SERVICES) s.port = await freePort();
  }
  GW = `http://localhost:${portOf('gateway')}`;
  step(`ports: ${SERVICES.map((s) => `${s.name}=${s.port}`).join(' ')}`);

  await ensureDatabases();
  step(`databases: ${DB_NAMES.map((d) => DB_PREFIX + d).join(', ')}`);
  if (process.env.E2E_KEEP_DB !== '1') await resetDatabases();

  let kafkaBrokers = process.env.E2E_KAFKA;
  if (!kafkaBrokers) {
    broker = await new DevKafkaBroker({
      port: Number(process.env.E2E_KAFKA_PORT ?? 0),
      logLevel: (process.env.E2E_BROKER_LOG as LogLevel | undefined) ?? 'warn',
    }).start();
    kafkaBrokers = broker.brokerAddress;
    step(`dev-kafka (in-memory test double) listening at ${kafkaBrokers}`);
  } else {
    step(`using external Kafka at ${kafkaBrokers}`);
  }

  // Order service first so its migrations/topics exist before the others race.
  for (const s of SERVICES) startService(s, kafkaBrokers);
  step(`started ${SERVICES.length} services`);

  await waitHealthy();
  if (broker) await waitGroupsStable(broker);

  // Warm-up: proves the whole pipeline (incl. the gateway monitor) is live.
  const warm = await placeOrder('e2e-warmup', 'MN-003', 1, 'APPROVE');
  await waitOrder(warm.id, (x) => x.status === 'CONFIRMED', 'warm-up confirmed', 30_000);
  await poll('warm-up events visible in gateway', () => get<any[]>('/api/events/recent'), (rows) => rows.some((r) => r.correlationId === warm.id && r.eventType === 'OrderConfirmed'), 15_000);
  step('warm-up order confirmed and visible on the event stream');

  const base = new Map<string, number>();
  for (const p of await get<{ sku: string; stock: number }[]>('/api/products')) base.set(p.sku, p.stock);

  const started = Date.now();
  const [approveId] = await Promise.all([
    scenarioApprove(base),
    scenarioOutOfStock(base),
    scenarioDecline(base),
    scenarioFlaky(base),
    scenarioPoison(base),
    scenarioUserCancel(base),
  ]);
  await checkEventStream(approveId);
  await scenarioLatePayment(kafkaBrokers);
  step(`scenarios finished in ${((Date.now() - started) / 1000).toFixed(1)}s`);

  // A child that died mid-run is a failure even if its checks happened to pass.
  for (const s of SERVICES) check('PROCESSES', `${s.name} still running`, children.has(s.name));

  return report();
}

const ORDER = ['APPROVE', 'OUT_OF_STOCK', 'DECLINE', 'FLAKY', 'POISON', 'USER_CANCEL', 'EVENTS', 'LATE_PAYMENT', 'PROCESSES'];

function report(): number {
  const rank = (s: string) => (ORDER.includes(s) ? ORDER.indexOf(s) : ORDER.length);
  results.sort((a, b) => rank(a.scenario) - rank(b.scenario)); // stable: keeps check order within a scenario
  const failed = results.filter((r) => !r.ok);
  const w1 = Math.max(...results.map((r) => r.scenario.length), 8);
  const w2 = Math.max(...results.map((r) => r.name.length), 5);
  const line = `+-${'-'.repeat(w1)}-+-${'-'.repeat(w2)}-+------+`;
  console.log(`\n${line}\n| ${'SCENARIO'.padEnd(w1)} | ${'CHECK'.padEnd(w2)} | RES  |\n${line}`);
  for (const r of results) {
    console.log(`| ${r.scenario.padEnd(w1)} | ${r.name.padEnd(w2)} | ${r.ok ? green('PASS') : red('FAIL')} |`);
  }
  console.log(line);
  const summary = `${results.length - failed.length}/${results.length} checks passed`;
  console.log(failed.length === 0 ? green(bold(`ALL PASSED: ${summary}`)) : red(bold(`FAILED: ${summary}`)));
  if (failed.length > 0) {
    for (const f of failed) console.log(red(`  - [${f.scenario}] ${f.name}: ${f.detail}`));
    for (const s of SERVICES) {
      console.log(dim(`\n--- last lines of ${s.name}.log ---\n${tail(path.join(LOG_DIR, `${s.name}.log`))}`));
    }
  }
  console.log(dim(`service logs: ${LOG_DIR}`));
  return failed.length === 0 ? 0 : 1;
}

let code = 1;
try {
  code = await main();
} catch (err) {
  console.error(red(`E2E aborted: ${(err as Error).stack ?? err}`));
  if (results.length > 0) report();
  for (const s of SERVICES) console.error(dim(`\n--- last lines of ${s.name}.log ---\n${tail(path.join(LOG_DIR, `${s.name}.log`))}`));
  code = 1;
} finally {
  await stopAll();
}
process.exit(code);
