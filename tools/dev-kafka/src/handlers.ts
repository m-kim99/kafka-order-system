/**
 * Request handlers for dev-kafka: decode a request body, act on the log store /
 * group coordinator, encode the response body. Encodings mirror kafkajs 2.2.4's
 * protocol/requests/<api>/vN/{request,response}.js for the versions advertised
 * in protocol.ts.
 *
 * Test double for CI/dev only: single node (id 0), in-memory, no persistence,
 * no replication, no transactions, no compression handling (batches are opaque).
 */
import { Reader, Writer, type RequestHeader } from './codec.js';
import { GroupCoordinator } from './group-coordinator.js';
import { InvalidRecordError, LogStore, TOPIC_NAME_RE } from './log-store.js';
import { ApiKey, ErrorCode, SUPPORTED_VERSIONS } from './protocol.js';

export const NODE_ID = 0;

export interface BrokerContext {
  store: LogStore;
  coordinator: GroupCoordinator;
  /** Advertised address returned in Metadata / FindCoordinator. */
  advertisedHost: string;
  advertisedPort: number;
  /** Aborts long-polls on shutdown. */
  closing: AbortSignal;
  nextProducerId: () => number;
  log: (level: 'debug' | 'info' | 'warn', msg: string) => void;
}

export interface ConnInfo {
  clientHost: string;
}

/** Returns the response body, or null when no response must be sent (acks=0). */
export type Handler = (r: Reader, h: RequestHeader, ctx: BrokerContext, conn: ConnInfo) => Promise<Buffer | null> | Buffer | null;

// ---- ApiVersions ------------------------------------------------------------------------

function apiVersions(_r: Reader, h: RequestHeader): Buffer {
  const w = new Writer();
  const [min, max] = SUPPORTED_VERSIONS[ApiKey.ApiVersions]!;
  const supported = h.apiVersion >= min && h.apiVersion <= max;
  w.int16(supported ? ErrorCode.NONE : ErrorCode.UNSUPPORTED_VERSION);
  const entries = Object.entries(SUPPORTED_VERSIONS).map(([k, v]) => [Number(k), v[0], v[1]] as const);
  w.array(entries, (w, [key, lo, hi]) => w.int16(key).int16(lo).int16(hi));
  // An unsupported version is answered in v0 format, as real brokers do.
  if (supported && h.apiVersion >= 1) w.int32(0);
  return w.toBuffer();
}

// ---- Metadata ----------------------------------------------------------------------------

function metadata(r: Reader, h: RequestHeader, ctx: BrokerContext): Buffer {
  const requested = r.array((r) => r.str());
  const all = requested === null || (h.apiVersion === 0 && requested.length === 0);
  const names = all ? ctx.store.names() : requested;

  const w = new Writer();
  w.array([NODE_ID], (w, id) => {
    w.int32(id).string(ctx.advertisedHost).int32(ctx.advertisedPort);
    if (h.apiVersion >= 1) w.string(null); // rack
  });
  if (h.apiVersion >= 1) w.int32(NODE_ID); // controller id

  w.array(names, (w, name) => {
    if (!ctx.store.has(name)) {
      if (!TOPIC_NAME_RE.test(name)) {
        w.int16(ErrorCode.INVALID_TOPIC_EXCEPTION).string(name);
        if (h.apiVersion >= 1) w.bool(false);
        w.array([], () => undefined);
        return;
      }
      ctx.store.create(name); // auto.create.topics.enable=true
      ctx.log('info', `auto-created topic ${name} (${ctx.store.get(name)!.partitions.length} partitions)`);
    }
    const topic = ctx.store.get(name)!;
    w.int16(ErrorCode.NONE).string(name);
    if (h.apiVersion >= 1) w.bool(false); // is_internal
    w.array(topic.partitions.map((_, i) => i), (w, id) => {
      w.int16(ErrorCode.NONE).int32(id).int32(NODE_ID);
      w.array([NODE_ID], (w, n) => w.int32(n)); // replicas
      w.array([NODE_ID], (w, n) => w.int32(n)); // isr
    });
  });
  return w.toBuffer();
}

// ---- Produce v3 --------------------------------------------------------------------------

function produce(r: Reader, _h: RequestHeader, ctx: BrokerContext): Buffer | null {
  r.string(); // transactional_id (transactions are not supported; ignored)
  const acks = r.int16();
  r.int32(); // timeout
  const topics = r.array((r) => ({
    name: r.str(),
    partitions: r.array((r) => ({ partition: r.int32(), records: r.bytes() })) ?? [],
  })) ?? [];

  const touched = new Set<string>();
  const results = topics.map((t) => ({
    name: t.name,
    partitions: t.partitions.map((p) => {
      const topic = ctx.store.get(t.name);
      const part = topic?.partitions[p.partition];
      if (!part) return { partition: p.partition, errorCode: ErrorCode.UNKNOWN_TOPIC_OR_PARTITION, baseOffset: -1 };
      if (!p.records || p.records.length === 0) return { partition: p.partition, errorCode: ErrorCode.CORRUPT_MESSAGE, baseOffset: -1 };
      try {
        const baseOffset = part.append(p.records);
        touched.add(t.name);
        return { partition: p.partition, errorCode: ErrorCode.NONE, baseOffset };
      } catch (err) {
        if (!(err instanceof InvalidRecordError)) throw err;
        ctx.log('warn', `rejected produce to ${t.name}[${p.partition}]: ${err.message}`);
        return { partition: p.partition, errorCode: ErrorCode.CORRUPT_MESSAGE, baseOffset: -1 };
      }
    }),
  }));
  for (const t of touched) ctx.store.notifyAppend(t);
  if (acks === 0) return null;

  const w = new Writer();
  w.array(results, (w, t) => {
    w.string(t.name);
    w.array(t.partitions, (w, p) => w.int32(p.partition).int16(p.errorCode).int64(p.baseOffset).int64(-1));
  });
  w.int32(0); // throttle_time_ms
  return w.toBuffer();
}

// ---- Fetch v4 (with long-poll) -----------------------------------------------------------

interface FetchPartitionReq {
  partition: number;
  fetchOffset: number;
  maxBytes: number;
}

async function fetch(r: Reader, _h: RequestHeader, ctx: BrokerContext): Promise<Buffer> {
  r.int32(); // replica_id
  const maxWaitTime = Math.max(0, r.int32());
  const minBytes = r.int32();
  const maxBytes = r.int32();
  r.int8(); // isolation_level: everything is "committed" here, no transactions
  const topics = r.array((r) => ({
    name: r.str(),
    partitions: r.array((r): FetchPartitionReq => ({ partition: r.int32(), fetchOffset: r.int64(), maxBytes: r.int32() })) ?? [],
  })) ?? [];

  const deadline = Date.now() + maxWaitTime;
  const wanted = new Set(topics.map((t) => t.name));

  for (;;) {
    const { body, bytes, hasError } = collectFetch(topics, maxBytes, ctx);
    if (hasError || bytes >= Math.max(1, minBytes) || Date.now() >= deadline || ctx.closing.aborted) return body;
    await waitForAppend(ctx, wanted, deadline - Date.now());
  }
}

function collectFetch(
  topics: { name: string; partitions: FetchPartitionReq[] }[],
  maxBytes: number,
  ctx: BrokerContext,
): { body: Buffer; bytes: number; hasError: boolean } {
  let total = 0;
  let hasError = false;
  const w = new Writer();
  w.int32(0); // throttle_time_ms
  w.array(topics, (w, t) => {
    w.string(t.name);
    w.array(t.partitions, (w, p) => {
      const part = ctx.store.get(t.name)?.partitions[p.partition];
      let errorCode: number = ErrorCode.NONE;
      let batches: Buffer[] = [];
      if (!part) {
        errorCode = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION;
      } else if (p.fetchOffset < part.logStartOffset || p.fetchOffset > part.logEndOffset) {
        errorCode = ErrorCode.OFFSET_OUT_OF_RANGE;
      } else {
        const budget = Math.max(0, Math.min(p.maxBytes, maxBytes - total));
        batches = part.read(p.fetchOffset, budget, total === 0);
      }
      if (errorCode !== ErrorCode.NONE) hasError = true;
      const size = batches.reduce((n, b) => n + b.length, 0);
      total += size;
      const hw = part?.logEndOffset ?? -1;
      w.int32(p.partition).int16(errorCode).int64(hw).int64(hw); // high_watermark, last_stable_offset
      w.array([], () => undefined); // aborted_transactions
      w.int32(size);
      for (const b of batches) w.raw(b);
    });
  });
  return { body: w.toBuffer(), bytes: total, hasError };
}

function waitForAppend(ctx: BrokerContext, topics: Set<string>, ms: number): Promise<void> {
  return new Promise((resolve) => {
    const done = () => {
      clearTimeout(timer);
      ctx.store.off('append', onAppend);
      ctx.closing.removeEventListener('abort', done);
      resolve();
    };
    const onAppend = (topic: string) => {
      if (topics.has(topic)) done();
    };
    const timer = setTimeout(done, Math.max(0, ms));
    ctx.store.on('append', onAppend);
    ctx.closing.addEventListener('abort', done);
  });
}

// ---- ListOffsets v1 ----------------------------------------------------------------------

function listOffsets(r: Reader, _h: RequestHeader, ctx: BrokerContext): Buffer {
  r.int32(); // replica_id
  const topics = r.array((r) => ({
    name: r.str(),
    partitions: r.array((r) => ({ partition: r.int32(), timestamp: r.int64() })) ?? [],
  })) ?? [];
  const w = new Writer();
  w.array(topics, (w, t) => {
    w.string(t.name);
    w.array(t.partitions, (w, p) => {
      const part = ctx.store.get(t.name)?.partitions[p.partition];
      if (!part) {
        w.int32(p.partition).int16(ErrorCode.UNKNOWN_TOPIC_OR_PARTITION).int64(-1).int64(-1);
        return;
      }
      const offset =
        p.timestamp === -2 ? part.logStartOffset : p.timestamp === -1 ? part.logEndOffset : part.offsetForTimestamp(p.timestamp);
      w.int32(p.partition).int16(ErrorCode.NONE).int64(-1).int64(offset);
    });
  });
  return w.toBuffer();
}

// ---- Group coordination ----------------------------------------------------------------

function findCoordinator(r: Reader, _h: RequestHeader, ctx: BrokerContext): Buffer {
  r.str(); // group id: this node coordinates every group
  return new Writer().int16(ErrorCode.NONE).int32(NODE_ID).string(ctx.advertisedHost).int32(ctx.advertisedPort).toBuffer();
}

async function joinGroup(r: Reader, h: RequestHeader, ctx: BrokerContext, conn: ConnInfo): Promise<Buffer> {
  const groupId = r.str();
  const sessionTimeout = r.int32();
  const rebalanceTimeout = h.apiVersion >= 1 ? r.int32() : sessionTimeout;
  const memberId = r.str();
  const protocolType = r.str();
  const protocols = (r.array((r) => ({ name: r.str(), metadata: Buffer.from(r.bytes() ?? Buffer.alloc(0)) })) ?? []);
  const res = await ctx.coordinator.join({
    groupId,
    sessionTimeout,
    rebalanceTimeout,
    memberId,
    clientId: h.clientId ?? '',
    clientHost: conn.clientHost,
    protocolType,
    protocols,
  });
  const w = new Writer();
  w.int16(res.errorCode).int32(res.generationId).string(res.protocol).string(res.leaderId).string(res.memberId);
  w.array(res.members, (w, m) => w.string(m.memberId).bytes(m.metadata));
  return w.toBuffer();
}

async function syncGroup(r: Reader, _h: RequestHeader, ctx: BrokerContext): Promise<Buffer> {
  const groupId = r.str();
  const generationId = r.int32();
  const memberId = r.str();
  const assignments = r.array((r) => ({ memberId: r.str(), assignment: Buffer.from(r.bytes() ?? Buffer.alloc(0)) })) ?? [];
  const res = await ctx.coordinator.sync(groupId, generationId, memberId, assignments);
  return new Writer().int16(res.errorCode).bytes(res.assignment).toBuffer();
}

function heartbeat(r: Reader, _h: RequestHeader, ctx: BrokerContext): Buffer {
  const groupId = r.str();
  const generationId = r.int32();
  const memberId = r.str();
  return new Writer().int16(ctx.coordinator.heartbeat(groupId, generationId, memberId)).toBuffer();
}

function leaveGroup(r: Reader, _h: RequestHeader, ctx: BrokerContext): Buffer {
  const groupId = r.str();
  const memberId = r.str();
  return new Writer().int16(ctx.coordinator.leave(groupId, memberId)).toBuffer();
}

function offsetCommit(r: Reader, _h: RequestHeader, ctx: BrokerContext): Buffer {
  const groupId = r.str();
  const generationId = r.int32();
  const memberId = r.str();
  r.int64(); // retention_time
  const topics = r.array((r) => ({
    name: r.str(),
    partitions: r.array((r) => ({ partition: r.int32(), offset: r.int64(), metadata: r.string() })) ?? [],
  })) ?? [];
  const groupError = ctx.coordinator.checkCommit(groupId, generationId, memberId);
  const w = new Writer();
  w.array(topics, (w, t) => {
    w.string(t.name);
    w.array(t.partitions, (w, p) => {
      let errorCode: number = groupError;
      if (errorCode === ErrorCode.NONE && !ctx.store.get(t.name)?.partitions[p.partition]) {
        errorCode = ErrorCode.UNKNOWN_TOPIC_OR_PARTITION;
      }
      if (errorCode === ErrorCode.NONE) ctx.coordinator.commit(groupId, t.name, p.partition, p.offset, p.metadata);
      w.int32(p.partition).int16(errorCode);
    });
  });
  return w.toBuffer();
}

function offsetFetch(r: Reader, _h: RequestHeader, ctx: BrokerContext): Buffer {
  const groupId = r.str();
  const topics = r.array((r) => ({ name: r.str(), partitions: r.array((r) => r.int32()) ?? [] })) ?? [];
  const w = new Writer();
  w.array(topics, (w, t) => {
    w.string(t.name);
    w.array(t.partitions, (w, partition) => {
      const c = ctx.coordinator.fetchOffset(groupId, t.name, partition);
      w.int32(partition).int64(c.offset).string(c.metadata).int16(ErrorCode.NONE);
    });
  });
  return w.toBuffer();
}

function describeGroups(r: Reader, _h: RequestHeader, ctx: BrokerContext): Buffer {
  const ids = r.array((r) => r.str()) ?? [];
  const w = new Writer();
  w.array(ids, (w, id) => {
    const d = ctx.coordinator.describe(id);
    w.int16(d.errorCode).string(id).string(d.state).string(d.protocolType).string(d.protocol);
    w.array(d.members, (w, m) =>
      w.string(m.memberId).string(m.clientId).string(m.clientHost).bytes(m.metadata).bytes(m.assignment),
    );
  });
  return w.toBuffer();
}

function listGroups(_r: Reader, _h: RequestHeader, ctx: BrokerContext): Buffer {
  const w = new Writer();
  w.int16(ErrorCode.NONE);
  w.array(ctx.coordinator.list(), (w, g) => w.string(g.groupId).string(g.protocolType));
  return w.toBuffer();
}

// ---- Admin / producer id ---------------------------------------------------------------

function createTopics(r: Reader, _h: RequestHeader, ctx: BrokerContext): Buffer {
  const topics = r.array((r) => {
    const name = r.str();
    const numPartitions = r.int32();
    r.int16(); // replication_factor: always 1 here
    r.array((r) => ({ partition: r.int32(), replicas: r.array((r) => r.int32()) })); // replica_assignment
    r.array((r) => ({ name: r.str(), value: r.string() })); // config_entries (ignored)
    return { name, numPartitions };
  }) ?? [];
  r.int32(); // timeout
  const w = new Writer();
  w.array(topics, (w, t) => {
    let errorCode: number = ErrorCode.NONE;
    if (!TOPIC_NAME_RE.test(t.name)) errorCode = ErrorCode.INVALID_TOPIC_EXCEPTION;
    else if (t.numPartitions === 0 || t.numPartitions < -1) errorCode = ErrorCode.INVALID_PARTITIONS;
    else if (!ctx.store.create(t.name, t.numPartitions)) errorCode = ErrorCode.TOPIC_ALREADY_EXISTS;
    else ctx.log('info', `created topic ${t.name} (${ctx.store.get(t.name)!.partitions.length} partitions)`);
    w.string(t.name).int16(errorCode);
  });
  return w.toBuffer();
}

function deleteTopics(r: Reader, _h: RequestHeader, ctx: BrokerContext): Buffer {
  const names = r.array((r) => r.str()) ?? [];
  r.int32(); // timeout
  const w = new Writer();
  w.array(names, (w, name) => w.string(name).int16(ctx.store.delete(name) ? ErrorCode.NONE : ErrorCode.UNKNOWN_TOPIC_OR_PARTITION));
  return w.toBuffer();
}

function initProducerId(r: Reader, _h: RequestHeader, ctx: BrokerContext): Buffer {
  r.string(); // transactional_id
  r.int32(); // transaction_timeout_ms
  // Idempotence is accepted but not enforced: sequences are not checked.
  return new Writer().int32(0).int16(ErrorCode.NONE).int64(ctx.nextProducerId()).int16(0).toBuffer();
}

export const HANDLERS: Record<number, Handler> = {
  [ApiKey.ApiVersions]: apiVersions,
  [ApiKey.Metadata]: metadata,
  [ApiKey.Produce]: produce,
  [ApiKey.Fetch]: fetch,
  [ApiKey.ListOffsets]: listOffsets,
  [ApiKey.FindCoordinator]: findCoordinator,
  [ApiKey.JoinGroup]: joinGroup,
  [ApiKey.SyncGroup]: syncGroup,
  [ApiKey.Heartbeat]: heartbeat,
  [ApiKey.LeaveGroup]: leaveGroup,
  [ApiKey.OffsetCommit]: offsetCommit,
  [ApiKey.OffsetFetch]: offsetFetch,
  [ApiKey.DescribeGroups]: describeGroups,
  [ApiKey.ListGroups]: listGroups,
  [ApiKey.CreateTopics]: createTopics,
  [ApiKey.DeleteTopics]: deleteTopics,
  [ApiKey.InitProducerId]: initProducerId,
};
