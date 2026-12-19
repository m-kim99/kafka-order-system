/**
 * dev-kafka: a single-node, in-memory broker that speaks the Kafka wire protocol.
 *
 * ┌──────────────────────────────────────────────────────────────────────────┐
 * │ TEST DOUBLE FOR CI / LOCAL DEV ONLY. NOT A KAFKA REPLACEMENT.            │
 * │ No persistence, no replication, no retention, no transactions, no ACLs,  │
 * │ no SASL/TLS, one node. Everything is lost when the process exits.        │
 * └──────────────────────────────────────────────────────────────────────────┘
 *
 * It exists so the real services (kafkajs 2.2.4) can run end to end over real
 * TCP and the real Kafka protocol in environments that cannot run Apache Kafka
 * (e.g. no container images). It advertises only old, non-flexible API versions
 * (see protocol.ts) so every encoding stays simple and auditable.
 *
 * Layout:
 *   codec.ts             primitive readers/writers and framing
 *   protocol.ts          API keys, advertised versions, error codes
 *   log-store.ts         topics/partitions holding raw RecordBatch v2 bytes
 *   group-coordinator.ts consumer group membership, rebalances, offsets
 *   handlers.ts          per-API request decoding and response encoding
 *   server.ts            TCP server, per-connection ordering (this file)
 */
import net from 'node:net';
import { FrameSplitter, Reader, frameResponse, readRequestHeader } from './codec.js';
import { GroupCoordinator } from './group-coordinator.js';
import { HANDLERS, type BrokerContext } from './handlers.js';
import { LogStore } from './log-store.js';
import { API_NAMES, ApiKey, SUPPORTED_VERSIONS } from './protocol.js';

export type LogLevel = 'debug' | 'info' | 'warn' | 'silent';

export interface DevKafkaOptions {
  /** TCP port to listen on; 0 picks a free one. Default 9092. */
  port?: number;
  /** Interface to bind. Default 0.0.0.0. */
  bindHost?: string;
  /** Host advertised to clients in Metadata/FindCoordinator. Default localhost. */
  advertisedHost?: string;
  /** Partitions for auto-created topics. Default 3. */
  defaultPartitions?: number;
  /** Delay before the first rebalance of an empty group completes. Default 300ms. */
  initialRebalanceDelayMs?: number;
  logLevel?: LogLevel;
}

const LEVELS: Record<LogLevel, number> = { debug: 10, info: 20, warn: 30, silent: 99 };

export class DevKafkaBroker {
  readonly store: LogStore;
  readonly coordinator: GroupCoordinator;
  private server?: net.Server;
  private readonly sockets = new Set<net.Socket>();
  private readonly abort = new AbortController();
  private producerIdSeq = 1000;
  private boundPort = 0;
  private readonly opts: Required<DevKafkaOptions>;

  constructor(options: DevKafkaOptions = {}) {
    this.opts = {
      port: options.port ?? 9092,
      bindHost: options.bindHost ?? '0.0.0.0',
      advertisedHost: options.advertisedHost ?? 'localhost',
      defaultPartitions: options.defaultPartitions ?? 3,
      initialRebalanceDelayMs: options.initialRebalanceDelayMs ?? 300,
      logLevel: options.logLevel ?? 'info',
    };
    this.store = new LogStore(this.opts.defaultPartitions);
    this.coordinator = new GroupCoordinator({
      initialRebalanceDelayMs: this.opts.initialRebalanceDelayMs,
      log: (m) => this.log('info', m),
    });
  }

  /** Port actually bound (useful with port 0). */
  get port(): number {
    return this.boundPort;
  }

  get brokerAddress(): string {
    return `${this.opts.advertisedHost}:${this.boundPort}`;
  }

  log(level: Exclude<LogLevel, 'silent'>, msg: string): void {
    if (LEVELS[level] < LEVELS[this.opts.logLevel]) return;
    process.stderr.write(`[dev-kafka] ${new Date().toISOString()} ${level.toUpperCase()} ${msg}\n`);
  }

  async start(): Promise<this> {
    const server = net.createServer((socket) => this.onConnection(socket));
    this.server = server;
    await new Promise<void>((resolve, reject) => {
      server.once('error', reject);
      server.listen(this.opts.port, this.opts.bindHost, () => {
        server.off('error', reject);
        resolve();
      });
    });
    this.boundPort = (server.address() as net.AddressInfo).port;
    this.log('info', `listening on ${this.opts.bindHost}:${this.boundPort}, advertising ${this.brokerAddress}`);
    return this;
  }

  async stop(): Promise<void> {
    this.abort.abort();
    this.coordinator.close();
    for (const s of this.sockets) s.destroy();
    this.sockets.clear();
    if (this.server) {
      await new Promise<void>((resolve) => this.server!.close(() => resolve()));
      this.server = undefined;
    }
  }

  private context(): BrokerContext {
    return {
      store: this.store,
      coordinator: this.coordinator,
      advertisedHost: this.opts.advertisedHost,
      advertisedPort: this.boundPort,
      closing: this.abort.signal,
      nextProducerId: () => this.producerIdSeq++,
      log: (level, msg) => this.log(level, msg),
    };
  }

  private onConnection(socket: net.Socket): void {
    this.sockets.add(socket);
    socket.setNoDelay(true);
    const peer = `${socket.remoteAddress}:${socket.remotePort}`;
    const conn = { clientHost: `/${socket.remoteAddress ?? 'unknown'}` };
    const splitter = new FrameSplitter();
    const ctx = this.context();
    // Kafka answers requests on one connection strictly in order. Requests are
    // handled concurrently (a parked JoinGroup does not block the decoder), but
    // responses are written in arrival order.
    let tail: Promise<void> = Promise.resolve();
    this.log('debug', `connection from ${peer}`);

    const fatal = (msg: string) => {
      this.log('warn', `${peer}: ${msg}; closing connection`);
      socket.destroy();
    };

    socket.on('data', (chunk) => {
      let frames: Buffer[];
      try {
        frames = splitter.push(chunk);
      } catch (err) {
        fatal((err as Error).message);
        return;
      }
      for (const frame of frames) {
        let header;
        const reader = new Reader(frame);
        try {
          header = readRequestHeader(reader);
        } catch (err) {
          fatal(`malformed request header: ${(err as Error).message}`);
          return;
        }
        const name = API_NAMES[header.apiKey] ?? `api#${header.apiKey}`;
        const handler = HANDLERS[header.apiKey];
        const range = SUPPORTED_VERSIONS[header.apiKey];
        if (!handler || !range) {
          fatal(`unsupported API ${name} v${header.apiVersion} from client ${header.clientId}`);
          return;
        }
        if (header.apiKey !== ApiKey.ApiVersions && (header.apiVersion < range[0] || header.apiVersion > range[1])) {
          fatal(`unsupported version ${name} v${header.apiVersion} (supported ${range[0]}-${range[1]})`);
          return;
        }
        this.log('debug', `${peer} ${header.clientId} -> ${name} v${header.apiVersion} #${header.correlationId}`);

        const h = header;
        const pending = Promise.resolve()
          .then(() => handler(reader, h, ctx, conn))
          .then(
            (body) => (body ? frameResponse(h.correlationId, body) : null),
            (err) => {
              fatal(`error handling ${name}: ${(err as Error).stack ?? err}`);
              return null;
            },
          );
        tail = tail.then(async () => {
          const out = await pending;
          if (out && !socket.destroyed) socket.write(out);
        });
      }
    });
    socket.on('error', (err) => this.log('debug', `${peer}: socket error ${err.message}`));
    socket.on('close', () => {
      this.sockets.delete(socket);
      this.log('debug', `${peer} disconnected`);
    });
  }
}
