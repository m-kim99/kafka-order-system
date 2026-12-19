/**
 * In-memory partitioned log for dev-kafka (test double, no persistence, no retention).
 *
 * Record batches (magic v2) are stored as the raw bytes the producer sent. On
 * append the broker only rewrites the batch's first 8 bytes (baseOffset), which
 * are not covered by the batch CRC, exactly like a real broker assigning offsets.
 */
import { EventEmitter } from 'node:events';

/** RecordBatch v2 byte offsets. */
const BATCH_LENGTH_OFFSET = 8; // int32, bytes after this field
const MAGIC_OFFSET = 16; // int8
const LAST_OFFSET_DELTA_OFFSET = 23; // int32
const MAX_TIMESTAMP_OFFSET = 35; // int64
const RECORDS_COUNT_OFFSET = 57; // int32
const BATCH_HEADER_SIZE = 61;

export interface StoredBatch {
  baseOffset: number;
  /** baseOffset + lastOffsetDelta */
  lastOffset: number;
  maxTimestamp: number;
  bytes: Buffer;
}

export class Partition {
  readonly batches: StoredBatch[] = [];
  /** Next offset to assign (= high watermark; everything is "committed" immediately). */
  logEndOffset = 0;
  readonly logStartOffset = 0;

  /** Append one or more concatenated v2 record batches. Returns the base offset of the first. */
  append(recordSet: Buffer): number {
    const batches = splitBatches(recordSet);
    if (batches.length === 0) throw new InvalidRecordError('empty record set');
    const firstOffset = this.logEndOffset;
    for (const src of batches) {
      const bytes = Buffer.from(src); // own the memory: the request buffer is transient
      const lastOffsetDelta = bytes.readInt32BE(LAST_OFFSET_DELTA_OFFSET);
      const count = bytes.readInt32BE(RECORDS_COUNT_OFFSET);
      if (count <= 0 || lastOffsetDelta < 0) throw new InvalidRecordError('batch without records');
      const baseOffset = this.logEndOffset;
      bytes.writeBigInt64BE(BigInt(baseOffset), 0);
      const span = Math.max(lastOffsetDelta + 1, count);
      this.batches.push({
        baseOffset,
        lastOffset: baseOffset + span - 1,
        maxTimestamp: Number(bytes.readBigInt64BE(MAX_TIMESTAMP_OFFSET)),
        bytes,
      });
      this.logEndOffset = baseOffset + span;
    }
    return firstOffset;
  }

  /**
   * Batches that contain offsets >= fetchOffset, up to maxBytes. If `force` is
   * set the first matching batch is returned even when it exceeds maxBytes
   * (KIP-74 semantics, so a large batch can never stall a consumer).
   */
  read(fetchOffset: number, maxBytes: number, force: boolean): Buffer[] {
    const out: Buffer[] = [];
    let size = 0;
    let i = this.firstBatchIndexFor(fetchOffset);
    for (; i < this.batches.length; i++) {
      const b = this.batches[i]!;
      if (size + b.bytes.length > maxBytes && !(force && out.length === 0)) break;
      out.push(b.bytes);
      size += b.bytes.length;
    }
    return out;
  }

  /** Binary search: first batch whose lastOffset >= offset. */
  private firstBatchIndexFor(offset: number): number {
    let lo = 0;
    let hi = this.batches.length;
    while (lo < hi) {
      const mid = (lo + hi) >>> 1;
      if (this.batches[mid]!.lastOffset < offset) lo = mid + 1;
      else hi = mid;
    }
    return lo;
  }

  /** ListOffsets: earliest offset whose batch has a timestamp >= ts, else log end. */
  offsetForTimestamp(ts: number): number {
    for (const b of this.batches) if (b.maxTimestamp >= ts) return b.baseOffset;
    return this.logEndOffset;
  }
}

export class InvalidRecordError extends Error {}

function splitBatches(recordSet: Buffer): Buffer[] {
  const out: Buffer[] = [];
  let pos = 0;
  while (pos < recordSet.length) {
    if (recordSet.length - pos < BATCH_HEADER_SIZE) throw new InvalidRecordError('truncated record batch header');
    const batchLength = recordSet.readInt32BE(pos + BATCH_LENGTH_OFFSET);
    const total = 12 + batchLength;
    if (pos + total > recordSet.length) throw new InvalidRecordError('truncated record batch');
    const magic = recordSet.readInt8(pos + MAGIC_OFFSET);
    if (magic !== 2) throw new InvalidRecordError(`unsupported record batch magic ${magic} (only v2)`);
    out.push(recordSet.subarray(pos, pos + total));
    pos += total;
  }
  return out;
}

export class Topic {
  readonly partitions: Partition[];
  constructor(
    readonly name: string,
    numPartitions: number,
  ) {
    this.partitions = Array.from({ length: numPartitions }, () => new Partition());
  }
}

export const TOPIC_NAME_RE = /^[a-zA-Z0-9._-]{1,249}$/;

/**
 * Topic registry. Emits 'append' after every successful produce so long-polling
 * fetches can wake up.
 */
export class LogStore extends EventEmitter {
  private readonly topics = new Map<string, Topic>();

  constructor(readonly defaultPartitions: number) {
    super();
    this.setMaxListeners(0);
  }

  get(name: string): Topic | undefined {
    return this.topics.get(name);
  }

  has(name: string): boolean {
    return this.topics.has(name);
  }

  names(): string[] {
    return [...this.topics.keys()].sort();
  }

  /** Returns false if it already existed. */
  create(name: string, numPartitions = this.defaultPartitions): boolean {
    if (this.topics.has(name)) return false;
    this.topics.set(name, new Topic(name, numPartitions > 0 ? numPartitions : this.defaultPartitions));
    return true;
  }

  delete(name: string): boolean {
    return this.topics.delete(name);
  }

  getOrCreate(name: string): Topic {
    this.create(name);
    return this.topics.get(name)!;
  }

  notifyAppend(topic: string): void {
    this.emit('append', topic);
  }
}
