/**
 * Consumer group coordinator for dev-kafka (test double; state lives in memory only).
 *
 * Implements the classic (pre-KIP-848) group protocol closely enough for kafkajs:
 *
 *   Empty -> PreparingRebalance -> CompletingRebalance -> Stable
 *
 *  - JoinGroup parks until every known member has (re)joined, or the rebalance
 *    timeout expires (members that did not rejoin are evicted). The leader gets
 *    every member's subscription metadata; followers get an empty list.
 *  - SyncGroup parks followers until the leader submits the assignment.
 *  - Heartbeat answers REBALANCE_IN_PROGRESS while a rebalance is pending, which
 *    is how kafkajs members learn they must rejoin.
 *  - Members that stop heartbeating for sessionTimeout are expired.
 *  - Committed offsets are kept per group/topic/partition.
 */
import { randomUUID } from 'node:crypto';
import { ErrorCode } from './protocol.js';

export interface JoinRequest {
  groupId: string;
  sessionTimeout: number;
  rebalanceTimeout: number;
  memberId: string;
  clientId: string;
  clientHost: string;
  protocolType: string;
  protocols: { name: string; metadata: Buffer }[];
}

export interface JoinResult {
  errorCode: number;
  generationId: number;
  protocol: string;
  leaderId: string;
  memberId: string;
  members: { memberId: string; metadata: Buffer }[];
}

export interface SyncResult {
  errorCode: number;
  assignment: Buffer;
}

type GroupState = 'Empty' | 'PreparingRebalance' | 'CompletingRebalance' | 'Stable';

interface Member {
  memberId: string;
  clientId: string;
  clientHost: string;
  sessionTimeout: number;
  rebalanceTimeout: number;
  protocolType: string;
  protocols: { name: string; metadata: Buffer }[];
  lastSeen: number;
  assignment: Buffer;
  pendingJoin?: (r: JoinResult) => void;
  pendingSync?: (r: SyncResult) => void;
}

class Group {
  state: GroupState = 'Empty';
  generationId = 0;
  protocol = '';
  protocolType = '';
  leaderId = '';
  readonly members = new Map<string, Member>();
  /** topic -> partition -> offset */
  readonly offsets = new Map<string, Map<number, { offset: number; metadata: string | null }>>();
  rebalanceTimer?: NodeJS.Timeout;
  initialDelayTimer?: NodeJS.Timeout;

  constructor(readonly id: string) {}
}

export interface CoordinatorOptions {
  /** Like group.initial.rebalance.delay.ms: batch members joining an empty group. */
  initialRebalanceDelayMs: number;
  log: (msg: string) => void;
}

const EMPTY = Buffer.alloc(0);

export class GroupCoordinator {
  private readonly groups = new Map<string, Group>();
  private readonly sweeper: NodeJS.Timeout;

  constructor(private readonly opts: CoordinatorOptions) {
    this.sweeper = setInterval(() => this.expireMembers(), 500);
    this.sweeper.unref();
  }

  close(): void {
    clearInterval(this.sweeper);
    for (const g of this.groups.values()) {
      clearTimeout(g.rebalanceTimer);
      clearTimeout(g.initialDelayTimer);
      for (const m of g.members.values()) {
        m.pendingJoin?.({ errorCode: ErrorCode.COORDINATOR_NOT_AVAILABLE, generationId: -1, protocol: '', leaderId: '', memberId: m.memberId, members: [] });
        m.pendingSync?.({ errorCode: ErrorCode.COORDINATOR_NOT_AVAILABLE, assignment: EMPTY });
      }
    }
  }

  private group(id: string): Group {
    let g = this.groups.get(id);
    if (!g) {
      g = new Group(id);
      this.groups.set(id, g);
    }
    return g;
  }

  // ---- JoinGroup ------------------------------------------------------------------

  join(req: JoinRequest): Promise<JoinResult> {
    const g = this.group(req.groupId);
    const fail = (errorCode: number): Promise<JoinResult> =>
      Promise.resolve({ errorCode, generationId: -1, protocol: '', leaderId: '', memberId: req.memberId, members: [] });

    if (req.protocols.length === 0) return fail(ErrorCode.INCONSISTENT_GROUP_PROTOCOL);
    if (g.members.size > 0 && g.protocolType && req.protocolType !== g.protocolType) {
      return fail(ErrorCode.INCONSISTENT_GROUP_PROTOCOL);
    }
    if (g.members.size > 0 && !this.hasCommonProtocol(g, req.protocols.map((p) => p.name))) {
      return fail(ErrorCode.INCONSISTENT_GROUP_PROTOCOL);
    }

    let member: Member | undefined;
    if (req.memberId === '') {
      member = {
        memberId: `${req.clientId || 'member'}-${randomUUID()}`,
        clientId: req.clientId,
        clientHost: req.clientHost,
        sessionTimeout: req.sessionTimeout,
        rebalanceTimeout: req.rebalanceTimeout,
        protocolType: req.protocolType,
        protocols: req.protocols,
        lastSeen: Date.now(),
        assignment: EMPTY,
      };
      g.members.set(member.memberId, member);
      this.opts.log(`group ${g.id}: member ${member.memberId} joined (${g.members.size} member(s))`);
    } else {
      member = g.members.get(req.memberId);
      if (!member) return fail(ErrorCode.UNKNOWN_MEMBER_ID);
      member.protocols = req.protocols;
      member.sessionTimeout = req.sessionTimeout;
      member.rebalanceTimeout = req.rebalanceTimeout;
      member.lastSeen = Date.now();
    }
    g.protocolType = req.protocolType;

    // A member rejoining while another join of its own is parked: answer the old one.
    member.pendingJoin?.({ errorCode: ErrorCode.REBALANCE_IN_PROGRESS, generationId: -1, protocol: '', leaderId: '', memberId: member.memberId, members: [] });

    const result = new Promise<JoinResult>((resolve) => {
      member!.pendingJoin = resolve;
    });

    if (g.state !== 'PreparingRebalance') this.prepareRebalance(g, `join by ${member.memberId}`);
    else this.maybeCompleteJoin(g);
    return result;
  }

  private hasCommonProtocol(g: Group, names: string[]): boolean {
    for (const n of names) {
      if ([...g.members.values()].every((m) => m.protocols.some((p) => p.name === n))) return true;
    }
    return false;
  }

  private prepareRebalance(g: Group, reason: string): void {
    const wasEmpty = g.state === 'Empty';
    if (g.state === 'CompletingRebalance') {
      // Followers waiting for an assignment of a generation that will never finish.
      for (const m of g.members.values()) {
        m.pendingSync?.({ errorCode: ErrorCode.REBALANCE_IN_PROGRESS, assignment: EMPTY });
        m.pendingSync = undefined;
      }
    }
    g.state = 'PreparingRebalance';
    this.opts.log(`group ${g.id}: preparing rebalance (${reason})`);

    const timeout = Math.max(1000, ...[...g.members.values()].map((m) => m.rebalanceTimeout));
    clearTimeout(g.rebalanceTimer);
    g.rebalanceTimer = setTimeout(() => this.onRebalanceTimeout(g), timeout);

    if (wasEmpty && this.opts.initialRebalanceDelayMs > 0) {
      clearTimeout(g.initialDelayTimer);
      g.initialDelayTimer = setTimeout(() => {
        g.initialDelayTimer = undefined;
        this.maybeCompleteJoin(g);
      }, this.opts.initialRebalanceDelayMs);
      return;
    }
    this.maybeCompleteJoin(g);
  }

  private onRebalanceTimeout(g: Group): void {
    if (g.state !== 'PreparingRebalance') return;
    for (const m of [...g.members.values()]) {
      if (!m.pendingJoin) {
        g.members.delete(m.memberId);
        this.opts.log(`group ${g.id}: evicted ${m.memberId} (did not rejoin within rebalance timeout)`);
      }
    }
    clearTimeout(g.initialDelayTimer);
    g.initialDelayTimer = undefined;
    this.maybeCompleteJoin(g);
  }

  private maybeCompleteJoin(g: Group): void {
    if (g.state !== 'PreparingRebalance' || g.initialDelayTimer) return;
    const members = [...g.members.values()];
    if (members.length === 0) {
      this.toEmpty(g);
      return;
    }
    if (!members.every((m) => m.pendingJoin)) return;

    clearTimeout(g.rebalanceTimer);
    g.rebalanceTimer = undefined;
    g.generationId += 1;
    if (!g.members.has(g.leaderId)) g.leaderId = members[0]!.memberId;
    const leader = g.members.get(g.leaderId)!;
    const protocol =
      leader.protocols.map((p) => p.name).find((n) => members.every((m) => m.protocols.some((p) => p.name === n))) ??
      leader.protocols[0]!.name;
    g.protocol = protocol;
    g.state = 'CompletingRebalance';
    this.opts.log(`group ${g.id}: generation ${g.generationId} with ${members.length} member(s), leader ${g.leaderId}`);

    const memberList = members.map((m) => ({
      memberId: m.memberId,
      metadata: m.protocols.find((p) => p.name === protocol)!.metadata,
    }));
    for (const m of members) {
      const resolve = m.pendingJoin!;
      m.pendingJoin = undefined;
      m.assignment = EMPTY;
      m.lastSeen = Date.now();
      resolve({
        errorCode: ErrorCode.NONE,
        generationId: g.generationId,
        protocol,
        leaderId: g.leaderId,
        memberId: m.memberId,
        members: m.memberId === g.leaderId ? memberList : [],
      });
    }
  }

  private toEmpty(g: Group): void {
    clearTimeout(g.rebalanceTimer);
    clearTimeout(g.initialDelayTimer);
    g.rebalanceTimer = undefined;
    g.initialDelayTimer = undefined;
    g.state = 'Empty';
    g.leaderId = '';
    g.generationId += 1;
    this.opts.log(`group ${g.id}: empty`);
  }

  // ---- SyncGroup ------------------------------------------------------------------

  sync(groupId: string, generationId: number, memberId: string, assignments: { memberId: string; assignment: Buffer }[]): Promise<SyncResult> {
    const g = this.groups.get(groupId);
    const member = g?.members.get(memberId);
    if (!g || !member) return Promise.resolve({ errorCode: ErrorCode.UNKNOWN_MEMBER_ID, assignment: EMPTY });
    member.lastSeen = Date.now();
    if (generationId !== g.generationId) return Promise.resolve({ errorCode: ErrorCode.ILLEGAL_GENERATION, assignment: EMPTY });
    if (g.state === 'PreparingRebalance') return Promise.resolve({ errorCode: ErrorCode.REBALANCE_IN_PROGRESS, assignment: EMPTY });
    if (g.state === 'Stable') return Promise.resolve({ errorCode: ErrorCode.NONE, assignment: member.assignment });

    // CompletingRebalance
    if (memberId === g.leaderId) {
      const byId = new Map(assignments.map((a) => [a.memberId, a.assignment]));
      for (const m of g.members.values()) m.assignment = byId.get(m.memberId) ?? EMPTY;
      g.state = 'Stable';
      this.opts.log(`group ${g.id}: generation ${g.generationId} stable`);
      for (const m of g.members.values()) {
        if (m.pendingSync && m.memberId !== memberId) {
          m.pendingSync({ errorCode: ErrorCode.NONE, assignment: m.assignment });
          m.pendingSync = undefined;
        }
      }
      return Promise.resolve({ errorCode: ErrorCode.NONE, assignment: member.assignment });
    }
    member.pendingSync?.({ errorCode: ErrorCode.REBALANCE_IN_PROGRESS, assignment: EMPTY });
    return new Promise((resolve) => {
      member.pendingSync = resolve;
    });
  }

  // ---- Heartbeat / LeaveGroup -------------------------------------------------------

  heartbeat(groupId: string, generationId: number, memberId: string): number {
    const g = this.groups.get(groupId);
    const member = g?.members.get(memberId);
    if (!g || !member) return ErrorCode.UNKNOWN_MEMBER_ID;
    member.lastSeen = Date.now();
    if (g.state === 'PreparingRebalance') return ErrorCode.REBALANCE_IN_PROGRESS;
    if (generationId !== g.generationId) return ErrorCode.ILLEGAL_GENERATION;
    return ErrorCode.NONE;
  }

  leave(groupId: string, memberId: string): number {
    const g = this.groups.get(groupId);
    const member = g?.members.get(memberId);
    if (!g || !member) return ErrorCode.UNKNOWN_MEMBER_ID;
    this.removeMember(g, member, 'left the group');
    return ErrorCode.NONE;
  }

  private removeMember(g: Group, m: Member, why: string): void {
    g.members.delete(m.memberId);
    m.pendingJoin?.({ errorCode: ErrorCode.UNKNOWN_MEMBER_ID, generationId: -1, protocol: '', leaderId: '', memberId: m.memberId, members: [] });
    m.pendingSync?.({ errorCode: ErrorCode.UNKNOWN_MEMBER_ID, assignment: EMPTY });
    this.opts.log(`group ${g.id}: member ${m.memberId} ${why} (${g.members.size} left)`);
    if (g.members.size === 0) {
      this.toEmpty(g);
    } else if (g.state === 'PreparingRebalance') {
      this.maybeCompleteJoin(g);
    } else {
      this.prepareRebalance(g, `member ${m.memberId} ${why}`);
    }
  }

  private expireMembers(): void {
    const now = Date.now();
    for (const g of this.groups.values()) {
      for (const m of [...g.members.values()]) {
        // Members parked in JoinGroup/SyncGroup are waiting on us, not dead.
        if (m.pendingJoin || m.pendingSync) continue;
        if (now - m.lastSeen > m.sessionTimeout) this.removeMember(g, m, 'expired (session timeout)');
      }
    }
  }

  // ---- offsets ------------------------------------------------------------------------

  /**
   * Validate a commit. generationId -1 with an empty member id is a "simple"
   * commit (no group membership), as real brokers allow for empty groups.
   */
  checkCommit(groupId: string, generationId: number, memberId: string): number {
    const g = this.group(groupId);
    if (generationId < 0 && memberId === '') {
      return g.members.size === 0 ? ErrorCode.NONE : ErrorCode.UNKNOWN_MEMBER_ID;
    }
    const m = g.members.get(memberId);
    if (!m) return ErrorCode.UNKNOWN_MEMBER_ID;
    m.lastSeen = Date.now();
    if (generationId !== g.generationId) return ErrorCode.ILLEGAL_GENERATION;
    // Lenient on purpose: a commit for the current generation is accepted even
    // while a rebalance is pending (avoids needless redelivery in tests).
    return ErrorCode.NONE;
  }

  commit(groupId: string, topic: string, partition: number, offset: number, metadata: string | null): void {
    const g = this.group(groupId);
    let t = g.offsets.get(topic);
    if (!t) {
      t = new Map();
      g.offsets.set(topic, t);
    }
    t.set(partition, { offset, metadata });
  }

  fetchOffset(groupId: string, topic: string, partition: number): { offset: number; metadata: string | null } {
    return this.groups.get(groupId)?.offsets.get(topic)?.get(partition) ?? { offset: -1, metadata: '' };
  }

  list(): { groupId: string; protocolType: string }[] {
    return [...this.groups.values()].filter((g) => g.members.size > 0).map((g) => ({ groupId: g.id, protocolType: g.protocolType }));
  }

  describe(groupId: string): {
    errorCode: number;
    state: string;
    protocolType: string;
    protocol: string;
    members: { memberId: string; clientId: string; clientHost: string; metadata: Buffer; assignment: Buffer }[];
  } {
    const g = this.groups.get(groupId);
    if (!g) return { errorCode: ErrorCode.NONE, state: 'Dead', protocolType: '', protocol: '', members: [] };
    return {
      errorCode: ErrorCode.NONE,
      state: g.state,
      protocolType: g.protocolType,
      protocol: g.protocol,
      members: [...g.members.values()].map((m) => ({
        memberId: m.memberId,
        clientId: m.clientId,
        clientHost: m.clientHost,
        metadata: m.protocols.find((p) => p.name === g.protocol)?.metadata ?? EMPTY,
        assignment: m.assignment,
      })),
    };
  }
}
