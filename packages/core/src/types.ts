/**
 * Flo protocol constants and types.
 */

import type { RetryPolicy } from "./retry.js";

// Protocol constants
export const MAGIC = 0x004f4c46; // "FLO\0" in little-endian
export const VERSION = 0x04;
/**
 * The hash of the op table this SDK was built for, written into every
 * request header. A server built from another table refuses the request,
 * and its answers carry its own hash, which this SDK refuses. CI's live
 * tests run against the flo commit in .github/flo-ref.env: change both in
 * one commit.
 */
export const TABLE_HASH = 0xc84007e59c007f95n;

/**
 * Why the server refused a request. Mirrors the server's list. A code this
 * SDK doesn't know still decodes: `ServerError.reason` keeps its number and
 * `reasonName` names it `unknown_reason_<n>`.
 */
export enum Reason {
  UnknownOp = 1,
  Malformed = 2,
  FieldTooLong = 3,
  OutOfRange = 4,
  LeaderUnknown = 5,
  ShardBusy = 6,
  TableMismatch = 7,
  UnknownFlag = 8,
  Internal = 9,
  CommittedNotApplied = 10,
  AnswerLost = 11,
  /** A refusal from an op family the server hasn't classified yet. */
  Unclassified = 12,
  /** What the request names doesn't exist. */
  NotFound = 13,
  /** The key is in a prefix the server keeps for itself. */
  ReservedKey = 14,
  /** The write's casVersion isn't the key's version. */
  CasMismatch = 15,
  /** The write's condition didn't hold. */
  ConditionFailed = 16,
  /** No open transaction has this id here. */
  NoSuchTransaction = 17,
  /**
   * The key routes elsewhere than the key the transaction was begun with:
   * give every key in a transaction the same {tag}. Not run, not retried.
   */
  KeysNotColocated = 18,
  /** The transaction holds as many ops or bytes as it may. */
  TxnTooLarge = 19,
  /** The shard holds as many waiting reads as it may. */
  TooManyWaiters = 20,
  /** Two fields given together that don't go together. */
  ConflictingFields = 21,
  /** The shard stopped taking writes until the node restarts. */
  WritesStopped = 22,
  /** Too many writes wait for commit. */
  TooManyProposals = 23,
  /** The key's value isn't the kind the op works on (a counter, a JSON document). */
  WrongType = 24,
  /** The shard holds as many open transactions as it may. */
  TooManyTransactions = 25,
  /** An action report (complete, fail or touch) for a delivery the run has moved on from; the message says how. Nothing ran. */
  StaleReport = 26,
  /** An action await from a worker that missed its heartbeats: send one, or register again. */
  WorkerUnhealthy = 27,
  /** An action await from a worker the server has drained: it takes no more work. */
  WorkerDraining = 28,
  /** The shard halted at an entry every replica fails the same way; it takes no writes until an operator repairs it. */
  ShardHalted = 29,
  /** The op is served only on a node's admin socket. */
  AdminOnly = 30,
  /** processing.remove of a job that still runs: stop or cancel it first. */
  JobRunning = 31,
  /** Status limit: the node's memory budget is spent. */
  MemoryBudget = 32,
  /**
   * Status overloaded: the queue holds as many messages or bytes as its caps
   * allow, or the shard's queues and groups together do. It drains as
   * messages are acked, so the client retries it like any refusal not run.
   */
  QueueFull = 36,
  /**
   * Status overloaded: a group read took nothing new. Either the group holds
   * as many records or bytes as its caps allow, counting leased, ready and
   * dead ones, or the shard's queues and groups together hold as many bytes
   * as they may; the message says which. Leased records clear as their
   * consumers ack or nack; dead ones stay until the stream is trimmed past
   * them or the group is deleted; the shard's cap clears as any of its
   * groups and queues drain, this group's own acks included. Reading
   * again at once won't help, so the client doesn't retry it; a worker
   * backs off.
   */
  GroupHeldFull = 37,
  /**
   * Status conflict: a repair skipped the log entry, or the message between
   * shards, that carried the request, so it never runs on any node. The
   * message names the repair's entry and the message's seq.
   */
  SkippedByRepair = 38,
  /**
   * Status bad request: a run delete named a run that hasn't ended. Delete
   * an action run once it ends; cancel a workflow run first.
   */
  RunLive = 39,
  /**
   * Status limit: the namespace's run history on this shard is at its part
   * of the quota, or this run's could pass it. Delete ended runs, or raise
   * the quota.
   */
  HistoryQuota = 40,
  /**
   * Status limit: runs are being started faster than the namespace's start
   * rate allows. The client sends the start again after a short wait, as it
   * does for overloaded.
   */
  StartRate = 41,
  /**
   * Status limit: the namespace's runs are at its limit on this shard, or
   * the shard's memory for runs is full. Delete runs to start more, or
   * retry later.
   */
  MemoryShare = 42,
  /**
   * Status limit: this client's address already holds as many connections
   * as one address may. The server says so on the new connection and closes
   * it. Close some, or ask the operator to raise
   * max_connections_per_address.
   */
  ConnectionsPerAddress = 43,
  /**
   * On keys and grants: what was asked for isn't known to be on the node's
   * disk yet, so a crash now could undo it. Ask again before relying on it.
   */
  Unsaved = 44,
  /**
   * Status overloaded: a write sent earlier on this connection hasn't
   * applied yet, so this request was not run. The client retries it; the
   * write is answered on its own.
   */
  EarlierWrite = 45,
  /**
   * Status limit: the shard is starting runs as fast as it may, for all its
   * namespaces together. The client sends the start again after a short
   * wait, as it does for overloaded.
   */
  StartsBusy = 46,
  /**
   * Status unauthorized: the server asks for a key and this connection sent
   * none.
   */
  NoKey = 47,
  /**
   * Status unauthorized: the key isn't one that works here. The operator can
   * see why; the answer doesn't say.
   */
  BadKey = 48,
  /**
   * Status unavailable: the key is newer than what this shard has of the
   * keys. The client retries it.
   */
  KeyNotVisible = 49,
  /**
   * Status unavailable: the shard can't judge keys until it has the newest
   * list of them: it just started, or one was just revoked. The client
   * retries it.
   */
  KeysBehind = 50,
  /**
   * Status forbidden: the key may act on the namespace, but its role there is
   * too low for this.
   */
  RoleTooLow = 51,
}

/** Whether a refused request took effect: retry logic reads this, not the message. */
export enum Ran {
  No = 0,
  /** It took effect; don't resend it. */
  Yes = 1,
  /** It may still take effect; check before resending. */
  Unknown = 2,
}

const REASON_NAMES: Record<Reason, string> = {
  [Reason.UnknownOp]: "unknown_op",
  [Reason.Malformed]: "malformed",
  [Reason.FieldTooLong]: "field_too_long",
  [Reason.OutOfRange]: "out_of_range",
  [Reason.LeaderUnknown]: "leader_unknown",
  [Reason.ShardBusy]: "shard_busy",
  [Reason.TableMismatch]: "table_mismatch",
  [Reason.UnknownFlag]: "unknown_flag",
  [Reason.Internal]: "internal",
  [Reason.CommittedNotApplied]: "committed_not_applied",
  [Reason.AnswerLost]: "answer_lost",
  [Reason.Unclassified]: "unclassified",
  [Reason.NotFound]: "not_found",
  [Reason.ReservedKey]: "reserved_key",
  [Reason.CasMismatch]: "cas_mismatch",
  [Reason.ConditionFailed]: "condition_failed",
  [Reason.NoSuchTransaction]: "no_such_transaction",
  [Reason.KeysNotColocated]: "keys_not_colocated",
  [Reason.TxnTooLarge]: "txn_too_large",
  [Reason.TooManyWaiters]: "too_many_waiters",
  [Reason.ConflictingFields]: "conflicting_fields",
  [Reason.WritesStopped]: "writes_stopped",
  [Reason.TooManyProposals]: "too_many_proposals",
  [Reason.WrongType]: "wrong_type",
  [Reason.TooManyTransactions]: "too_many_transactions",
  [Reason.StaleReport]: "stale_report",
  [Reason.WorkerUnhealthy]: "worker_unhealthy",
  [Reason.WorkerDraining]: "worker_draining",
  [Reason.ShardHalted]: "shard_halted",
  [Reason.AdminOnly]: "admin_only",
  [Reason.JobRunning]: "job_running",
  [Reason.MemoryBudget]: "memory_budget",
  [Reason.QueueFull]: "queue_full",
  [Reason.GroupHeldFull]: "group_held_full",
  [Reason.SkippedByRepair]: "skipped_by_repair",
  [Reason.RunLive]: "run_live",
  [Reason.HistoryQuota]: "history_quota",
  [Reason.StartRate]: "start_rate",
  [Reason.MemoryShare]: "memory_share",
  [Reason.ConnectionsPerAddress]: "connections_per_address",
  [Reason.Unsaved]: "unsaved",
  [Reason.EarlierWrite]: "earlier_write",
  [Reason.StartsBusy]: "starts_busy",
  [Reason.NoKey]: "no_key",
  [Reason.BadKey]: "bad_key",
  [Reason.KeyNotVisible]: "key_not_visible",
  [Reason.KeysBehind]: "keys_behind",
  [Reason.RoleTooLow]: "role_too_low",
};

/** The server's name for a reason, as it appears in messages; `unknown_reason_<n>` for one this SDK doesn't know. */
export function reasonName(r: Reason): string {
  return REASON_NAMES[r] ?? `unknown_reason_${r as number}`;
}
export const HEADER_SIZE = 32;

/** Most bytes one answer frame carries, header included; the server sends no more. */
export const MAX_ANSWER_BYTES = 256 * 1024;

/**
 * Response flag: the read was answered from state that may be behind what
 * was committed: a halted shard's state before the halt, or a node whose
 * reads are blocked serving what it last applied.
 */
export const RESPONSE_STALE = 0x01;

// Size limits (for client-side validation)
export const MAX_NAMESPACE_SIZE = 255;
export const MAX_KEY_SIZE = 64 * 1024; // 64 KB
export const MAX_VALUE_SIZE = 16 * 1024 * 1024; // 16 MB practical limit
/** Longest blocking wait (blockMs) the server accepts: 5 minutes. */
export const MAX_BLOCK_MS = 300_000;
/** Longest a KV get may wait (waitMs). */
export const MAX_WAIT_MS = 300_000;
/** Longest value a KV put takes. */
export const MAX_KV_VALUE_SIZE = 257_916;

/** What a KV get with waitMs waits for. */
export enum WaitFor {
  /** The key to exist; one that exists answers at once. */
  Exists = 0,
  /** The key's next version. */
  Change = 1,
}

/** When a KV put may write. */
export enum Condition {
  Always = 0,
  IfAbsent = 1,
  IfPresent = 2,
}

/**
 * Operation codes for Flo protocol requests.
 * Three-layer layout: Infra(0x000–0x0FF), Data(0x100–0x2FF), Compute(0x300–0x3FF)
 */
export const OpCode = {
  // ── System (0x000 – 0x00F) ──
  Ping: 0x000,
  /** What the server makes of the connection's key. */
  SystemAuth: 0x005,

  // ── Namespace (0x010 – 0x02F) ──
  NamespaceCreate: 0x010,
  NamespaceDelete: 0x011,
  NamespaceList: 0x012,
  NamespaceInfo: 0x013,
  NamespaceAlter: 0x014,
  /** Shard to shard only; the SDK never sends it. */
  NamespaceEnsure: 0x016,

  // Keys and who holds them: served on the server's admin socket alone.
  AuthPrincipalCreate: 0x050,
  AuthPrincipalDisable: 0x051,
  AuthPrincipalEnable: 0x052,
  AuthPrincipalDelete: 0x053,
  AuthKeyCreate: 0x054,
  AuthKeyRevoke: 0x055,
  AuthKeyDelete: 0x056,
  AuthGrant: 0x057,
  AuthUngrant: 0x058,
  AuthList: 0x059,
  AuthWouldDeny: 0x05a,
  AuthDenyKey: 0x05b,

  // ── Cluster (0x030 – 0x04F) ──
  ClusterStatus: 0x030,
  ClusterMembers: 0x031,
  ClusterPromote: 0x032,
  ClusterRemove: 0x033,
  /** Served only on a node's admin socket. */
  ClusterRepairSkip: 0x034,

  // ── KV + Transactions + Snapshots (0x100 – 0x12F) ──
  KVPut: 0x100,
  KVGet: 0x101,
  KVMGet: 0x102,
  KVDelete: 0x103,
  KVScan: 0x104,
  KVHistory: 0x105,
  // KV extended (atomic counters, JSON ops)
  KVIncr: 0x10b,
  KVJsonGet: 0x10c,
  KVJsonSet: 0x10d,
  KVJsonDel: 0x10e,
  // KV per-shard transactions
  KVBeginTxn: 0x110,
  KVCommitTxn: 0x111,
  KVRollbackTxn: 0x112,
  // KV extended (TTL, exists)
  KVExpire: 0x113,
  KVExists: 0x115,

  // ── Streams (0x130 – 0x14F) ──
  StreamAppend: 0x130,
  StreamRead: 0x131,
  StreamTrim: 0x132,
  StreamInfo: 0x133,
  StreamList: 0x13b,
  StreamCreate: 0x13d,
  StreamAlter: 0x13f,
  StreamDelete: 0x140,

  // ── Stream Consumer Groups (0x150 – 0x16F) ──
  StreamGroupCreate: 0x150,
  StreamGroupRead: 0x153,
  StreamGroupAck: 0x154,
  StreamGroupPending: 0x156,
  StreamGroupNack: 0x159,
  StreamGroupTouch: 0x15a,
  StreamGroupInfo: 0x15b,
  StreamGroupDelete: 0x15c,
  StreamGroupList: 0x15d,
  StreamGroupMembers: 0x15e,
  StreamGroupSteal: 0x15f,
  StreamGroupDLQList: 0x160,
  StreamGroupDLQRequeue: 0x161,
  StreamGroupDLQDelete: 0x162,

  // ── Queues (0x170 – 0x19F) ──
  QueueEnqueue: 0x170,
  QueueStats: 0x17b,
  QueuePurge: 0x17f,
  QueuePeek: 0x180,
  QueueDequeue: 0x181,
  QueueComplete: 0x182,
  QueueFail: 0x183,
  QueueTouch: 0x184,
  QueueDLQList: 0x185,
  QueueDLQRequeue: 0x186,
  QueueDLQDelete: 0x187,
  QueueList: 0x198,

  // ── Time-Series (0x1A0 – 0x1BF) ──
  TSWrite: 0x1a0,
  TSRead: 0x1a1,
  TSQuery: 0x1a2,
  TSFloQL: 0x1a3,
  TSList: 0x1a4,
  TSDelete: 0x1a5,
  TSRetention: 0x1a6,
  TSInfo: 0x1a7,

  // ── Actions (0x300 – 0x31F) ──
  ActionRegister: 0x300,
  ActionInvoke: 0x301,
  ActionStatus: 0x302,
  ActionList: 0x303,
  ActionListRuns: 0x304,
  ActionDelete: 0x305,
  ActionAwait: 0x30a,
  ActionComplete: 0x30b,
  ActionFail: 0x30c,
  ActionTouch: 0x30d,
  /** Shard to shard only; the SDK never sends it. */
  ActionDeliver: 0x30e,
  ActionInfo: 0x30f,
  ActionHistory: 0x310,
  ActionRunDelete: 0x311,
  ActionRunsDelete: 0x312,

  // ── Workers (0x320 – 0x33F) ──
  WorkerRegister: 0x320,
  WorkerHeartbeat: 0x321,
  WorkerDeregister: 0x322,
  WorkerList: 0x323,
  WorkerInfo: 0x324,
  WorkerDrain: 0x325,

  // ── Workflows (0x340 – 0x35F) ──
  WorkflowCreate: 0x340,
  WorkflowStart: 0x341,
  WorkflowSignal: 0x342,
  WorkflowCancel: 0x343,
  WorkflowStatus: 0x344,
  WorkflowHistory: 0x345,
  WorkflowListRuns: 0x346,
  WorkflowGetDefinition: 0x347,
  WorkflowDisable: 0x348,
  WorkflowEnable: 0x349,
  WorkflowListDefinitions: 0x34a,
  WorkflowRunDelete: 0x34b,
  WorkflowRunsDelete: 0x34c,

  // ── Processing (0x360 – 0x37F) ──
  ProcessingSubmit: 0x360,
  ProcessingStop: 0x361,
  ProcessingCancel: 0x362,
  ProcessingStatus: 0x363,
  ProcessingList: 0x364,
  ProcessingRemove: 0x365,
} as const;

export type OpCode = (typeof OpCode)[keyof typeof OpCode];

/**
 * Status codes for Flo protocol responses.
 */
export const StatusCode = {
  OK: 0,
  ErrorGeneric: 1,
  NotFound: 2,
  BadRequest: 3,
  CrossCoreTransaction: 4,
  NoActiveTransaction: 5,
  GroupLocked: 6,
  Unauthorized: 7,
  Conflict: 8,
  InternalError: 9,
  Overloaded: 10,
  RateLimited: 11, // Request rate limit exceeded (WebSocket)
  Unavailable: 12, // No leader, or the shard isn't taking writes; retryable
  OutcomePending: 13, // Committed but not applied: its shard halted; never resent
  NoNamespace: 14, // The namespace the request names doesn't exist; NotFound is a missing key
  Limit: 15, // The node holds as much of something as the server is built to keep; never run, never retried
  Forbidden: 16, // The key's role on the namespace is too low for the request
} as const;

export type StatusCode = (typeof StatusCode)[keyof typeof StatusCode];

/**
 * Returns a human-readable message for a status code.
 */
export function statusCodeToString(status: StatusCode): string {
  switch (status) {
    case StatusCode.OK:
      return "OK";
    case StatusCode.ErrorGeneric:
      return "Generic error";
    case StatusCode.NotFound:
      return "Not found";
    case StatusCode.BadRequest:
      return "Bad request";
    case StatusCode.CrossCoreTransaction:
      return "Cross-core transaction not supported";
    case StatusCode.NoActiveTransaction:
      return "No active transaction";
    case StatusCode.GroupLocked:
      return "Consumer group is locked";
    case StatusCode.Unauthorized:
      return "Unauthorized";
    case StatusCode.Conflict:
      return "Conflict";
    case StatusCode.InternalError:
      return "Internal server error";
    case StatusCode.Overloaded:
      return "Server overloaded";
    case StatusCode.RateLimited:
      return "Request rate limit exceeded";
    case StatusCode.Unavailable:
      return "Unavailable: no leader or the shard isn't taking writes; retry";
    case StatusCode.OutcomePending:
      return "Outcome pending: committed, but its shard halted before applying it";
    case StatusCode.NoNamespace:
      return "Namespace not found";
    case StatusCode.Limit:
      return "At a limit";
    case StatusCode.Forbidden:
      return "Forbidden";
    default:
      // A newer server can send a status this SDK predates.
      return `Unknown status ${status as number}`;
  }
}

/**
 * Option tags for TLV-encoded operation parameters.
 */
export const OptionTag = {
  Limit: 0x05, // u32: Maximum results; list/scan ops take theirs in the value

  // Queue Options (0x10 - 0x1F)
  Priority: 0x10, // u8: Message priority (0-255, lower is taken first; unset is 0)
  DelayMS: 0x11, // u64: How long before an enqueued message is ready (at most a day)
  Count: 0x15, // u32: Most records a stream read returns
  BlockMS: 0x17, // u32: Blocking timeout (0 = don't wait, max 300000)

  // Stream Options (0x20 - 0x2F) - StreamID-native ONLY
  // 0x20 reserved
  StreamStart: 0x21, // [16]u8: Start StreamID for reads (exclusive)
  StreamEnd: 0x22, // [16]u8: End StreamID for reads (inclusive)
  StreamTail: 0x23, // void: Flag indicating tail read (start from end of stream)
  Partition: 0x24, // u32: Explicit partition index
  PartitionKey: 0x25, // string: Key for partition routing
  MaxAgeSeconds: 0x26, // u64: Maximum age in seconds for retention
  DryRun: 0x28, // void: Flag to preview what would be deleted without deleting
  RetentionCount: 0x29, // u64: a stream keeps at most this many records (0 = no bound)
  RetentionAge: 0x2a, // u64: a stream trims records older than this many seconds (0 = no bound)
  Force: 0x2c, // void: Allow a destructive op, e.g. deleting a non-empty stream
  RetentionAgeClear: 0x2d, // void: an alter drops the stream's age bound
  RetentionCountClear: 0x2e, // void: an alter drops the stream's count bound

  // Consumer Group Options (0x30 - 0x3F)
  AckTimeoutMS: 0x30, // u32: A group's lease: a record not acked this long is redelivered (5 s to 12 h; default 30 s)
  MaxDeliver: 0x31, // u8: A group's attempts: a record is dead once nacked or expired this many times (1 to 255; default 5)
  Dead: 0x32, // void: A nack dead-letters its records now
  Abandon: 0x34, // void: A nack hands its records back unstarted: ready at once, the delivery counted, no failure

  // Time-Series Options (0x60 - 0x6F)
  TSFromNS: 0x60, // i64: a query's start, inclusive, in Unix ns (0 = none)
  TSToNS: 0x61, // i64: a query's end, inclusive, in Unix ns (0 = none)
  TSWindowNS: 0x62, // i64: a query's window, in ns (absent = a minute; 0 is refused)
  TSAggregation: 0x63, // string: Aggregation function name (avg, sum, count, min, max)
  TSField: 0x64, // string: Field name filter (empty = "value")
  TSTags: 0x65, // string: Comma-separated tag filters "key=val,key2=val2"
  TSTimestampNS: 0x67, // i64: a write's time in Unix ns (0 = the server's time)
  TSRawTTL: 0x68, // string: Raw data TTL (e.g., "7d")
  TSDownsample: 0x69, // string: refused: downsampling isn't supported
} as const;

export type OptionTag = (typeof OptionTag)[keyof typeof OptionTag];

/**
 * One page of a KV scan: the key names, and the cursor for the next page
 * (null on the last page).
 */
export interface ScanResult {
  keys: string[];
  cursor: Uint8Array | null;
  /** Served from state that may be behind: a halted shard's, as of the entry it halted at, or a read-blocked node's; not an error. */
  stale: boolean;
}

/**
 * One version of a key, from KV history.
 */
export interface VersionEntry {
  version: bigint;
  /** When the version was written, in ms since the Unix epoch. */
  atMs: bigint;
  /** Whether this version is a delete; its value is then empty. */
  deleted: boolean;
  value: Uint8Array;
}

/**
 * Result of a KV incr: the counter's new value and the key's new version.
 */
export interface KVIncrResult {
  value: bigint;
  version: bigint;
}

/**
 * Result of a successful KV put.
 *
 * The `version` is the new version assigned by the server, suitable for CAS
 * on the next write via {@link PutOptions.casVersion}.
 */
export interface PutResult {
  version: bigint;
}

/**
 * Result of a successful KV transaction commit.
 *
 * `commitIndex` is the Raft log index of the committed batch and `opCount`
 * is the number of buffered operations applied atomically.
 */
export interface KVCommitResult {
  commitIndex: bigint;
  opCount: number;
}

/**
 * Result of a KV get that found a key.
 *
 * `kv.get` returns `null` when the key is missing; check before dereferencing.
 */
export interface GetResult {
  value: Uint8Array;
  version: bigint;
  /** When the key's TTL runs out, in ms since the Unix epoch; null with no TTL. */
  expiresAtMs: bigint | null;
  /** Served from state that may be behind: a halted shard's, as of the entry it halted at, or a read-blocked node's; not an error. */
  stale: boolean;
}

/**
 * Result of a KV jsonGet that found the key and path: the JSON at the path
 * and the document's version.
 */
export interface JsonGetResult {
  value: Uint8Array;
  version: bigint;
  /** Served from state that may be behind: a halted shard's, as of the entry it halted at, or a read-blocked node's; not an error. */
  stale: boolean;
}

/**
 * Result of a KV exists: whether the key exists, and its version (0 when
 * absent).
 */
export interface KVExistsResult {
  exists: boolean;
  version: bigint;
  /** Served from state that may be behind: a halted shard's, as of the entry it halted at, or a read-blocked node's; not an error. */
  stale: boolean;
}

/**
 * One page of a key's versions, newest first. When `more` is set, older
 * kept versions follow: ask again with `beforeVersion` set to the last
 * version here.
 */
export interface HistoryResult {
  versions: VersionEntry[];
  more: boolean;
  /** Served from state that may be behind: a halted shard's, as of the entry it halted at, or a read-blocked node's; not an error. */
  stale: boolean;
}

/**
 * One entry in a {@link KV.mget} response. `found` is false when the key
 * did not exist; in that case `value` is empty and `version` is `0n`.
 */
export interface MGetEntry {
  key: string;
  value: Uint8Array;
  version: bigint;
  found: boolean;
  /** Served from state that may be behind: a halted shard's, as of the entry it halted at, or a read-blocked node's; not an error. */
  stale: boolean;
}

/**
 * A dequeued message, leased to its consumer.
 */
export interface Message {
  seq: bigint;
  payload: Uint8Array;
  enqueuedAtMs: bigint;
  /** Its deliveries, this one included: more than 1 once a lease ran out or it failed. */
  deliveries: number;
  priority: number;
}

/**
 * The messages a report names, from one dequeue: the consumer that took
 * them, the delivery's token (term, index), and each message's seq and
 * deliveries. A `DequeueResult` is one; to report on some of its messages,
 * pass it with `messages` narrowed.
 */
export interface QueueDelivery {
  consumer: string;
  term: bigint;
  index: bigint;
  messages: readonly { seq: bigint; deliveries: number }[];
}

/**
 * The messages a dequeue took, leased to `consumer` until `expiresAtMs`
 * unless completed, failed or touched first. Empty when nothing was ready.
 */
export interface DequeueResult extends QueueDelivery {
  messages: Message[];
  /** When the lease runs out without a touch, in ms since the Unix epoch; 0 when nothing was taken, or with ack. */
  expiresAtMs: bigint;
}

/** Why a report left a message alone. */
export const QueueRefusal = {
  /** Completed already, or not in this queue: for a complete, it is done. */
  Gone: 0,
  /** Delivered again since this delivery. */
  DeliveredAgain: 1,
  /** Another consumer holds it. */
  OtherHolder: 2,
  /** Its lease ran out. */
  Expired: 3,
  /** It was failed, or handed back. */
  Released: 4,
  /** No one holds it. */
  NotHeld: 5,
  /** A dead-letter requeue or delete named it, and it isn't dead. */
  NotDead: 6,
  /** A group steal named it, and its holder kept its lease moving within the idle time named. */
  NotIdle: 7,
} as const;

export type QueueRefusal = (typeof QueueRefusal)[keyof typeof QueueRefusal];

/**
 * What a complete, fail or touch did: how many messages it applied to, and
 * each one it didn't, with why. These come inside an ok answer.
 */
export interface QueueReportResult {
  applied: number;
  refused: { seq: bigint; why: QueueRefusal; reason: string }[];
}

/** A touch's result, with when the lease now runs out. */
export interface QueueTouchResult extends QueueReportResult {
  /** In ms since the Unix epoch. */
  expiresAtMs: bigint;
}

// ============================================================================
// STREAM TYPES
// ============================================================================

/**
 * Storage tier of a stream record.
 */
export const StorageTier = {
  /** Served from the in-memory log. */
  Hot: 0,
  /** Served from the warm store after leaving the in-memory log. */
  Warm: 1,
  /** Read back from the log's segments on disk, past the warm store. */
  Disk: 2,
  /** A tier this SDK doesn't know: a newer server's. */
  Unknown: 255,
} as const;

export type StorageTier = (typeof StorageTier)[keyof typeof StorageTier];

/**
 * A single stream record/event.
 */
export interface StreamRecord {
  /** Full StreamID (timestamp_ms + sequence) */
  id: StreamID;
  /** Storage tier the record was served from */
  tier: StorageTier;
  /** Stream name (identifies which stream the record came from) */
  stream: string;
  /** Event payload */
  payload: Uint8Array;
  /** Optional headers (key-value pairs) */
  headers: Record<string, string> | null;
}

/**
 * Result of appending a record to a stream.
 */
export interface StreamAppendResult {
  /** StreamID assigned to the record */
  id: StreamID;
}

/**
 * Result of reading from a stream.
 */
export interface StreamReadResult {
  /** Records read from the stream */
  records: StreamRecord[];
}

/**
 * Result of a stream info query.
 */
export interface StreamInfoResult {
  firstId: StreamID;
  lastId: StreamID;
  count: bigint;
  bytes: bigint;
  partitionCount: number;
  /** Records older than this many seconds are trimmed; 0 for no age bound. */
  retentionAgeS: bigint;
  /** The stream keeps at most this many records; 0 for no count bound. */
  retentionCount: bigint;
}

/**
 * Settings for stream.create. Unset, each is the server's default: one
 * partition and no retention.
 */
export interface StreamCreateOptions {
  namespace?: string;
  /** Partitions, at least 1. */
  partitions?: number;
  /** Trim records older than this many seconds. */
  retentionAgeS?: bigint;
  /** Keep at most this many records. */
  retentionCount?: bigint;
}

/**
 * Settings for stream.alter: each one given replaces the stream's; unset
 * (or 0) leaves it as it is. A clear drops that bound, so the stream keeps
 * records of any age, or any number of them; setting and clearing the same
 * bound in one alter is refused.
 */
export interface StreamAlterOptions {
  namespace?: string;
  retentionAgeS?: bigint;
  retentionCount?: bigint;
  /** Drop the stream's age bound. */
  clearRetentionAge?: boolean;
  /** Drop the stream's count bound. */
  clearRetentionCount?: boolean;
}

/**
 * Options for stream append operations.
 */
export interface StreamAppendOptions {
  namespace?: string;
  /** Partition key for routing (optional - uses round-robin if not provided) */
  partitionKey?: string;
  /** Explicit partition index (optional - uses partitionKey hash if not provided) */
  partition?: number;
  /** Headers stored with the record (keys and values up to 65535 bytes each). */
  headers?: Record<string, string>;
}

/**
 * 128-bit stream identifier composed of timestamp_ms and sequence.
 * Binary layout (big-endian for lexicographic sorting):
 * [timestamp_ms: u64 BE][sequence: u64 BE]
 */
export class StreamID {
  constructor(
    /** Unix timestamp in milliseconds */
    public readonly timestampMs: bigint,
    /** Sequence number within the millisecond */
    public readonly sequence: bigint
  ) {}

  /** Create a StreamID from timestamp only (sequence = 0). */
  static fromTimestamp(timestampMs: bigint): StreamID {
    return new StreamID(timestampMs, 0n);
  }

  /** Parse a 16-byte big-endian binary StreamID. */
  static parse(data: Uint8Array): StreamID {
    if (data.length < 16) {
      throw new Error(`StreamID requires 16 bytes, got ${data.length}`);
    }
    const view = new DataView(data.buffer, data.byteOffset);
    const timestampMs = view.getBigUint64(0, false); // big-endian
    const sequence = view.getBigUint64(8, false); // big-endian
    return new StreamID(timestampMs, sequence);
  }

  /** Return the 16-byte big-endian binary representation. */
  toBytes(): Uint8Array {
    const buf = new Uint8Array(16);
    const view = new DataView(buf.buffer);
    view.setBigUint64(0, this.timestampMs, false); // big-endian
    view.setBigUint64(8, this.sequence, false); // big-endian
    return buf;
  }
}

/**
 * Options for stream read operations.
 */
export interface StreamReadOptions {
  namespace?: string;
  /** Read records after this position (exclusive): pass the last id seen to continue. If undefined and tail is false, reads from beginning. */
  start?: StreamID;
  /** End position (inclusive). If undefined, reads to end of stream. */
  end?: StreamID;
  /** If true, start from end of stream (tail mode). */
  tail?: boolean;
  /** Maximum number of records to return */
  limit?: number;
  /** Explicit partition index to read from. */
  partition?: number;
  /**
   * Block for up to this many milliseconds waiting for new records.
   * - undefined/not set or 0: don't wait (immediate return)
   * - up to 300000 (5 minutes); more throws BlockTooLongError
   */
  blockMs?: number;
}

/** The most records one group read takes, and one ack, nack or touch names. */
export const MAX_GROUP_BATCH = 100;
/** The longest consumer group name, in bytes. */
export const MAX_GROUP_NAME = 256;

/**
 * Options for a consumer group read.
 */
export interface StreamGroupOptions {
  namespace?: string;
  /** Consumer group name, at most 256 bytes; a read creates the group, at its defaults, if it doesn't exist. */
  group: string;
  /** The consumer the records are leased to; the server's "default" when empty. */
  consumer: string;
  /** Most records to take, 1 to 100 (the server's 100 when unset). */
  limit?: number;
  /**
   * Block for up to this many milliseconds waiting for new records.
   * - undefined/not set or 0: don't wait (immediate return)
   * - up to 300000 (5 minutes); more throws BlockTooLongError
   */
  blockMs?: number;
}

/**
 * Options for creating a consumer group. Unset, each takes the server's
 * default. A group that exists with other settings is refused ConflictError.
 */
export interface StreamGroupCreateOptions {
  namespace?: string;
  /** The lease: a record not acked or touched this long is delivered again. 5000 to 43200000 (12 h); 30000 by default. */
  ackTimeoutMs?: number;
  /** A record nacked or expired this many times is dead. 1 to 255; 5 by default. */
  maxDeliver?: number;
}

/**
 * A record a group read leased: a stream record, and how many times it
 * has been delivered, this one included.
 */
export interface StreamGroupRecord extends StreamRecord {
  /** More than 1 once a lease ran out or it was nacked. */
  deliveries: number;
}

/**
 * The records an ack, nack or touch names, from one group read: the
 * consumer that took them, the read's delivery token (term, index), and
 * each record's id and deliveries. A `StreamGroupReadResult` is one; to
 * report on some of its records, pass it with `records` narrowed.
 */
export interface StreamGroupDelivery {
  consumer: string;
  term: bigint;
  index: bigint;
  records: readonly { id: StreamID; deliveries: number }[];
}

/**
 * What a group read took, leased to `consumer` until `expiresAtMs` unless
 * acked, nacked or touched first. Empty when nothing was ready.
 */
export interface StreamGroupReadResult extends StreamGroupDelivery {
  records: StreamGroupRecord[];
  /** When the lease runs out without a touch, in ms since the Unix epoch; 0 when nothing was taken. */
  expiresAtMs: bigint;
}

/**
 * Options for a group ack or touch.
 */
export interface StreamGroupReportOptions {
  namespace?: string;
  /** Consumer group name. */
  group: string;
}

/**
 * Options for a group nack.
 */
export interface StreamGroupNackOptions extends StreamGroupReportOptions {
  /** Ready again after this many ms, at most 86400000 (a day); 0 by default. */
  delayMs?: number;
  /** Dead at once, whatever attempts are left. */
  dead?: boolean;
  /** Why the records failed, kept with a dead record: at most 1024 bytes, longer throws before a round trip. */
  error?: string;
  /**
   * Hand the records back unstarted: ready again at once, the delivery
   * counted but no failure. Only for records the consumer never started
   * (it is stopping); it takes no `delayMs`, `dead` or `error`. An
   * abandoned record is never dead-lettered, so abandoning on errors
   * would hand a poison record out forever: nack those.
   */
  abandon?: boolean;
}

/**
 * What a group ack, nack or touch did: how many records it applied to, and
 * each one it didn't, with why (the same codes as a queue report's). These
 * come inside an ok answer: a stale report applies nothing and is not an
 * error.
 */
export interface StreamGroupReportResult {
  applied: number;
  refused: { id: StreamID; why: QueueRefusal; reason: string }[];
}

/** A group touch's result, with when the lease now runs out. */
export interface StreamGroupTouchResult extends StreamGroupReportResult {
  /** In ms since the Unix epoch; 0 when it applied to none. */
  expiresAtMs: bigint;
}

/**
 * Options for deleting a stream.
 */
export interface StreamDeleteOptions {
  namespace?: string;
  /** Delete the stream even if it has records; without it a non-empty stream is refused. */
  force?: boolean;
}

/**
 * A stream's consumer group, as groupList shows it. Members are the
 * consumers holding its records now; pending is its records ready or
 * leased.
 */
export interface StreamGroupInfo {
  name: string;
  members: number;
  pending: bigint;
  createdAtMs: bigint;
  ackTimeoutMs: number;
  maxDeliver: number;
  /** When the group was last delivered a record, in ms since the Unix epoch; 0 if never. */
  lastDeliveredMs: bigint;
  lastDeliveredSeq: bigint;
}

/** A stream's consumer groups. */
export interface StreamGroupListResult {
  groups: StreamGroupInfo[];
  /** The stream has more groups than the answer holds. */
  more: boolean;
}

/**
 * A consumer group's member, as groupMembers shows it: a consumer holding
 * its records now, how many (`pending`), since when (`joinedAtMs`: its
 * oldest delivery still out) and its latest delivery (`lastActiveMs`).
 */
export interface StreamGroupMember {
  id: string;
  state: "active" | "leaving";
  pending: number;
  joinedAtMs: bigint;
  /** When it was last delivered to; absent if never. */
  lastActiveMs?: bigint;
}

/** A consumer group's members. */
export interface StreamGroupMembersResult {
  members: StreamGroupMember[];
  /** The group has more members than the answer holds. */
  more: boolean;
}

/**
 * Options for KV get operations.
 */
export interface GetOptions {
  namespace?: string;
  /**
   * Wait up to this many milliseconds for what `waitFor` names: 0 or unset
   * doesn't wait; at most 300000 (5 minutes), more throws BlockTooLongError.
   */
  waitMs?: number;
  /** What a wait waits for: the key to exist (the default) or its next version. */
  waitFor?: WaitFor;
}

/**
 * Options for KV put operations.
 */
export interface PutOptions {
  namespace?: string;
  /** Time-to-live in milliseconds (0 = no expiration). */
  ttlMs?: bigint;
  /** When the write may happen; Always when unset. */
  condition?: Condition;
  /** The key's version the write requires; 0n means it doesn't exist. */
  casVersion?: bigint;
}

/**
 * Options for KV delete operations.
 */
export interface DeleteOptions {
  namespace?: string;
  /**
   * The key's version the delete requires; a mismatch throws a conflict with
   * reason CasMismatch. For race-free "only the owner deletes" (locks, leases).
   */
  casVersion?: bigint;
}

/**
 * Options for KV scan operations.
 */
export interface ScanOptions {
  namespace?: string;
  /** The cursor the previous page returned; unset for the first page. */
  cursor?: Uint8Array;
  /** Most names to return, 1 to 1024; 1024 when unset. */
  limit?: number;
}

/**
 * Options for KV history operations.
 */
export interface HistoryOptions {
  namespace?: string;
  /** Most versions to return, 1 to 65; 10 when unset. */
  limit?: number;
  /** Only versions older than this one (exclusive); unset starts from the newest. */
  beforeVersion?: bigint;
}

/**
 * Options for KV incr operations.
 */
export interface KVIncrOptions {
  namespace?: string;
  /** Defaults to +1 when omitted. Negative values decrement. */
  delta?: bigint;
}

/**
 * Options for KV expire operations.
 */
export interface KVExpireOptions {
  namespace?: string;
  /**
   * The key's version the expire requires; a mismatch throws a conflict with
   * reason CasMismatch. For race-free lease renewal ("only the owner extends
   * the TTL").
   */
  casVersion?: bigint;
}

/**
 * Options for KV exists operations.
 */
export interface KVExistsOptions {
  namespace?: string;
}

/**
 * Options for KV JSON operations.
 */
export interface KVJsonOptions {
  namespace?: string;
}

/**
 * Options for KV mget operations.
 */
export interface KVMGetOptions {
  namespace?: string;
}

/**
 * Options for queue enqueue operations.
 */
export interface EnqueueOptions {
  namespace?: string;
  /** 0-255; lower is taken first. Unset is 0, so it is taken before any explicit priority. */
  priority?: number;
  /** How long before the message is ready, at most 86400000 ms (a day). */
  delayMs?: number;
}

/**
 * Options for queue dequeue operations.
 */
export interface DequeueOptions {
  namespace?: string;
  /** Wait for messages if the queue is empty, in ms. 0 = don't wait, max 300000. */
  blockMs?: number;
  /** Who takes them: complete, fail and touch must name the same. Up to 4082 bytes; "" when unset. */
  consumer?: string;
  /** How long they're held without a touch, 5000 to 43200000 ms; the server's 30 s when unset. */
  leaseMs?: number;
  /**
   * Complete them as they're taken: a one-shot consume. The answer comes
   * once the complete applies; if the leader fails in between, they come
   * back once their lease runs out.
   */
  ack?: boolean;
}

/**
 * Options for queue complete and touch operations.
 */
export interface QueueReportOptions {
  namespace?: string;
}

/**
 * Options for queue fail operations.
 */
export interface QueueFailOptions {
  namespace?: string;
  /** How long before they're ready again, at most 86400000 ms (default 0). */
  delayMs?: number;
  /** Dead-letter them now, whatever attempts are left (default false). */
  dead?: boolean;
  /** Why they failed, up to 1024 bytes; longer is cut. */
  error?: string;
}

/**
 * Options for a dead-letter list, a queue's or a group's.
 */
export interface DLQListOptions {
  namespace?: string;
  /** Most dead letters on the page, 1 to 100 (default 20). */
  limit?: number;
  /** The previous page's `cursor`; unset for the first page. Opaque. */
  cursor?: Uint8Array | null;
}

/**
 * A queue's dead letter, as dlqList shows it.
 */
export interface DeadLetter {
  seq: bigint;
  priority: number;
  /** Times it was delivered. */
  deliveries: number;
  /** Times it failed: failed by its consumer, or its lease ran out. */
  failures: number;
  enqueuedAtMs: bigint;
  /** When it died, in ms since the Unix epoch. */
  deadAtMs: bigint;
  /** The payload's whole length; `payload` holds at most its first 4 KiB. */
  size: number;
  payload: Uint8Array;
  /** Its last error, its first 256 bytes. */
  error: string;
}

/**
 * A page of a queue's dead letters, oldest dead first.
 */
export interface DLQListResult {
  messages: DeadLetter[];
  /** Pass as the next call's cursor; null on the last page. */
  cursor: Uint8Array | null;
}

/**
 * Which dead letters a requeue or delete takes: those named (1 to 100), or,
 * with `all`, the oldest, a batch of up to `limit` (1 to 100, 100 by
 * default) per call. Name some or set `all`, not both.
 */
export interface DLQSelectOptions {
  namespace?: string;
  all?: boolean;
  limit?: number;
}

/** Options for a dead-letter delete. */
export interface DLQDeleteOptions extends DLQSelectOptions {
  /** Count what it would delete, and delete nothing. */
  dryRun?: boolean;
}

/**
 * What a queue dead-letter requeue or delete did: how many it applied to
 * (with dry run, would), each one named it didn't, with why (NotDead, or
 * Gone), and, with `all`, whether dead letters remain past this batch.
 */
export interface QueueDLQResult extends QueueReportResult {
  more: boolean;
}

/**
 * A consumer group's dead letter, as groupDlqList shows it.
 */
export interface GroupDeadLetter {
  id: StreamID;
  /** Times it was delivered. */
  deliveries: number;
  /** Times it failed: nacked, or its lease ran out. */
  failures: number;
  /** When it died, in ms since the Unix epoch. */
  deadAtMs: bigint;
  /** Its last error, its first 256 bytes. */
  error: string;
}

/**
 * A page of a group's dead letters, oldest dead first.
 */
export interface GroupDLQListResult {
  dead: GroupDeadLetter[];
  /** Pass as the next call's cursor; null on the last page. */
  cursor: Uint8Array | null;
}

/**
 * What a group dead-letter requeue or delete did: how many it applied to
 * (with dry run, would), each one named it didn't, with why, and, with
 * `all`, whether dead letters remain past this batch.
 */
export interface GroupDLQResult extends StreamGroupReportResult {
  more: boolean;
}

/**
 * Options for a group steal.
 */
export interface StreamGroupStealOptions {
  namespace?: string;
  /** Consumer group name. */
  group: string;
  /** Who takes the records. */
  consumer: string;
  /**
   * Take only records idle this long, 1 to 43200000 ms: idle is the time
   * since their holder last read, stole or touched them.
   */
  minIdleMs: number;
  /** The lease they're taken for, 5000 to 43200000 ms; the group's when unset. */
  leaseMs?: number;
}

/**
 * What a steal took: a new delivery to `consumer`, which acks, nacks and
 * touches name as they name a read's. Records it didn't take come back in
 * `refused` (NotIdle, or a code saying the delivery named is over).
 */
export interface StreamGroupStealResult extends StreamGroupDelivery {
  /** The records taken, with their new deliveries. */
  records: { id: StreamID; deliveries: number }[];
  /** When the new lease runs out without a touch, in ms since the Unix epoch; 0 when none was taken. */
  expiresAtMs: bigint;
  refused: StreamGroupReportResult["refused"];
}

/**
 * Options for queue peek operations.
 * Peek reads messages without creating leases (non-consuming read).
 */
export interface PeekOptions {
  namespace?: string;
}

/**
 * A ready message, as peek shows it.
 */
export interface PeekedMessage {
  seq: bigint;
  priority: number;
  /** Times it was delivered; more than 0 once a lease ran out or it failed. */
  deliveries: number;
  enqueuedAtMs: bigint;
  /** The payload's whole length; `payload` holds at most its first 4 KiB. */
  size: number;
  payload: Uint8Array;
}

/**
 * A queue's next ready messages, in the order a dequeue takes them.
 */
export interface PeekResult {
  messages: PeekedMessage[];
  /** More may follow: the limit, the answer's room or a run of taken messages stopped it. */
  more: boolean;
}

/**
 * Raw response from the server.
 */
export interface RawResponse {
  status: StatusCode;
  data: Uint8Array;
  requestId: bigint;
  /**
   * A halted shard answered this read from its state just before the entry
   * it halted at (the RESPONSE_STALE flag). Not an error.
   */
  stale?: boolean;
}

/**
 * Transport interface for sending and receiving data.
 * Implemented by TCP (Node.js) and WebSocket (browser) transports.
 */
export interface Transport {
  /** Connect to the server */
  connect(): Promise<void>;

  /** Close the connection */
  close(): Promise<void>;

  /** Check if connected */
  isConnected(): boolean;

  /** Send data and receive response */
  sendAndReceive(data: Uint8Array): Promise<Uint8Array>;
}

/**
 * Logger interface for Flo SDK.
 * Implement this to integrate with your logging system.
 */
export interface Logger {
  debug(message: string, ...args: unknown[]): void;
  warn(message: string, ...args: unknown[]): void;
  error(message: string, ...args: unknown[]): void;
}

/**
 * Console-based logger implementation.
 */
export const consoleLogger: Logger = {
  debug: (message, ...args) => console.log(`[flo] ${message}`, ...args),
  warn: (message, ...args) => console.warn(`[flo] ${message}`, ...args),
  error: (message, ...args) => console.error(`[flo] ${message}`, ...args),
};

/**
 * Silent logger (no-op).
 */
export const silentLogger: Logger = {
  debug: () => {},
  warn: () => {},
  error: () => {},
};

/**
 * Client options for Flo client.
 */
export interface ClientOptions {
  /** Default namespace for operations */
  namespace?: string;

  /** Connection and operation timeout in milliseconds */
  timeoutMs?: number;

  /**
   * Logger for SDK messages.
   * - `true`: use console logger
   * - `false` or omitted: silent (no logging)
   * - Logger object: use custom logger implementation
   */
  logger?: boolean | Logger;

  /**
   * How requests the server refused without running them (overloaded or
   * unavailable, ran = no) are sent again. Unset fields take the defaults:
   * `{ maxAttempts: 4, initialBackoffMs: 50, maxBackoffMs: 1000 }`.
   * `{ maxAttempts: 1 }` turns retrying off.
   */
  retry?: Partial<RetryPolicy>;

  /**
   * The key to present on each connection (default: `FLO_API_KEY`, if set).
   * Text that isn't a key throws InvalidApiKeyError when the client is made.
   * The connection isn't encrypted, so a key goes only to a loopback address
   * unless `trustedNetwork` is set.
   */
  apiKey?: string;

  /**
   * Only trusted hosts can reach the network between the client and the
   * server, so a key may cross it unencrypted (default: whether
   * `FLO_PLAINTEXT_CLIENTS` is `trusted-network`).
   */
  trustedNetwork?: boolean;
}

/**
 * Client options for Flo web client (browser).
 * Extends base options with authentication support.
 */
export interface WebClientOptions extends ClientOptions {
  /**
   * Authentication token (JWT or API key) for the connection.
   * Sent as query parameter during WebSocket upgrade handshake.
   * Server validates token before establishing connection.
   */
  authToken?: string;

  /**
   * Callback invoked when authentication fails.
   * Should return a new auth token for retry.
   * If not provided, auth failures will throw an error.
   */
  onAuthRequired?: () => Promise<string>;
}

// ============================================================================
// ACTION TYPES
// ============================================================================

/**
 * Action type enumeration.
 */
export const ActionType = {
  /** External worker-based action */
  User: 0,
  /** WebAssembly action */
  Wasm: 1,
} as const;

export type ActionType = (typeof ActionType)[keyof typeof ActionType];

/**
 * Status of an action run.
 */
export interface ActionRunStatus {
  runId: string;
  status: "pending" | "running" | "completed" | "failed" | "cancelled" | "timed_out";
  /** When it was invoked, ms since the epoch. */
  createdAtMs: bigint;
  /** When a worker first claimed it; absent until then. */
  startedAtMs?: bigint;
  /** When it finished; absent until then. */
  completedAtMs?: bigint;
  /** Attempts begun so far, the current one included. */
  attempt: number;
  /**
   * What the worker completed it with: its first 256 bytes; absent until it
   * completes. `outputTruncated` says whether more were cut; the whole is
   * the detail of the run's `action_settled` history event.
   */
  output?: Uint8Array;
  /**
   * Why its last attempt failed, if one did: its first 256 bytes.
   * `errorTruncated` says whether more were cut; the whole is in the run's
   * history.
   */
  errorMessage?: string;
  /**
   * The worker that holds the run, or last held it; absent until a worker
   * takes it. Only the leader knows a take at once: other nodes learn it at
   * the run's next update.
   */
  workerId?: string;
  /** The outcome a completed run's worker named; absent for success. */
  outcome?: string;
  /**
   * Why its lease, past due, hasn't ended yet: the run ends a workflow
   * step, and its end waits for room on the calling workflow's shard.
   * Absent otherwise.
   */
  held?: string;
  /** Whether `output` is only the result's first 256 bytes. */
  outputTruncated: boolean;
  /** Whether `errorMessage` is only the error's first 256 bytes. */
  errorTruncated: boolean;
}

/**
 * Result of invoking an action.
 */
export interface ActionInvokeResult {
  runId: string;
}

/**
 * A registered action, as action.list shows it.
 */
export interface ActionListEntry {
  name: string;
  /** Its version, counting registrations. */
  version: number;
  owner: string;
  /** Its lease: how long a worker holds a run without touching it. */
  timeoutMs: bigint;
  maxAttempts: number;
  /** When it was first registered, in ms since the Unix epoch. */
  createdAtMs: bigint;
}

/**
 * A page of registered actions.
 */
export interface ActionListResult {
  actions: ActionListEntry[];
  /** Whether another page follows. */
  hasMore: boolean;
  /** Pass as the next call's cursor; null on the last page. */
  cursor: Uint8Array | null;
}

/**
 * Options for registering an action. Registering replaces the action's
 * settings: the last registration wins.
 */
export interface ActionRegisterOptions {
  namespace?: string;
  /**
   * The action's lease: how long a worker holds a run without completing,
   * failing or touching it before the run is taken back. 5000 to 43200000
   * ms. Unset or 0 sends 0, and the server's default lease of 300000
   * applies. However often it is touched, a worker holds one delivery at
   * most 12 h.
   */
  timeoutMs?: number;
  /** Attempts in all, counting the first; the server keeps it within 1 to 1000 (default 3). */
  maxRetries?: number;
  owner?: string;
}

/**
 * Options for invoking an action.
 */
export interface ActionInvokeOptions {
  namespace?: string;
  /**
   * Required worker labels as a JSON object string, e.g. '{"gpu":true}'.
   * Only workers whose registered labels contain every key/value receive the run.
   */
  labels?: string;
}

/**
 * Options for getting action status.
 */
export interface ActionStatusOptions {
  namespace?: string;
}

/**
 * Options for listing actions.
 */
export interface ActionListOptions {
  namespace?: string;
  /** Most names on the page (default 100). */
  limit?: number;
  /** The previous page's cursor; omit for the first page. */
  cursor?: Uint8Array | null;
  prefix?: string;
}

/**
 * Options for deleting an action.
 */
export interface ActionDeleteOptions {
  namespace?: string;
}

/**
 * Options for an action's info.
 */
export interface ActionInfoOptions {
  namespace?: string;
}

/**
 * An action's definition, its runs by status and how long its newest
 * completed runs took.
 */
export interface ActionInfo {
  owner: string;
  /** Its version, counting registrations. */
  version: number;
  /** Its lease. */
  timeoutMs: bigint;
  maxAttempts: number;
  /** When it was first registered, in ms since the Unix epoch. */
  createdAtMs: bigint;
  /** Runs waiting for a worker. */
  pending: bigint;
  /** Runs a worker holds. */
  running: bigint;
  completed: bigint;
  /** Runs that failed for good. */
  failed: bigint;
  /** Runs whose last attempt timed out. */
  timedOut: bigint;
  /** Older runs weren't read: the latencies are from the newest 10,000 runs. */
  latencySampled: boolean;
  /** Worker-completed runs measured among the newest 10,000; the latencies are absent while it is 0. */
  latencyCount: bigint;
  latencyAvgMs?: bigint;
  latencyP50Ms?: bigint;
  latencyP95Ms?: bigint;
  latencyMaxMs?: bigint;
}

/** Where an action.listRuns page starts: the run the last page ended at. */
export interface ActionRunCursor {
  /** The run's invoke time, in ms since the Unix epoch. */
  createdAtMs: bigint;
  runId: string;
}

/** Options for an action's list of runs. */
export interface ActionListRunsOptions {
  namespace?: string;
  /** Most runs on the page, 1 to 1024; absent is the server's 100. */
  limit?: number;
  /** The previous page's `cursor`; absent reads the first page. */
  after?: ActionRunCursor | null;
}

/** One run in an action.listRuns page. */
export interface ActionRunEntry {
  runId: string;
  status: ActionRunStatus["status"];
  createdAtMs: bigint;
  /** When a worker first took it; absent before that. */
  startedAtMs?: bigint;
  /** When it ended; absent while it runs. */
  completedAtMs?: bigint;
}

/**
 * A page of an action's runs, newest first. It can hold fewer than the
 * limit, even none, while `cursor` is set: read on until it is null.
 */
export interface ActionRunListResult {
  runs: ActionRunEntry[];
  /** Where the next page starts; null on the last page. */
  cursor: ActionRunCursor | null;
}

/** Options for deleting a run. */
export interface RunDeleteOptions {
  namespace?: string;
}

// ============================================================================
// WORKER TYPES
// ============================================================================

/**
 * Worker type identifies the kind of worker.
 */
export const WorkerType = {
  /** Processes action tasks */
  Action: 0,
  /** Processes stream records */
  Stream: 1,
} as const;

export type WorkerType = (typeof WorkerType)[keyof typeof WorkerType];

/**
 * Worker health status.
 */
export const WorkerStatus = {
  Active: 0,
  Idle: 1,
  Draining: 2,
  Unhealthy: 3,
} as const;

export type WorkerStatus = (typeof WorkerStatus)[keyof typeof WorkerStatus];

/**
 * Process kind identifies what a registered process does.
 */
export const ProcessKind = {
  /** Handles an action */
  Action: 0,
  /** Consumes a stream */
  StreamConsumer: 1,
} as const;

export type ProcessKind = (typeof ProcessKind)[keyof typeof ProcessKind];

/**
 * A process entry describing what a worker handles.
 */
export interface ProcessEntry {
  name: string;
  kind: ProcessKind;
}

/**
 * Which delivery of a run a report names: complete, fail and touch echo
 * these from the task, and the server refuses one that names a delivery
 * the run has moved on from (StaleReportError).
 */
export interface TaskDelivery {
  runId: string;
  /** The run's namespace: reports go there. */
  namespace: string;
  /** The run's deliveries, this one included. */
  deliveries: number;
  /** The term the delivery was made in. */
  term: bigint;
  /** The log index the delivery was made at. */
  index: bigint;
  /** The action the run invokes. */
  action: string;
}

/**
 * A task assigned to a worker: one delivery of a run.
 */
export interface TaskAssignment extends TaskDelivery {
  /** The task's id as the CLI prints it, `run:deliveries:term:index:action` (see formatTaskId). */
  taskId: string;
  /** When the run was invoked, in ms since the Unix epoch. */
  createdAtMs: bigint;
  /** The run's failures so far, plus one. */
  attempt: number;
  /** How long the worker holds it without a touch. */
  leaseMs: bigint;
  /** The workflow run that invoked this action, when one did. */
  callerRunId?: string;
  /** That run's workflow. */
  callerWorkflowName?: string;
  /** The run's input, as invoked. */
  input: Uint8Array;
}

/**
 * Result of awaiting a task.
 */
export interface WorkerAwaitResult {
  /** Task if available, null if no task */
  task: TaskAssignment | null;
}

/**
 * A registered worker, as worker.list answers.
 */
export interface WorkerInfo {
  id: string;
  type: WorkerType;
  status: WorkerStatus;
  /** Handlers running, as the worker last reported; 0 once it is unhealthy. */
  currentLoad: number;
  maxConcurrency: number;
  tasksCompleted: bigint;
  tasksFailed: bigint;
  registeredAtMs: bigint;
  lastHeartbeatMs: bigint;
  machineId?: string;
}

/**
 * One of a worker's processes, as worker.info answers: what it registered,
 * with its counts.
 */
export interface WorkerProcess {
  name: string;
  kind: ProcessKind;
  runCount: bigint;
  failCount: bigint;
  /** When it last ran, in ms since the Unix epoch. */
  lastRunAtMs: bigint;
}

/**
 * A worker's record, as worker.info answers: its row (as worker.list shows
 * it), the metadata it registered with, and its processes.
 */
export interface WorkerInfoResult {
  worker: WorkerInfo;
  /** The metadata as registered; null when it registered none. */
  metadata: Uint8Array | null;
  processes: WorkerProcess[];
}

/**
 * A page of workers, in id order.
 */
export interface WorkerListResult {
  workers: WorkerInfo[];
  /** Pass as the next call's cursor; null on the last page. */
  cursor: Uint8Array | null;
}

/**
 * Options for registering a worker in the worker registry.
 */
export interface WorkerRegisterOptions {
  namespace?: string;
  /** Worker type (action or stream) */
  workerType?: WorkerType;
  /** Maximum concurrent tasks (default: 10) */
  maxConcurrency?: number;
  /** Actions/streams this worker handles */
  processes?: ProcessEntry[];
  /** Optional JSON metadata */
  metadata?: string;
  /** Machine/host identifier */
  machineId?: string;
}

/**
 * Options for awaiting a task.
 */
export interface WorkerAwaitOptions {
  namespace?: string;
  /** Block waiting for task, in ms. Unset = 30000, 0 = don't wait, max 300000. */
  blockMs?: number;
  /**
   * Up to 64 bytes. An await sent again with the same key, after its answer
   * was lost, gets the task the first one got while its lease runs.
   */
  requestKey?: string;
}

/**
 * Options for completing a task.
 */
export interface WorkerCompleteOptions {
  /** The outcome a workflow step follows; unset or "" is success. */
  outcome?: string;
}

/**
 * Options for failing a task.
 */
export interface WorkerFailOptions {
  /** Run it again while attempts are left; false fails the run now (default true). */
  retry?: boolean;
  /** Hand it back untried: no failure is counted, so its attempt doesn't move (default false). */
  abandoned?: boolean;
  /** How long before it is ready again, at most 86400000 ms (default 0). */
  delayMs?: number;
}

/**
 * Options for a worker's info.
 */
export interface WorkerInfoOptions {
  namespace?: string;
}

/**
 * Options for listing workers.
 */
export interface WorkerListOptions {
  namespace?: string;
  /** Most workers on the page, 1 to 1024 (default 1024). */
  limit?: number;
  /** The previous page's cursor; omit for the first page. */
  cursor?: Uint8Array | null;
  /** Only workers that run this action; unset or empty for all. */
  action?: string;
}

/**
 * Options for worker heartbeat.
 */
export interface WorkerHeartbeatOptions {
  namespace?: string;
}

/**
 * Options for worker deregistration.
 */
export interface WorkerDeregisterOptions {
  namespace?: string;
}

/**
 * Options for draining a worker.
 */
export interface WorkerDrainOptions {
  namespace?: string;
}

// ============================================================================
// WORKFLOW TYPES
// ============================================================================

/**
 * Options for creating a workflow.
 */
export interface WorkflowCreateOptions {
  namespace?: string;
}

/**
 * Options for getting a workflow definition.
 */
export interface WorkflowGetDefinitionOptions {
  namespace?: string;
  /** Specific version to retrieve (optional — latest if omitted) */
  version?: string;
}

/**
 * Options for starting a workflow run.
 */
export interface WorkflowStartOptions {
  namespace?: string;
  /** Specific version to run (default: "latest") */
  version?: string;
  /**
   * Idempotency key — same key returns existing run ID without creating a new one.
   * Keys starting with '_' are reserved for the server and refused.
   */
  idempotencyKey?: string;
  /** Explicit run ID (optional — server generates one if omitted) */
  runId?: string;
}

/**
 * Options for getting workflow run status.
 */
export interface WorkflowStatusOptions {
  namespace?: string;
}

/**
 * Result of a workflow status query.
 */
export interface WorkflowStatusResult {
  run_id: string;
  workflow: string;
  version: string;
  status: string;
  current_step: string;
  input: Uint8Array;
  created_at: bigint;
  started_at?: bigint;
  completed_at?: bigint;
  wait_signal?: string;
  /**
   * The run's output, once it has one. An ended run's is its first 256
   * bytes, and its input is empty: the whole of each is in its history,
   * the output as the `workflow_output` event's detail.
   */
  output?: Uint8Array;
  /** Whether `output` is only the first 256 bytes of the run's output. */
  output_truncated: boolean;
}

/**
 * Options for reading a page of a run's history, a workflow's or an
 * action's. Each field omitted is the server's default.
 */
export interface RunHistoryOptions {
  namespace?: string;
  /**
   * The most events on the page, 1 to 1000; 100 when omitted. 0 is refused
   * before it is sent.
   */
  limit?: number;
  /** The cursor the last page answered; omit for the first page. */
  cursor?: bigint | null;
  /** Newest first, going back from the cursor; oldest first when omitted. */
  newestFirst?: boolean;
}

/**
 * One event of a run's history.
 */
export interface RunHistoryEvent {
  /**
   * What happened, as the server names it: `step_waiting_for_room`, say,
   * once per wait when a step couldn't start because the log was full (it
   * runs again). `workflow_output` carries a workflow run's whole output,
   * and `action_settled` an action run's whole result. `history_lost` and
   * `history_missing` mark a gap: events a repair skipped or the log no
   * longer holds, or not landed by the read's deadline. Expect kinds this
   * SDK doesn't list.
   */
  type: string;
  /** Its detail: an input, a result, an error, a worker. */
  detail: Uint8Array;
  /**
   * For an action's settle, the outcome its worker named. For an action's
   * delivery, retried failure or hand-back, `"truncated"` when `detail` is
   * only the first 256 bytes. Empty otherwise.
   */
  extra: string;
  /** When, in Unix milliseconds. */
  timestampMs: bigint;
}

/**
 * A page of a run's history, in the order asked.
 */
export interface RunHistoryPage {
  events: RunHistoryEvent[];
  /** Whether more events follow. */
  hasMore: boolean;
  /** The cursor that asks for them; null on the last page. */
  cursor: bigint | null;
}

/**
 * Options for listing workflow runs.
 */
export interface WorkflowListRunsOptions {
  namespace?: string;
  /** Only this workflow's runs; omit for every workflow's. */
  workflowName?: string;
  /** Only runs in this status: "pending" | "running" | "waiting" | "completed" | "failed" | "cancelled" | "timed_out". */
  status?: string;
  /** The previous page's cursor; omit for the first page. */
  cursor?: Uint8Array | null;
  /** Only runs whose id, workflow, current step, input or search tags hold this, ignoring case. */
  search?: string;
  /** Most runs on the page: 0 or omitted asks for 100, and the server caps it at 1024. */
  limit?: number;
}

/**
 * A single entry in the workflow runs list.
 */
export interface WorkflowListRunEntry {
  run_id: string;
  workflow: string;
  status: string;
  /** When the run started, in ms since the epoch. */
  created_at: number;
}

/**
 * A page of workflow runs, newest first. A page may hold fewer than `limit`
 * while `hasMore` is true: keep asking until it is false.
 */
export interface WorkflowListRunsResult {
  runs: WorkflowListRunEntry[];
  /** Whether another page follows. */
  hasMore: boolean;
  /** Pass as the next call's cursor; null on the last page. */
  cursor: Uint8Array | null;
}

/**
 * Options for sending a signal to a workflow.
 */
export interface WorkflowSignalOptions {
  namespace?: string;
}

/**
 * Options for cancelling a workflow run.
 */
export interface WorkflowCancelOptions {
  namespace?: string;
}

/**
 * Options for disabling a workflow.
 */
export interface WorkflowDisableOptions {
  namespace?: string;
}

/**
 * Options for enabling a workflow.
 */
export interface WorkflowEnableOptions {
  namespace?: string;
}

/**
 * Options for listing workflow definitions.
 */
export interface WorkflowListDefinitionsOptions {
  namespace?: string;
  /** Most definitions on the page (default 100). */
  limit?: number;
  /** The previous page's cursor; omit for the first page. */
  cursor?: Uint8Array | null;
}

/**
 * A page of workflow definitions. A page may hold fewer than `limit` while
 * `hasMore` is true: keep asking until it is false.
 */
export interface WorkflowListDefinitionsResult {
  definitions: WorkflowDefinitionEntry[];
  /** Whether another page follows. */
  hasMore: boolean;
  /** Pass as the next call's cursor; null on the last page. */
  cursor: Uint8Array | null;
}

/**
 * A single entry in the workflow definitions list.
 */
export interface WorkflowDefinitionEntry {
  name: string;
  version: string;
  created_at: number;
  /** False once the workflow is disabled. */
  enabled: boolean;
}

/**
 * Options for syncing workflows.
 */
export interface WorkflowSyncOptions {
  namespace?: string;
}

/**
 * Result of a workflow sync operation.
 */
export interface WorkflowSyncResult {
  name: string;
  version: string;
  description: string;
  action: "created" | "updated" | "unchanged";
}

/**
 * A file entry returned by the directory reader for syncDir.
 */
export interface WorkflowSyncDirFile {
  name: string;
  content: string;
}

/**
 * Function that reads all .yaml/.yml files from a directory.
 * Injected by the caller to keep core free of Node.js fs dependencies.
 */
export type WorkflowSyncDirFn = (
  dir: string
) => Promise<WorkflowSyncDirFile[]>;

// =============================================================================
// Processing Types
// =============================================================================

/**
 * Options for submitting a processing job.
 */
export interface ProcessingSubmitOptions {
  namespace?: string;
}

/**
 * Options for getting processing job status.
 */
export interface ProcessingStatusOptions {
  namespace?: string;
}

/**
 * Options for listing processing jobs.
 */
export interface ProcessingListOptions {
  namespace?: string;
  /** Most jobs on the page (default 100). */
  limit?: number;
  /** The previous page's cursor; omit for the first page. */
  cursor?: Uint8Array | null;
}

/**
 * A page of processing jobs. A page may hold fewer than `limit` while
 * `hasMore` is true: keep asking until it is false.
 */
export interface ProcessingListResult {
  jobs: ProcessingListEntry[];
  /** Whether another page follows. */
  hasMore: boolean;
  /** Pass as the next call's cursor; null on the last page. */
  cursor: Uint8Array | null;
}

/**
 * Options for stopping a processing job.
 */
export interface ProcessingStopOptions {
  namespace?: string;
}

/**
 * Options for cancelling a processing job.
 */
export interface ProcessingCancelOptions {
  namespace?: string;
}

/**
 * Options for removing a processing job.
 */
export interface ProcessingRemoveOptions {
  namespace?: string;
}

/**
 * Status of a processing job.
 */
export interface ProcessingStatusResult {
  job_id: string;
  name: string;
  status: string;
  batch_size: number;
  records_processed: number;
  created_at: number;
  /**
   * Why the job failed, or, for a running job this node holds without
   * running it, why ("held here: ..."); null otherwise.
   */
  failure_reason: string | null;
  // The rest is this node's runtime of the job: not replicated, so it starts
  // again with the node or a new leader.
  /** Whether this node runs any of the job's pipelines. */
  running: boolean;
  records_in: number;
  records_out: number;
  watermark_ms: number;
  tick_avg_us: number;
  tick_max_us: number;
  uptime_ms: number;
  /**
   * At least `late_points` of the job's TS source fields' points came in more
   * than `late_edge_ms` behind their field's newest point, so its sources
   * never read them. The edge is the smallest the server counts by (0 s,
   * 1 s, 5 s, 15 s, 30 s, 1 m, 5 m, 1 h) at or above a source's lateness
   * window, the largest of them across its sources. Null when this node
   * runs no TS source of the job or its window is past 1 h: then
   * `late_points` is 0 and means nothing.
   */
  late_edge_ms: number | null;
  late_points: number;
  /** The definition as submitted. */
  yaml: string;
}

/**
 * A processing job entry returned by list.
 */
export interface ProcessingListEntry {
  name: string;
  job_id: string;
  /** The status in capitals; a failed job's reads `FAILED: <reason>`. */
  status: string;
  created_at: number;
  batch_size: number;
  records_processed: number;
}

/**
 * Options for syncing processing jobs.
 */
export interface ProcessingSyncOptions {
  namespace?: string;
}

/**
 * Result of a processing sync operation.
 */
export interface ProcessingSyncResult {
  name: string;
  job_id: string;
  action: "submitted";
}

/**
 * A file entry returned by the directory reader for syncDir.
 */
export interface ProcessingSyncDirFile {
  name: string;
  content: string;
}

/**
 * Function that reads all .yaml/.yml files from a directory.
 * Injected by the caller to keep core free of Node.js fs dependencies.
 */
export type ProcessingSyncDirFn = (
  dir: string
) => Promise<ProcessingSyncDirFile[]>;
