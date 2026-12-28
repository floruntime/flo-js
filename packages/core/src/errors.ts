/**
 * Flo SDK error types.
 */

import { Ran, Reason, reasonName, StatusCode, statusCodeToString, TABLE_HASH, VERSION } from "./types.js";

/**
 * Base error class for Flo SDK errors.
 */
export class FloError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "FloError";
  }
}

/**
 * Error thrown when the client is not connected to the server.
 */
export class NotConnectedError extends FloError {
  constructor() {
    super("flo: not connected to server");
    this.name = "NotConnectedError";
  }
}

/**
 * Error thrown when connection to the server fails.
 */
export class ConnectionError extends FloError {
  constructor(endpoint: string, cause?: Error) {
    super(
      `flo: connection failed: ${endpoint}${cause ? ` - ${cause.message}` : ""}`
    );
    this.name = "ConnectionError";
    this.cause = cause;
  }
}

/**
 * Error thrown when the endpoint format is invalid.
 */
export class InvalidEndpointError extends FloError {
  constructor(endpoint: string, reason?: string) {
    super(`flo: invalid endpoint: ${endpoint}${reason ? ` (${reason})` : ""}`);
    this.name = "InvalidEndpointError";
  }
}

/**
 * Error thrown when an unexpected end of stream is encountered.
 */
export class UnexpectedEOFError extends FloError {
  constructor(context?: string) {
    super(`flo: unexpected end of stream${context ? `: ${context}` : ""}`);
    this.name = "UnexpectedEOFError";
  }
}

/**
 * Error thrown when the protocol magic number is invalid.
 */
export class InvalidMagicError extends FloError {
  constructor() {
    super("flo: invalid protocol magic");
    this.name = "InvalidMagicError";
  }
}

/**
 * Thrown when the server was built from another protocol version or op
 * table than this SDK, so neither can read the other. Upgrade the SDK and
 * the server together.
 */
export class TableMismatchError extends FloError {
  constructor(
    public readonly serverVersion: number,
    public readonly serverTable: bigint
  ) {
    super(
      serverVersion !== VERSION
        ? `flo: server protocol ${serverVersion}, client protocol ${VERSION}: upgrade the client`
        : `flo: server table 0x${hex16(serverTable)}, client table 0x${hex16(TABLE_HASH)}: upgrade the client`
    );
    this.name = "TableMismatchError";
  }
}

function hex16(n: bigint): string {
  return n.toString(16).padStart(16, "0");
}

/**
 * Error thrown when a frame fails its CRC32C checksum.
 */
export class InvalidChecksumError extends FloError {
  constructor(expected: number, actual: number) {
    super(
      `flo: invalid checksum: expected 0x${expected.toString(16).padStart(8, "0")}, got 0x${actual.toString(16).padStart(8, "0")}`
    );
    this.name = "InvalidChecksumError";
  }
}

/**
 * Error thrown when an answer's header claims more data than the server
 * ever sends. The connection is closed: nothing after it can be framed.
 */
export class AnswerTooLargeError extends FloError {
  constructor(dataLen: number, max: number) {
    super(`flo: answer of ${dataLen} data bytes is over the ${max} an answer carries`);
    this.name = "AnswerTooLargeError";
  }
}

/**
 * Error thrown when the response is incomplete.
 */
export class IncompleteResponseError extends FloError {
  constructor(context?: string) {
    super(`flo: incomplete response${context ? `: ${context}` : ""}`);
    this.name = "IncompleteResponseError";
  }
}

/**
 * Error thrown when the namespace exceeds maximum size.
 */
export class NamespaceTooLargeError extends FloError {
  constructor() {
    super("flo: namespace too large (max 255 bytes)");
    this.name = "NamespaceTooLargeError";
  }
}

/**
 * Error thrown when the key exceeds maximum size.
 */
export class KeyTooLargeError extends FloError {
  constructor() {
    super("flo: key too large (max 64 KB)");
    this.name = "KeyTooLargeError";
  }
}

/**
 * Error thrown when the value exceeds maximum size.
 */
export class ValueTooLargeError extends FloError {
  constructor() {
    super("flo: value too large (max 16 MB)");
    this.name = "ValueTooLargeError";
  }
}

/**
 * Error thrown when a blocking wait (blockMs) exceeds 300000 ms (5 minutes).
 * The server would refuse it with bad_request, so the SDK refuses it first.
 */
export class BlockTooLongError extends FloError {
  constructor(blockMs: number) {
    super(
      `flo: a blocking wait (blockMs) is at most 300000 ms (5 minutes), got ${blockMs}`
    );
    this.name = "BlockTooLongError";
  }
}

/**
 * Error thrown when the operation times out.
 */
export class TimeoutError extends FloError {
  constructor(timeoutMs: number) {
    super(`flo: operation timed out after ${timeoutMs}ms`);
    this.name = "TimeoutError";
  }
}

/**
 * Error returned by the Flo server.
 */
export class ServerError extends FloError {
  readonly status: StatusCode;
  readonly serverMessage: string;
  /** Why; `Reason.Unclassified` when the server didn't say. */
  reason: Reason = Reason.Unclassified;
  /** Whether the request took effect. */
  ran: Ran = Ran.No;

  constructor(status: StatusCode, message?: string) {
    const statusStr = statusCodeToString(status);
    super(
      message
        ? `flo: server error (${statusStr}): ${message}`
        : `flo: server error: ${statusStr}`
    );
    this.name = "ServerError";
    this.status = status;
    this.serverMessage = message ?? "";
  }

  /**
   * Check if this error matches a specific status code.
   */
  is(status: StatusCode): boolean {
    return this.status === status;
  }
}

/**
 * Error thrown when the requested resource is not found.
 */
export class NotFoundError extends ServerError {
  constructor(message?: string) {
    super(StatusCode.NotFound, message);
    this.name = "NotFoundError";
  }
}

/**
 * Error thrown by a KV get or JSON get whose key was not found in stale
 * state (a halted shard's, as of the entry it halted at, or a read-blocked
 * node's): absent as of that state, not necessarily now.
 * It is a NotFoundError, so `isNotFound` still matches; `stale` is true.
 */
export class StaleNotFoundError extends NotFoundError {
  readonly stale = true;

  constructor(message?: string) {
    super(message);
    this.name = "StaleNotFoundError";
  }
}

/**
 * Error thrown when the namespace a request names doesn't exist: a read,
 * list or scan in a namespace that was never created (a write creates it).
 * Not a NotFoundError: that means a missing key, and a get must not read a
 * missing namespace as an absent key. Also thrown for any request whose key
 * has no role on the namespace. Never sent again.
 */
export class NoNamespaceError extends ServerError {
  constructor(message?: string) {
    super(StatusCode.NoNamespace, message);
    this.name = "NoNamespaceError";
  }
}

/**
 * Error thrown when the request parameters are invalid.
 */
export class BadRequestError extends ServerError {
  constructor(message?: string) {
    super(StatusCode.BadRequest, message);
    this.name = "BadRequestError";
  }
}

/**
 * Error thrown when there is a conflict (e.g., CAS version mismatch).
 */
export class ConflictError extends ServerError {
  constructor(message?: string) {
    super(StatusCode.Conflict, message);
    this.name = "ConflictError";
  }
}

/**
 * Error thrown for an action report (complete, fail or touch) that names a
 * delivery the run has moved on from: its lease expired, it was delivered
 * again, another worker holds it, it finished or was released, or it was
 * completed with another result. The message, starting "stale report:",
 * says which. Nothing ran; sending it again is refused the same way. A
 * resent report that already applied is not stale: it answers ok.
 */
export class StaleReportError extends ConflictError {
  constructor(message?: string) {
    super(message);
    this.name = "StaleReportError";
  }
}

/**
 * Error thrown for a request refused for its key: the server asks for one
 * and the client has none (reason NoKey), or its key doesn't work there
 * (reason BadKey). Never sent again.
 */
export class UnauthorizedError extends ServerError {
  constructor(message?: string) {
    super(StatusCode.Unauthorized, message);
    this.name = "UnauthorizedError";
  }
}

/**
 * Error thrown when the key's role on the namespace is too low for the
 * request (reason RoleTooLow). Never sent again.
 */
export class ForbiddenError extends ServerError {
  constructor(message?: string) {
    super(StatusCode.Forbidden, message);
    this.name = "ForbiddenError";
  }
}

/**
 * Error thrown when the server is overloaded: with `ran` No, the client
 * retries it first. `reason` QueueFull (the queue, or the shard's queues and
 * groups, at their caps) drains as messages are acked: back off and send
 * again. GroupHeldFull (a group read took nothing new: the group is at its
 * caps, dead records included, or the shard's queues and groups are at
 * theirs) is not retried: see `Reason.GroupHeldFull` for what clears it.
 */
export class OverloadedError extends ServerError {
  constructor(message?: string) {
    super(StatusCode.Overloaded, message);
    this.name = "OverloadedError";
  }
}

/**
 * Error thrown when a write reached no leader, or the shard stopped taking
 * writes or is offline. Retryable, but an offline shard stays unavailable
 * until an operator acts; the server's message says which case it is. With
 * reason `ShardHalted` the shard halted and takes no writes until an
 * operator repairs it; the client doesn't retry that one.
 */
export class UnavailableError extends ServerError {
  constructor(message?: string) {
    super(StatusCode.Unavailable, message);
    this.name = "UnavailableError";
  }
}

/**
 * Error thrown for a write that committed but hasn't applied: its shard
 * halted at it or before it (reason `ShardHalted`, ran `Unknown`). The
 * message says whether it applies when the shard resumes. Never resent:
 * the write is committed, so sending it again would write it twice, or
 * halt again.
 */
export class OutcomePendingError extends ServerError {
  constructor(message?: string) {
    super(StatusCode.OutcomePending, message);
    this.name = "OutcomePendingError";
  }
}

/**
 * Error thrown when the server holds as much of something as it can keep:
 * `reason` says which, and the message says more. It never ran. Retrying
 * won't clear it until something is deleted or the operator raises the
 * limit, so the client doesn't, save for reasons StartRate and StartsBusy:
 * those pass in moments, and are thrown once the client's retries ran out. It doesn't mean
 * permanent.
 */
export class LimitError extends ServerError {
  constructor(message?: string) {
    super(StatusCode.Limit, message);
    this.name = "LimitError";
  }
}

/**
 * Error thrown when there is an internal server error. Not retryable: the
 * server also uses it for a write that committed but was not applied, which
 * must not be resent.
 */
export class InternalError extends ServerError {
  constructor(message?: string) {
    super(StatusCode.InternalError, message);
    this.name = "InternalError";
  }
}

/**
 * Creates an appropriate error from a status code and optional data.
 */
export function createServerError(
  status: StatusCode,
  data?: Uint8Array
): FloError {
  // A refusal's body: [reason:u16][ran:u8][message].
  if (!data || data.length < 3) {
    return new IncompleteResponseError(`a refusal body of ${data?.length ?? 0} bytes`);
  }
  // A reason this SDK doesn't know keeps its number (reasonName names it);
  // a ran it doesn't know may have taken effect.
  const reason = data[0]! | (data[1]! << 8);
  const ran = data[2]! in Ran ? data[2]! : Ran.Unknown;
  const message = new TextDecoder().decode(data.subarray(3));
  const err = status === StatusCode.Conflict && reason === Reason.StaleReport ? new StaleReportError(message) : serverErrorFor(status, message);
  err.reason = reason as Reason;
  err.ran = ran as Ran;
  if (err.reason !== Reason.Unclassified) {
    const codes = `${statusCodeToString(status)}/${reasonName(err.reason)}`;
    err.message = err.serverMessage ? `flo: server error (${codes}): ${err.serverMessage}` : `flo: server error: ${codes}`;
  }
  return err;
}

/**
 * A read's refusal: as createServerError, except that a not-found the
 * answer flags stale (from a node that may be behind) is a
 * StaleNotFoundError, which still matches not-found but means "maybe not
 * yet", not "doesn't exist".
 */
export function createReadError(resp: { status: StatusCode; data?: Uint8Array; stale?: boolean }): FloError {
  const err = createServerError(resp.status, resp.data);
  if (resp.stale !== true || !(err instanceof ServerError) || err.reason !== Reason.NotFound) return err;
  const stale = new StaleNotFoundError(err.serverMessage);
  stale.reason = err.reason;
  stale.ran = err.ran;
  stale.message = err.message;
  return stale;
}

function serverErrorFor(status: StatusCode, message: string): ServerError {
  switch (status) {
    case StatusCode.NotFound:
      return new NotFoundError(message);
    case StatusCode.NoNamespace:
      return new NoNamespaceError(message);
    case StatusCode.BadRequest:
      return new BadRequestError(message);
    case StatusCode.Conflict:
      return new ConflictError(message);
    case StatusCode.Unauthorized:
      return new UnauthorizedError(message);
    case StatusCode.Forbidden:
      return new ForbiddenError(message);
    case StatusCode.Overloaded:
      return new OverloadedError(message);
    case StatusCode.Unavailable:
      return new UnavailableError(message);
    case StatusCode.InternalError:
      return new InternalError(message);
    case StatusCode.OutcomePending:
      return new OutcomePendingError(message);
    case StatusCode.Limit:
      return new LimitError(message);
    default:
      return new ServerError(status, message);
  }
}

/**
 * Check if an error is a NotFoundError.
 */
export function isNotFound(err: unknown): err is NotFoundError {
  return err instanceof ServerError && err.status === StatusCode.NotFound;
}

/**
 * Check if an error is a NoNamespaceError.
 */
export function isNoNamespace(err: unknown): err is NoNamespaceError {
  return err instanceof ServerError && err.status === StatusCode.NoNamespace;
}

/**
 * Check if an error is a ConflictError.
 */
export function isConflict(err: unknown): err is ConflictError {
  return err instanceof ServerError && err.status === StatusCode.Conflict;
}

/**
 * Check if an error is a StaleReportError.
 */
export function isStaleReport(err: unknown): err is StaleReportError {
  return err instanceof ServerError && err.status === StatusCode.Conflict && err.reason === Reason.StaleReport;
}

/**
 * Check if an error is a BadRequestError.
 */
export function isBadRequest(err: unknown): err is BadRequestError {
  return err instanceof ServerError && err.status === StatusCode.BadRequest;
}

/**
 * Check if an error is an UnauthorizedError.
 */
export function isUnauthorized(err: unknown): err is UnauthorizedError {
  return err instanceof ServerError && err.status === StatusCode.Unauthorized;
}

/**
 * Check if an error is a ForbiddenError.
 */
export function isForbidden(err: unknown): err is ForbiddenError {
  return err instanceof ServerError && err.status === StatusCode.Forbidden;
}

/**
 * Check if an error is an OverloadedError.
 */
export function isOverloaded(err: unknown): err is OverloadedError {
  return err instanceof ServerError && err.status === StatusCode.Overloaded;
}

/**
 * Check if an error is a group read refused because the group, or the
 * shard's queues and groups together, are at their caps (overloaded, reason
 * GroupHeldFull; see `Reason.GroupHeldFull` for what clears it).
 */
export function isGroupHeldFull(err: unknown): err is OverloadedError {
  return err instanceof ServerError && err.status === StatusCode.Overloaded && err.reason === Reason.GroupHeldFull;
}

/**
 * Check if an error is a queue at its caps (overloaded, reason QueueFull):
 * retried by the client, and thrown once its retries run out.
 */
export function isQueueFull(err: unknown): err is OverloadedError {
  return err instanceof ServerError && err.status === StatusCode.Overloaded && err.reason === Reason.QueueFull;
}

/**
 * Check if an error is a run delete refused because the run hasn't ended
 * (bad request, reason RunLive): delete an action run once it ends, cancel
 * a workflow run first.
 */
export function isRunLive(err: unknown): err is BadRequestError {
  return err instanceof ServerError && err.status === StatusCode.BadRequest && err.reason === Reason.RunLive;
}

/**
 * Check if an error is an UnavailableError.
 */
export function isUnavailable(err: unknown): err is UnavailableError {
  return err instanceof ServerError && err.status === StatusCode.Unavailable;
}

/**
 * Check if an error is an OutcomePendingError.
 */
export function isOutcomePending(err: unknown): err is OutcomePendingError {
  return err instanceof ServerError && err.status === StatusCode.OutcomePending;
}

/**
 * Check if an error is an InternalError.
 */
export function isInternal(err: unknown): err is InternalError {
  return err instanceof ServerError && err.status === StatusCode.InternalError;
}

/**
 * Check if an error is a LimitError.
 */
export function isLimit(err: unknown): err is LimitError {
  return err instanceof ServerError && err.status === StatusCode.Limit;
}
