/**
 * Retrying requests the server refused without running them.
 */

import { createServerError, ServerError } from "./errors.js";
import { Ran, type RawResponse, Reason, StatusCode } from "./types.js";

/**
 * How often a request the server refused without running it is sent again.
 * Only a refusal whose status is overloaded or unavailable and whose `ran`
 * is `Ran.No` is retried, and a limit with reason StartRate or
 * StartsBusy, which pass in moments: the server says it never ran, so resending is safe
 * for any operation, writes included. Unavailable with reason ShardHalted
 * is not retried (an operator has to repair the shard), nor is overloaded
 * with reason GroupHeldFull (the group, or the shard, is at its caps, and
 * reading again at once won't help), nor is outcome pending (the write committed;
 * resending it would write it twice). Overloaded with reason QueueFull is
 * retried: the queue drains as messages are acked. Each retry is a new
 * request with a new id; the server routes it afresh.
 */
export interface RetryPolicy {
  /**
   * Tries in all, the first included; 1 (or less) turns retrying off.
   * Reasons StartRate, StartsBusy and KeysBehind pass in moments: they are
   * retried for 5 seconds, or the client's `timeoutMs` if shorter, whatever
   * the number of tries.
   */
  maxAttempts: number;
  /**
   * Ceiling of the first wait; each later ceiling doubles, up to
   * `maxBackoffMs`. Each wait is uniform in [0, ceiling].
   */
  initialBackoffMs: number;
  maxBackoffMs: number;
}

/** Waits at most about 350 ms in all before returning the refusal, save one that passes in moments (`maxAttempts`). */
export const DEFAULT_RETRY_POLICY: Readonly<RetryPolicy> = Object.freeze({
  maxAttempts: 4,
  initialBackoffMs: 50,
  maxBackoffMs: 1000,
});

/**
 * Fills unset fields from the defaults, and makes the rest safe: a
 * negative or non-finite initial wait is 0, a non-finite or lower max is the
 * initial wait, and a non-finite maxAttempts is the default (a fractional
 * one is floored); both waits are capped at the longest setTimeout delay.
 * So a wait's bound is never negative, infinite or past that cap, the
 * ceiling only ever grows, and the tries always end.
 */
export function normalizeRetryPolicy(p?: Partial<RetryPolicy>): RetryPolicy {
  const initial = Math.min(MAX_TIMEOUT_MS, Math.max(0, finiteOr(p?.initialBackoffMs, DEFAULT_RETRY_POLICY.initialBackoffMs, 0)));
  const max = Math.min(MAX_TIMEOUT_MS, Math.max(initial, finiteOr(p?.maxBackoffMs, DEFAULT_RETRY_POLICY.maxBackoffMs, initial)));
  return {
    maxAttempts: Math.floor(finiteOr(p?.maxAttempts, DEFAULT_RETRY_POLICY.maxAttempts, DEFAULT_RETRY_POLICY.maxAttempts)),
    initialBackoffMs: initial,
    maxBackoffMs: max,
  };
}

/** The longest wait setTimeout takes; past it, timers fire after 1 ms. */
const MAX_TIMEOUT_MS = 2 ** 31 - 1;

/** `v`, or `unset` when it is undefined, or `bad` when it isn't a finite number. */
function finiteOr(v: number | undefined, unset: number, bad: number): number {
  if (v === undefined) return unset;
  return Number.isFinite(v) ? v : bad;
}

/**
 * Whether a response is a refusal the server says it didn't run, of a kind
 * worth sending again. A refusal whose body doesn't say whether it ran is
 * not retried.
 */
export function refusedUnrun(resp: RawResponse): boolean {
  if (resp.status !== StatusCode.Overloaded && resp.status !== StatusCode.Unavailable && resp.status !== StatusCode.Limit) {
    return false;
  }
  return isRefusedUnrun(createServerError(resp.status, resp.data));
}

/**
 * Whether err is a refusal the server says it didn't run, worth trying
 * again later. A halted shard (reason ShardHalted) isn't: it takes no
 * writes until an operator repairs it. Nor is a full group (reason
 * GroupHeldFull): it stays full until records are acked, nacked, trimmed
 * or deleted. Of the limits, only the two on starting runs pass by
 * themselves.
 */
export function isRefusedUnrun(err: unknown): boolean {
  if (err instanceof ServerError && err.status === StatusCode.Limit) {
    return err.ran === Ran.No && (err.reason === Reason.StartRate || err.reason === Reason.StartsBusy);
  }
  return (
    err instanceof ServerError &&
    (err.status === StatusCode.Overloaded || err.status === StatusCode.Unavailable) &&
    err.ran === Ran.No &&
    err.reason !== Reason.ShardHalted &&
    err.reason !== Reason.GroupHeldFull
  );
}

/** A capped, doubling, fully jittered wait. */
export class Backoff {
  private ceiling = 0;
  private started = false;

  /** Expects a normalised pair: 0 <= initialMs <= maxMs. */
  constructor(
    private readonly initialMs: number,
    private readonly maxMs: number
  ) {}

  /** The next wait in ms; doubles the ceiling for the one after. */
  next(): number {
    if (!this.started) {
      this.ceiling = this.initialMs;
      this.started = true;
    }
    const d = Math.floor(Math.random() * (this.ceiling + 1));
    this.ceiling = Math.min(this.ceiling * 2, this.maxMs);
    return d;
  }

  /** Start the waits again from the initial ceiling. */
  reset(): void {
    this.started = false;
  }
}
