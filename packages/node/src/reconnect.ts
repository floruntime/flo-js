/**
 * Reconnecting a worker's client after its connection drops.
 */

import {
  ConnectionError,
  InvalidChecksumError,
  Ran,
  Reason,
  ServerError,
  StatusCode,
  NotConnectedError,
  TimeoutError,
  UnexpectedEOFError,
  type Logger,
} from "@floruntime/core";
import { notForThisKey } from "./api-key.js";
import type { FloClient } from "./client.js";
import { newWorkerBackoff, pause } from "./poll-backoff.js";

/**
 * Whether `err` means the connection is gone, so only a reconnect helps. A
 * poll that times out counts: its deadline is its own wait plus the
 * client's timeout, so the connection is most likely half-open. It may
 * instead be a slow link or a loaded server; redialing then fails the
 * requests in flight, which callers resend (delivery is at-least-once).
 */
export function isConnectionError(err: unknown): boolean {
  return (
    err instanceof NotConnectedError ||
    err instanceof UnexpectedEOFError ||
    err instanceof ConnectionError ||
    err instanceof TimeoutError
  );
}

/** What a worker knows of its client when it reconnects. */
export interface Seen {
  /** The connection the failed request went on (client.connection()). */
  connection: number;
  /** client.closes() when the worker started. */
  closes: number;
}

/** Whether the client's owner closed it since the worker started. */
export function closedSince(client: FloClient, seen: Seen): boolean {
  return client.isClosed() || client.closes() !== seen.closes;
}

/**
 * Redial `client`, waiting between failed tries as the poll loop does after
 * a failed poll. Only the connection the worker saw fail is dropped: another
 * worker sharing the client may have redialed already. Returns false if
 * `signal` aborts first, or the client's owner closed it (a worker doesn't
 * reopen it, even if the owner connected it again). Throws if the server
 * refuses the client's key, or is now somewhere the key may not go: no retry
 * changes that.
 */
export async function reconnect(client: FloClient, signal: AbortSignal, logger: Logger, seen: Seen): Promise<boolean> {
  const wait = newWorkerBackoff();
  for (let attempt = 1; !signal.aborted && !closedSince(client, seen); attempt++) {
    try {
      await client.redial(seen.connection);
      if (signal.aborted || closedSince(client, seen)) return false;
      logger.warn(`Reconnected (attempt ${attempt})`);
      return true;
    } catch (err) {
      if (notForThisKey(err)) throw err;
      const d = wait.next();
      logger.warn(`Reconnect attempt ${attempt} failed: ${err}; retrying in ${d} ms`);
      await pause(d, signal);
    }
  }
  return false;
}

/** Sends of one result in all, the first included. */
export const RESULT_SENDS = 3;

/** How long a result sent once a worker is leaving (stopping or draining) may wait on reconnects. */
export const RESULT_GRACE_MS = 2000;

/**
 * A signal that aborts `ms` after `stop` does, so a stopping worker still
 * resends a lost result for a while but stop() is never held up for long.
 * dispose() clears the timer once the worker is done with it.
 */
export function graceAfter(stop: AbortSignal, ms: number): { signal: AbortSignal; dispose: () => void } {
  const grace = new AbortController();
  let timer: ReturnType<typeof setTimeout> | undefined;
  const start = () => {
    timer = setTimeout(() => grace.abort(), ms);
    timer.unref?.();
  };
  if (stop.aborted) start();
  else stop.addEventListener("abort", start, { once: true });
  return {
    signal: grace.signal,
    dispose: () => {
      stop.removeEventListener("abort", start);
      clearTimeout(timer);
    },
  };
}

/**
 * Whether a result's send failed so that the server may never have seen it,
 * or its answer can't be trusted: the connection dropped or timed out, the
 * reply failed its checksum, or the connection is gone since the send (a bad
 * reply header closes it). Anything else is the server's answer.
 */
function lost(err: unknown, client: FloClient, seen: Seen): boolean {
  // The server answered: a refusal is final, even if the connection changed
  // since (another worker sharing the client may have redialed).
  if (err instanceof ServerError) return false;
  return (
    isConnectionError(err) ||
    err instanceof InvalidChecksumError ||
    !client.isConnected() ||
    client.connection() !== seen.connection
  );
}

/**
 * Whether a result was refused overloaded and not run, so the same result
 * can go again. Any write can be refused so while too many writes wait for
 * commit, or on a follower whose link to the leader is full. A group ack or
 * nack's lease keeps running meanwhile, so a long overload can redeliver the
 * record (at-least-once). A complete or fail that ends a run a workflow step
 * called is also refused while the outbox to the caller's shard is full;
 * that run is held, not handed out again, until its end gets through. A full
 * group (GroupHeldFull) is not one: it is a read's refusal, and stays until
 * the group drains.
 */
export function isOverloadedUnrun(err: unknown): boolean {
  return err instanceof ServerError && err.status === StatusCode.Overloaded && err.ran === Ran.No && err.reason !== Reason.GroupHeldFull;
}

/**
 * Send a worker's result (complete, fail, ack or nack) with `send`, which
 * builds the same request each call. If it is lost (see lost()), the worker
 * reconnects and sends it again: a resend at worst repeats a result the
 * server already has. A result refused overloaded and not run (once the
 * client's own retries are spent) is sent again with a backoff from 100 ms
 * doubling to 5 s, a warning each time, until the server takes it or
 * answers otherwise. After RESULT_SENDS lost sends, RESULT_GRACE_MS into
 * the send once `leaving` has aborted (a stop or drain, so neither waits on
 * a server that is gone or stays overloaded), or if the client's owner
 * closed it, the result is dropped with an error log naming `what`; the
 * server then hands the work out again once its lease runs out. Any other
 * refusal is not resent. Returns whether it was delivered.
 */
export async function sendResult(
  client: FloClient,
  leaving: AbortSignal,
  logger: Logger,
  closes: number,
  what: string,
  send: () => Promise<unknown>,
): Promise<boolean> {
  const grace = graceAfter(leaving, RESULT_GRACE_MS);
  try {
    return await sendWithin(client, grace.signal, logger, closes, what, send);
  } finally {
    grace.dispose();
  }
}

async function sendWithin(
  client: FloClient,
  grace: AbortSignal,
  logger: Logger,
  closes: number,
  what: string,
  send: () => Promise<unknown>,
): Promise<boolean> {
  const overloaded = newWorkerBackoff();
  for (let sends = 1; ; ) {
    // Read before the send: a client shared with another worker may be
    // redialed meanwhile, and only this connection should be dropped.
    const seen = { connection: client.connection(), closes };
    try {
      await send();
      return true;
    } catch (err) {
      if (isOverloadedUnrun(err)) {
        if (grace.aborted || closedSince(client, seen)) {
          logger.error(`Dropped ${what}: ${err}; the worker is stopping or draining, or its client was closed`);
          return false;
        }
        const d = overloaded.next();
        logger.warn(`Sending ${what} was refused, not run: ${err}; sending it again in ${d} ms`);
        await pause(d, grace);
        continue;
      }
      if (!lost(err, client, seen)) {
        logger.error(`Dropped ${what}: ${err}`);
        return false;
      }
      if (sends >= RESULT_SENDS) {
        logger.error(`Dropped ${what} after ${sends} sends: ${err}`);
        return false;
      }
      sends++;
      const gone = `Dropped ${what}: ${err}; it found no connection within ${RESULT_GRACE_MS} ms of the worker stopping or draining, or its client was closed`;
      if (grace.aborted || closedSince(client, seen)) {
        logger.error(gone);
        return false;
      }
      logger.warn(`Sending ${what} failed: ${err}; reconnecting to send it again`);
      try {
        if (await reconnect(client, grace, logger, seen)) continue;
        logger.error(gone);
      } catch (cause) {
        logger.error(`Dropped ${what}: ${cause}`);
      }
      return false;
    }
  }
}

/** How often a draining worker tries again to tell the server. */
export const DRAIN_NOTICE_INTERVAL_MS = 1000;

/**
 * `work`, unless `signal` aborts first: then false, and `work` is left to
 * finish on its own, its result or error dropped.
 */
async function unlessAborted(work: Promise<unknown>, signal: AbortSignal): Promise<boolean> {
  if (signal.aborted) {
    work.catch(() => {});
    return false;
  }
  let onAbort = () => {};
  const aborted = new Promise<false>((resolve) => {
    onAbort = () => resolve(false);
    signal.addEventListener("abort", onAbort, { once: true });
  });
  try {
    return await Promise.race([work.then(() => true), aborted]);
  } finally {
    signal.removeEventListener("abort", onAbort);
    work.catch(() => {});
  }
}

/**
 * Tell the server `workerId` is draining, once. Returns whether that is
 * settled: sent, refused for a reason another try won't fix, or cut short by
 * `stop`, which a request or redial held up on a hung server mustn't delay. A
 * notice lost with its connection redials that connection (nothing else does
 * once the poll loop has left), unless the client's owner closed it.
 */
export async function sendDrainNotice(client: FloClient, workerId: string, logger: Logger, closes: number, stop: AbortSignal): Promise<boolean> {
  const seen = { connection: client.connection(), closes };
  try {
    await unlessAborted(client.worker.drain(workerId), stop);
    return true;
  } catch (err) {
    if (!lost(err, client, seen)) {
      logger.warn(`Drain notice refused: ${err}`);
      return true;
    }
    logger.warn(`Drain notice lost: ${err}; trying again`);
    if (!closedSince(client, seen)) {
      try {
        await unlessAborted(client.redial(seen.connection), stop);
      } catch {
        // Tried again next round.
      }
    }
    return stop.aborted;
  }
}

/** Resolves when one of `tasks` settles, after `ms`, or when `signal` aborts. */
export async function nextTaskOrTick(tasks: Iterable<Promise<void>>, ms: number, signal: AbortSignal): Promise<void> {
  const settled = [...tasks].map((t) => t.catch(() => {}));
  await Promise.race([...settled, pause(ms, signal)]);
}
