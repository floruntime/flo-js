/**
 * TCP transport for Node.js.
 */

import * as net from "node:net";
import {
  Backoff,
  ConnectionError,
  DEFAULT_RETRY_POLICY,
  FloError,
  IncompleteResponseError,
  OpCode,
  Ran,
  Reason,
  ServerError,
  UnauthorizedError,
  UnavailableError,
  StatusCode,
  createServerError,
  HEADER_SIZE,
  MAX_ANSWER_BYTES,
  AnswerTooLargeError,
  InvalidChecksumError,
  InvalidEndpointError,
  NotConnectedError,
  TimeoutError,
  type Transport,
  UnexpectedEOFError,
  computeCRC32C,
  parseRawResponse,
  parseResponseHeader,
  serializeRequest,
  requestBlockMs,
  requestTakesItems,
  type Logger,
  silentLogger,
  withKey,
} from "@floruntime/core";
import { passing } from "./passing.js";
import { KeyOffLoopbackError, isLoopback, resolveApiKey, resolveTrust } from "./api-key.js";

/**
 * TCP transport options.
 */
export interface TcpTransportOptions {
  /** Connection timeout in milliseconds */
  connectTimeoutMs?: number;

  /** Read/write timeout in milliseconds */
  timeoutMs?: number;

  /** Logger for debug/warning/error messages */
  logger?: Logger;

  /** The key to present on connecting; see `ClientOptions.apiKey` */
  apiKey?: string;

  /** Whether a key may leave this machine; see `ClientOptions.trustedNetwork` */
  trustedNetwork?: boolean;
}

/** What the server makes of a key, as system.auth's answer says it first. */
const KEY_OK = 1;
const KEY_BAD = 3;
const KEY_UNSETTLED = 4;

/** The transport's own request ids, far from the client's, which count up from 1. */
const OWN_IDS = 1n << 63n;

/**
 * Parse endpoint string into host and port.
 */
export function parseEndpoint(endpoint: string): { host: string; port: number } {
  // Handle IPv6 addresses in brackets
  if (endpoint.startsWith("[")) {
    const idx = endpoint.lastIndexOf("]:");
    if (idx === -1) {
      throw new InvalidEndpointError(endpoint, "expected [host]:port");
    }
    const host = endpoint.substring(1, idx);
    const portStr = endpoint.substring(idx + 2);
    const port = parseInt(portStr, 10);
    if (isNaN(port) || port < 1 || port > 65535) {
      throw new InvalidEndpointError(endpoint, `invalid port: ${portStr}`);
    }
    return { host, port };
  }

  // Handle IPv4 or hostname
  const idx = endpoint.lastIndexOf(":");
  if (idx === -1) {
    throw new InvalidEndpointError(endpoint, "expected host:port");
  }

  const host = endpoint.substring(0, idx);
  const portStr = endpoint.substring(idx + 1);
  const port = parseInt(portStr, 10);

  if (isNaN(port) || port < 1 || port > 65535) {
    throw new InvalidEndpointError(endpoint, `invalid port: ${portStr}`);
  }

  return { host, port };
}

/**
 * TCP transport implementation.
 *
 * Requests may be in flight together (a worker completes tasks while its
 * long poll is parked), and the server can answer them out of order, so
 * replies are routed to their request by request id.
 */
export class TcpTransport implements Transport {
  private socket: net.Socket | null = null;
  /** The dial in progress, until the server has judged the key, which concurrent connect() calls share. */
  private connecting: Promise<void> | null = null;
  /** close() was called: a worker doesn't reopen a client its owner closed. */
  private closed = false;
  private closeCount = 0;
  /** Connections made so far. */
  private generation = 0;
  private readonly host: string;
  private readonly port: number;
  private readonly connectTimeoutMs: number;
  private readonly timeoutMs: number;
  private readonly logger: Logger;
  private readonly pending = new Map<
    bigint,
    { resolve: (data: Uint8Array) => void; reject: (err: Error) => void }
  >();
  // Timed-out request ids, and whether each one's reply takes items.
  private readonly abandoned = new Map<bigint, boolean>();
  // Received bytes not yet framed; chunks are joined only when a frame needs them.
  private received: Buffer[] = [];
  private receivedLen = 0;
  // Why the server closed the connection, if it said so while no request waited.
  private refusal: Error | null = null;
  // #private, so that inspecting a client never prints it.
  readonly #apiKey: string | undefined;
  private readonly trustedNetwork: boolean;
  private ownIds = OWN_IDS;

  constructor(endpoint: string, options?: TcpTransportOptions) {
    const { host, port } = parseEndpoint(endpoint);
    this.host = host;
    this.port = port;
    this.connectTimeoutMs = options?.connectTimeoutMs ?? 5000;
    this.timeoutMs = options?.timeoutMs ?? 5000;
    this.logger = options?.logger ?? silentLogger;
    this.#apiKey = resolveApiKey(options?.apiKey);
    this.trustedNetwork = resolveTrust(options?.trustedNetwork);
  }

  async connect(): Promise<void> {
    this.closed = false;
    // The socket is there before the key has been judged.
    if (this.socket && !this.connecting) {
      return;
    }
    // Callers sharing this transport wait on one dial, not one each.
    this.connecting ??= this.dial().finally(() => {
      this.connecting = null;
    });
    return this.connecting;
  }

  /**
   * Drop the current socket, failing what is in flight, and dial again.
   * Given `generation` (from connection()), only the connection that was
   * current then is dropped: if another caller sharing this transport has
   * already redialed, this just connects to the new one.
   */
  async redial(generation?: number): Promise<void> {
    if (this.socket && !this.connecting && (generation === undefined || generation === this.generation)) {
      const socket = this.socket;
      this.failAll(socket, new UnexpectedEOFError("connection dropped to redial"));
      socket.destroy();
    }
    return this.connect();
  }

  /** Whether close() was called since the last connect(). */
  isClosed(): boolean {
    return this.closed;
  }

  /** Counts the connections made; redial() takes it to drop only its own. */
  connection(): number {
    return this.generation;
  }

  /** Counts close() calls: a worker stops once its client was closed. */
  closes(): number {
    return this.closeCount;
  }

  private async dial(): Promise<void> {
    const deadline = performance.now() + this.connectTimeoutMs;
    await this.open();
    if (this.#apiKey === undefined) return;
    const socket = this.socket;
    try {
      await this.showKey(this.#apiKey, deadline);
    } catch (err) {
      if (socket) {
        this.failAll(socket, new UnexpectedEOFError("connection closed"));
        socket.destroy();
      }
      throw err;
    }
  }

  /**
   * Presents the key, and returns once the server accepts it. The server
   * closes a connection that shows no key soon, so this doesn't wait for the
   * first request.
   */
  private async showKey(key: string, deadline: number): Promise<void> {
    const until = Math.min(deadline, performance.now() + passing.withinMs);
    const wait = new Backoff(DEFAULT_RETRY_POLICY.initialBackoffMs, DEFAULT_RETRY_POLICY.maxBackoffMs);
    const none = new Uint8Array(0);
    const behind = () => keyError(new UnavailableError("the server doesn't know this key yet: try again, and check the key if that lasts"), Reason.KeysBehind);
    for (let asked = false; ; asked = true) {
      const request = serializeRequest(++this.ownIds, OpCode.SystemAuth, none, none, none, none);
      let answer: Uint8Array;
      try {
        answer = await this.exchange(asked ? request : withKey(request, key), Math.max(1, Math.ceil(deadline - performance.now())));
      } catch (err) {
        // What ran out is the wait for the key.
        throw asked && err instanceof TimeoutError ? behind() : err;
      }
      const { status, data } = parseRawResponse(answer.subarray(0, HEADER_SIZE), answer.subarray(HEADER_SIZE));
      if (status !== StatusCode.OK) throw createServerError(status, data);
      if (data[0] === KEY_OK) return;
      if (data[0] === KEY_BAD) {
        throw keyError(new UnauthorizedError("the server doesn't accept this key"), Reason.BadKey);
      }
      if (data[0] !== KEY_UNSETTLED) throw new IncompleteResponseError(`key state ${data[0]}`);
      // No time to ask again after the wait.
      const d = wait.next();
      if (until - performance.now() <= d) throw behind();
      await new Promise((r) => setTimeout(r, d));
    }
  }

  private open(): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      const socket = new net.Socket();
      let connected = false;

      const timeoutId = setTimeout(() => {
        if (!connected) {
          socket.destroy();
          reject(new TimeoutError(this.connectTimeoutMs));
        }
      }, this.connectTimeoutMs);

      socket.once("connect", () => {
        connected = true;
        clearTimeout(timeoutId);
        // close() came during the dial: the transport stays closed.
        if (this.closed) {
          socket.destroy();
          reject(new NotConnectedError());
          return;
        }
        // Judged by the address reached, never the name given: a name can
        // point anywhere.
        const peer = this.peerAddress(socket);
        if (this.#apiKey !== undefined && !this.trustedNetwork && !isLoopback(peer)) {
          socket.destroy();
          reject(new KeyOffLoopbackError(peer ?? this.host));
          return;
        }
        // A half-open connection is found by the OS rather than left to hang.
        socket.setKeepAlive(true, 30_000);
        this.socket = socket;
        this.generation += 1;
        this.received = [];
        this.receivedLen = 0;
        this.refusal = null;
        socket.on("data", (chunk: Buffer) => this.onData(chunk));
        socket.on("error", (err) => this.failAll(socket, new UnexpectedEOFError(err.message)));
        socket.on("close", () => this.failAll(socket, new UnexpectedEOFError("connection closed")));
        this.logger.debug(`Connected to ${this.host}:${this.port}`);
        resolve();
      });

      socket.once("error", (err) => {
        clearTimeout(timeoutId);
        if (!connected) {
          reject(
            new ConnectionError(`${this.host}:${this.port}`, err as Error)
          );
        }
      });

      socket.connect(this.port, this.host);
    });
  }

  private peerAddress(socket: net.Socket): string | undefined {
    return socket.remoteAddress;
  }

  async close(): Promise<void> {
    this.closed = true;
    this.closeCount += 1;
    this.refusal = null;
    if (this.socket) {
      const socket = this.socket;
      this.failAll(socket, new UnexpectedEOFError("connection closed"));
      socket.destroy();
      this.logger.debug("Disconnected");
    }
  }

  isConnected(): boolean {
    return this.socket !== null && !this.socket.destroyed;
  }

  async sendAndReceive(data: Uint8Array): Promise<Uint8Array> {
    return this.exchange(data, this.timeoutMs + requestBlockMs(data));
  }

  /** Send a request and wait at most `deadlineMs` for its answer. */
  private async exchange(data: Uint8Array, deadlineMs: number): Promise<Uint8Array> {
    if (!this.socket || this.socket.destroyed) {
      throw this.refusal ?? new NotConnectedError();
    }
    const view = new DataView(data.buffer, data.byteOffset, data.byteLength);
    const requestId = view.getBigUint64(8, true);
    if (this.pending.has(requestId)) {
      throw new FloError(`flo: request id ${requestId} is already in flight`);
    }

    return new Promise<Uint8Array>((resolve, reject) => {
      // Forget the id on timeout so a late reply is dropped.
      const timeoutId = setTimeout(() => {
        this.pending.delete(requestId);
        this.abandoned.set(requestId, requestTakesItems(data));
        reject(new TimeoutError(deadlineMs));
      }, deadlineMs);

      this.pending.set(requestId, {
        resolve: (result) => {
          clearTimeout(timeoutId);
          resolve(result);
        },
        reject: (err) => {
          clearTimeout(timeoutId);
          reject(err);
        },
      });

      this.socket!.write(Buffer.from(data));
    });
  }

  private onData(chunk: Buffer): void {
    this.received.push(chunk);
    this.receivedLen += chunk.length;

    while (this.receivedLen >= HEADER_SIZE) {
      if (this.received[0]!.length < HEADER_SIZE) this.joinReceived();
      const head = this.received[0]!;
      const header = new Uint8Array(head.buffer, head.byteOffset, HEADER_SIZE);

      let status: StatusCode;
      let dataLen: number;
      let requestId: bigint;
      let expectedCRC: number;
      try {
        [status, dataLen, requestId, expectedCRC] = parseResponseHeader(header);
      } catch (err) {
        // The stream can't be re-framed past a bad header.
        this.failAndDestroy(err as Error);
        return;
      }

      // Refused before buffering it: no answer is this large.
      if (dataLen > MAX_ANSWER_BYTES - HEADER_SIZE) {
        this.failAndDestroy(new AnswerTooLargeError(dataLen, MAX_ANSWER_BYTES - HEADER_SIZE));
        return;
      }

      const totalLen = HEADER_SIZE + dataLen;
      if (this.receivedLen < totalLen) return;
      if (this.received[0]!.length < totalLen) this.joinReceived();
      const buf = this.received[0]!;

      const result = new Uint8Array(totalLen);
      result.set(new Uint8Array(buf.buffer, buf.byteOffset, totalLen));
      if (buf.length > totalLen) this.received[0] = buf.subarray(totalLen);
      else this.received.shift();
      this.receivedLen -= totalLen;

      const payload = result.subarray(HEADER_SIZE);
      const pending = this.pending.get(requestId);
      if (!pending) {
        // A request the server could not parse is answered with id 0, as is
        // a connection it won't take, and the server then closes; tell every
        // caller why, or the next one if none waits.
        if (requestId === 0n && status !== StatusCode.OK) {
          const err = createServerError(status, payload);
          if (this.pending.size === 0) this.refusal = err;
          this.failAndDestroy(err);
          return;
        }
        if (this.abandoned.get(requestId)) {
          this.logger.warn(
            `Dropping reply to request ${requestId}: no longer waited for; what it took stays leased until its lease or visibility timeout`
          );
        } else {
          this.logger.debug(`Dropping reply to request ${requestId}: no longer waited for`);
        }
        this.abandoned.delete(requestId);
        continue;
      }
      this.pending.delete(requestId);

      const computedCRC = computeCRC32C(result.subarray(0, HEADER_SIZE), payload);
      if (expectedCRC !== computedCRC) {
        pending.reject(new InvalidChecksumError(expectedCRC, computedCRC));
      } else {
        pending.resolve(result);
      }
    }
  }

  private joinReceived(): void {
    this.received = [Buffer.concat(this.received, this.receivedLen)];
  }

  private failAndDestroy(err: Error): void {
    const socket = this.socket;
    if (socket) {
      this.failAll(socket, err);
      socket.destroy();
    }
  }

  private failAll(socket: net.Socket, err: Error): void {
    if (this.socket !== socket) return;
    this.socket = null;
    this.received = [];
    this.receivedLen = 0;
    this.abandoned.clear();
    const pending = [...this.pending.values()];
    this.pending.clear();
    for (const p of pending) p.reject(err);
  }
}

function keyError(err: ServerError, reason: Reason): ServerError {
  err.reason = reason;
  err.ran = Ran.No;
  return err;
}
