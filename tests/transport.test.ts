/**
 * Transport deadlines for blocking requests, and routing replies by request id.
 */

import * as net from "node:net";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  HEADER_SIZE,
  MAGIC,
  OpCode,
  OptionTag,
  OptionsBuilder,
  encodeAwaitBody,
  encodeDequeueBody,
  TimeoutError,
  BadRequestError,
  FloError,
  LimitError,
  Ran,
  Reason,
  InvalidChecksumError,
  InvalidMagicError,
  UnexpectedEOFError,
  VERSION,
  TABLE_HASH,
  MAX_ANSWER_BYTES,
  AnswerTooLargeError,
  TableMismatchError,
  computeCRC32C,
  parseResponseHeader,
  requestBlockMs,
  requestTakesItems,
  serializeRequest,
} from "@floruntime/core";
import { TcpTransport } from "@floruntime/node";

const enc = new TextEncoder();

function request(id: bigint, blockMs?: number): Uint8Array {
  const opts = new OptionsBuilder().addU32(OptionTag.Count, 1);
  if (blockMs !== undefined) opts.addU32(OptionTag.BlockMS, blockMs);
  return serializeRequest(id, OpCode.StreamGroupRead, enc.encode("ns"), enc.encode("s"), new Uint8Array(0), opts.build());
}

/** A refusal's body as the server writes it: [reason:u16][ran:u8][message]. */
function refusal(message: string, reason: Reason = Reason.Unclassified, ran: Ran = Ran.No): Uint8Array {
  const text = enc.encode(message);
  const b = new Uint8Array(3 + text.length);
  b[0] = reason & 0xff;
  b[1] = reason >> 8;
  b[2] = ran;
  b.set(text, 3);
  return b;
}

function response(id: bigint, data: Uint8Array = new Uint8Array(0), status = 0): Uint8Array {
  const buf = new Uint8Array(HEADER_SIZE + data.length);
  const view = new DataView(buf.buffer);
  view.setUint32(0, MAGIC, true);
  view.setUint32(4, data.length, true);
  view.setBigUint64(8, id, true);
  buf[20] = VERSION;
  view.setBigUint64(24, TABLE_HASH, true);
  buf[21] = status;
  buf.set(data, HEADER_SIZE);
  view.setUint32(16, computeCRC32C(buf.subarray(0, HEADER_SIZE), buf.subarray(HEADER_SIZE)), true);
  return buf;
}

function awaitRequest(id: bigint, blockMs?: number): Uint8Array {
  // An await that leaves block_ms out ([count=1][len=1]["a"][absent][no request key])
  // waits the server's default.
  const body = blockMs === undefined ? new Uint8Array([1, 1, 0, 0x61, 0, 0]) : encodeAwaitBody(["a", "b"], blockMs);
  return serializeRequest(id, OpCode.ActionAwait, enc.encode("ns"), enc.encode("w"), body, new Uint8Array(0));
}

function getRequest(id: bigint): Uint8Array {
  return serializeRequest(id, OpCode.Get, enc.encode("ns"), enc.encode("k"), new Uint8Array(0), new Uint8Array(0));
}

function spyLogger() {
  return { debug: vi.fn(), warn: vi.fn(), error: vi.fn() };
}

const idOf = (resp: Uint8Array) => parseResponseHeader(resp.subarray(0, HEADER_SIZE))[2];
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

/** A server that answers request `id` after `delayMs(id)`. */
async function fakeServer(delayMs: (id: bigint) => number): Promise<{ endpoint: string; close: () => void }> {
  const sockets: net.Socket[] = [];
  const server = net.createServer((sock) => {
    sockets.push(sock);
    let buf = Buffer.alloc(0);
    sock.on("data", (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      while (buf.length >= HEADER_SIZE) {
        const total = HEADER_SIZE + buf.readUInt32LE(4);
        if (buf.length < total) return;
        const id = buf.readBigUInt64LE(8);
        buf = buf.subarray(total);
        setTimeout(() => sock.destroyed || sock.write(response(id)), delayMs(id));
      }
    });
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  const { port } = server.address() as net.AddressInfo;
  return {
    endpoint: `127.0.0.1:${port}`,
    close: () => {
      sockets.forEach((s) => s.destroy());
      server.close();
    },
  };
}

/** A server that hands each request to `onRequest` as it is framed. */
async function scriptedServer(
  onRequest: (sock: net.Socket, id: bigint) => void
): Promise<{ endpoint: string; close: () => void }> {
  const sockets: net.Socket[] = [];
  const server = net.createServer((sock) => {
    sockets.push(sock);
    let buf = Buffer.alloc(0);
    sock.on("data", (chunk) => {
      buf = Buffer.concat([buf, chunk]);
      while (buf.length >= HEADER_SIZE) {
        const total = HEADER_SIZE + buf.readUInt32LE(4);
        if (buf.length < total) return;
        const id = buf.readBigUInt64LE(8);
        buf = buf.subarray(total);
        onRequest(sock, id);
      }
    });
  });
  await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
  const { port } = server.address() as net.AddressInfo;
  return {
    endpoint: `127.0.0.1:${port}`,
    close: () => {
      sockets.forEach((s) => s.destroy());
      server.close();
    },
  };
}

describe("requestBlockMs", () => {
  it("reads BlockMS from a serialized request, and a kv.get's wait_ms from its body", () => {
    expect(requestBlockMs(request(1n))).toBe(0);
    expect(requestBlockMs(request(1n, 30000))).toBe(30000);
    const body = new Uint8Array([1, 0xd2, 0x04, 0, 0, 0, 0, 0, 0, 1, 1, 0, 0]); // wait_ms 1234, change
    const watch = serializeRequest(1n, OpCode.KVGet, enc.encode("ns"), enc.encode("k"), body, new Uint8Array(0));
    expect(requestBlockMs(watch)).toBe(1234);
  });

  it("reads a queue dequeue's block_ms from its body, with or without a lease", () => {
    const dequeue = (o: { blockMs?: number; leaseMs?: number }) =>
      serializeRequest(1n, OpCode.QueueDequeue, enc.encode("ns"), enc.encode("q"), encodeDequeueBody(1, { consumer: "c1", ...o }), new Uint8Array(0));
    expect(requestBlockMs(dequeue({}))).toBe(0);
    expect(requestBlockMs(dequeue({ blockMs: 2500 }))).toBe(2500);
    expect(requestBlockMs(dequeue({ blockMs: 2500, leaseMs: 60000 }))).toBe(2500);
  });

  it("counts an await with no BlockMS as the server's 30000 default", () => {
    expect(requestBlockMs(awaitRequest(1n))).toBe(30000);
    expect(requestBlockMs(awaitRequest(1n, 0))).toBe(0);
    expect(requestBlockMs(awaitRequest(1n, 500))).toBe(500);
  });
});

describe("requestTakesItems", () => {
  it("is true for requests whose reply carries what they took", () => {
    const op = (code: number) => serializeRequest(1n, code as OpCode, enc.encode("ns"), enc.encode("k"), code === OpCode.QueueDequeue ? encodeDequeueBody(1) : new Uint8Array(0), new Uint8Array(0));
    for (const code of [OpCode.QueueDequeue, OpCode.StreamGroupRead, OpCode.ActionAwait]) {
      expect(requestTakesItems(op(code))).toBe(true);
    }
    expect(requestTakesItems(op(OpCode.Get))).toBe(false);
    expect(requestTakesItems(op(OpCode.QueueEnqueue))).toBe(false);
  });
});

describe("TcpTransport", () => {
  let close: (() => void) | undefined;
  let transport: TcpTransport | undefined;
  afterEach(async () => {
    await transport?.close();
    close?.();
  });

  it("waits out a blocking request longer than its timeout", async () => {
    const srv = await fakeServer(() => 250);
    close = srv.close;
    transport = new TcpTransport(srv.endpoint, { timeoutMs: 100 });
    await transport.connect();
    const resp = await transport.sendAndReceive(request(1n, 200));
    expect(idOf(resp)).toBe(1n);
  });

  it("still times out a blocking request the server never answers", async () => {
    const srv = await fakeServer(() => 10_000);
    close = srv.close;
    transport = new TcpTransport(srv.endpoint, { timeoutMs: 50 });
    await transport.connect();
    const started = Date.now();
    await expect(transport.sendAndReceive(request(1n, 100))).rejects.toThrow(TimeoutError);
    expect(Date.now() - started).toBeGreaterThanOrEqual(140);
  });

  it("drops a reply that comes after its request timed out", async () => {
    const srv = await fakeServer((id) => (id === 1n ? 150 : 60));
    close = srv.close;
    transport = new TcpTransport(srv.endpoint, { timeoutMs: 100 });
    await transport.connect();
    await expect(transport.sendAndReceive(request(1n))).rejects.toThrow(TimeoutError);
    await sleep(20);
    // Reply 1 arrives while request 2 is waiting.
    const resp = await transport.sendAndReceive(request(2n));
    expect(idOf(resp)).toBe(2n);
  });

  it("warns when it drops a late reply that took items, and only then", async () => {
    const srv = await fakeServer(() => 80);
    close = srv.close;
    const logger = spyLogger();
    transport = new TcpTransport(srv.endpoint, { timeoutMs: 30, logger });
    await transport.connect();
    await expect(transport.sendAndReceive(getRequest(1n))).rejects.toThrow(TimeoutError);
    await sleep(100);
    expect(logger.warn).not.toHaveBeenCalled();
    expect(logger.debug).toHaveBeenCalledWith(expect.stringContaining("Dropping reply to request 1"));
    await expect(transport.sendAndReceive(request(2n))).rejects.toThrow(TimeoutError);
    await sleep(100);
    expect(logger.warn).toHaveBeenCalledWith(expect.stringContaining("Dropping reply to request 2"));
  });

  it("gives each of several requests in flight its own reply", async () => {
    const srv = await fakeServer((id) => (id === 1n ? 150 : 20));
    close = srv.close;
    transport = new TcpTransport(srv.endpoint, { timeoutMs: 1000 });
    await transport.connect();
    const [a, b] = await Promise.all([
      transport.sendAndReceive(request(1n, 500)),
      transport.sendAndReceive(request(2n)),
    ]);
    expect(idOf(a)).toBe(1n);
    expect(idOf(b)).toBe(2n);
  });
});

describe("TcpTransport framing and failures", () => {
  let close: (() => void) | undefined;
  let transport: TcpTransport | undefined;
  afterEach(async () => {
    await transport?.close();
    close?.();
  });

  async function connect(onRequest: (sock: net.Socket, id: bigint) => void) {
    const srv = await scriptedServer(onRequest);
    close = srv.close;
    transport = new TcpTransport(srv.endpoint, { timeoutMs: 2000 });
    await transport.connect();
    return transport;
  }

  it("reassembles a reply split across many chunks", async () => {
    const payload = new Uint8Array(200_000).map((_, i) => i & 0xff);
    const t = await connect(async (sock, id) => {
      const r = response(id, payload);
      for (let off = 0; off < r.length; off += 7919) {
        sock.write(r.subarray(off, off + 7919));
        await sleep(0);
      }
    });
    const resp = await t.sendAndReceive(request(1n));
    expect(idOf(resp)).toBe(1n);
    expect(resp.subarray(HEADER_SIZE)).toEqual(payload);
  });

  it("splits replies that arrive in one chunk", async () => {
    const ids: bigint[] = [];
    const t = await connect((sock, id) => {
      ids.push(id);
      if (ids.length === 2) {
        sock.write(Buffer.concat([response(ids[1]!, enc.encode("b")), response(ids[0]!, enc.encode("a"))]));
      }
    });
    const [a, b] = await Promise.all([t.sendAndReceive(request(1n)), t.sendAndReceive(request(2n))]);
    expect(idOf(a)).toBe(1n);
    expect(idOf(b)).toBe(2n);
  });

  it("fails every waiting request when the connection closes", async () => {
    let seen = 0;
    const t = await connect((sock) => {
      if (++seen === 2) sock.destroy();
    });
    const results = await Promise.allSettled([t.sendAndReceive(request(1n)), t.sendAndReceive(request(2n))]);
    for (const r of results) {
      expect(r.status).toBe("rejected");
      expect((r as PromiseRejectedResult).reason).toBeInstanceOf(UnexpectedEOFError);
    }
    expect(t.isConnected()).toBe(false);
  });

  it("fails waiting requests with the server's error for a request it could not parse", async () => {
    let seen = 0;
    const t = await connect((sock) => {
      if (++seen === 2) sock.end(response(0n, refusal("Invalid request", Reason.Malformed), 3));
    });
    const results = await Promise.allSettled([t.sendAndReceive(request(1n)), t.sendAndReceive(request(2n))]);
    for (const r of results) {
      expect(r.status).toBe("rejected");
      const err = (r as PromiseRejectedResult).reason;
      expect(err).toBeInstanceOf(BadRequestError);
      expect(String(err.message)).toContain("Invalid request");
    }
  });

  it("tells the next request why the server closed the connection, if none waited, until it connects again", async () => {
    let first = true;
    const server = net.createServer((sock) => {
      sock.on("error", () => {});
      if (first) sock.end(response(0n, refusal("too many connections from your address", Reason.ConnectionsPerAddress), 15));
      else sock.on("data", () => sock.write(response(3n)));
      first = false;
    });
    await new Promise<void>((r) => server.listen(0, "127.0.0.1", r));
    const t = new TcpTransport(`127.0.0.1:${(server.address() as net.AddressInfo).port}`, { timeoutMs: 1000 });
    try {
      await t.connect();
      await vi.waitFor(() => expect(t.isConnected()).toBe(false));
      for (const id of [1n, 2n]) {
        const err = await t.sendAndReceive(getRequest(id)).catch((e: unknown) => e);
        expect(err).toBeInstanceOf(LimitError);
        expect(err).toMatchObject({ reason: Reason.ConnectionsPerAddress });
      }
      await t.connect();
      expect(idOf(await t.sendAndReceive(getRequest(3n)))).toBe(3n);
    } finally {
      await t.close();
      server.close();
    }
  });

  it("rejects a reply whose CRC does not match", async () => {
    const t = await connect((sock, id) => {
      const r = response(id, enc.encode("payload"));
      r[HEADER_SIZE] ^= 0xff;
      sock.write(r);
    });
    await expect(t.sendAndReceive(request(1n))).rejects.toThrow(InvalidChecksumError);
  });

  it("fails waiting requests and closes the socket on a bad header", async () => {
    let serverSock: net.Socket | undefined;
    const t = await connect((sock, id) => {
      serverSock = sock;
      const r = response(id);
      r[0] ^= 0xff;
      sock.write(r);
    });
    await expect(t.sendAndReceive(request(1n))).rejects.toThrow(InvalidMagicError);
    expect(t.isConnected()).toBe(false);
    // The client end is destroyed, so the server sees the connection close.
    await new Promise<void>((resolve) => {
      if (serverSock!.readableEnded) resolve();
      else serverSock!.once("end", () => resolve());
    });
  });

  it("refuses an answer claiming more than an answer carries, from its header alone", async () => {
    let serverSock: net.Socket | undefined;
    const t = await connect((sock, id) => {
      serverSock = sock;
      // Only the header is sent: the client must not wait for the rest.
      const r = response(id).subarray(0, HEADER_SIZE);
      new DataView(r.buffer, r.byteOffset, r.byteLength).setUint32(4, MAX_ANSWER_BYTES - HEADER_SIZE + 1, true);
      sock.write(r);
    });
    const err = await t.sendAndReceive(request(1n)).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(AnswerTooLargeError);
    expect((err as Error).message).toContain(`${MAX_ANSWER_BYTES - HEADER_SIZE + 1}`);
    expect(t.isConnected()).toBe(false);
    await new Promise<void>((resolve) => {
      if (serverSock!.readableEnded) resolve();
      else serverSock!.once("end", () => resolve());
    });
  });

  it("takes an answer of exactly the most an answer carries", async () => {
    const body = new Uint8Array(MAX_ANSWER_BYTES - HEADER_SIZE);
    const t = await connect((sock, id) => sock.write(response(id, body)));
    const got = await t.sendAndReceive(request(1n));
    expect(got.length).toBe(MAX_ANSWER_BYTES);
  });

  it("refuses an answer from another table unread and closes the connection", async () => {
    const t = await connect((sock, id) => {
      const r = response(id, enc.encode("from elsewhere"));
      const view = new DataView(r.buffer, r.byteOffset, r.byteLength);
      view.setBigUint64(24, TABLE_HASH + 1n, true);
      view.setUint32(16, computeCRC32C(r.subarray(0, HEADER_SIZE), r.subarray(HEADER_SIZE)), true);
      sock.write(r);
    });
    const err = await t.sendAndReceive(request(1n)).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(TableMismatchError);
    expect((err as TableMismatchError).serverTable).toBe(TABLE_HASH + 1n);
    expect((err as Error).message).toContain("upgrade the client");
    expect(t.isConnected()).toBe(false);
  });

  it("refuses a request id already in flight", async () => {
    const t = await connect((sock, id) => {
      setTimeout(() => sock.write(response(id)), 50);
    });
    const first = t.sendAndReceive(request(1n));
    await expect(t.sendAndReceive(request(1n))).rejects.toThrow(FloError);
    expect(idOf(await first)).toBe(1n);
  });
});
