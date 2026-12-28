/**
 * The key a client presents: on which requests, where it may go, and what a
 * refusal of it does.
 */

import { inspect } from "node:util";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { ForbiddenError, HEADER_SIZE, IncompleteResponseError, NoNamespaceError, OpCode, Reason, StatusCode, UnauthorizedError, UnavailableError, computeCRC32C, isRefusedUnrun } from "@floruntime/core";
import { ActionWorker, FloClient, InvalidApiKeyError, KeyOffLoopbackError, StreamWorker, TcpTransport } from "@floruntime/node";
import { isLoopback } from "../packages/node/src/api-key.js";
import { passing } from "../packages/node/src/passing.js";
import { type Answer, fakeServer, keyState, oneTask, quiet, refusal, until } from "./fake_worker_server.js";

const KEY = "flo_key_" + "0123456789abcdef".repeat(5);
const SECRET = KEY.slice(8);

/** The key a request carries, null for none; its checksum must cover it. */
function keyOn(frame: Buffer): string | null {
  expect(frame.readUInt32LE(16)).toBe(computeCRC32C(frame.subarray(0, HEADER_SIZE), frame.subarray(HEADER_SIZE)));
  if (frame[23] === 0) return null;
  expect(frame[23]).toBe(1);
  return frame.subarray(-KEY.length).toString();
}

/** Makes every connection look like one to another host. */
function elsewhere(address = "10.0.0.7") {
  return vi.spyOn(TcpTransport.prototype as unknown as { peerAddress: () => string }, "peerAddress").mockReturnValue(address);
}

let close: (() => void) | undefined;
async function serve(script: (op: number, nth: number) => Answer = () => undefined) {
  const srv = await fakeServer(script);
  close = srv.close;
  return srv;
}

function shorten(withinMs: number) {
  passing.withinMs = withinMs;
}

beforeEach(() => {
  vi.stubEnv("FLO_API_KEY", "");
  vi.stubEnv("FLO_PLAINTEXT_CLIENTS", "");
});
afterEach(() => {
  close?.();
  close = undefined;
  shorten(5000);
  vi.unstubAllEnvs();
  vi.restoreAllMocks();
});

describe("a client's key", () => {
  it("is shown on connecting, before any request, and not again", async () => {
    const srv = await serve();
    const c = new FloClient(srv.endpoint, { apiKey: ` ${KEY}\n` });
    // Callers share one connection, and each waits until the key is judged.
    await Promise.all([c.connect(), c.connect(), c.redial()]);
    expect(srv.ops()).toEqual([OpCode.SystemAuth]);
    await Promise.all([c.worker.deregister("w"), c.worker.deregister("w")]);
    await c.redial();
    await c.worker.deregister("w");
    await c.close();
    await c.connect();
    await c.close();
    const [auth, other] = [OpCode.SystemAuth, OpCode.WorkerDeregister];
    expect(srv.ops()).toEqual([auth, other, other, auth, other, auth]);
    expect(srv.seen.map((s) => keyOn(s.frame))).toEqual([KEY, null, null, KEY, null, KEY]);
    // An empty namespace, key and body, then the client's key.
    expect(srv.seen[0]!.payload.toString("latin1")).toBe("\0\0\0\0" + KEY);
  });

  it("that is bad fails connecting at once, without its text", async () => {
    const srv = await serve(() => ({ data: keyState(3) }));
    const c = new FloClient(srv.endpoint, { apiKey: KEY });
    for (const connect of [() => c.connect(), () => c.redial()]) {
      const err = await connect().catch((e: unknown) => e);
      expect(err).toBeInstanceOf(UnauthorizedError);
      expect(err).toMatchObject({ reason: Reason.BadKey });
      expect(String(err)).not.toContain(SECRET);
      expect(c.isConnected()).toBe(false);
    }
    expect(srv.seen).toHaveLength(2);
  });

  it("that the server can't judge yet is asked about again on the same connection", async () => {
    const srv = await serve((_op, nth) => ({ data: keyState(nth < 2 ? 4 : 1) }));
    const c = new FloClient(srv.endpoint, { apiKey: KEY });
    await c.connect();
    expect(c.connection()).toBe(1);
    await c.close();
    expect(srv.seen.map((s) => keyOn(s.frame))).toEqual([KEY, null, null]);
  });

  it.each([
    ["5 seconds", 100, 60_000],
    ["the client's timeout", 60_000, 100],
  ])("that the server never judges is given up on after %s, with an error that may pass", async (_name, withinMs, timeoutMs) => {
    shorten(withinMs);
    const srv = await serve(() => ({ data: keyState(4) }));
    const c = new FloClient(srv.endpoint, { apiKey: KEY, timeoutMs });
    const err = await c.connect().catch((e: unknown) => e);
    expect(err).toBeInstanceOf(UnavailableError);
    expect(isRefusedUnrun(err)).toBe(true);
    expect(c.isConnected()).toBe(false);
  }, 5000);

  it("that the server is asked about again when the timeout runs out isn't known yet, not a timeout", async () => {
    const srv = await serve((_op, nth) => ({ data: keyState(4), delayMs: nth === 0 ? 0 : 3000 }));
    const c = new FloClient(srv.endpoint, { apiKey: KEY, timeoutMs: 1000 });
    const err = await c.connect().catch((e: unknown) => e);
    expect(srv.seen).toHaveLength(2);
    expect(err).toBeInstanceOf(UnavailableError);
    expect(isRefusedUnrun(err)).toBe(true);
    expect(c.isConnected()).toBe(false);
  }, 5000);

  it("is waited for by callers that come while it is being judged, on the one connection", async () => {
    const srv = await serve(() => ({ data: keyState(1), delayMs: 100 }));
    const c = new FloClient(srv.endpoint, { apiKey: KEY });
    const order: string[] = [];
    const first = c.connect().then(() => order.push("first"));
    await until(() => srv.seen.length === 1, 2000);
    await Promise.all([first, c.connect().then(() => order.push("second")), c.redial().then(() => order.push("redial"))]);
    expect(order[0]).toBe("first");
    expect(order).toHaveLength(3);
    expect(c.connection()).toBe(1);
    await c.close();
  });

  it("isn't waited on past the timeout when the server is silent", async () => {
    const srv = await serve(() => "park");
    const c = new FloClient(srv.endpoint, { apiKey: KEY, timeoutMs: 100 });
    await expect(c.connect()).rejects.toThrow(/timeout|timed out/i);
    expect(c.isConnected()).toBe(false);
  }, 5000);

  it("needs an answer that says its state", async () => {
    for (const data of [new Uint8Array(0), keyState(2), keyState(9)]) {
      const srv = await serve(() => ({ data }));
      await expect(new FloClient(srv.endpoint, { apiKey: KEY }).connect()).rejects.toBeInstanceOf(IncompleteResponseError);
      srv.close();
    }
  });

  it.each([
    ["neither", "", undefined, null],
    ["the environment's", `${KEY}\n`, undefined, KEY],
    ["the option before the environment's", "flo_key_" + "f".repeat(80), KEY, KEY],
  ])("is %s", async (_name, env, apiKey, want) => {
    vi.stubEnv("FLO_API_KEY", env);
    const srv = await serve();
    const c = new FloClient(srv.endpoint, { apiKey });
    await c.connect();
    await c.close();
    expect(srv.seen.map((s) => keyOn(s.frame))).toEqual(want === null ? [] : [want]);
  });

  it("must be a key, or no client is made, and the error doesn't hold it", () => {
    const bad = ["", "flo_key_", KEY.slice(0, -1), KEY + "0", KEY.toUpperCase(), "flo_kez_" + SECRET, KEY.slice(0, -1) + "g"];
    for (const apiKey of bad) {
      expect(() => new FloClient("127.0.0.1:1", { apiKey })).toThrow(InvalidApiKeyError);
      try {
        new FloClient("127.0.0.1:1", { apiKey });
      } catch (err) {
        expect(String(err)).not.toContain(SECRET.slice(0, 16));
      }
    }
    vi.stubEnv("FLO_API_KEY", "secret");
    expect(() => new FloClient("127.0.0.1:1")).toThrow(InvalidApiKeyError);
  });

  it.each([
    ["a key", { apiKey: KEY }, "", false],
    ["a key and another word in the variable", { apiKey: KEY }, "yes", false],
    ["a key, trusted by option", { apiKey: KEY, trustedNetwork: true }, "", true],
    ["a key, trusted by variable", { apiKey: KEY }, "trusted-network", true],
    ["no key", {}, "", true],
  ])("leaves the machine only on a trusted network: %s", async (_name, options, env, ok) => {
    vi.stubEnv("FLO_PLAINTEXT_CLIENTS", env);
    elsewhere();
    const srv = await serve();
    const c = new FloClient(srv.endpoint, options);
    for (const connect of [() => c.connect(), () => c.redial()]) {
      const err = await connect().then(() => null, (e: unknown) => e);
      expect(c.isConnected()).toBe(ok);
      if (ok) {
        expect(err).toBeNull();
      } else {
        expect(err).toBeInstanceOf(KeyOffLoopbackError);
        expect(String(err)).toContain("trustedNetwork");
        expect(String(err)).not.toContain(SECRET);
      }
    }
    await c.close();
    // One for each connection, and nothing without a key.
    expect(srv.seen).toHaveLength(ok && "apiKey" in options ? 2 : 0);
  });

  it.each([
    ["127.0.0.1", true], ["127.8.9.1", true], ["::1", true], ["::ffff:127.0.0.1", true], ["::FFFF:127.0.0.1", true],
    ["10.0.0.7", false], ["128.0.0.1", false], ["::ffff:10.0.0.7", false], ["fe80::1", false], ["0.0.0.0", false],
    ["127.example.com", false], [undefined, false],
  ])("counts %s as this machine: %s", (address, want) => {
    expect(isLoopback(address)).toBe(want);
  });

  it("isn't printed with the client or a worker", () => {
    const config = { apiKey: KEY, endpoint: "127.0.0.1:1", stream: "s" };
    for (const made of [new FloClient("127.0.0.1:1", { apiKey: KEY }), new ActionWorker(config), new StreamWorker("127.0.0.1:1", config, async () => {})]) {
      expect(inspect(made, { depth: 10, showHidden: true })).not.toContain(SECRET);
      expect(inspect(made, { depth: 10 })).not.toContain(SECRET);
    }
  });
});

/** The refusals that stay until someone changes the key, its grants or the namespace. */
const refusals: [string, number, Reason, new () => Error][] = [
  ["no key", StatusCode.Unauthorized, Reason.NoKey, UnauthorizedError],
  ["a bad key", StatusCode.Unauthorized, Reason.BadKey, UnauthorizedError],
  ["a role too low", StatusCode.Forbidden, Reason.RoleTooLow, ForbiddenError],
  ["no namespace", StatusCode.NoNamespace, Reason.NotFound, NoNamespaceError],
];

describe.each(refusals)("a refusal for %s", (_name, status, reason, type) => {
  it("is thrown with the server's words, and never sent again", async () => {
    const srv = await serve(() => refusal(status, reason, "says the server"));
    const c = new FloClient(srv.endpoint, { retry: { initialBackoffMs: 1, maxBackoffMs: 1 } });
    await c.connect();
    const err = await c.worker.deregister("w").catch((e: unknown) => e);
    await c.close();
    expect(err).toBeInstanceOf(type);
    expect(err).toMatchObject({ status, reason, serverMessage: "says the server" });
    expect(srv.seen).toHaveLength(1);
  });

  it.each(["action", "stream"] as const)("stops the %s worker, whose client presented the key", async (kind) => {
    const poll = kind === "action" ? OpCode.ActionAwait : OpCode.StreamGroupRead;
    const srv = await serve((op) => (op === poll ? refusal(status, reason, "no") : undefined));
    await expect(worker(kind, srv.endpoint).start()).rejects.toBeInstanceOf(type);
    expect(srv.ops().filter((op) => op === poll)).toHaveLength(1);
    expect(keyOn(srv.seen[0]!.frame)).toBe(KEY);
  }, 5000);
});

describe("a key the node can't judge yet", () => {
  it.each([Reason.KeyNotVisible, Reason.KeysBehind])("is tried again (reason %i)", async (reason) => {
    const srv = await serve((_op, nth) => (nth === 0 ? refusal(StatusCode.Unavailable, reason, "not yet") : undefined));
    const c = new FloClient(srv.endpoint, { retry: { initialBackoffMs: 1, maxBackoffMs: 1 } });
    await c.connect();
    await c.worker.deregister("w");
    await c.close();
    expect(srv.seen).toHaveLength(2);
  });
});

describe("a server still reading its keys", () => {
  const behind = () => refusal(StatusCode.Unavailable, Reason.KeysBehind, "soon");
  const retry = { initialBackoffMs: 1, maxBackoffMs: 2 };

  it("is waited out, however many tries that takes", async () => {
    const srv = await serve((_op, nth) => (nth < 20 ? behind() : undefined));
    const c = new FloClient(srv.endpoint, { retry });
    await c.connect();
    await c.worker.deregister("w");
    await c.close();
    expect(srv.seen).toHaveLength(21);
  });

  it("is given up on after the client's timeout, with its refusal", async () => {
    const srv = await serve(behind);
    const c = new FloClient(srv.endpoint, { retry, timeoutMs: 100 });
    await c.connect();
    const began = performance.now();
    await expect(c.worker.deregister("w")).rejects.toMatchObject({ reason: Reason.KeysBehind });
    expect(performance.now() - began).toBeGreaterThan(90);
    await c.close();
  }, 5000);

  it("isn't asked again with retries off", async () => {
    const srv = await serve(behind);
    const c = new FloClient(srv.endpoint, { retry: { maxAttempts: 1 } });
    await c.connect();
    await expect(c.worker.deregister("w")).rejects.toMatchObject({ reason: Reason.KeysBehind });
    await c.close();
    expect(srv.seen).toHaveLength(1);
  });
});

describe("a worker that connects again with a key since taken away", () => {
  it.each(["action", "stream"] as const)("stops: %s", async (kind) => {
    const srv = await serve((op, nth) => {
      if (op === OpCode.SystemAuth) return { data: keyState(nth === 0 ? 1 : 3) };
      return op === OpCode.ActionAwait || op === OpCode.StreamGroupRead ? "drop" : undefined;
    });
    await expect(worker(kind, srv.endpoint).start()).rejects.toBeInstanceOf(UnauthorizedError);
    expect(srv.ops().filter((op) => op === OpCode.SystemAuth)).toHaveLength(2);
  }, 5000);
});

describe("a worker whose key may no longer cross", () => {
  it.each(["action", "stream"] as const)("stops the %s worker instead of dialing for ever", async (kind) => {
    const poll = kind === "action" ? OpCode.ActionAwait : OpCode.StreamGroupRead;
    const srv = await serve((op) => {
      if (op !== poll) return undefined;
      elsewhere();
      return "drop";
    });
    await expect(worker(kind, srv.endpoint).start()).rejects.toBeInstanceOf(KeyOffLoopbackError);
  }, 5000);

  it("drops a lost result with an error, and doesn't throw from the handler's task", async () => {
    const errors: string[] = [];
    const srv = await serve((op, nth) => {
      if (op === OpCode.ActionAwait) return nth === 0 ? { data: oneTask() } : "park";
      if (op !== OpCode.ActionComplete) return undefined;
      elsewhere();
      return "drop";
    });
    const w = worker("action", srv.endpoint, { ...quiet, error: (m: string) => void errors.push(m) });
    await expect(w.start()).rejects.toBeInstanceOf(KeyOffLoopbackError);
    await until(() => errors.length > 0, 2000);
    expect(errors.join("\n")).toMatch(/Dropped .*isn't encrypted/);
    expect(errors.join("\n")).not.toContain(SECRET);
  }, 5000);
});

function worker(kind: "action" | "stream", endpoint: string, logger = quiet) {
  if (kind === "stream") return new StreamWorker(endpoint, { stream: "s", apiKey: KEY, logger }, async () => {});
  const w = new ActionWorker({ endpoint, apiKey: KEY, logger });
  w.action("a", async () => new Uint8Array(0));
  return w;
}
