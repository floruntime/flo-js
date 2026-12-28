/**
 * The key a client presents, and where it may be sent.
 */

import * as net from "node:net";
import { FloError, isForbidden, isNoNamespace, isUnauthorized } from "@floruntime/core";

const KEY_VAR = "FLO_API_KEY";
const TRUST_VAR = "FLO_PLAINTEXT_CLIENTS";
const TRUSTED = "trusted-network";
const KEY_SHAPE = /^flo_key_[0-9a-f]{80}$/;

/** Thrown by `new FloClient` when the key it is given isn't a Flo key. Its text is not in the error. */
export class InvalidApiKeyError extends FloError {
  constructor() {
    super("flo: not a Flo key: it is flo_key_ and 80 more letters and digits, as `flo auth key create` prints it");
    this.name = "InvalidApiKeyError";
  }
}

/**
 * Thrown on connecting with a key to an address off this machine. The
 * connection isn't encrypted, so nothing was sent.
 */
export class KeyOffLoopbackError extends FloError {
  constructor(address: string) {
    super(
      `flo: the connection to ${address} isn't encrypted, so the key would cross the network in clear; ` +
        `if only trusted hosts can reach that network, set trustedNetwork: true or ${TRUST_VAR}=${TRUSTED}`
    );
    this.name = "KeyOffLoopbackError";
  }
}

/** The key a client presents: the option's, else FLO_API_KEY's. */
export function resolveApiKey(option: string | undefined): string | undefined {
  const key = (option ?? process.env[KEY_VAR])?.trim();
  if (key === undefined || (key === "" && option === undefined)) return undefined;
  if (!KEY_SHAPE.test(key)) throw new InvalidApiKeyError();
  return key;
}

/** Whether a key may cross the network to the server unencrypted. */
export function resolveTrust(option: boolean | undefined): boolean {
  return option === true || process.env[TRUST_VAR]?.trim() === TRUSTED;
}

/** Whether an address is this machine: IPv4 127.0.0.0/8, also as ::ffff:127.x, or ::1. */
export function isLoopback(address: string | undefined): boolean {
  if (address === undefined) return false;
  const v4 = address.toLowerCase().startsWith("::ffff:") ? address.slice(7) : address;
  return net.isIPv4(v4) ? v4.startsWith("127.") : address === "::1";
}

/**
 * Whether err stays the same until someone changes the key, its grants, the
 * namespace or the client's options. A worker stops on one: asking again
 * gets the same answer.
 */
export function notForThisKey(err: unknown): boolean {
  return isUnauthorized(err) || isForbidden(err) || isNoNamespace(err) || err instanceof KeyOffLoopbackError;
}
