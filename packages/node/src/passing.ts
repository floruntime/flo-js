/**
 * Refusals that pass in moments, with nothing for anyone to do.
 */

import { type RawResponse, Reason, ServerError, createServerError } from "@floruntime/core";

/** How long one is waited out. An object, so that a test can shorten it. */
export const passing = { withinMs: 5000 };

/** Whether a refusal the server didn't run is one of them. */
export function passesSoon(resp: RawResponse): boolean {
  const err = createServerError(resp.status, resp.data);
  return (
    err instanceof ServerError &&
    (err.reason === Reason.StartRate || err.reason === Reason.StartsBusy || err.reason === Reason.KeysBehind)
  );
}
