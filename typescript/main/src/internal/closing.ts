import type { CloseOptions } from "../controller.js";
import { type CloseError, libraryError } from "../errors.js";
import {
  fail,
  type LimitfulPromise,
  type LimitfulResult,
  toLimitfulPromise,
} from "../result.js";
import { requireObject } from "./validate.js";

export const requireCloseOptions = (options: unknown): void =>
  requireObject("The close options", options);

/** The requested close mode, or the default. Throws for anything else. */
export function readCloseMode(
  options: CloseOptions,
): NonNullable<CloseOptions["mode"]> {
  requireCloseOptions(options);
  const mode = options.mode ?? "drain";
  if (mode !== "drain" && mode !== "cancel-pending") {
    throw new TypeError(
      `close mode must be "drain" or "cancel-pending". Received ${String(mode)}.`,
    );
  }
  return mode;
}

/** Resolves with `closed`, or earlier with an error if the caller stops waiting. */
export function waitUnlessAborted(
  closed: Promise<LimitfulResult<void, never>>,
  signal: AbortSignal | undefined,
): LimitfulPromise<void, CloseError> {
  return stopWaitingOnAbort(closed, signal, { type: "close-cancelled" });
}

/** Resolves with `done`, or with `stopped` if the signal aborts first. */
export function stopWaitingOnAbort<E extends Readonly<{ type: string }>>(
  done: Promise<LimitfulResult<void, never>>,
  signal: AbortSignal | undefined,
  stopped: E,
): LimitfulPromise<void, E> {
  if (signal === undefined) return toLimitfulPromise(done.then((it) => it));
  return toLimitfulPromise(
    new Promise<LimitfulResult<void, E>>((resolve) => {
      const stop = (): void => resolve(fail(libraryError(stopped)));
      if (signal.aborted) return stop();
      signal.addEventListener("abort", stop, { once: true });
      void done.then((result) => {
        signal.removeEventListener("abort", stop);
        resolve(result);
      });
    }),
  );
}
