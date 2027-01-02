// The public surface of `@limitful/node`, copied from the package on the
// branch ts/node at commit 1bf644e (typescript/node/src/close-on-signals.ts).
//
// That branch is not merged yet, so the examples of the pages in this folder
// are type-checked against this copy and against the real `limitful` package.
// When the package is on origin/feat/typescript-v1, this file can go and the
// check can use the package itself. See ../../react/_check/check.sh.
import type { Clock, CloseOptions, Duration, Result } from "limitful";

/** Anything of Limitful with a `close()`, such as a controller or a probe. */
export type Closable = Readonly<{
  close(options?: CloseOptions): PromiseLike<Result<void, object>>;
}>;

/** What went wrong while closing. The process ends all the same. */
export type ShutdownError =
  /** `close()` gave an error or threw. */
  | Readonly<{ type: "close-failed"; resource: Closable; cause: unknown }>
  /** Cancelled work did not end in time, or a provider did not close in time. */
  | Readonly<{ type: "close-timed-out"; resource: Closable }>
  /** `cleanup`, or a listener for the `exit` event of the process, threw. */
  | Readonly<{ type: "cleanup-failed"; cause: unknown }>
  | Readonly<{ type: "cleanup-timed-out" }>;

export type CloseOnSignalsOptions = Readonly<{
  /**
   * How long SIGTERM lets work finish before it is cancelled. Together with
   * `forceExitAfter` it must be shorter than the time your platform gives a
   * process to stop: 30 seconds in Kubernetes, 10 in Docker.
   */
  gracePeriod: Duration;
  /** Receives every error of the shutdown. Nothing is logged for you. */
  onError: (error: ShutdownError) => void;
  /**
   * Runs once when everything is closed, and is awaited. Close your server and
   * your database connections here.
   */
  cleanup?: (() => unknown) | undefined;
  /**
   * The process ends at most this long after the drain has ended or was
   * cancelled, whatever still runs. Cancelled work gets half of it at most, so
   * that `cleanup` has its share. Defaults to 10 seconds.
   */
  forceExitAfter?: Duration | undefined;
  clock?: Clock | undefined;
}>;

/**
 * Closes the resources on SIGTERM or SIGINT, and then ends the process.
 *
 * - SIGTERM drains. Work that is left after `gracePeriod` is cancelled.
 * - SIGINT (Ctrl+C) drains for as long as it takes. A second one cancels.
 *
 * The resources close one after the other, so list first what uses the others:
 * an accumulator, then its controller, then its synchronization provider.
 *
 * Call it once, with everything. It returns a function that removes the signal
 * handlers. That function does nothing once a signal has arrived.
 */
export function closeOnSignals(
  resources: readonly Closable[],
  options: CloseOnSignalsOptions,
): () => void;
