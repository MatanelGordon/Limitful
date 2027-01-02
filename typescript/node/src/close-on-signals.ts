import process from "node:process";
import {
  type Clock,
  type CloseOptions,
  type Duration,
  type Result,
  seconds,
  systemClock,
} from "limitful";
import { createShutdown } from "./internal/shutdown.js";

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

// On the listeners, so that a second copy of this package finds them as well.
const MARK = Symbol.for("@limitful/node");

/**
 * Closes the resources on SIGTERM or SIGINT, and then ends the process.
 *
 * - SIGTERM drains. Work that is left after `gracePeriod` is cancelled.
 * - SIGINT (Ctrl+C) drains for as long as it takes. A second press cancels, and
 *   a third one ends the process at once, without `cleanup`. So does a press
 *   after the drain. Signals within half a second count as one press.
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
): () => void {
  const { work, providers } = readResources(resources);
  const {
    gracePeriod,
    onError,
    cleanup = () => {},
    forceExitAfter = seconds(10),
    clock = systemClock,
  } = options;
  requireDuration("gracePeriod", gracePeriod);
  requireDuration("forceExitAfter", forceExitAfter);
  requireFunction("onError", onError);
  requireFunction("cleanup", cleanup);
  if (process.listeners("SIGTERM").some((listener) => MARK in listener)) {
    throw new Error(
      "closeOnSignals is already active in this process. Pass all resources to one call, or undo the first call.",
    );
  }

  const shutdown = createShutdown({
    work,
    providers,
    gracePeriod,
    onError,
    cleanup,
    forceExitAfter,
    clock,
  });
  const onTerminate = Object.assign(() => shutdown.receive("SIGTERM"), {
    [MARK]: true,
  });
  const onInterrupt = (): void => shutdown.receive("SIGINT");
  process.on("SIGTERM", onTerminate);
  process.on("SIGINT", onInterrupt);
  return () => {
    // Without the handlers, the next signal would end the process at once.
    if (shutdown.hasBegun()) return;
    process.off("SIGTERM", onTerminate);
    process.off("SIGINT", onInterrupt);
  };
}

/** Splits the list before the first provider. What follows it only closes. */
function readResources(resources: readonly Closable[]): {
  work: readonly Closable[];
  providers: readonly Closable[];
} {
  if (!Array.isArray(resources)) {
    throw new TypeError("closeOnSignals needs an array of resources to close.");
  }
  const all: readonly Closable[] = Array.from(new Set(resources));
  for (const [index, resource] of all.entries()) {
    if (!hasMethod(resource, "close")) {
      throw new TypeError(`resources[${index}] has no close() method.`);
    }
  }
  const found = all.findIndex((it) => hasMethod(it, "scope"));
  const firstProvider = found === -1 ? all.length : found;
  const providers = all.slice(firstProvider);
  if (
    providers.some((it) => hasMethod(it, "wrap") || hasMethod(it, "submit"))
  ) {
    throw new TypeError(
      "List a synchronization provider after the controllers, accumulators and retry queues. They need it until they are closed.",
    );
  }
  return { work: all.slice(0, firstProvider), providers };
}

const hasMethod = (value: unknown, name: string): boolean =>
  typeof (value as Record<string, unknown> | null | undefined)?.[name] ===
  "function";

function requireDuration(name: string, value: unknown): void {
  if (typeof value !== "number" || !Number.isFinite(value) || value <= 0) {
    throw new RangeError(
      `${name} must be a duration above zero, such as seconds(20). Received ${String(value)}.`,
    );
  }
}

function requireFunction(name: string, value: unknown): void {
  if (typeof value !== "function") {
    throw new TypeError(
      `${name} must be a function. Received ${typeof value}.`,
    );
  }
}
