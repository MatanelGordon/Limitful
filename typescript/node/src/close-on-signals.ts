import process from "node:process";
import { isMainThread } from "node:worker_threads";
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

/**
 * What to close, in this order. The members of an inner list close at the same
 * time.
 */
export type CloseOnSignalsResources = readonly (
  Closable | readonly Closable[]
)[];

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
   *
   * Leave out `gracefulShutdownPeriod` on the controllers you pass: it also
   * counts after SIGINT, and a longer one delays the abort signal of tasks.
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
   * cancelled, whatever still runs. It does not count from the signal.
   * Cancelled work gets half of it at most, so that `cleanup` has its share.
   * Defaults to 10 seconds.
   */
  forceExitAfter?: Duration | undefined;
  /** The time source, for tests. Defaults to the system clock. */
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
 * The resources close one after the other, so list each one before everything
 * it needs to finish its work: an accumulator, then its controller, then its
 * synchronization provider, and a Redis healthcheck always last. Put all that
 * nothing else needs in an inner list at the start. They close at the same time,
 * so that none takes new calls while another one drains.
 *
 * Call it once, in the main thread, with everything. It returns a function that
 * removes the signal handlers. That function does nothing once a signal has
 * arrived.
 *
 * @example
 * // The accumulator `emails` uses `emailLimit`. Nothing uses `paymentLimit`.
 * closeOnSignals([[emails, paymentLimit], emailLimit, provider], {
 *   gracePeriod: seconds(15),
 *   onError: (error) => console.error(error),
 * });
 */
export function closeOnSignals(
  resources: CloseOnSignalsResources,
  options: CloseOnSignalsOptions,
): () => void {
  if (!isMainThread) {
    throw new Error(
      "Call closeOnSignals in the main thread. Node gives no signals to worker threads.",
    );
  }
  const { work, providers } = readResources(resources);
  if (typeof options !== "object" || options === null) {
    throw new TypeError(
      "closeOnSignals needs options with a gracePeriod and an onError function.",
    );
  }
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
  if (!hasMethod(clock, "now") || !hasMethod(clock, "setTimer")) {
    throw new TypeError("clock must have now() and setTimer() methods.");
  }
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

type Group = readonly Closable[];

/** Splits the list before the first provider. What follows it only closes. */
function readResources(resources: CloseOnSignalsResources): {
  work: readonly Group[];
  providers: readonly Group[];
} {
  if (!Array.isArray(resources)) {
    throw new TypeError("closeOnSignals needs an array of resources to close.");
  }
  const seen = new Set<Closable>();
  const groups = resources.map((entry: Closable | Group, index) => {
    const isGroup = isList(entry);
    return (isGroup ? entry : [entry]).filter((resource, inner) => {
      if (!hasMethod(resource, "close")) {
        const path = isGroup ? `[${index}][${inner}]` : `[${index}]`;
        throw new TypeError(`resources${path} has no close() method.`);
      }
      const isNew = !seen.has(resource);
      seen.add(resource);
      return isNew;
    });
  });
  const found = groups.findIndex((group) => group.some(isProvider));
  const firstProvider = found === -1 ? groups.length : found;
  const providers = groups.slice(firstProvider);
  if (providers.flat().some(usesProvider)) {
    throw new TypeError(
      "List a synchronization provider after the controllers, accumulators and retry queues, and not in one inner list with them. They need it until they are closed.",
    );
  }
  return { work: groups.slice(0, firstProvider), providers };
}

// `Array.isArray` alone does not tell a readonly array from the other type.
const isList = (entry: Closable | Group): entry is Group =>
  Array.isArray(entry);

const isProvider = (resource: Closable): boolean =>
  hasMethod(resource, "scope");

const usesProvider = (resource: Closable): boolean =>
  hasMethod(resource, "wrap") || hasMethod(resource, "submit");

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
