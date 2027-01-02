import process from "node:process";
import { inspect } from "node:util";
import type { ClockTimer, CloseOptions } from "limitful";
import type {
  Closable,
  CloseOnSignalsOptions,
  ShutdownError,
} from "../close-on-signals.js";
import { endProcess, type Signal } from "./end-process.js";

export type Shutdown = Readonly<{
  receive(signal: Signal): void;
  hasBegun(): boolean;
}>;

type Settings = Required<{
  [Name in keyof CloseOnSignalsOptions]: NonNullable<
    CloseOnSignalsOptions[Name]
  >;
}> &
  Readonly<{ work: readonly Closable[]; providers: readonly Closable[] }>;

/**
 * Drains, cancels what is left, closes the providers, cleans up and ends the
 * process. Signals can only make it go on to cancelling sooner.
 */
export function createShutdown(settings: Settings): Shutdown {
  const { cleanup, clock, forceExitAfter, gracePeriod, providers, work } =
    settings;
  const report = createReporter(settings.onError);
  let state: "idle" | "draining" | "ending" = "idle";
  let interrupts = 0;
  let graceTimer: ClockTimer | undefined;
  let isCancelled = false;
  let stopDraining!: () => void;
  const drainStopped = new Promise<void>((resolve) => (stopDraining = resolve));

  const cancel = (): void => {
    if (state !== "draining") return;
    isCancelled = true;
    stopDraining();
  };

  const open = new Set<Closable>();
  const failed = new Set<Closable>();
  const fail = (resource: Closable, cause: unknown): void => {
    // A drain and the cancel after it fail with the same error.
    if (failed.has(resource)) return;
    failed.add(resource);
    report({ type: "close-failed", resource, cause });
  };
  const close = async (
    resource: Closable,
    mode: NonNullable<CloseOptions["mode"]>,
  ): Promise<void> => {
    open.add(resource);
    try {
      const result = await resource.close({ mode });
      if (!result.ok) fail(resource, result.error);
    } catch (cause) {
      fail(resource, cause);
    }
    open.delete(resource);
  };

  /** Resolves with false if `done` takes longer than `limit`. */
  const isDoneWithin = (limit: number, done: Promise<unknown>) =>
    new Promise<boolean>((resolve) => {
      const timer = clock.setTimer(() => resolve(false), Math.max(0, limit));
      void done.then(() => {
        timer.cancel();
        resolve(true);
      });
    });

  const closeWithin = async (
    limit: number,
    resources: readonly Closable[],
  ): Promise<void> => {
    const mode = isCancelled ? "cancel-pending" : "drain";
    const closed = Promise.all(resources.map((it) => close(it, mode)));
    if (await isDoneWithin(limit, closed)) return;
    for (const resource of resources) {
      if (open.has(resource)) report({ type: "close-timed-out", resource });
    }
  };

  const clean = async (): Promise<void> => {
    try {
      await cleanup();
    } catch (cause) {
      report({ type: "cleanup-failed", cause });
    }
  };

  const run = async (signal: Signal): Promise<void> => {
    for (const resource of work) {
      if (isCancelled) break;
      await Promise.race([close(resource, "drain"), drainStopped]);
    }
    state = "ending";
    graceTimer?.cancel();
    const endBy = clock.now() + forceExitAfter;
    // No step may use up the time of the steps after it.
    const half = (): number => (endBy - clock.now()) / 2;

    if (isCancelled) await closeWithin(half(), work);
    for (const provider of providers) await closeWithin(half(), [provider]);
    if (!(await isDoneWithin(endBy - clock.now(), clean()))) {
      report({ type: "cleanup-timed-out" });
    }
    endProcess(signal, (cause) => report({ type: "cleanup-failed", cause }));
  };

  return {
    hasBegun: () => state !== "idle",
    receive: (signal) => {
      const isFirst = state === "idle";
      if (isFirst) state = "draining";
      if (state !== "draining") return;
      if (signal === "SIGTERM") {
        graceTimer ??= clock.setTimer(cancel, gracePeriod);
      } else if (++interrupts === 2) {
        cancel();
      }
      if (!isFirst) return;
      // Node would end with status 0 when no timer, socket or file is left that
      // could still finish the drain.
      process.once("beforeExit", cancel);
      void run(signal);
    },
  };
}

/** Calls the hook. If that fails, both errors go to stderr. */
function createReporter(
  onError: CloseOnSignalsOptions["onError"],
): (error: ShutdownError) => void {
  return (error) => {
    try {
      // An async function is allowed where a void function is expected.
      const returned: unknown = onError(error);
      Promise.resolve(returned).catch((thrown) => write(error, thrown));
    } catch (thrown) {
      write(error, thrown);
    }
  };
}

function write(error: ShutdownError, thrown: unknown): void {
  process.stderr.write(
    `The onError of closeOnSignals failed: ${inspect(thrown)}\nIt was called with: ${inspect(error)}\n`,
  );
}
