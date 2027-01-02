import process from "node:process";
import { inspect, isDeepStrictEqual } from "node:util";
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
  Readonly<{
    /** Groups close one after the other, and the members of a group together. */
    work: readonly (readonly Closable[])[];
    providers: readonly (readonly Closable[])[];
  }>;

/**
 * One Ctrl+C can arrive twice: the terminal sends SIGINT to npm and to the
 * process, and npm then passes its own on.
 */
const SAME_PRESS = 500;

/**
 * Drains, cancels what is left, closes the providers, cleans up and ends the
 * process. Signals can only make it go on to the next of these sooner.
 */
export function createShutdown(settings: Settings): Shutdown {
  const { cleanup, clock, forceExitAfter, gracePeriod, providers, work } =
    settings;
  const report = createReporter(settings.onError);
  let state: "idle" | "draining" | "ending" = "idle";
  let firstSignal: Signal | undefined;
  let hasEnded = false;
  let presses = 0;
  let pressedAt = -Infinity;
  let graceTimer: ClockTimer | undefined;
  let isCancelled = false;
  let stopDraining!: () => void;
  const drainStopped = new Promise<void>((resolve) => (stopDraining = resolve));

  /** False for a SIGINT that belongs to the press before it. */
  const isPress = (): boolean => {
    if (clock.now() - pressedAt < SAME_PRESS) return false;
    pressedAt = clock.now();
    presses++;
    return true;
  };

  const cancel = (): void => {
    if (state !== "draining") return;
    isCancelled = true;
    stopDraining();
  };

  const failures: Readonly<{ resource: Closable; cause: unknown }>[] = [];
  const fail = (resource: Closable, cause: unknown): void => {
    // A drain and the cancel after it usually fail with the same error.
    const isKnown = failures.some(
      (it) => it.resource === resource && isDeepStrictEqual(it.cause, cause),
    );
    if (isKnown) return;
    failures.push({ resource, cause });
    report({ type: "close-failed", resource, cause });
  };
  const close = async (
    resource: Closable,
    mode: NonNullable<CloseOptions["mode"]>,
  ): Promise<void> => {
    try {
      // Something that is not from Limitful may resolve without a result.
      const result: Readonly<{ ok?: boolean; error?: unknown }> | undefined =
        await resource.close({ mode });
      if (result?.ok === false) fail(resource, result.error);
    } catch (cause) {
      fail(resource, cause);
    }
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
    const open = new Set(resources);
    const closed = resources.map(async (resource) => {
      await close(resource, mode);
      open.delete(resource);
    });
    if (await isDoneWithin(limit, Promise.all(closed))) return;
    for (const resource of open) report({ type: "close-timed-out", resource });
  };

  const clean = async (): Promise<void> => {
    try {
      await cleanup();
    } catch (cause) {
      report({ type: "cleanup-failed", cause });
    }
  };

  const end = (signal: Signal): void => {
    if (hasEnded) return;
    hasEnded = true;
    endProcess(signal, (cause) => report({ type: "cleanup-failed", cause }));
  };

  const run = async (signal: Signal): Promise<void> => {
    for (const group of work) {
      if (isCancelled) break;
      const drained = Promise.all(group.map((it) => close(it, "drain")));
      await Promise.race([drained, drainStopped]);
    }
    state = "ending";
    graceTimer?.cancel();
    const endBy = clock.now() + forceExitAfter;
    // No step may use up the time of the steps after it.
    const half = (): number => (endBy - clock.now()) / 2;

    if (isCancelled) await closeWithin(half(), work.flat());
    for (const group of providers) await closeWithin(half(), group);
    if (!(await isDoneWithin(endBy - clock.now(), clean()))) {
      report({ type: "cleanup-timed-out" });
    }
    end(signal);
  };

  return {
    hasBegun: () => firstSignal !== undefined,
    receive: (signal) => {
      if (signal === "SIGINT" && !isPress()) return;
      if (firstSignal === undefined) {
        firstSignal = signal;
        state = "draining";
        // Node would end with status 0 when no timer, socket or file is left that
        // could still finish the drain.
        process.once("beforeExit", cancel);
        void run(signal);
      } else if (signal === "SIGINT" && (isCancelled || state === "ending")) {
        end(firstSignal);
      }
      if (state !== "draining") return;
      if (signal === "SIGTERM") {
        // In the background, so that it does not hold back `beforeExit`.
        graceTimer ??= clock.setTimer(cancel, gracePeriod, {
          background: true,
        });
      } else if (presses === 2) {
        cancel();
      }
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
