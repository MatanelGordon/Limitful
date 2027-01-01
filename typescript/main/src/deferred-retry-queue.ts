import type {
  CloseOptions,
  ControlledFunction,
  ControllerState,
  Task,
} from "./controller.js";
import type { Duration } from "./duration.js";
import {
  type CancellationReason,
  type CloseError,
  isLibraryError,
  type LimitfulError,
  libraryError,
} from "./errors.js";
import {
  invalidCallOptions,
  jobIdOf,
  readCallOptions,
} from "./internal/call-options.js";
import { readCloseMode, waitUnlessAborted } from "./internal/closing.js";
import { EventHub } from "./internal/event-hub.js";
import { createIdSource } from "./internal/identity.js";
import { DEFAULT_MAX_QUEUED } from "./internal/options.js";
import { runAttempts } from "./internal/retry/engine.js";
import { readRetryOptions } from "./internal/retry/policy.js";
import {
  type AttemptResult,
  createStarter,
  requireQueueFor,
} from "./internal/retry/starter.js";
import { TimeQueue } from "./internal/time-queue.js";
import {
  optionalDuration,
  requireFunction,
  requireInteger,
} from "./internal/validate.js";
import {
  deferResult,
  fail,
  type LimitfulPromise,
  type LimitfulResult,
  settledResult,
  succeed,
  toLimitfulPromise,
} from "./result.js";
import type {
  RetryCallOptions,
  RetryError,
  RetryEvent,
  RetryOptions,
  TaskThrewError,
} from "./retry.js";

/** `waiting` means between two attempts. The last three are final. */
export type DeferredRetryStatus =
  "running" | "waiting" | "succeeded" | "failed" | "cancelled";

/** A job the queue has accepted. */
export type DeferredRetryJob<Value, Failure extends object> = Readonly<{
  id: string;
  /** Reads the current status each time. */
  status: DeferredRetryStatus;
  /** The final result. It never rejects, and can be awaited at any time. */
  done: LimitfulPromise<Value, RetryError<Failure>>;
}>;

/** How a job ended. */
export type DeferredRetryOutcome<
  Input extends object,
  Value,
  Failure extends object,
> = Readonly<{
  jobId: string;
  input: Readonly<Input>;
  attempts: number;
  result: LimitfulResult<Value, RetryError<Failure>>;
}>;

export type DeferredRetryEvent<
  Input extends object,
  Value,
  Failure extends object,
> =
  | RetryEvent<Failure>
  | Readonly<{
      type: "retry-finished";
      outcome: DeferredRetryOutcome<Input, Value, Failure>;
    }>;

export type DeferredRetryQueueOptions<
  Input extends object,
  Value,
  Failure extends object,
> = Omit<RetryOptions<Input, Failure>, "onEvent"> &
  Readonly<{
    /** The most unfinished jobs, including running ones. Defaults to 1024. */
    maxQueued?: number | undefined;
    /** Receives every accepted job once, when it has ended for good. */
    onFinished?:
      | ((outcome: DeferredRetryOutcome<Input, Value, Failure>) => void)
      | undefined;
    /**
     * How long running attempts may continue after `close()` before their signals abort.
     * Without it, `cancel-pending` aborts them at once and `drain` lets every job finish.
     */
    gracefulShutdownPeriod?: Duration | undefined;
  }>;

export type DeferredRetrySnapshot = Readonly<{
  state: ControllerState;
  running: number;
  waiting: number;
  totals: Readonly<{
    accepted: number;
    rejected: number;
    attempts: number;
    succeeded: number;
    failed: number;
    cancelled: number;
  }>;
}>;

/** Why a job was not accepted. */
export type DeferredRetrySubmitError = Extract<
  LimitfulError,
  { type: "queue-full" | "controller-closed" | "invalid-call-options" }
>;

/** Runs jobs in the background and retries the ones that fail. */
export interface DeferredRetryQueue<
  Input extends object,
  Value,
  Failure extends object,
> {
  /**
   * Accepts a job and starts its first attempt. The promise reports acceptance
   * only. The job's own result is in `done`, `onFinished` and `retry-finished`.
   */
  submit(
    input: Readonly<Input>,
    options?: RetryCallOptions,
  ): LimitfulPromise<
    DeferredRetryJob<Value, Failure>,
    DeferredRetrySubmitError
  >;
  snapshot(): DeferredRetrySnapshot;
  subscribe(
    listener: (event: DeferredRetryEvent<Input, Value, Failure>) => void,
  ): () => void;
  /** `drain` finishes every job, including its retries. `cancel-pending` cancels them. */
  close(options?: CloseOptions): LimitfulPromise<void, CloseError>;
}

type Entry = {
  status: DeferredRetryStatus;
  attempts: number;
  reason: CancellationReason;
  readonly abort: AbortController;
};

/**
 * Creates a queue for work whose caller does not wait for the result.
 *
 * It lives in memory: unfinished jobs are lost when the process stops. It does
 * not limit how many attempts run at the same time. Pass a function wrapped by
 * a controller for that.
 */
export function createDeferredRetryQueue<
  Input extends object,
  Value,
  Failure extends object,
>(
  task: ControlledFunction<Input, Value, Failure, never>,
  options?: DeferredRetryQueueOptions<Input, Value, Failure>,
): DeferredRetryQueue<Input, Value, Failure>;
export function createDeferredRetryQueue<Input extends object, Value>(
  task: Task<Input, Value>,
  options?: DeferredRetryQueueOptions<Input, Awaited<Value>, TaskThrewError>,
): DeferredRetryQueue<Input, Awaited<Value>, TaskThrewError>;
export function createDeferredRetryQueue(
  task: (input: never, second: never) => unknown,
  options: DeferredRetryQueueOptions<never, never, never> = {},
): object {
  requireFunction("The retried task", task);
  const policy = readRetryOptions(options);
  const starter = createStarter(task);
  requireQueueFor(options.retryPriority, starter);
  const maxQueued = requireInteger(
    "maxQueued",
    options.maxQueued ?? DEFAULT_MAX_QUEUED,
  );
  const period = optionalDuration(
    "gracefulShutdownPeriod",
    options.gracefulShutdownPeriod,
  );
  const { clock } = policy;
  const onFinished = options.onFinished as
    | ((outcome: DeferredRetryOutcome<object, unknown, object>) => void)
    | undefined;
  if (onFinished !== undefined) requireFunction("onFinished", onFinished);

  type Event = DeferredRetryEvent<object, unknown, object>;
  const events = new EventHub<Event>(options.onListenerError);
  const finished = new EventHub<DeferredRetryOutcome<object, unknown, object>>(
    options.onListenerError,
  );
  if (onFinished !== undefined) finished.subscribe(onFinished);
  const createJobId = createIdSource("job");
  const timers = new TimeQueue(clock, () => timers.runDue());
  const entries = new Set<Entry>();
  const closed = deferResult<void, never>();
  const totals = {
    accepted: 0,
    rejected: 0,
    attempts: 0,
    succeeded: 0,
    failed: 0,
    cancelled: 0,
  };
  let state: ControllerState = "running";
  /** Attempts that have not really ended, also if their job was cancelled. */
  let active = 0;

  const finishClosing = (): void => {
    if (state === "running" || state === "closed") return;
    if (entries.size > 0 || active > 0) return;
    timers.clear();
    state = "closed";
    closed.settle(succeed(undefined));
  };

  const track = async (
    attempt: Promise<AttemptResult>,
  ): Promise<AttemptResult> => {
    active++;
    try {
      return await attempt;
    } finally {
      active--;
      // The job goes on first, so that it is settled before the queue closes.
      queueMicrotask(finishClosing);
    }
  };

  const run = async (
    entry: Entry,
    id: string,
    input: object,
  ): Promise<AttemptResult> => {
    const { signal } = entry.abort;
    const result = await runAttempts({
      callId: id,
      input,
      options: { signal },
      policy,
      cancelsItself: starter.controlled !== undefined,
      cancelReason: () => entry.reason,
      start: (call, attempt) => {
        entry.status = "running";
        entry.attempts = attempt;
        totals.attempts++;
        return track(starter.start(input, call));
      },
      sleep: (delay) => {
        entry.status = "waiting";
        // A job that was running when the queue began to cancel gets no retry.
        if (state === "cancelling") cancel(entry, "shutdown");
        return new Promise((resolve) => {
          const due = timers.add(clock.now() + delay, () => {
            signal.removeEventListener("abort", stop);
            resolve();
          });
          const stop = (): void => {
            timers.remove(due);
            resolve();
          };
          if (signal.aborted) stop();
          else signal.addEventListener("abort", stop, { once: true });
        });
      },
      onEvent: (event) => events.emit(event),
    });
    entry.status = result.ok
      ? "succeeded"
      : isLibraryError(result.error) && result.error.type === "cancelled"
        ? "cancelled"
        : "failed";
    totals[entry.status]++;
    return result;
  };

  const cancel = (entry: Entry, reason: CancellationReason): void => {
    if (entry.abort.signal.aborted) return;
    entry.reason = reason;
    entry.abort.abort();
  };

  const cancelAll = (which: (entry: Entry) => boolean): void => {
    for (const entry of entries) if (which(entry)) cancel(entry, "shutdown");
  };

  const submit = (
    input: object,
    callOptions?: RetryCallOptions,
  ): LimitfulPromise<object, DeferredRetrySubmitError> => {
    const call = readCallOptions(callOptions);
    const id = jobIdOf(call, createJobId);
    const reject = (error: DeferredRetrySubmitError) => {
      totals.rejected++;
      return settledResult(fail(libraryError(error)));
    };
    if (state !== "running") {
      return reject({ type: "controller-closed", jobId: id });
    }
    const reason =
      call.priority !== undefined || call.startDeadline !== undefined
        ? "submit accepts only id and signal."
        : invalidCallOptions(call, { maxCost: undefined });
    if (reason !== undefined) {
      return reject({ type: "invalid-call-options", jobId: id, reason });
    }
    if (entries.size >= maxQueued) {
      return reject({ type: "queue-full", jobId: id });
    }
    totals.accepted++;
    const entry: Entry = {
      status: "running",
      attempts: 0,
      reason: "caller",
      abort: new AbortController(),
    };
    entries.add(entry);
    const onAbort = (): void => cancel(entry, "caller");
    call.signal?.addEventListener("abort", onAbort, { once: true });
    if (call.signal?.aborted) onAbort();

    const done = toLimitfulPromise(run(entry, id, input));
    void done.then((result) => {
      call.signal?.removeEventListener("abort", onAbort);
      const outcome = Object.freeze({
        jobId: id,
        input,
        attempts: entry.attempts,
        result,
      });
      finished.emit(outcome);
      events.emit({ type: "retry-finished", outcome });
      entries.delete(entry);
      finishClosing();
    });
    return settledResult(
      succeed(
        Object.freeze({
          id,
          get status() {
            return entry.status;
          },
          done,
        }),
      ),
    );
  };

  const close = (
    closeOptions: CloseOptions = {},
  ): LimitfulPromise<void, CloseError> => {
    const mode = readCloseMode(closeOptions);
    const wasRunning = state === "running";
    if (wasRunning) state = "draining";
    if (mode === "cancel-pending" && state === "draining") {
      state = "cancelling";
      cancelAll(({ status }) => status === "waiting" || period === undefined);
    }
    if (wasRunning && period !== undefined) {
      timers.add(clock.now() + period, () => {
        state = "cancelling";
        cancelAll(() => true);
      });
    }
    finishClosing();
    return waitUnlessAborted(closed.promise, closeOptions.signal);
  };

  return Object.freeze({
    submit,
    subscribe: (listener: (event: Event) => void) => events.subscribe(listener),
    close,
    snapshot: (): DeferredRetrySnapshot => {
      let waiting = 0;
      for (const { status } of entries) if (status === "waiting") waiting++;
      return Object.freeze({
        state,
        running: entries.size - waiting,
        waiting,
        totals: Object.freeze({ ...totals }),
      });
    },
  });
}
