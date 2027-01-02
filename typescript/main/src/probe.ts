import type { RandomSource } from "./backoff.js";
import type { Clock } from "./clock.js";
import type {
  Awaitable,
  CloseOptions,
  ControllerState,
  TaskContext,
} from "./controller.js";
import type { Duration } from "./duration.js";
import type { CloseError, LimitfulError } from "./errors.js";
import {
  readCloseMode,
  requireCloseOptions,
  waitUnlessAborted,
} from "./internal/closing.js";
import { ProbeCore } from "./internal/probe/core.js";
import {
  readClock,
  readMaxReads,
  readProbeOptions,
  requireProbeOptions,
} from "./internal/probe/options.js";
import { ProbeSchedule } from "./internal/probe/schedule.js";
import { createStarter } from "./internal/retry/starter.js";
import { requireFunction, requireObject } from "./internal/validate.js";
import type { LimitfulPromise } from "./result.js";
import { succeed } from "./result.js";
import type {
  OutcomeClass,
  RetryContext,
  RetryExhaustedError,
  RetryPolicyError,
  TaskThrewError,
} from "./retry.js";

/** What a read function receives. */
export type ProbeContext = Readonly<{
  /** Aborts when the attempt or the refresh runs out of time, or the probe closes. */
  signal: AbortSignal;
}>;

/** One successful read. */
export type ProbeSample<Value> = Readonly<{
  value: Value;
  /** When the read ended, in the clock's milliseconds. */
  sampledAt: number;
  /** 1 for the first value, and one higher for each later value. */
  generation: number;
}>;

/**
 * The value of a probe whose read function returns this, awaited. The result of
 * a controlled function stands for the value in it.
 *
 * For a generic helper around `createProbe` that also accepts controlled
 * functions: it returns `Probe<ProbeValue<T>, ProbeFailure<T>>`. A helper that
 * only accepts other functions can simply return `Probe<T>`.
 */
export type ProbeValue<Returned> =
  Returned extends Readonly<{
    ok: true;
    value: infer Value;
    orThrow(): unknown;
  }>
    ? Value
    : Returned extends Readonly<{
          ok: false;
          error: object;
          orThrow(): unknown;
        }>
      ? never
      : Returned;

/** The errors of an attempt, including those of a controlled function whose result is returned. */
export type ProbeFailure<Returned> =
  | ProbeReadError
  // `any` matches every condition, and says nothing about errors.
  | (0 extends 1 & Returned
      ? never
      : Returned extends Readonly<{
            ok: false;
            error: infer Failure extends object;
            orThrow(): unknown;
          }>
        ? Failure
        : never);

/** The latest value, or `empty` before the first one. */
export type ProbeCurrent<Value> =
  | Readonly<{ type: "empty" }>
  | (ProbeSample<Value> &
      Readonly<{
        type: "value";
        /**
         * False once the value is as old as `freshFor`. With the system clock,
         * time in which the computer slept counts too, and so does a change of
         * the computer's time: set forward, it makes values old. Neither of the
         * two causes a `stale` event at that moment.
         */
        isFresh: boolean;
      }>);

/** Why one attempt failed. */
export type ProbeReadError =
  | TaskThrewError
  | Readonly<{ type: "timed-out"; stage: "attempt"; jobId: string }>;

/** The probe no longer reads. */
export type ProbeClosedError = Extract<
  LimitfulError,
  { type: "controller-closed" }
>;

/** Why a refresh failed. `jobId` is the `refreshId` of the events. */
export type ProbeError<Failure extends object = ProbeReadError> =
  | Failure
  | RetryExhaustedError<Failure>
  | RetryPolicyError<Failure>
  | Readonly<{
      type: "timed-out";
      stage: "refresh";
      jobId: string;
      /** The errors of the attempts that ended before the time was over. */
      errors: readonly Failure[];
    }>
  /** Other probes of the scheduler kept every place for most of `timeout`. Nothing was read. */
  | Readonly<{ type: "timed-out"; stage: "queue-wait"; jobId: string }>
  | Readonly<{
      type: "cancelled";
      stage: "queued" | "executing";
      reason: "shutdown";
      jobId: string;
    }>
  | ProbeClosedError;

/** Everything known about a probe at one moment. */
export type ProbeSnapshot<
  Value,
  Failure extends object = ProbeReadError,
> = Readonly<{
  state: ControllerState;
  current: ProbeCurrent<Value>;
  /** The latest values, oldest first. Holds one unless `historyCapacity` says more. */
  history: readonly ProbeSample<Value>[];
  /** When the read function was last called. */
  lastAttemptAt: number | undefined;
  /**
   * The last failed refresh. Undefined if a later one succeeded. One that only
   * waited for a place in the scheduler does not replace an error of the source.
   */
  lastFailure:
    Readonly<{ error: ProbeError<Failure>; failedAt: number }> | undefined;
  /** True also while a refresh waits for a place in the scheduler, and between two attempts. */
  isRefreshing: boolean;
}>;

type EventEnvelope = Readonly<{ occurredAt: number }>;

export type ProbeEvent<Value, Failure extends object = ProbeReadError> =
  /** `initialized` is the first value, `updated` every later one, also if it is the same. */
  | (EventEnvelope &
      ProbeSample<Value> &
      Readonly<{ type: "initialized" | "updated" }>)
  | (EventEnvelope &
      Readonly<{
        type: "attempt-failed";
        refreshId: string;
        /** Starts at 1 in every refresh. */
        attempt: number;
        error: Failure;
        /** Time since the refresh began. */
        elapsedMs: number;
        /** The wait before the next attempt. Undefined if there is none. */
        nextDelay: Duration | undefined;
      }>)
  /**
   * All attempts of a refresh failed, or its time was over. The last value
   * stays. A wait for a place in the scheduler that goes on is reported too, but
   * at most once per `every`.
   */
  | (EventEnvelope &
      Readonly<{
        type: "refresh-failed";
        refreshId: string;
        error: ProbeError<Failure>;
      }>)
  /** The latest value is now older than `freshFor` allows. */
  | (EventEnvelope & ProbeSample<Value> & Readonly<{ type: "stale" }>)
  | (EventEnvelope & Readonly<{ type: "closed" }>);

/** What a retry policy knows about the attempt that just failed. */
export type ProbeAttemptContext<Failure extends object = ProbeReadError> = Omit<
  RetryContext<object, Failure>,
  "input"
>;

export type ProbeOptions<Failure extends object = ProbeReadError> = Readonly<{
  /** The wait between the end of one refresh and the start of the next. */
  every: Duration;
  /** How long a value counts as fresh. Defaults to three times `every`. */
  freshFor?: Duration | undefined;
  /**
   * The most time for one refresh with all its attempts, including a wait for a
   * place in the scheduler. Defaults to `every`.
   */
  timeout?: Duration | undefined;
  /** The most time for one attempt. A slow attempt is repeated like a failed one. */
  attemptTimeout?: Duration | undefined;
  /**
   * The most attempts per refresh, including the first. Defaults to 3. After a
   * failed refresh, each refresh makes one attempt until a read succeeds.
   */
  attempts?: number | undefined;
  /** A fixed wait between attempts. Defaults to 100 ms. */
  delay?: Duration | undefined;
  /** Computes each wait instead, for example with `exponentialBackoffPolicy`. */
  backoff?: ((context: ProbeAttemptContext<Failure>) => Duration) | undefined;
  /**
   * Says what a failure means. `throttled`, `overloaded` and
   * `transient-failure` are repeated. Without it, every failure of the read
   * function is.
   */
  classify?:
    | ((
        failure: Failure,
        context: ProbeAttemptContext<Failure>,
      ) => OutcomeClass)
    | undefined;
  /**
   * While refreshes keep failing, the interval doubles up to this. Without it,
   * the interval stays the same.
   */
  maxEvery?: Duration | undefined;
  /**
   * Makes each interval longer by a random share of up to this much, from 0 to
   * 1. It keeps many instances from reading at the same moment. Defaults to 0.
   */
  jitter?: number | undefined;
  /**
   * How many values `snapshot().history` keeps. Defaults to 1. Every new value
   * copies the list, so this is for tens or hundreds of values.
   */
  historyCapacity?: number | undefined;
  /** Shares one timer, and a limit on reads, with other probes. */
  scheduler?: ProbeScheduler | undefined;
  /**
   * For `jitter` and `backoff`. If it fails, an interval gets no jitter and the
   * error goes to `onListenerError`. Without that hook nobody hears of it.
   */
  random?: RandomSource | undefined;
  /** Not together with `scheduler`, which has its own. */
  clock?: Clock | undefined;
  /** Receives errors thrown by event listeners, and by `random` for `jitter`. They never stop the probe. */
  onListenerError?: ((error: unknown) => void) | undefined;
}>;

export type ProbeUpdateError =
  ProbeClosedError | Readonly<{ type: "invalid-update"; reason: string }>;

/** Reads a value again and again and remembers the last good one. */
export interface Probe<Value, Failure extends object = ProbeReadError> {
  /**
   * The latest value. Never reads, waits or throws. Returns the same object
   * until something in it changes.
   */
  current(): ProbeCurrent<Value>;
  /** Everything known now. Returns the same object until something in it changes. */
  snapshot(): ProbeSnapshot<Value, Failure>;
  /**
   * Reads now instead of waiting for the interval. If a refresh waits for its
   * read, this shares it. Once it has begun to read, this asks for one more
   * after it, which all callers share.
   *
   * Waiting for it does not keep a Node process alive. If a read fails and
   * nothing else is going on, Node exits during the wait for the next attempt,
   * with code 13 if the caller is a top-level `await`. This only matters for a
   * script with no server, socket or timer of its own. Keep a timer running
   * there until the result is in.
   */
  refresh(): LimitfulPromise<Value, ProbeError<Failure>>;
  /**
   * Changes the interval, counted from the end of the last refresh. `freshFor`
   * and `timeout` follow if they were left to their defaults.
   */
  update(
    next: Readonly<{ every: Duration }>,
  ): LimitfulPromise<void, ProbeUpdateError>;
  subscribe(listener: (event: ProbeEvent<Value, Failure>) => void): () => void;
  /**
   * Stops refreshing, aborts a running read and resolves when that has ended.
   * The last value stays readable.
   *
   * A read that ignores its signal delays this until it ends. It also keeps its
   * place in the scheduler, because it is still running. Pass a `signal` to stop
   * waiting. Do not await this inside the read function: each would wait for the
   * other forever.
   */
  close(
    options?: Pick<CloseOptions, "signal">,
  ): LimitfulPromise<void, CloseError>;
}

declare const schedulerBrand: unique symbol;

/** One timer for many probes, and optionally a limit on their reads. */
export interface ProbeScheduler {
  readonly [schedulerBrand]: true;
  /**
   * Closes every probe of this scheduler. `drain` first finishes running
   * refreshes and those a caller waits for. `cancel-pending` cancels them.
   * Both wait for every read to end, so a read that ignores its signal delays
   * this. Pass a `signal` to stop waiting.
   */
  close(options?: CloseOptions): LimitfulPromise<void, CloseError>;
}

export type ProbeSchedulerOptions = Readonly<{
  /**
   * The most reads at the same time. Defaults to no limit. A probe waiting for
   * its next attempt does not count. A read that has timed out counts until it
   * has really ended, also if its probe is closed, so pass the signal on. A probe
   * that finds no place within its `timeout` reports `refresh-failed`, at most once
   * per `every`, and stays in line.
   */
  maxConcurrentRefreshes?: number | undefined;
  clock?: Clock | undefined;
}>;

/**
 * Accepts anything, unless `T` is a type parameter of the calling function. The
 * `infer` keeps the condition open until `T` is known.
 */
type IfKnown<T> = [T] extends [infer _Known] ? unknown : never;

const schedules = new WeakMap<object, ProbeSchedule>();

/**
 * Creates a probe. It calls `read` at once and then again `every` so often.
 * A failed read is tried up to 3 times, 100 ms apart, and never removes the
 * last good value.
 *
 * In a browser it pauses while the tab is hidden and reads again when the
 * network is back.
 *
 * In Node its timers do not keep the process alive. A process with nothing else
 * to do exits, even while someone awaits `refresh()`. A server or any other open
 * handle prevents that.
 */
export function createProbe<Returned>(
  read: (context: ProbeContext) => Awaitable<Returned>,
  options: ProbeOptions<ProbeFailure<Returned>> & IfKnown<Returned>,
): Probe<ProbeValue<Returned>, ProbeFailure<Returned>>;
/** For a generic helper, where `Returned` is its own type parameter. */
export function createProbe<Returned>(
  read: (context: ProbeContext) => Awaitable<Returned>,
  options: ProbeOptions,
): Probe<ProbeValue<Returned>, ProbeFailure<Returned>> & Probe<Returned>;
export function createProbe(
  read: (context: ProbeContext) => unknown,
  options: ProbeOptions<never>,
): object {
  requireFunction("The read function", read);
  requireProbeOptions(options);
  const given = options as unknown as ProbeOptions<object>;
  const schedule = scheduleOf(given);
  const core = new ProbeCore(
    createStarter((_input: object, { signal }: TaskContext) =>
      read(Object.freeze({ signal })),
    ),
    readProbeOptions(given, schedule.clock),
    given.every,
    schedule,
  );
  const probe: Probe<unknown, object> = {
    current: () => core.current(),
    snapshot: () => core.snapshot(),
    refresh: () => core.refresh(),
    update: (next) => core.update((next as typeof next | undefined)?.every),
    subscribe: (listener) => core.subscribe(listener),
    close: (closeOptions = {}) => {
      requireCloseOptions(closeOptions);
      return waitUnlessAborted(
        core.close("cancel-pending"),
        closeOptions.signal,
      );
    },
  };
  return Object.freeze(probe);
}

/** Creates a scheduler to pass to several probes as `scheduler`. */
export function createProbeScheduler(
  options: ProbeSchedulerOptions = {},
): ProbeScheduler {
  requireObject("The probe scheduler options", options);
  const schedule = new ProbeSchedule(
    readClock(options.clock),
    readMaxReads(options.maxConcurrentRefreshes),
  );
  const scheduler = Object.freeze({
    close: (closeOptions: CloseOptions = {}) =>
      waitUnlessAborted(
        schedule
          .close(readCloseMode(closeOptions))
          .then(() => succeed(undefined)),
        closeOptions.signal,
      ),
  }) as ProbeScheduler;
  schedules.set(scheduler, schedule);
  return scheduler;
}

/** The schedule of the given scheduler, or a private one. */
function scheduleOf(options: ProbeOptions<object>): ProbeSchedule {
  const { clock, scheduler } = options;
  if (scheduler === undefined) {
    return new ProbeSchedule(readClock(clock), Infinity);
  }
  if (clock !== undefined) {
    throw new TypeError(
      "The clock belongs to the scheduler. Pass it to createProbeScheduler instead.",
    );
  }
  const schedule = schedules.get(scheduler);
  if (schedule === undefined) {
    throw new TypeError("scheduler must come from createProbeScheduler.");
  }
  return schedule;
}
