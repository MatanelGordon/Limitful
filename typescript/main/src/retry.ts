import type { RandomSource } from "./backoff.js";
import type { Clock } from "./clock.js";
import type {
  CallOptions,
  ConcurrencyCallOptions,
  ControlledFunction,
  MapOptions,
  TaskContext,
} from "./controller.js";
import type { Duration } from "./duration.js";
import { type LimitfulError, libraryError } from "./errors.js";
import {
  invalidCallOptions,
  isSignal,
  jobIdOf,
  readCallOptions,
  refuseSingleCallOptions,
} from "./internal/call-options.js";
import { markControlled, type RunningListener } from "./internal/controlled.js";
import { EventHub } from "./internal/event-hub.js";
import { createIdSource } from "./internal/identity.js";
import { runAttempts } from "./internal/retry/engine.js";
import { readRetryOptions, type RetryPolicy } from "./internal/retry/policy.js";
import {
  type AttemptResult,
  createStarter,
  requireQueueFor,
  type Starter,
} from "./internal/retry/starter.js";
import {
  type AbortCallbacks,
  createAbortCallbacks,
} from "./internal/shared-signals.js";
import { requireFunction } from "./internal/validate.js";
import {
  fail,
  type LimitfulPromise,
  settledResult,
  toLimitfulPromise,
} from "./result.js";

/** What a failure means. Only the caller can know this, so Limitful never guesses it. */
export type OutcomeClass =
  | Readonly<{ type: "success" }>
  | Readonly<{ type: "throttled" }>
  | Readonly<{ type: "overloaded" }>
  | Readonly<{ type: "transient-failure" }>
  | Readonly<{ type: "caller-error" }>
  | Readonly<{ type: "ignore" }>
  | Readonly<{ type: "cancelled" }>;

/** What a retry policy knows about the attempt that just failed. */
export type RetryContext<
  Input extends object,
  Failure extends object,
> = Readonly<{
  input: Readonly<Input>;
  error: Failure;
  /** The errors of every attempt so far, `error` last. */
  errors: readonly Failure[];
  /** The attempt that failed, starting at 1. */
  attempt: number;
  /** Time since the call was made. */
  elapsedMs: number;
  random: RandomSource;
}>;

/** Where a retry goes in the controller's queue. Every eighth start still goes to the oldest job. */
export type RetryPriority =
  /** Behind the work that is already queued. */
  | Readonly<{ type: "none" }>
  /** Ahead of it, at the highest priority. */
  | Readonly<{ type: "full" }>
  /** Ahead of it with this probability. */
  | Readonly<{ type: "probabilistic"; probability: number }>;

/**
 * An attempt failed. A cancelled call, a closed controller and invalid call
 * options are not announced, unless they failed inside the task.
 */
export type RetryEvent<Failure extends object> = Readonly<{
  type: "attempt-failed";
  callId: string;
  attempt: number;
  error: Failure;
  elapsedMs: number;
  /** The wait before the next attempt. Undefined if there is none. */
  nextDelay: Duration | undefined;
}>;

export type RetryOptions<
  Input extends object,
  Failure extends object,
> = Readonly<{
  /** The most attempts, including the first. Defaults to 3. */
  attempts?: number | undefined;
  /** A fixed wait before each retry. Defaults to 100 ms. */
  delay?: Duration | undefined;
  /** Computes each wait instead, for example with `exponentialBackoffPolicy`. */
  backoff?: ((context: RetryContext<Input, Failure>) => Duration) | undefined;
  /**
   * Says what a failure means. `throttled`, `overloaded` and
   * `transient-failure` are retried. Without it, every failure of the task is
   * retried, and refusals and timeouts of a controller are not. Cancellation and
   * a closed controller are never retried.
   */
  classify?:
    | ((
        failure: Failure,
        context: RetryContext<Input, Failure>,
      ) => OutcomeClass)
    | undefined;
  /** Defaults to `none`. Only a function wrapped by a controller has a queue. */
  retryPriority?: RetryPriority | undefined;
  random?: RandomSource | undefined;
  /** Defaults to the system clock, also if the function's controller has another one. */
  clock?: Clock | undefined;
  /** Receives every failed attempt. */
  onEvent?: ((event: RetryEvent<Failure>) => void) | undefined;
  /** Receives errors thrown by `onEvent`. They never affect a call. */
  onListenerError?: ((error: unknown) => void) | undefined;
}>;

/** Retrying ended after more than one attempt, or with no attempts left. */
export type RetryExhaustedError<Failure extends object> = Readonly<{
  type: "retry-exhausted";
  /** `not-retryable` means that the last failure was not worth repeating. */
  reason: "no-attempts-left" | "not-retryable";
  /** How many attempts were made. */
  attempts: number;
  /** The error of every attempt, in order. */
  errors: readonly Failure[];
}>;

/** `classify`, `backoff`, `random` or the clock threw or returned something unusable. */
export type RetryPolicyError<Failure extends object> = Readonly<{
  type: "retry-policy-threw";
  jobId: string;
  cause: unknown;
  errors: readonly Failure[];
}>;

/** Every way in which a retried call can fail. */
export type RetryError<Failure extends object> =
  | Failure
  | RetryExhaustedError<Failure>
  | RetryPolicyError<Failure>
  | Extract<LimitfulError, { type: "cancelled" | "invalid-call-options" }>;

export type TaskThrewError = Extract<LimitfulError, { type: "task-threw" }>;

/** Call options of a retried function that no controller wraps. */
export type RetryCallOptions = Pick<CallOptions, "id" | "signal">;

/**
 * Any function that a controller or `withRetry` has wrapped. It is recognized by
 * its `map`: with a call signature here, TypeScript would read the return type of
 * every other function as if it were a controlled one.
 */
export type AnyControlledFunction = Pick<
  ControlledFunction<never, unknown, object, never>,
  "map"
>;

/** The types a controlled function was made of. */
export type ControlledParts<Fn> =
  Fn extends ControlledFunction<
    infer Input extends object,
    infer Value,
    infer Failure extends object,
    infer Options extends ConcurrencyCallOptions
  >
    ? { input: Input; value: Value; failure: Failure; options: Options }
    : never;

/**
 * The value of a retried function that returns this, awaited. The result of a
 * controlled function stands for the value in it.
 */
export type RetryValue<Returned> =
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
export type RetryFailure<Returned> =
  | TaskThrewError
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

/**
 * Repeats a function's failed calls: up to 3 attempts, 100 ms apart, unless the
 * options say otherwise.
 *
 * Wrap a controlled function to let every attempt go through its queue. Nothing
 * is held while waiting for the next attempt. The other way round, as in
 * `controller.wrapResult(withRetry(task))`, one slot is held for all attempts
 * and the waits between them.
 *
 * A function that is not controlled reports failure by throwing, or by returning
 * the result of a controlled function. Any other object it returns is its value,
 * also `{ ok: false }`: use `controller.wrapResult` for that. Its `map` has no
 * queue to wait for, so it starts every item at once.
 */
export function withRetry<Fn extends AnyControlledFunction>(
  task: Fn,
  options?: RetryOptions<
    ControlledParts<Fn>["input"],
    ControlledParts<Fn>["failure"]
  >,
): ControlledFunction<
  ControlledParts<Fn>["input"],
  ControlledParts<Fn>["value"],
  RetryError<ControlledParts<Fn>["failure"]>,
  ControlledParts<Fn>["options"]
>;
export function withRetry<Input extends object, Returned>(
  task: (input: Readonly<Input>, context: TaskContext) => Returned,
  options?: RetryOptions<Input, RetryFailure<Awaited<Returned>>>,
): ControlledFunction<
  Input,
  RetryValue<Awaited<Returned>>,
  RetryError<RetryFailure<Awaited<Returned>>>,
  RetryCallOptions
>;
export function withRetry(
  task: (input: never, second: never) => unknown,
  options: RetryOptions<never, never> = {},
): object {
  requireFunction("The retried task", task);
  const policy = readRetryOptions(options);
  const starter = createStarter(task);
  requireQueueFor(options.retryPriority, starter);
  const hasQueue = starter.controlled?.hasQueue ?? false;
  const onEvent = safeListener(
    options.onEvent as ((event: RetryEvent<object>) => void) | undefined,
    options.onListenerError,
  );
  const createCallId = createIdSource("call");
  const aborts = createAbortCallbacks();

  const run = (
    input: object,
    call: CallOptions,
    callId: string,
    start: (
      call: CallOptions & { id: string },
      attempt: number,
    ) => Promise<AttemptResult>,
    onRunning?: RunningListener,
  ): LimitfulPromise<unknown, object> =>
    toLimitfulPromise(
      runAttempts({
        callId,
        input,
        options: call,
        policy,
        start,
        aborts,
        cancelsItself: starter.controlled !== undefined,
        hasQueue,
        sleep: (delay, signal) => {
          onRunning?.(false);
          return sleep(policy.clock, delay, signal, aborts);
        },
        onEvent,
      }),
    );

  const start = (
    input: object,
    callOptions: CallOptions | undefined,
    onRunning?: RunningListener,
  ): LimitfulPromise<unknown, object> => {
    const read = readCallOptions(callOptions);
    const id = jobIdOf(read, createCallId);
    const reason = invalidRetryCall(read, starter);
    return reason === undefined
      ? run(
          input,
          read,
          id,
          (perAttempt) => starter.start(input, perAttempt, onRunning),
          onRunning,
        )
      : settledResult(
          fail(
            libraryError({ type: "invalid-call-options", jobId: id, reason }),
          ),
        );
  };

  const call = (
    input: object,
    callOptions?: CallOptions,
  ): LimitfulPromise<unknown, object> => start(input, callOptions);

  const mapWithIds = (
    inputs: readonly object[],
    ids: readonly string[],
    shared: CallOptions,
  ): LimitfulPromise<unknown, object>[] => {
    const { controlled } = starter;
    if (controlled === undefined) {
      return inputs.map((input, index) =>
        call(input, { ...shared, id: ids[index] }),
      );
    }
    // Items of a controlled `map` wait for queue room, so their retries do too.
    const first = controlled.mapWithIds(inputs, ids, shared);
    const signal = isSignal(shared.signal) ? shared.signal : undefined;
    return inputs.map((input, index) => {
      const id = ids[index] as string;
      return run(input, { ...shared, signal }, id, ({ priority }, attempt) => {
        const [started] =
          attempt === 1
            ? [first[index]]
            : controlled.mapWithIds([input], [id], { ...shared, priority });
        return started as Promise<AttemptResult>;
      });
    });
  };

  const map = (
    items: Iterable<object>,
    mapOptions?: MapOptions,
  ): LimitfulPromise<unknown, object>[] => {
    const shared = readCallOptions(mapOptions);
    refuseSingleCallOptions(shared);
    const inputs = Array.from(items);
    const ids = inputs.map(() => createCallId());
    return mapWithIds(inputs, ids, shared);
  };

  return markControlled(Object.freeze(Object.assign(call, { map })), {
    hasQueue,
    start,
    acceptsPriority: starter.controlled?.acceptsPriority ?? false,
    mapWithIds,
  });
}

/** An uncontrolled function has no queue, so options about one would be ignored. */
function invalidRetryCall(
  options: CallOptions,
  { controlled }: Starter,
): string | undefined {
  // The controller checks the rest itself, with the cost it allows.
  if (controlled !== undefined) {
    const { id, signal } = options;
    return invalidCallOptions({ id, signal }, { maxCost: undefined });
  }
  for (const name of ["priority", "cost", "startDeadline"] as const) {
    if (options[name] !== undefined) {
      return `${name} needs a queue. Wrap the function with a controller before withRetry.`;
    }
  }
  return invalidCallOptions(options, { maxCost: undefined });
}

/** Keeps a throwing listener away from the call it observes. */
function safeListener<Event>(
  listener: ((event: Event) => void) | undefined,
  onListenerError: ((error: unknown) => void) | undefined,
): (event: Event) => void {
  if (listener === undefined) return () => {};
  const hub = new EventHub<Event>(onListenerError);
  hub.subscribe(listener);
  return (event) => hub.emit(event);
}

function sleep(
  clock: RetryPolicy["clock"],
  delay: Duration,
  signal: AbortSignal | undefined,
  aborts: AbortCallbacks,
): Promise<void> {
  if (signal?.aborted) return Promise.resolve();
  return new Promise((resolve, reject) => {
    const timer = clock.setTimer(() => {
      aborts.remove(signal, stop);
      resolve();
    }, delay);
    const stop = (): void => {
      try {
        timer.cancel();
        resolve();
      } catch (cause) {
        reject(cause);
      }
    };
    aborts.add(signal, stop);
  });
}
