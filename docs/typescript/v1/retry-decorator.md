# RetryDecorator

> [TypeScript v1](./README.md) follows
> [RetryDecorator](../../utilities/retry-decorator.md).

The simple TypeScript surface is the higher-order function `withRetry`. It wraps
an ordinary function; it is not a class and is unrelated to TypeScript's
experimental `@decorator` syntax.

## Simple user: awaited retry

```ts
const resilientFetch = withRetry(fetchProfile, {
  attempts: 3,
  delay: milliseconds(100),
});

const result = await resilientFetch(
  { userId: "user-42" },
  { signal: request.signal },
);
if (!result.ok) report(result.error);
```

`attempts` includes the first execution. Three attempts means at most one
initial call and two retries. The returned [LimitfulPromise](./controller.md#results-and-promises)
settles once with the final result. To throw only after retry policy finishes,
use `await resilientFetch(input).orThrow()`. Unwrapping never starts an attempt.

## Advanced user: classification and backoff

```ts
type FetchFailure =
  | Readonly<{ type: "http"; status: number; retryAfterMs?: number }>
  | Readonly<{ type: "network"; cause: unknown }>
  | Readonly<{ type: "cancelled" }>;

declare function fetchProfile(input: { userId: string }): Promise<Result<Profile, FetchFailure>>;

const resilientFetch = withRetry(controller.wrapResult(fetchProfile), {
  attempts: 5,
  classify: (error) => {
    if (error.type === "http" && error.status === 429) {
      return { type: "throttled" };
    }
    if (error.type === "http" && error.status >= 400 && error.status < 500) {
      return { type: "caller-error" };
    }
    return { type: "transient-failure" };
  },
  backoff: (context) =>
    context.error.type === "http" && context.error.retryAfterMs !== undefined
      ? milliseconds(context.error.retryAfterMs)
      : exponentialBackoff({
          attempt: context.attempt,
          base: milliseconds(100),
          max: seconds(5),
          jitter: context.random,
        }),
  retryPriority: { type: "probabilistic", probability: 0.25 },
  random,
  clock,
  onEvent: (event) => metrics.observe(event),
});
```

The classifier is caller policy. Limitful never guesses capacity meaning from an
HTTP-shaped object, an exception class, or an error message.

## Proposed shape

```ts
export type OutcomeClass =
  | Readonly<{ type: "success" }>
  | Readonly<{ type: "throttled" }>
  | Readonly<{ type: "overloaded" }>
  | Readonly<{ type: "transient-failure" }>
  | Readonly<{ type: "caller-error" }>
  | Readonly<{ type: "ignore" }>
  | Readonly<{ type: "cancelled" }>;

export type RetryOptions<
  Input extends object,
  Failure extends object,
> = Readonly<{
  attempts: number;
  delay?: Duration;
  classify?: (
    failure: Failure,
    context: RetryContext<Input, Failure>,
  ) => OutcomeClass;
  backoff?: (context: RetryContext<Input, Failure>) => Duration;
  retryPriority?: RetryPriority;
  random?: RandomSource;
  clock?: Clock;
  onEvent?: (event: RetryEvent<Failure>) => void;
}>;

type TaskThrewError = Extract<LimitfulError, { type: "task-threw" }>;
type CancelledError = Extract<LimitfulError, { type: "cancelled" }>;

type Retried<Input extends object, Value, Failure extends object> =
  ControlledFunction<Input, Value,
    Failure | RetryExhaustedError<Failure> | CancelledError>;

export declare function withRetry<Input extends object, Value, Failure extends object>(
  task: ControlledFunction<Input, Value, Failure>,
  options: RetryOptions<Input, Failure>,
): Retried<Input, Value, Failure>;

export declare function withRetry<Input extends object, Value>(
  task: Task<Input, Value>,
  options: RetryOptions<Input, TaskThrewError>,
): Retried<Input, Value, TaskThrewError>;
```

The returned function preserves the input and call options. A successful
attempt fulfills the `LimitfulPromise` with its value in a `LimitfulResult`.
A non-retryable failure passes through. Exhaustion returns one typed
aggregate containing every attempt failure.

Plain thrown or rejected work becomes `TaskThrewError`. For a controlled
task reporting domain failures, use `controller.wrapResult` to preserve
both domain and controller errors. Invalid configuration throws when
`withRetry` creates the wrapper, before any call can be submitted.

```ts
type RetryExhaustedError<Failure extends object> = Readonly<{
  type: "retry-exhausted";
  attempts: number;
  errors: readonly Failure[];
}>;
```

Cancellation is terminal before classification. It stops a backoff immediately
and can never be overridden by `classify`.

## Correct composition with controllers

```ts
const controlledCall = controller.wrap(callVendor);
const resilientCall = withRetry(controlledCall, retryOptions);
```

Each attempt enters the controller independently. A failed attempt releases its
slot before the retry delay, so backoff owns no capacity.

```ts
// Usually wrong: one controller slot encloses every attempt and delay.
const slotHoldingCall = controller.wrapResult(
  withRetry(callVendor, retryOptions),
);
```

`wrapResult` propagates the final retry result. This order also holds one
slot during backoff.

## Deferred retries are a resource

Fire-and-forget retry needs a bounded delayed queue and a close lifecycle, so it
is not hidden behind a boolean option on `withRetry`:

```ts
const retries = createDeferredRetryQueue(processWebhook, {
  attempts: 8,
  maxQueued: 10_000,
  backoff: exponentialBackoffPolicy({
    base: seconds(1),
    max: minutes(5),
  }),
});

const accepted = await retries.submit({ webhook });
if (!accepted.ok) report(accepted.error);

const unsubscribe = retries.subscribe((event) => {
  if (event.type === "retry-finished") audit(event.outcome);
});

await retries.close({ mode: "drain" }).orThrow();
unsubscribe();
```

`submit` returns a `LimitfulPromise` for acceptance only. Terminal success
or failure arrives through events. The queue lives in memory. For delivery
across restarts, use a durable job system and apply `withRetry` in its worker.

## Timer behavior

Awaited retry uses one abortable timeout for the current call's backoff. The
deferred queue uses one timer for its earliest due retry, not one interval or
sleeping worker per entry. Timer lateness delays the attempt; it never compresses
the remaining backoff schedule into a burst.
