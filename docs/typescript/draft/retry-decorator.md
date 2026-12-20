# RetryDecorator — TypeScript-native draft

> Competing draft; see [README.md](./README.md). Canonical semantics remain in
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

const outcome = await resilientFetch(
  { userId: "user-42" },
  { signal: request.signal },
);
```

`attempts` includes the first execution. Three attempts means at most one
initial call and two retries.

## Advanced user: classification and backoff

```ts
type FetchFailure =
  | Readonly<{ type: "http"; status: number; retryAfterMs?: number }>
  | Readonly<{ type: "network"; cause: unknown }>
  | Readonly<{ type: "cancelled" }>;

const resilientFetch = withRetry(fetchProfile, {
  attempts: 5,
  classify: (error) => {
    if (error.type === "cancelled") return { type: "cancelled" };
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

export declare function withRetry<
  Input extends object,
  Value,
  Failure extends object,
>(
  task: ControlledFunction<Input, Value, Failure>,
  options: RetryOptions<Input, Failure>,
): ControlledFunction<Input, Value, Failure | RetryExhaustedError<Failure>>;

export declare function withRetry<
  Input extends object,
  Value,
  Failure extends object,
>(
  task: OutcomeTask<Input, Value, Failure>,
  options: RetryOptions<Input, Failure>,
): ControlledFunction<Input, Value, Failure | RetryExhaustedError<Failure>>;

export declare function withRetry<Input extends object, Value>(
  task: Task<Input, Value>,
  options: RetryOptions<Input, TaskThrewError>,
): ControlledFunction<
  Input,
  Value,
  TaskThrewError | RetryExhaustedError<TaskThrewError>
>;
```

The returned function preserves the input and call-options shape. It returns the
success value on any successful attempt. A non-retryable failure passes through;
exhaustion returns one typed aggregate containing every attempt failure.
Plain thrown/rejected work is normalized to `TaskThrewError`; an `OutcomeTask`
retains its domain failure type. Invalid retry configuration throws when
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
const slotHoldingCall = controller.wrap(
  withRetry(asOutcomeTask(callVendor), retryOptions),
);
```

The type adapters make this order possible for exceptional cases, but the name
and documentation make the cost visible.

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

const unsubscribe = retries.subscribe((event) => {
  if (event.type === "retry-finished") audit(event.outcome);
});

await retries.close({ mode: "drain" });
unsubscribe();
```

`submit` reports whether ownership was accepted, not the eventual function
result. Terminal success or failure arrives through events. This queue is
in-memory and non-durable; callers needing restart-safe delivery use a durable
job system and apply `withRetry` in its worker.

## Timer behavior

Awaited retry uses one abortable timeout for the current call's backoff. The
deferred queue uses one timer for its earliest due retry, not one interval or
sleeping worker per entry. Timer lateness delays the attempt; it never compresses
the remaining backoff schedule into a burst.
