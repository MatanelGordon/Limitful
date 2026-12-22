# TypeScript developer experience

These pages describe the intended public TypeScript surface for Limitful. They
are the authoritative TypeScript design target; `typescript/main` remains an
implementation scaffold. Language-neutral behavior continues to be owned by the
utility and subsystem documents, and the C# specification is unchanged.

## One call, two ways to handle failure

Wrap a function once and choose how to handle each call. By default, a
controlled operation fulfills with a `LimitfulResult`, even if the task
throws, the queue is full, or the caller cancels.

```ts
const controller = createRateController({ concurrency: 8, maxQueued: 100 });
const loadUser = controller.wrap(fetchUser);

const result = await loadUser({ userId: "42" });
if (result.ok) render(result.value);
else report(result.error);
```

Prefer exceptions at this call site? Call `orThrow()` directly on the promise.

```ts
const user = await loadUser({ userId: "42" }).orThrow();
```

You can also decide after awaiting. Both reads below use **one request**.

```ts
const pending = loadUser({ userId: "42" });
const result = await pending;
const user = result.orThrow();
const sameUser = await pending.orThrow();
```

A failed result throws a `LimitfulException` when unwrapped. Its `error`
property holds the original typed error. The original promise still fulfills.
Invalid setup, such as a zero concurrency limit, throws at creation.

Use `controller.wrap(fetchUser)` for ordinary data and
`controller.wrapResult(findUser)` for tasks that explicitly return
`Result<T, E>`. Both share the controller's budget. See
[choosing a wrapper](./controller.md#choosing-a-wrapper).

## Working choices

| Area                      | TypeScript v1                                                                                                           |
| ------------------------- | -------------------------------------------------------------------------------------------------------------------- |
| Stateful names            | Keep the `*Controller` suffix                                                                                        |
| Construction              | `create*` functions only; `new` is not public                                                                        |
| One versus many functions | One controller can wrap either; no factory class                                                                     |
| Application input         | Exactly one readonly object; primitives and positional application arguments are rejected                            |
| Invocation metadata       | Optional second object on the returned controlled function: `controlled(input, callOptions)`                         |
| Task context              | A second callback parameter supplies the effective `AbortSignal`; a normal one-parameter function remains assignable |
| Expected outcomes         | `LimitfulPromise<T, E>` fulfills with `LimitfulResult<T, E>`. Both expose `orThrow()`                                |
| Configuration mistakes    | Throw synchronously while creating the resource                                                                      |
| Queues                    | Bounded and event-driven; no polling for room                                                                        |
| Events                    | Typed subscriptions that return an unsubscribe function; no Node `EventEmitter` dependency                           |
| Runtime                   | Promise concurrency for asynchronous I/O, not CPU parallelism                                                        |
| Parallel workers          | Not exposed in TypeScript; use a real worker-pool library for CPU-bound work                                         |

One input object makes validation, extension, and deduplication predictable. The optional
second argument contains only Limitful call metadata. It never contaminates the
application object.

## Two users, one surface

### Simple user

The simple user creates one controller, wraps one function, and calls it. They
do not need inheritance, a factory type, events, synchronization, or a custom
clock.

```ts
const controller = createRateController({
  concurrency: 8,
  maxQueued: 100,
});

const fetchProfile = controller.wrap(
  async ({ userId }: Readonly<{ userId: string }>) => api.profile(userId),
);

const profile = await fetchProfile({ userId: "user-42" }).orThrow();
```

### Advanced user

The advanced user wraps several functions with the same controller, supplies
per-call metadata, subscribes to events, and explicitly closes the resource.

```ts
const controller = createRateController({
  concurrency: 32,
  maxQueued: 2_000,
  overflow: { type: "wait", maxWaiting: 500 },
  queueWaitTimeout: seconds(2),
  executionTimeout: seconds(10),
  clock: virtualizableClock,
  synchronization: sharedPaymentsScope,
});

const charge = controller.wrap(chargeCard, {
  name: "charge-card",
  deduplicateBy: (input) => input.idempotencyKey,
});

const refund = controller.wrap(refundCharge, { name: "refund-charge" });

const unsubscribe = controller.subscribe((event) => metrics.observe(event));

const result = await charge(
  { paymentId: "pay-7", idempotencyKey: "checkout-91" },
  { signal: request.signal, priority: 2, id: "job-91" },
);

unsubscribe();
await controller.close({ mode: "drain" }).orThrow();
if (!result.ok) report(result.error);
```

Both users receive the same scheduling behavior. Progressive disclosure comes
from optional capabilities, not from parallel class hierarchies.

## Runtime model

Limitful controls when promise-returning work may **start** and how much started
work may remain unsettled. It does not create JavaScript threads.

- Several network, database, or file operations can be in flight together while
  the event loop continues.
- Synchronous CPU work blocks the event loop even when submitted through a
  controller. A concurrency of eight does not make eight CPU jobs parallel.
- A timer can wake late when the event loop is busy. It must never authorize an
  early start or create a catch-up burst that violates the configured policy.
- An execution timeout can settle the caller and abort an `AbortSignal`, but it
  cannot forcibly stop arbitrary JavaScript. The controller retains the slot
  until the task's promise actually settles.
- Work must be supplied lazily as a function. Passing an already-started promise
  cannot be controlled.

For CPU-bound work, use a worker-pool implementation such as
[`Piscina`](https://github.com/piscinajs/piscina) and optionally wrap the pool's
submission function with a controller.

## Error-channel position

The [result contract](./controller.md#results-and-promises) applies across
controllers, retries, accumulators, probes and asynchronous resource operations.
Synchronous reads such as `snapshot()` and `probe.current()` keep their own
types. `Promise.all` collects individual results. To opt into rejection for
the group, call `.orThrow()` on each pending operation **before** combining them.

```ts
const users = await Promise.all(
  userIds.map(userId => loadUser({ userId }).orThrow()),
);
```

The [TypeScript decision](../../decisions.md#d-239-typescript-results-and-promises-expose-orthrow)
keeps neverthrow optional. Run [the example check](./_dx-harness/check.sh)
from the repository root with `docs/typescript/v1/_dx-harness/check.sh`.
It compiles the controller declarations and the one-request example with
a test double, then checks both forms of `orThrow()` in Node.

## Utility map

| Utility or boundary        | Draft page                                                       | TypeScript-native direction                             |
| -------------------------- | ---------------------------------------------------------------- | ------------------------------------------------------- |
| Shared controller contract | [controller.md](./controller.md)                                 | Shared `wrap` and `wrapResult` budget   |
| RateController             | [rate-controller.md](./rate-controller.md)                       | Bounds unsettled async calls; event-driven slot release |
| ThroughputController       | [throughput-controller.md](./throughput-controller.md)           | One central timer and lazy time accounting              |
| GroupedRateController      | [grouped-rate-controller.md](./grouped-rate-controller.md)       | Typed static record plus a `groupBy` selector           |
| DynamicGroupController     | [dynamic-group-controller.md](./dynamic-group-controller.md)     | Runtime keys with bounded child lifecycle               |
| RetryDecorator             | [retry-decorator.md](./retry-decorator.md)                       | `withRetry(function, options)` higher-order function    |
| AsyncAccumulator           | [async-accumulator.md](./async-accumulator.md)                   | Per-item results with `submit`, `flush`, and `close`     |
| WeightedAsyncAccumulator   | [weighted-async-accumulator.md](./weighted-async-accumulator.md) | Discriminated extension of accumulator options          |
| AdaptiveCapacityPolicy     | [adaptive-capacity-policy.md](./adaptive-capacity-policy.md)     | Pure policy function and immutable state                |
| Probe                      | [probe.md](./probe.md)                                           | One lazy timer per due-time scheduler, not workers      |
| ParallelWorkers            | [parallel-workers.md](./parallel-workers.md)                     | Deliberately omitted from TypeScript                    |
| SynchronizationProvider    | [synchronization-provider.md](./synchronization-provider.md)     | Structural async capability interface                   |
| Redis synchronization      | [redis-synchronization.md](./redis-synchronization.md)           | App-owned Redis client, creator-produced resources      |
| Events and metrics         | [observability.md](./observability.md)                           | Typed union, `subscribe`, immutable snapshots           |

## Previous proposal versus TypeScript v1

| Question                       | Previous TypeScript proposal                             | TypeScript v1                                                      |
| ------------------------------ | ------------------------------------------------------- | --------------------------------------------------------------- |
| One controlled function        | `createRateController(work, options)` then `run(input)` | `createRateController(options)` then `wrap(work)`               |
| Many functions sharing a limit | Separate `RateControllerFactory`                        | The same `RateController` wraps all of them                     |
| Direct execution method        | `run`                                                   | None; invoke the returned function                              |
| `wrap` ownership               | Factory only                                            | Controller only                                                 |
| Per-call metadata              | Still unresolved because `run` has one argument         | Optional second `CallOptions` argument on the returned function |
| Task cancellation              | No final TypeScript attachment point                    | Effective signal passed as task context                         |
| Expected errors                | Proposed `neverthrow` dependency                        | `LimitfulResult` with optional `orThrow()`             |
| Events                         | Controller and factory subscriptions                    | One controller subscription stream                              |
| Shared state                   | Factory identity                                        | Controller identity                                             |

## Naming comparison with C#

The C# specifications are unchanged. This table makes the deliberate naming
overlap—and the TypeScript-only differences—easy to review.

| Utility                    | C# public concept                                                       | TypeScript v1                                            |
| -------------------------- | ----------------------------------------------------------------------- | ---------------------------------------------------------------- |
| Concurrent in-flight work  | `RateController` / `RateControllerFactory`                              | `RateController`; one resource replaces both roles               |
| Starts over time           | `ThroughputController` / `ThroughputControllerFactory`                  | `ThroughputController`; one resource replaces both roles         |
| Static concurrency groups  | `GroupedRateController` / `GroupedRateControllerFactory`                | `GroupedRateController`                                          |
| Runtime groups             | `DynamicGroupController` / `DynamicGroupControllerFactory`              | `DynamicGroupController`                                         |
| Recurring parallel workers | `ParallelWorkers`                                                       | Omitted; use a JS worker pool for CPU work                       |
| Awaited retry              | `RetryDecorator`-shaped wrapper                                         | `withRetry` function                                             |
| Deferred retry             | Stateful retry resource                                                 | `DeferredRetryQueue` created by `createDeferredRetryQueue`       |
| Batching                   | `AsyncAccumulator`                                                      | `AsyncAccumulator` created by `createAsyncAccumulator`           |
| Weighted batching          | `WeightedAsyncAccumulator`                                              | Same resource shape, created by `createWeightedAsyncAccumulator` |
| Periodic value             | `Probe` / `ProbeFactory`                                                | `Probe` plus `ProbeScheduler` (names the shared responsibility)  |
| Adaptive capacity          | `AdaptiveCapacityPolicy` delegate/preset                                | Pure `AdaptiveCapacityPolicy` function/preset                    |
| Neutral coordination       | `SynchronizationProvider`                                               | Structural `SynchronizationProvider` interface                   |
| Redis coordination         | `RedisHealthcheck`, `RedisSynchronization`, `LooseRedisSynchronization` | Same resource names with `create*` functions                     |

The draft therefore preserves `*Controller` wherever the thing actually owns a
scheduling policy, while using functions for transformations and descriptive
resource names for queues/schedulers.

## Proposed package boundaries

| Package/export            | Responsibility                                                           |
| ------------------------- | ------------------------------------------------------------------------ |
| `limitful`                | Controllers, results, promises, retry, accumulators, probes, clocks, events |
| `@limitful/redis`         | Redis healthcheck and accurate/loose synchronization                     |
| `@limitful/neverthrow`    | Conversion between `LimitfulResult` and neverthrow results                  |
| `@limitful/opentelemetry` | Optional metrics and targeted library spans                              |
| `@limitful/node`          | Node-only event-loop diagnostics if later required; never needed by core |

Core depends only on language facilities available in the supported JavaScript
runtimes: promises, `AbortController`, and an injectable timer/clock seam.

## Prior art behind the draft

This shape follows established JavaScript boundaries rather than inventing a
thread-like runtime:

| Source                                                                                             | Lesson used here                                                                                         |
| -------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------- |
| [Node.js event loop](https://nodejs.org/en/learn/asynchronous-work/event-loop-timers-and-nexttick) | Promise concurrency overlaps asynchronous work, while long callbacks block timers and other callbacks    |
| [Node.js worker threads](https://nodejs.org/api/worker_threads.html)                               | CPU parallelism is a separate worker-pool concern                                                        |
| [`p-limit`](https://github.com/sindresorhus/p-limit)                                               | A small function wrapper is the natural concurrency-limiter surface                                      |
| [`p-queue`](https://github.com/sindresorhus/p-queue)                                               | Abort signals, bounded scheduling, events, and queue inspection belong on a stateful resource            |
| [`p-throttle`](https://github.com/sindresorhus/p-throttle)                                         | Time-based limiting should remain distinct from in-flight concurrency                                    |
| [`Bottleneck`](https://github.com/SGrondin/bottleneck)                                             | Shared wrappers, Redis coordination, and keyed groups are proven needs                                   |
| [`rate-limiter-flexible`](https://github.com/animir/node-rate-limiter-flexible)                    | Distributed weighted reservations need an explicit backend boundary                                      |
| [`neverthrow`](https://github.com/supermacro/neverthrow)                                           | Result composition is valuable, but can remain an adapter instead of a mandatory core runtime dependency |

## What this draft does not decide

Language-neutral open items remain open: default queue bounds, exact throughput
algorithms, default retry delays, several fairness races, and distributed
remainder allocation. Examples provide explicit values where a default has not
been accepted. This folder proposes TypeScript expression, not new portable
behavior.
