# Limitful for TypeScript

Limitful queues and limits calls to your asynchronous functions. Wrap a function
once. Then call it as before.

```ts
import { createRateController } from "limitful";

const controller = createRateController({ concurrency: 8 });
const loadUser = controller.wrap(fetchUser);

const result = await loadUser({ userId: "42" });
if (result.ok) render(result.value);
else report(result.error);
```

At most eight `fetchUser` calls run at once. Up to 1,024 more wait in a queue.

The package has no runtime dependencies and uses no Node.js built-ins. It is
ESM only, and needs Node.js 20 or later when it runs on Node.js.

In these pages, functions such as `fetchUser`, `render` and `report` are yours.
Everything else comes from `limitful`. Examples after the first one leave the
import out.

## One call, two ways to handle failure

A call never rejects by default. Its promise fulfills with a `LimitfulResult`,
even if the task throws, the queue is full, or the caller cancels.

Do you prefer exceptions? Call `orThrow()` on the promise.

<!-- dx: continues -->
```ts
const user = await loadUser({ userId: "42" }).orThrow();
```

You can also decide after awaiting. Both reads below use **one request**.

<!-- dx: run one-request -->
```ts
const pending = loadUser({ userId: "42" });
const result = await pending;
const user = result.orThrow();
const sameUser = await pending.orThrow();
```

`orThrow()` throws a `LimitfulException`. Its `error` property holds the typed
error. Invalid configuration, such as a concurrency of zero, throws when you
create the controller. See [results and promises](./controller.md#results-and-promises).

## Which utility do I need?

| You want | Use |
| --- | --- |
| At most eight requests in flight | [RateController](./rate-controller.md) |
| At most 100 starts per second | [ThroughputController](./throughput-controller.md) |
| A concurrency limit per plan tier | [GroupedRateController](./grouped-rate-controller.md) |
| A limit per tenant or API key | [DynamicGroupController](./dynamic-group-controller.md) |
| Another attempt after a failure | [`withRetry`](./retry-decorator.md) |
| Retries in the background | [Deferred retry queue](./retry-decorator.md#deferred-retries-are-a-resource) |
| One bulk call for many single items | [AsyncAccumulator](./async-accumulator.md) |
| A cached value that refreshes itself | [Probe](./probe.md) |
| One limit shared by several processes | [Synchronization](./synchronization-provider.md), for example with [Redis](./redis-synchronization.md) |
| A limit that follows the load | [AdaptiveCapacityPolicy](./adaptive-capacity-policy.md) |
| Metrics | [Events and snapshots](./observability.md) |

What all controllers have in common is in [Controllers](./controller.md): call
options, queues, timeouts, cancellation, errors and shutdown.

`DynamicGroupController`, `Probe`, synchronization, Redis and adaptive capacity
are not in the package yet. Their pages describe the design.

There is no [`ParallelWorkers`](./parallel-workers.md) in TypeScript.

## Share one limit between functions

Every function wrapped by the same controller shares its queue and its limit.

```ts
const controller = createRateController({
  concurrency: 32,
  maxQueued: 2_000,
  overflow: { type: "wait", maxWaiting: 500 },
  queueWaitTimeout: seconds(2),
  executionTimeout: seconds(10),
  gracefulShutdownPeriod: seconds(5),
});

const charge = controller.wrap(chargeCard, {
  name: "charge-card",
  deduplicateBy: (input) => input.idempotencyKey,
});
const refund = controller.wrap(refundCard, { name: "refund-card" });

const unsubscribe = controller.subscribe((event) => metrics.observe(event));

const result = await charge(
  { paymentId: "pay-7", idempotencyKey: "checkout-91" },
  { signal: request.signal, priority: 2, id: "job-91" },
);
if (!result.ok) report(result.error);

await controller.close().orThrow();
unsubscribe();
```

## Conventions

- **Create with functions.** `create*` functions return the resource. There are
  no public constructors and no classes to extend.
- **One input object.** A wrapped function takes one object. The optional second
  argument holds only Limitful's [call options](./controller.md#call-options).
- **Durations have a type.** Use `milliseconds()`, `seconds()` or `minutes()`. A
  plain number does not compile.
- **Every queue is bounded.** A full queue refuses new calls unless you choose
  to wait.
- **Call options that do not apply are refused.** A `cost` on a rate controller is
  an error. It is not ignored.
- **Nothing is logged.** Subscribe to events instead.

## What Limitful does at run time

Limitful decides when your function may **start**. It does not create threads.

- Several network, database or file operations can be in flight together.
- CPU work blocks the event loop, also inside a controller. A concurrency of
  eight does not make eight CPU jobs parallel. Use a
  [worker pool](./parallel-workers.md#integrating-a-real-worker-pool) for that.
- A busy event loop can delay a start. It never causes an early one.
- JavaScript cannot be stopped from outside. After a timeout or a cancellation
  the task sees its `AbortSignal` abort, and it keeps its slot until it ends.
- Pass a function, not a promise. Work that has already started cannot be
  limited.

## Packages

| Package | Contents |
| --- | --- |
| `limitful` | Controllers, retry, accumulators, probes, results, events |
| `@limitful/redis` | Synchronization through Redis |
| `@limitful/neverthrow` | Conversion to and from neverthrow results |

The Redis and neverthrow packages are not available yet.

An OpenTelemetry package is not part of v1. [Forward the events](./observability.md#forward-to-opentelemetry)
to your own instruments instead.

## Coming from the C# package

| C# | TypeScript |
| --- | --- |
| `RateController` for one operation, `RateLimiter` for several | One `RateController` for both |
| `AsyncAccumulator` and `WeightedAsyncAccumulator` | One `createAsyncAccumulator` with an optional `weight` |
| `ParallelWorkers` | None |

## Checking these pages

`docs/typescript/v1/_dx-harness/check.sh` compiles the examples against the
package and runs the example that reads one call twice. It needs only
`npm --prefix typescript ci`. The list at the top of
[`check.mjs`](./_dx-harness/check.mjs) names the pages it leaves out.
