# limitful

Limit, queue, batch and retry asynchronous work in TypeScript. No runtime
dependencies. Works in Node 20 or later and in browsers.

- **Concurrency:** at most _N_ calls at a time, for everything or per group.
- **Throughput:** at most _N_ calls per second, minute or hour, with bursts or evenly spaced.
- **Batching:** many single calls become one bulk call, and every caller gets its own result.
- **Retry:** backoff with jitter, without holding a slot while waiting.

Every queue has a bound, a cancelled call never starts, and errors are typed values.

```sh
npm install limitful
```

## Limit concurrency

Wrap a function once, then call it as before.

<!-- smoke -->

```ts
import { createRateController } from "limitful";

const controller = createRateController({ concurrency: 2 });

const loadUser = controller.wrap(async ({ id }: { id: number }) => ({
  id,
  name: `User ${id}`,
}));

const result = await loadUser({ id: 42 });
if (result.ok) console.log(result.value.name);
else console.error(result.error.type);
```

A call gives you a result, not an exception. If you prefer exceptions, add `orThrow()`:

```ts
const user = await loadUser({ id: 42 }).orThrow();
```

Functions wrapped by the same controller share its limit. By default up to 1024 calls
wait in the queue, and further calls are rejected with `queue-full`.

Run a whole list through the limit with `map`. It queues the items gradually, so a
long list does not fill the queue:

<!-- smoke -->

```ts
import { createRateController } from "limitful";

const controller = createRateController({ concurrency: 3, maxQueued: 10 });
const double = controller.wrap(async ({ n }: { n: number }) => n * 2);

const items = Array.from({ length: 100 }, (_, n) => ({ n }));
const doubled = await Promise.all(double.map(items).map((it) => it.orThrow()));
console.log(doubled.length);
```

## Limit calls per second

<!-- smoke -->

```ts
import { createThroughputController, seconds } from "limitful";

const controller = createThroughputController({
  limit: 100,
  per: seconds(1),
  strategy: { type: "sliding-window" },
});

const send = controller.wrap(async ({ text }: { text: string }) => text.length);
console.log(await send({ text: "hello" }).orThrow());

// A call may cost more than one credit.
await send({ text: "a longer message" }, { cost: 5 });
```

| Strategy           | Use it when                                                       |
| ------------------ | ----------------------------------------------------------------- |
| `"sliding-window"` | the limit must hold in every period, wherever it starts           |
| `"fixed-window"`   | the other side counts per calendar-like window                    |
| `"token-bucket"`   | short bursts are fine, as long as the average stays below a limit |

Add `smooth: true` to spread starts evenly.

## Limit per group

<!-- smoke -->

```ts
import { createGroupedRateController } from "limitful";

type Job = { plan: string; id: number };

const controller = createGroupedRateController<Job, "free" | "paid">({
  groupBy: (job) => (job.plan === "paid" ? "paid" : "free"),
  groups: { free: { concurrency: 1 }, paid: { concurrency: 10 } },
  globalConcurrency: 10,
});

const run = controller.wrap(async (job: Job) => job.id);
console.log(await run({ plan: "paid", id: 7 }).orThrow());
```

## Retry

`withRetry` tries three times with 100 ms in between, unless you say otherwise.
Around a controlled function, it gives its slot back while it waits.

<!-- smoke -->

```ts
import {
  createRateController,
  exponentialBackoffPolicy,
  milliseconds,
  seconds,
  withRetry,
} from "limitful";

const controller = createRateController({ concurrency: 5 });
let calls = 0;

const load = withRetry(
  controller.wrap(async ({ id }: { id: number }) => {
    if (++calls < 3) throw new Error("try again");
    return `item ${id}`;
  }),
  {
    attempts: 5,
    backoff: exponentialBackoffPolicy({
      base: milliseconds(10),
      max: seconds(1),
    }),
  },
);

console.log(await load({ id: 1 }).orThrow(), calls);
```

Use `createDeferredRetryQueue` for work whose caller does not wait for the result.

## Batch

Callers submit single items. One function handles them together.

<!-- smoke -->

```ts
import { createAsyncAccumulator, milliseconds, type Result } from "limitful";

type Lookup = { id: number };
type Missing = { type: "missing"; id: number };

const users = createAsyncAccumulator(
  // Called once per batch. Returns one result per item, in the same order.
  async (items: readonly Lookup[]): Promise<Result<string, Missing>[]> =>
    items.map(({ id }) =>
      id > 0
        ? { ok: true, value: `User ${id}` }
        : { ok: false, error: { type: "missing", id } },
    ),
  { maxBatchSize: 100, accumulationInterval: milliseconds(20) },
);

const [first, second] = await Promise.all([
  users.submit({ id: 1 }),
  users.submit({ id: -1 }),
]);
console.log(first.ok, second.ok); // true false
await users.close();
```

Limit batches by size, or by `weight`, such as bytes or tokens. `flush()` sends what is
waiting at once.

## Cancel, time out, prioritise

```ts
const result = await loadUser(
  { id: 42 },
  {
    signal: request.signal,
    priority: 2,
    startDeadline: startWithin(seconds(5)),
  },
);
```

The function you wrap receives an `AbortSignal` as the second argument, `{ signal, jobId }`.
Pass it on to `fetch` and friends, so that a cancelled or timed-out call really stops:
the slot stays taken until your function ends.

## Shut down

```ts
await controller.close(); // finishes what is queued
await controller.close({ mode: "cancel-pending" }); // cancels it
```

`gracefulShutdownPeriod` limits how long running work may take after that.

## See what happens

`snapshot()` returns the current counts. `subscribe()` reports every event, and
returns a function that stops it.

```ts
const stop = controller.subscribe((event) => metrics.count(event.type));
```

## Test your code

Every creator accepts a `clock`, so tests can move time instead of waiting for it.
Implement the two methods of `Clock`: `now()` and `setTimer()`.

## Documentation

The [full documentation](https://github.com/MatanelGordon/Limitful/tree/master/docs/typescript/v1)
covers every option.
