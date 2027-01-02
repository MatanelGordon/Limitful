# limitful

Limitful runs your asynchronous functions within limits: so many at a time, so
many per second, or a separate limit for each tenant. It also batches, retries
and polls, keeps every queue bounded, and reports failures as typed values.

```sh
npm install limitful
```

## First example

Wrap a function once. Then call it as before.

<!-- smoke -->

```ts
import { createRateController } from "limitful";

const controller = createRateController({ concurrency: 2 });
const loadUser = controller.wrap(async ({ id }: { id: number }) => {
  return { id, name: `User ${id}` }; // your request goes here
});

const result = await loadUser({ id: 42 });
if (!result.ok) console.error(result.error.type);
else console.log(result.value.name); // User 42

// The same with exceptions, and for a whole list
const user = await loadUser({ id: 7 }).orThrow();
const both = await Promise.all(loadUser.map([{ id: 1 }, { id: 2 }]));
console.log(user.name, both.length); // User 7 2
```

At most two calls run at once, over all functions that the controller wraps. Up to
1024 more wait in a queue, and a call beyond that gets a `queue-full` error. `map`
adds items gradually, so a long list does not fill the queue.

## Which utility do I need?

| You want                               | Use                                          |
| -------------------------------------- | -------------------------------------------- |
| At most N calls at a time              | [`createRateController`][g-rate]             |
| At most N calls per second             | [`createThroughputController`][g-throughput] |
| A limit for each of a few known groups | [`createGroupedRateController`][g-grouped]   |
| A limit for each tenant or API key     | [`createDynamicGroupController`][g-dynamic]  |
| Another attempt after a failure        | [`withRetry`][g-retry]                       |
| Retries in the background              | [`createDeferredRetryQueue`][g-retry]        |
| One bulk call for many single items    | [`createAsyncAccumulator`][g-accumulator]    |
| A cached value that refreshes itself   | [`createProbe`][g-probe]                     |
| One limit for several controllers      | [`createInMemorySynchronization`][g-sync]    |
| A limit that follows the load          | [`createDefaultOverclockPolicy`][g-adaptive] |

## Limit calls per second

For an API with a quota. It limits starts, not how many calls run at the same time.

<!-- smoke -->

```ts
import { createThroughputController, seconds } from "limitful";

const controller = createThroughputController({
  limit: 100,
  per: seconds(1),
  strategy: { type: "sliding-window" },
});
const send = controller.wrap(async ({ text }: { text: string }) => text.length);

await send({ text: "hello" }).orThrow();
await send({ text: "a long message" }, { cost: 5 }).orThrow(); // five credits
console.log(controller.snapshot().spentCredits); // 6
```

You always choose the strategy:

- `sliding-window`: never more than `limit` in any period, wherever it starts
- `fixed-window`: `limit` per window, so up to twice as many around a boundary
- `token-bucket`: bursts up to `capacity`, refilled at `limit` per period

## Limit known groups

For a few groups you know in advance, such as plans.

<!-- smoke -->

```ts
import { createGroupedRateController } from "limitful";

type Job = { plan: "free" | "paid"; id: number };

const controller = createGroupedRateController({
  groupBy: (job: Job) => job.plan,
  groups: { free: { concurrency: 1 }, paid: { concurrency: 10 } },
  globalConcurrency: 10, // for all groups together
});
const run = controller.wrap(async (job: Job) => job.id);
console.log(await run({ plan: "paid", id: 7 }).orThrow()); // 7
```

## Limit each tenant

For keys you do not know in advance. The first call with a key creates its group,
and an idle group is removed.

<!-- smoke -->

```ts
import { createDynamicGroupController, minutes } from "limitful";

type Job = { tenantId: string; id: number };

const controller = createDynamicGroupController({
  groupBy: (job: Job) => job.tenantId,
  configureGroup: () => ({ limit: 5, maxQueued: 100 }),
  idleTimeToLive: minutes(10),
  maxActiveGroups: 1_000,
  globalConcurrency: 50,
});
const run = controller.wrap(async (job: Job) => job.id);
await run({ tenantId: "acme", id: 1 }).orThrow();
await run({ tenantId: "globex", id: 2 }).orThrow();
console.log(controller.snapshot().activeGroups); // 2
```

Add `per` and `strategy` to a group to limit its calls per second instead.

## Retry

For calls that sometimes fail. The default is three attempts, 100 ms apart. Around
a controlled function, a call holds no slot while it waits for its next attempt.

<!-- smoke -->

```ts
import { createRateController, milliseconds, withRetry } from "limitful";

const controller = createRateController({ concurrency: 5 });
let calls = 0;
const load = withRetry(
  controller.wrap(async ({ id }: { id: number }) => {
    if (++calls < 3) throw new Error("try again");
    return `item ${id}`;
  }),
  { attempts: 5, delay: milliseconds(10) },
);
console.log(await load({ id: 1 }).orThrow(), calls); // item 1 3
```

For growing delays, pass `backoff: exponentialBackoffPolicy({ base, max, jitter: true })`.

If nobody waits for the result, use a deferred retry queue. It lives in memory, so
unfinished jobs are lost when the process stops.

<!-- smoke -->

```ts
import { createDeferredRetryQueue } from "limitful";

const mails = createDeferredRetryQueue(
  async ({ to }: { to: string }) => `sent to ${to}`,
  { onFinished: ({ result }) => console.log(result.ok) }, // true
);
await mails.submit({ to: "ada@example.com" }).orThrow(); // accepted
await mails.close(); // finishes every job
```

## Batch

For many single lookups or writes that one bulk call can handle. Every caller gets
its own result.

<!-- smoke -->

```ts
import { createAsyncAccumulator, milliseconds } from "limitful";

const users = createAsyncAccumulator(
  // Called once per batch. Returns one result per item, in the same order.
  async (items: readonly { id: number }[]) =>
    items.map(({ id }) => ({ ok: true, value: `User ${id}` }) as const),
  { maxBatchSize: 100, accumulationInterval: milliseconds(20) },
);
const first = users.submit({ id: 1 }).orThrow();
const second = users.submit({ id: 2 }).orThrow();
console.log(await first, await second); // User 1 User 2
await users.close();
```

Return `{ ok: false, error }` for an item that failed. Use `weight` and
`maxBatchWeight` to bound a batch by bytes or tokens.

## Poll a value

For a health check, a setting or a remote quota that you read often. `current()`
never waits. A failed read is tried again and never removes the last good value.

<!-- smoke -->

```ts
import { createProbe, seconds } from "limitful";

const queueLength = createProbe(async () => 12, { every: seconds(30) });
await queueLength.refresh().orThrow(); // optional: wait for a value now

const current = queueLength.current();
if (current.type === "value") console.log(current.value, current.isFresh); // 12 true
await queueLength.close();
```

## Share a limit

For controllers with separate queues that use the same service. Scopes with the
same name share one limit.

<!-- smoke -->

```ts
import { createInMemorySynchronization, createRateController } from "limitful";

const synchronization = createInMemorySynchronization();
const options = {
  concurrency: 5, // for both controllers together
  synchronization: synchronization.scope("vendor-api"),
};
const reads = createRateController(options);
const writes = createRateController(options);

const read = reads.wrap(async ({ id }: { id: number }) => id);
console.log(await read({ id: 1 }).orThrow()); // 1
```

This works within one process. [`@limitful/redis`][redis] does the same between
processes.

## Follow the load

For a service that can take more than usual for a short time. The controller's own
number stays the ceiling. Without `adaptive`, a limit never moves.

<!-- smoke -->

```ts
import { createDefaultOverclockPolicy, createRateController } from "limitful";

const controller = createRateController({
  concurrency: 30, // never more than this
  adaptive: createDefaultOverclockPolicy({ nominal: 20 }), // normally this
});
console.log(controller.snapshot().effectiveConcurrency); // 20
```

It goes up while queued calls keep waiting. Use `classify` to say which failures
mean that the service has too much to do, and it goes back to normal on those.

## Results and errors

A call never rejects. It resolves to `{ ok: true, value }` or `{ ok: false, error }`.
`orThrow()` gives you the value or throws a `LimitfulException` with the typed error
in `error`. Invalid configuration throws when you create the controller.

| `error.type`                        | Meaning                                                  |
| ----------------------------------- | -------------------------------------------------------- |
| `task-threw`                        | Your function threw. The reason is in `cause`            |
| `task-failed`                       | Your `wrapResult` function returned an error, in `cause` |
| `queue-full`, `waiting-room-full`   | There was no room                                        |
| `timed-out`, `deadline-unreachable` | It took too long, or could not start in time             |
| `cancelled`, `controller-closed`    | You cancelled the call, or the controller closed         |

`wrapResult` is for functions that return their expected failures. Some utilities
add errors of their own, such as `retry-exhausted`. [All errors][g-errors]

## Cancel and close

<!-- smoke -->

```ts
import { createRateController } from "limitful";

const controller = createRateController({ concurrency: 1 });
const load = controller.wrap(
  // Pass the signal on, for example to fetch, so that the work really stops.
  async ({ id }: { id: number }, { signal }) => (signal.aborted ? 0 : id),
);

const caller = new AbortController();
const running = load({ id: 1 });
const queued = load({ id: 2 }, { signal: caller.signal });
caller.abort();
const result = await queued;
if (!result.ok) console.log(result.error.type); // cancelled
console.log((await running).ok); // true

await controller.close(); // finishes queued work and refuses new calls
```

A cancelled call that is still queued never starts. A running function keeps its
slot until it ends. `close({ mode: "cancel-pending" })` cancels what is queued, and
`gracefulShutdownPeriod` sets how long running work may continue.

More options of a call are `priority`, `id` and `startDeadline`. A controller also
takes `queueWaitTimeout` and `executionTimeout`. [All options][g-controller]

## Watch and test

`snapshot()` returns current counts, and `subscribe(listener)` reports
[every event][g-events]. Limitful itself logs nothing. Pass your own
[`clock`][g-clock] to move time in tests instead of waiting.

## Runtimes and packages

Node.js 20 or later, and browsers that support ES2022. ESM only, with types
included and no runtime dependencies.

- [`@limitful/redis`][redis] shares limits between processes through Redis.
- [`@limitful/node`][node] closes controllers on SIGTERM and Ctrl+C.
- [`@limitful/neverthrow`][neverthrow] converts to and from neverthrow results.

[Full guide][guide] · [Changelog][changelog] · [Issues][issues]

[guide]: https://github.com/MatanelGordon/Limitful/blob/master/docs/typescript/v1/README.md
[g-rate]: https://github.com/MatanelGordon/Limitful/blob/master/docs/typescript/v1/rate-controller.md
[g-throughput]: https://github.com/MatanelGordon/Limitful/blob/master/docs/typescript/v1/throughput-controller.md
[g-grouped]: https://github.com/MatanelGordon/Limitful/blob/master/docs/typescript/v1/grouped-rate-controller.md
[g-dynamic]: https://github.com/MatanelGordon/Limitful/blob/master/docs/typescript/v1/dynamic-group-controller.md
[g-retry]: https://github.com/MatanelGordon/Limitful/blob/master/docs/typescript/v1/retry-decorator.md
[g-accumulator]: https://github.com/MatanelGordon/Limitful/blob/master/docs/typescript/v1/async-accumulator.md
[g-probe]: https://github.com/MatanelGordon/Limitful/blob/master/docs/typescript/v1/probe.md
[g-sync]: https://github.com/MatanelGordon/Limitful/blob/master/docs/typescript/v1/synchronization-provider.md
[g-adaptive]: https://github.com/MatanelGordon/Limitful/blob/master/docs/typescript/v1/adaptive-capacity-policy.md
[g-controller]: https://github.com/MatanelGordon/Limitful/blob/master/docs/typescript/v1/controller.md
[g-errors]: https://github.com/MatanelGordon/Limitful/blob/master/docs/typescript/v1/controller.md#error-model
[g-clock]: https://github.com/MatanelGordon/Limitful/blob/master/docs/typescript/v1/controller.md#test-with-your-own-clock
[g-events]: https://github.com/MatanelGordon/Limitful/blob/master/docs/typescript/v1/observability.md
[redis]: https://github.com/MatanelGordon/Limitful/tree/master/typescript/redis
[node]: https://github.com/MatanelGordon/Limitful/tree/master/typescript/node
[neverthrow]: https://github.com/MatanelGordon/Limitful/tree/master/typescript/neverthrow
[changelog]: https://github.com/MatanelGordon/Limitful/blob/master/typescript/main/CHANGELOG.md
[issues]: https://github.com/MatanelGordon/Limitful/issues
