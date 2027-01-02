# ThroughputController

Starts at most `limit` calls per period and queues the rest.

```ts
const controller = createThroughputController({
  limit: 100,
  per: seconds(1),
  strategy: { type: "sliding-window" },
});

const send = controller.wrap(({ message }: Readonly<{ message: Message }>) =>
  provider.send(message),
);

const receipt = await send({ message }).orThrow();
```

It does not limit how many tasks run at the same time. At 100 starts per second,
calls that take ten seconds add up to about 1,000 in flight.
[Combine it](#limit-concurrency-too) with a `RateController` if that matters.

[Controllers](./controller.md) explains results, call options, queues, timeouts
and shutdown. The language-neutral rules are in
[ThroughputController](../../utilities/throughput-controller.md).

## Choose a strategy

There is no default. You always choose one.

| Strategy | Behavior |
| --- | --- |
| `{ type: "sliding-window" }` | No window of length `per` ever holds more than `limit` credits |
| `{ type: "fixed-window" }` | Counts in back-to-back windows that begin when you create the controller. Twice the limit can start around a boundary |
| `{ type: "token-bucket", capacity, initialTokens? }` | Spends stored tokens that refill evenly at `limit` per `per`. Allows bursts up to `capacity`. The bucket starts full unless you set `initialTokens` |

## Calls with different costs

Each call spends one credit. Set `cost` for calls that weigh more.

```ts
const controller = createThroughputController({
  limit: 10_000,
  per: minutes(1),
  strategy: { type: "token-bucket", capacity: 2_000, initialTokens: 1_000 },
});

const upload = controller.wrap(uploadAsset, { name: "upload-asset" });

await upload({ asset }, { cost: asset.estimatedCredits });
```

- `cost` is a whole number of at least 1.
- Credits are spent when a call has its turn, just before its task is called, and
  never given back. The other service may have counted the call already. A call that
  never starts spends nothing.
- A cost that could never start gives `invalid-call-options` at once. The most a
  call can cost is the bucket's `capacity`, or `limit` for the two windows, and
  never more than the `capacity` of a quota.

## Spread starts evenly

```ts
const controller = createThroughputController({
  limit: 60,
  per: minutes(1),
  strategy: { type: "sliding-window" },
  smooth: true,
  minimumStartSpacing: milliseconds(200),
});
```

- `smooth` spaces the starts by `cost x per / limit`. Here that is one second per
  credit.
- `minimumStartSpacing` keeps a fixed distance between two starts, whatever they
  cost.

Both count from the actual start. After a delay, missed starts are not made up in
a burst.

Timers fire at whole milliseconds, so `smooth` does make up for a delay of less than
1 ms. Above 1,000 credits per second, several starts share a millisecond: with
10,000 per second, up to 11 can start at once. In a busy process timers fire later
than that, and `smooth` then stays below `limit`.

## Add a quota

A quota is a second allowance, checked next to the strategy. The stricter one
wins.

```ts
const controller = createThroughputController({
  limit: 10,
  per: seconds(1),
  strategy: { type: "sliding-window" },
  quota: {
    type: "reset",
    capacity: 5_000,
    credits: 5_000,
    every: minutes(60),
  },
});

// The provider says that 1,200 calls are left.
await controller.adjustQuota({ type: "set", credits: 1_200 }).orThrow();
```

<!-- dx: reference -->
```ts
export type Quota =
  /** Changes only through `adjustQuota()`. */
  | Readonly<{ type: "manual"; capacity: number; initialCredits: number }>
  /** Adds `credits` every `every`, never above `capacity`. */
  | Readonly<{
      type: "refill";
      capacity: number;
      initialCredits: number;
      credits: number;
      every: Duration;
    }>
  /** Returns to `credits` every `every`. Unused credits are lost. */
  | Readonly<{
      type: "reset";
      capacity: number;
      credits: number;
      every: Duration;
    }>;
```

`adjustQuota()` takes `add`, `subtract` or `set`. The balance never exceeds the
capacity. Subtracting more than the balance changes nothing and gives
`insufficient-credits`. The other errors are `no-quota`, `invalid-adjustment`,
`controller-closed`, and `quota-is-shared` with
[`synchronization`](./synchronization-provider.md#what-changes-for-a-controller),
which also refuses a `manual` quota.

`every` is at least 1 ms. With a `reset` quota, keep the cost of a call at or below
`credits`. A more expensive call, up to `capacity`, is accepted, but it holds up
the queue until `adjustQuota()` adds enough. With `synchronization`, nothing can
add to the balance, so such a call is refused with `invalid-call-options`, and an
`update()` that would leave one queued is refused with `queued-cost-too-high`.

## Change the limit while it runs

```ts
const controller = createThroughputController({
  limit: 100,
  per: seconds(1),
  strategy: { type: "sliding-window" },
});

const updated = await controller.update({
  limit: 200,
  per: seconds(1),
  strategy: { type: "sliding-window" },
  expectedGeneration: controller.snapshot().generation,
});
if (!updated.ok) report(updated.error);
```

`update()` takes a **complete** rule. A `quota`, `smooth` or
`minimumStartSpacing` that you leave out is turned off. Only `maxQueued` stays as
it is.

- Earlier starts keep counting, and stored credits stay, up to the new capacity.
- What a higher limit adds becomes available after one period, so an update never
  causes a burst.
- After a longer `per` or another `strategy`, starts that had stopped counting may
  count again. If the exact times are no longer known, they all count from the last
  one. New starts can then wait for up to one period, but never come too early.
- After a switch to a token bucket, it holds what the earlier starts would have left
  of a full one. A bucket that you update keeps its tokens instead.
- The distance to the last start follows the new `smooth` and `minimumStartSpacing`
  at once.
- A lower limit or a lower `maxQueued` never removes a queued job.
- `initialTokens` has no effect in an update.
- `expectedGeneration` is optional. It refuses the update if someone else has
  changed the rule since you read it.

An update that fails changes nothing. Its error is `invalid-update`,
`generation-mismatch`, `controller-closed`, or `queued-cost-too-high` if a queued
job could never start under the new rule.

## Options

| Option | Default | Meaning |
| --- | --- | --- |
| `limit` | **required** | Credits per period. A whole number of at least 1 |
| `per` | **required** | The period, at least 1 ms |
| `strategy` | **required** | See [strategies](#choose-a-strategy) |
| `smooth` | `false` | See [even spacing](#spread-starts-evenly) |
| `minimumStartSpacing` | none | See [even spacing](#spread-starts-evenly) |
| `quota` | none | See [quotas](#add-a-quota) |
| `adaptive` | none | A policy that [moves the limit with the load](./adaptive-capacity-policy.md), never above `limit` |

Plus the [queue options](./controller.md#queue-and-admission) and the
[options every controller takes](./controller.md#options-every-controller-takes).

## Estimates and deadlines

Here time decides when a call starts, so
[`estimateStart()`](./controller.md#ask-before-you-call) can usually compute it. It
assumes that the jobs queued now all keep their place, except those that expire
first. With more than about 1,000 jobs ahead, the estimate is `unknown`. So it is if
the rounding of timers decides whether a job ahead meets its own deadline.

For the same reason a `startDeadline` that the queued jobs make impossible is
refused at once with `deadline-unreachable`. A later cancellation, `update()` or
`adjustQuota()` might have made room. The controller does not wait for that. If too
many jobs are ahead to tell, the call is accepted, and expires in the queue if its
deadline passes.

With `adaptive`, a policy may lower the limit long enough for a queued call to
expire. So only the queued calls that cannot expire count against a `startDeadline`,
each as if the ceiling were in force.

## Limit concurrency too

```ts
const concurrency = createRateController({ concurrency: 32 });
const throughput = createThroughputController({
  limit: 100,
  per: seconds(1),
  strategy: { type: "sliding-window" },
});

const callVendor = throughput.wrapResult(concurrency.wrap(fetchUser));

const result = await callVendor({ userId: "42" });
if (!result.ok && result.error.type === "task-failed") {
  // What the inner controller or the task itself reported.
  report(result.error.cause);
}
```

Use `wrapResult` for the outer controller, because the inner call returns a
result already. Errors of the inner controller arrive in `cause`, so you can tell
which of the two refused a call.

In this order no slot is held while a call waits for its turn in time. The inner
queue can still delay the real start, so starts can bunch up a little. The other
order has the opposite trade-off. Two separate controllers cannot enforce both
limits in one step.

To retry such a call, put the retry outside. Then every attempt spends its own
credits:

<!-- dx: continues -->
```ts
const resilient = withRetry(callVendor);
```

## Snapshot and events

The snapshot adds `limit`, `effectiveLimit`, `per`, `strategy`, `generation`,
`availableCredits`, `spentCredits`, `quota` and `nextStartIn` to the
[common fields](./observability.md#snapshots). `effectiveLimit` differs from `limit`
only with an [adaptive policy](./adaptive-capacity-policy.md#see-what-it-does).

The events `credits-spent`,
`eligibility-delayed`, `quota-adjusted` and `configuration-updated` come in
addition to the [common ones](./observability.md#controller-events).

The controller uses one timer for its queue, and none while it is idle. After 256
starts in a row it lets other work on the event loop go first.
