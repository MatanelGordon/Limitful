# GroupedRateController

Gives each of a fixed set of groups its own concurrency limit and its own queue.

```ts
type ApiCall = Readonly<{ tenantId: string; tier: "premium" | "free" }>;

const controller = createGroupedRateController({
  groupBy: (input: ApiCall) => input.tier,
  groups: {
    premium: { concurrency: 20, maxQueued: 500 },
    free: { concurrency: 4, maxQueued: 100 },
  },
});

const handle = controller.wrap(processRequest);

const result = await handle({ tenantId: "tenant-7", tier: "premium" });
if (!result.ok) report(result.error);
```

A misspelled group name in `groupBy` does not compile. Nor does a wrapped
function whose input lacks the fields that `groupBy` reads.

Use it for a small set that you know in advance, such as plan tiers. For tenants,
API keys and other keys that appear at run time, use a
[DynamicGroupController](./dynamic-group-controller.md).

[Controllers](./controller.md) explains results, call options, queues, timeouts
and shutdown. The language-neutral rules are in
[GroupedRateController](../../utilities/grouped-rate-controller.md).

## Limit all groups together

```ts
type Incoming = Readonly<{ path: string }>;

const controller = createGroupedRateController({
  groups: {
    checkout: { concurrency: 24, queueWaitTimeout: seconds(2) },
    analytics: { concurrency: 16, queueWaitTimeout: seconds(30) },
  },
  groupBy: ({ path }: Incoming) =>
    path.startsWith("/checkout") ? "checkout" : "analytics",
  globalConcurrency: 32,
});
```

Now at most 32 tasks run in total, and each group still has its own limit. When
both groups want the last slot, the call with the higher priority gets it. Among
equals, the one that has waited longest does. A full group does not hold up the
others.

Without `globalConcurrency` the groups are independent.

## Calls without a group

Types do not check data from outside your program, such as parsed JSON. A call
whose name matches no group fails with `unmatched-group`. Or send it to one of
the groups:

```ts
const controller = createGroupedRateController({
  groups: {
    checkout: { concurrency: 24 },
    other: { concurrency: 2 },
  },
  groupBy: ({ area }: Readonly<{ area: "checkout" | "other" }>) => area,
  unmatched: { type: "use-group", group: "other" },
});
```

If `groupBy` throws, the call fails with `group-resolution-failed`, and `cause`
holds what it threw. Both errors are results like all others. They throw only
with `orThrow()`.

## Options

| Option | Default | Meaning |
| --- | --- | --- |
| `groups` | **required** | At least one group by name. See below |
| `groupBy` | **required** | Names the group of a call. Runs once per call. Keep it fast and free of side effects |
| `unmatched` | `{ type: "reject" }` | What happens to a name that is not a group |
| `globalConcurrency` | none | The most tasks that may run across all groups |

Each group takes `concurrency`, which is required, and its own
[queue options](./controller.md#queue-and-admission): `maxQueued`, `overflow`,
`queueWaitTimeout` and `executionTimeout`.

The [options every controller takes](./controller.md#options-every-controller-takes),
such as `gracefulShutdownPeriod`, `clock` and `synchronization`, belong to the
controller, not to a group. `adaptive` is refused.

A group limit above `globalConcurrency` can never be reached. The controller
reports that as a [warning](./controller.md#warnings).

## Ask about a group

```ts
const controller = createGroupedRateController({
  groups: { premium: { concurrency: 20 }, free: { concurrency: 4 } },
  groupBy: ({ tier }: Readonly<{ tier: "premium" | "free" }>) => tier,
});

if (controller.canStartNow({ group: "free" })) showFreeCapacity();

const { free } = controller.snapshot().groups;
console.log(free.inFlight, free.queued);
```

`canStartNow()` and `estimateStart()` need the group. The snapshot has the totals
and one entry per group. Events carry the `group` of their job.

Keys of [`deduplicateBy` and `shareJobBy`](./controller.md#duplicate-calls) are
separate for each group.
