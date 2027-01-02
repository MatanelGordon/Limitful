# DynamicGroupController

Gives every key its own limit and its own queue. A key can be a tenant, an API key
or an address. You do not need to know the keys in advance.

```ts
type TenantRequest = Readonly<{ tenantId: string }>;

const controller = createDynamicGroupController({
  groupBy: (input: TenantRequest) => input.tenantId,
  configureGroup: () => ({ limit: 8, maxQueued: 100 }),
  idleTimeToLive: minutes(10),
  maxActiveGroups: 5_000,
  globalConcurrency: 200,
});

const handle = controller.wrap(processRequest);

const result = await handle({ tenantId: "tenant-42" });
if (!result.ok) report(result.error);
```

Every tenant runs at most 8 requests at once, and all tenants together at most 200.

Is the set of groups small and known in advance, such as plan tiers? Then a
[GroupedRateController](./grouped-rate-controller.md) is simpler.

[Controllers](./controller.md) explains results, call options, queues, timeouts
and shutdown. The language-neutral rules are in
[DynamicGroupController](../../utilities/dynamic-group-controller-draft.md).

## What you have to decide

Clients often choose the keys. Three options are therefore required, so that they
cannot fill your memory:

- `maxQueued`, for each group: the calls that may wait in its queue. There is no
  default, because the total is this number times `maxActiveGroups`.
- `maxActiveGroups`: the groups that may exist at once.
- `idleTimeToLive`: how long an idle group is kept.

`globalConcurrency` is optional, but set it if you can. Without it, 5,000 groups
with a limit of 8 may run 40,000 tasks at once.

## Limit calls per second

`per` decides what `limit` counts. Without it, a group limits **running tasks**.
With it, a group limits **starts per period**, as a
[ThroughputController](./throughput-controller.md) does, and needs a `strategy`.

```ts
const controller = createDynamicGroupController({
  groupBy: (input: Readonly<{ tenantId: string }>) => input.tenantId,
  configureGroup: () => ({
    limit: 100,
    per: seconds(1),
    strategy: { type: "sliding-window" },
    maxQueued: 500,
  }),
  idleTimeToLive: minutes(10),
  maxActiveGroups: 5_000,
});
```

Only such groups accept a `cost` for a call. They do not limit how many tasks run
at once, so `globalConcurrency` matters even more.

## Give groups different limits

`configureGroup` gets the key:

```ts
const controller = createDynamicGroupController({
  groupBy: (input: Readonly<{ tenantId: string }>) => input.tenantId,
  configureGroup: (tenantId) =>
    planOf(tenantId) === "paid"
      ? { limit: 50, maxQueued: 1_000 }
      : { limit: 2, maxQueued: 20, queueWaitTimeout: seconds(5) },
  idleTimeToLive: minutes(10),
  maxActiveGroups: 5_000,
});
```

It runs once each time a group is created, also when a removed group comes back. It
must be fast, synchronous and free of side effects. Load remote settings into a
cache first. A group keeps its settings until it is removed.

If you know all keys, pass a table. Calls for other keys fail with
`unmatched-group`.

```ts
const controller = createDynamicGroupController({
  groupBy: (input: Readonly<{ tenantId: string }>) => input.tenantId,
  configureGroup: [
    { key: "tenant-a", config: { limit: 20, maxQueued: 500 } },
    { key: "tenant-b", config: { limit: 5, maxQueued: 50 } },
  ],
  idleTimeToLive: minutes(10),
  maxActiveGroups: 100,
});
```

The table is checked when you create the controller. Its groups are still created
by their first call.

## When groups come and go

- The first call for a key creates its group. The same key always reaches the same
  group while that exists.
- A group is idle when nothing of it is queued, waiting or running. It is removed
  after `idleTimeToLive`, counted from the end of its last work or from a later
  call.
- A group with work is **never** removed. A throughput group also stays until its
  budget is as good as new, so a client cannot get a fresh one by waiting for the
  removal. With a `per` or a quota of a day, one call can keep its group for a day.
  Choose `maxActiveGroups` for that.
- A group with an [adaptive policy](./adaptive-capacity-policy.md) also stays until
  the policy has seen every `throttled` and `overloaded` outcome. That happens at the
  next sample. It stays for as long as the policy keeps its limit below normal too,
  and only the [`capacity-changed`](./observability.md) events show which groups those
  are.
- When `maxActiveGroups` exist, a call for a new key first removes a group that has
  been idle long enough. If there is none, the call fails with
  `group-capacity-reached`.

## The limit across all groups

With `globalConcurrency`, free slots go to the queued call with the highest
priority, and among equals to the one that has waited longest. A full group does
not hold up the others.

So that low priorities still progress, every eighth slot goes to the call that has
waited longest among those that are next in their groups. Each group picks its next
call by its own order. So the call that has waited longest of all can see many more
than seven others start first: 63 in one test.

It counts the tasks of this process, also if groups share their limits with other
processes. A call also holds a slot while its synchronization scope decides, so a slow
scope can hold up other groups. After a denial, calls that already wait in other groups
go first, unless their priority is lower.

When a slot will be free is not known. A call that its own group cannot start before
its `startDeadline` still fails at once with `deadline-unreachable`. Only the queued
calls of the group that go first for certain count here: those with the same or a
higher priority that cannot expire.

## Errors

Next to the [common errors](./controller.md#error-model), a call can fail with:

| Error | When |
| --- | --- |
| `group-capacity-reached` | The call needs a new group, and `maxActiveGroups` are in use |
| `unmatched-group` | The key is not in the table |
| `group-resolution-failed` | `groupBy` or `configureGroup` threw, or returned something unusable. See `cause` |

`queue-full` means that one group has too much to do. `group-capacity-reached`
means that there are too many groups.

## Options

| Option | Default | Meaning |
| --- | --- | --- |
| `groupBy` | **required** | Returns the key of a call, a string. Runs once per call |
| `configureGroup` | **required** | A function, or a table of all groups |
| `idleTimeToLive` | **required** | How long an idle group is kept |
| `maxActiveGroups` | **required** | The most groups at once |
| `globalConcurrency` | none | The most tasks that may run across all groups |
| `unknownGroup` | `{ type: "reject" }` | Only with a table. There is no other choice yet |

Also `gracefulShutdownPeriod`, `clock`, `onWarning` and `onListenerError`, as for
[all controllers](./controller.md#options-every-controller-takes).

Each group takes:

| Option | Default | Meaning |
| --- | --- | --- |
| `limit` | **required** | Running tasks, or credits per `per` |
| `maxQueued` | **required** | The calls that may wait in the queue of this group |
| `per`, `strategy` | none | See [calls per second](#limit-calls-per-second). Set both or neither |
| `smooth`, `minimumStartSpacing`, `quota` | none | Only with `per`. As for a [ThroughputController](./throughput-controller.md#options), but without `manual` quotas |
| `overflow`, `queueWaitTimeout`, `executionTimeout` | as for [controllers](./controller.md#queue-and-admission) | For this group only |
| `gracefulShutdownPeriod`, `clock` | those of the controller | For this group only |
| `synchronization`, `adaptive` | none | See [below](#share-or-adapt-the-limit-of-a-group) |

Problems with a group's settings are [warnings](./controller.md#warnings). Those of
a table are in `controller.warnings`. Those of a function are known only when the
group is created, so they reach only `onWarning`, once per code. Next to the common
ones:

| Code | Meaning |
| --- | --- |
| `group-limit-above-global` | The `limit` of a group is above `globalConcurrency` |
| `group-outlives-idle-time` | `per` or `quota.every` is longer than `idleTimeToLive`. An idle group can then [stay longer](#when-groups-come-and-go) |

## Share or adapt the limit of a group

Each group can have its own [synchronization scope](./synchronization-provider.md)
or its own [adaptive policy](./adaptive-capacity-policy.md), but not both.

Give every group a scope of its own. Groups with the same scope would share one
limit.

```ts
const synchronization = createInMemorySynchronization();

const controller = createDynamicGroupController({
  groupBy: (input: Readonly<{ tenantId: string }>) => input.tenantId,
  configureGroup: (tenantId) => ({
    limit: 8,
    maxQueued: 100,
    synchronization: synchronization.scope(`tenant:${tenantId}`),
  }),
  idleTimeToLive: minutes(10),
  maxActiveGroups: 5_000,
});
```

```ts
const controller = createDynamicGroupController({
  groupBy: (input: Readonly<{ tenantId: string }>) => input.tenantId,
  configureGroup: () => ({
    limit: 30,
    maxQueued: 100,
    adaptive: createDefaultOverclockPolicy({ nominal: 20 }),
  }),
  idleTimeToLive: minutes(10),
  maxActiveGroups: 5_000,
});
```

If a group is removed and comes back while the backend is lost, it takes the share
it had: the controller remembers the last known number of processes.

Do not put secrets, such as raw API keys, in scope names.

## Snapshot and events

```ts
const controller = createDynamicGroupController({
  groupBy: (input: Readonly<{ tenantId: string }>) => input.tenantId,
  configureGroup: () => ({ limit: 8, maxQueued: 100 }),
  idleTimeToLive: minutes(10),
  maxActiveGroups: 5_000,
});

if (controller.canStartNow({ group: "tenant-42" })) showFreeCapacity();

const { activeGroups, maxConcurrency } = controller.snapshot();
metrics.observe("groups", activeGroups);
if (maxConcurrency.type === "computed") {
  metrics.observe("possible_tasks", maxConcurrency.limit);
}
```

`canStartNow()` and `estimateStart()` need the group. They never create one. For a
group that does not exist, they tell whether there is room for it. This can remove a
group that has been idle long enough, as a call would.

The snapshot adds up all groups. It has the
[common fields](./observability.md#snapshots) and:

| Field | Meaning |
| --- | --- |
| `activeGroups`, `peakActiveGroups`, `maxActiveGroups` | Groups now, the most so far, and the limit |
| `rateGroups`, `throughputGroups` | The groups that exist now, by kind |
| `evictedGroups` | Idle groups removed since creation |
| `refusedCalls` | Calls refused with `group-capacity-reached` |
| `globalConcurrency` | The limit across all groups |
| `maxConcurrency` | How many tasks could run at once: `global-limit`, `computed` from the groups that exist now, or `unbounded` if one of them has a `per` |

The events are `group-created`, `group-evicted`, `group-capacity-reached` and the
[common ones](./observability.md#controller-events), with the `group` they belong
to. A refused call names its group too, if `groupBy` returned one. Do not use `group`
as a metric label. It can have any number of values.

A group whose scope is degraded when the group is created announces
`synchronization-degraded` right after `group-created`. `group-evicted` also ends the
health state of its group: no `synchronization-recovered` follows.

[`close()`](./controller.md#lifecycle) closes all groups in the same way and
resolves when all have ended.
