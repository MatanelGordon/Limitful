# DynamicGroupController

> **Not in the package yet.** This page describes the design.
> [TypeScript v1](./README.md) follows
> [DynamicGroupController](../../utilities/dynamic-group-controller-draft.md).

`DynamicGroupController` creates and owns one child controller per runtime key.
The child is a `RateController` when `per` is absent or `null`, and a
`ThroughputController` when `per` is a duration.

`Key` is constrained to `string`; branded strings remain valid. Stable string
keys avoid accidental object-identity grouping and can be encoded safely for
distributed scopes.

## Simple user: per-tenant concurrency

```ts
type TenantRequest = Readonly<{
  tenantId: string;
  payload: Payload;
}>;

const controller = createDynamicGroupController<TenantRequest, string>({
  groupBy: (input) => input.tenantId,
  configureGroup: () => ({
    limit: 8,
    per: null,
    maxQueued: 100,
  }),
  idleTimeToLive: minutes(10),
  maxActiveGroups: 5_000,
  globalConcurrency: 200,
});

const handle = controller.wrap(processTenantRequest);
const result = await handle({ tenantId: "tenant-42", payload });
if (!result.ok) report(result.error);
```

Every group states its own `maxQueued`. There is no default, because the bound
counts once per active group
([D-246](../../decisions.md#d-246-a-dynamic-groups-child-states-its-own-queue-bound)).

`idleTimeToLive` and `maxActiveGroups` are required because group keys are often
attacker-controlled. `globalConcurrency` is strongly recommended: without it,
per-group ceilings multiply.

## Moderate user: known configurations as data

`configureGroup` accepts either a resolver function or a readonly array of
group definitions. Functions and arrays are unambiguous at runtime and both are
strongly typed.

```ts
const controller = createDynamicGroupController<TenantRequest, string>({
  groupBy: (input) => input.tenantId,
  configureGroup: [
    {
      key: "tenant-a",
      config: { limit: 20, per: null, maxQueued: 500 },
    },
    {
      key: "tenant-b",
      config: {
        limit: 100,
        per: seconds(1),
        strategy: { type: "sliding-window" },
        maxQueued: 1_000,
      },
    },
  ],
  unknownGroup: { type: "reject" },
  idleTimeToLive: minutes(10),
  maxActiveGroups: 1_000,
  globalConcurrency: 100,
});
```

The table describes permitted policies; child controllers are still created
only when used and still expire. For a small, permanently known set of
concurrency-only groups, `GroupedRateController` remains simpler.
The creator validates duplicate table keys synchronously and builds a private
map, so submission is not an O(n) array scan.

## Advanced user: derive complete child configuration

```ts
const controller = createDynamicGroupController<TenantRequest, TenantId>({
  groupBy: (input) => input.tenantId,
  configureGroup: (tenantId) => {
    const policy = policyCache.require(tenantId); // synchronous cached read

    return policy.kind === "burst"
      ? {
          limit: policy.credits,
          per: seconds(1),
          strategy: {
            type: "token-bucket",
            capacity: policy.burstCapacity,
          },
          maxQueued: policy.maxQueued,
          overflow: { type: "wait", maxWaiting: policy.maxWaiting },
          queueWaitTimeout: policy.queueWaitTimeout,
          executionTimeout: policy.executionTimeout,
          synchronization: redis.scope(`tenant:${tenantId}`),
        }
      : {
          limit: policy.concurrency,
          per: null,
          maxQueued: policy.maxQueued,
          overflow: { type: "reject" },
          queueWaitTimeout: policy.queueWaitTimeout,
          executionTimeout: policy.executionTimeout,
          synchronization: redis.scope(`tenant:${tenantId}`),
        };
  },
  idleTimeToLive: minutes(5),
  maxActiveGroups: 10_000,
  globalConcurrency: 500,
  clock,
});
```

The resolver is synchronous, pure, and cheap. It runs exactly once for each
child creation; an evicted key is resolved again if it returns. Fetch remote
policy into a cache outside the controller.

## Proposed configuration types

```ts
export type DynamicRateGroup = CommonControllerOptions &
  Readonly<{
    limit: number;
    maxQueued: number;
    per?: null;
    adaptive?: AdaptiveCapacityPolicy;
  }>;

export type DynamicThroughputGroup = CommonControllerOptions &
  Readonly<{
    limit: number;
    maxQueued: number;
    per: Duration;
    strategy: ThroughputStrategy;
    minimumStartSpacing?: Duration;
    smooth?: boolean;
    adaptive?: AdaptiveCapacityPolicy;
  }>;

export type DynamicGroupConfiguration =
  DynamicRateGroup | DynamicThroughputGroup;

export type GroupConfigurationSource<Key> =
  | ((key: Key) => DynamicGroupConfiguration)
  | readonly Readonly<{
      key: Key;
      config: DynamicGroupConfiguration;
    }>[];
```

The creator is generic over `Key extends string`. A throwing selector or resolver
becomes a typed per-call `group-resolution-failed` error; an invalid owner-level
configuration still throws synchronously at creation.

`per` is the discriminant requested by the domain design:

- `per` omitted or `null`: `limit` means maximum in-flight work.
- `per: Duration`: `limit` means credits per period and `strategy` is required.

Both variants require `maxQueued` and accept all common controller configuration.
Throughput-only fields cannot appear on a rate child.

## Group lifecycle

An existing group is a lock-free/low-contention lookup on the hot path. First
creation for a key is single-flight: simultaneous first calls share exactly one
new child.

A group is idle only when its child has no queued or executing work. Only idle
groups may expire or be evicted. If `maxActiveGroups` is reached and no group is
evictable, the new call returns a distinct `group-capacity-reached` error; live
work is never sacrificed to make room.

One expiry timer or ordered due-time structure manages all groups. The design
does not create a permanent interval per key. Closing the owner rejects new
groups and propagates the chosen close mode to every live child.

## Aggregate exposure

If every one of 5,000 groups can run eight calls, the theoretical aggregate is
40,000. A throughput child has no concurrency ceiling at all. Therefore:

- `globalConcurrency` bounds total unsettled work across all children.
- Without it, the snapshot reports aggregate concurrency as `unbounded` or as a
  computed worst case when that is honest.
- Documentation and events never describe a per-group limit as an application-
  wide safety bound.

## Events and metrics

Events include `group-created`, `group-evicted`, `group-capacity-reached`, and
tagged child-controller events. Raw events may carry the group key; metric
exporters must not use arbitrary keys as labels. Aggregate snapshots expose
active group counts and bounded policy counts. Enumerating every live group is
an explicit diagnostic operation with a caller-provided limit, not part of the
normal snapshot.
