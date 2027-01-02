# GroupedRateController — TypeScript-native draft

> Competing draft; see [README.md](./README.md). Canonical semantics remain in
> [GroupedRateController](../../utilities/grouped-rate-controller.md).

`GroupedRateController` applies concurrency ceilings to a finite set of groups
known at creation. A typed record preserves the literal group-name union and
replaces an ordered array of overlapping predicates.

## Simple user: typed static groups

```ts
type RequestInput = Readonly<{
  tenantId: string;
  tier: "premium" | "free";
}>;

const controller = createGroupedRateController({
  groupBy: (input: RequestInput) => input.tier,
  groups: {
    premium: { concurrency: 20, maxQueued: 500 },
    free: { concurrency: 4, maxQueued: 100 },
  },
});

const handle = controller.wrap(processRequest);
const outcome = await handle({ tenantId: "tenant-7", tier: "premium" });
```

`groupBy` returns `"premium" | "free"`; returning a misspelled name fails at
compile time. Because routing selects exactly one key, there is no predicate
ordering or multi-match ambiguity.

## Advanced user: global ceiling and shared functions

```ts
const groups = {
  checkout: {
    concurrency: 24,
    maxQueued: 1_000,
    queueWaitTimeout: seconds(2),
  },
  analytics: {
    concurrency: 16,
    maxQueued: 5_000,
    queueWaitTimeout: seconds(30),
  },
  other: {
    concurrency: 2,
    maxQueued: 50,
  },
} as const satisfies GroupDefinitions;

type Group = keyof typeof groups;

const controller = createGroupedRateController({
  groups,
  groupBy: (input: RequestInput): Group => routeRequest(input),
  unmatched: { type: "use-group", group: "other" },
  globalConcurrency: 32,
  synchronization: redis.scope("request-classes"),
});

const read = controller.wrap(readRequest, { name: "read" });
const write = controller.wrap(writeRequest, { name: "write" });
```

Per-group limits always apply. When `globalConcurrency` is present, the combined
in-flight count across every group and every wrapped function also stays below
that ceiling.

## Proposed shape

```ts
export type GroupDefinition = Omit<CommonControllerOptions, "synchronization"> &
  Readonly<{ concurrency: number }>;

export type GroupDefinitions = Readonly<Record<string, GroupDefinition>>;

export type UnmatchedGroup<Group extends string> =
  Readonly<{ type: "reject" }> | Readonly<{ type: "use-group"; group: Group }>;

export type GroupedRateControllerOptions<
  Input extends object,
  Groups extends GroupDefinitions,
> = Readonly<{
  groups: Groups;
  groupBy: (input: Readonly<Input>) => keyof Groups;
  unmatched?: UnmatchedGroup<Extract<keyof Groups, string>>;
  globalConcurrency?: number;
  synchronization?: SynchronizationScope;
  clock?: Clock;
}>;

export interface GroupedRateController<Input extends object> extends Controller<
  GroupedRateSnapshot,
  GroupedRateEvent
> {
  readonly kind: "grouped-rate-controller";
}
```

In the ordinary typed path, `groupBy` cannot be unmatched. `unmatched` matters
when routing begins from untrusted runtime data and the caller deliberately
widens/parses it. A parser should turn unknown strings into a known key or an
explicit rejection; it should not cast.

## Scheduling

Each pending job is stored once with its resolved group. It must acquire the
group slot and, when configured, the global slot at one commit point. When the
global ceiling is contended, the globally oldest eligible job starts next; a job
whose own group is full is skipped until that group has room.

This is one scheduler with group indexes, not a loose collection of independent
`RateController` instances. Creating independent controllers would allow their
ceilings to sum and could not provide global first-come-first-served contention.

Queue availability is signalled by enqueue/dequeue/completion transitions. No
group or global queue is sampled.

## Per-group options

The timeout object is flat in this draft:

```ts
const groups = {
  interactive: {
    concurrency: 20,
    maxQueued: 200,
    queueWaitTimeout: seconds(1),
    executionTimeout: seconds(5),
  },
  batch: {
    concurrency: 5,
    maxQueued: 2_000,
    queueWaitTimeout: minutes(1),
    executionTimeout: minutes(5),
  },
} as const satisfies GroupDefinitions;
```

`queueWaitTimeout` and `executionTimeout` use the same semantics as the shared
controller. Per-wrapper deduplication keys are namespaced by wrapper and group by
default, preventing unrelated functions or groups from colliding.

## Events and metrics

The controller emits common events with a group field and adds bounded group
lifecycle/allocation events. `snapshot()` exposes aggregate counters plus a
readonly record for the statically known groups. Static keys are safe to
enumerate, but an OpenTelemetry adapter still requires an allowlist before using
them as metric attributes.

## Choosing the grouped utility

Use this controller for a small known set such as plan tiers, traffic classes,
or endpoint families. Use [`DynamicGroupController`](./dynamic-group-controller.md)
for tenant IDs, API keys, IP addresses, and other keys discovered at runtime.
