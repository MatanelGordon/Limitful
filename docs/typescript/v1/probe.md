# Probe

> [TypeScript v1](./README.md) follows
> [Probe](../../utilities/probe.md).

`Probe<Value>` periodically reads one asynchronous value and retains the latest
successful sample with freshness metadata. It has no dependency on
`ParallelWorkers`.

## Simple user: one probe

```ts
const probe = createProbe(({ signal }) => downstream.readHealth({ signal }), {
  every: seconds(5),
  freshFor: seconds(15),
  timeout: seconds(4),
});

const initial = probe.current(); // { type: "empty" }
const result = await probe.refresh();
if (result.ok) use(result.value);
else report(result.error);
```

`current()` reads the cache synchronously. `refresh()` returns a
[LimitfulPromise](./controller.md#results-and-promises), so
`await probe.refresh().orThrow()` gives you the sample or throws.

Creation schedules the first refresh in a microtask, so user code receives the
resource before the callback can run. Each next refresh is scheduled from the
previous completion; a slow refresh never overlaps itself.

## Advanced user: shared due-time scheduler

```ts
const scheduler = createProbeScheduler({
  maxConcurrentRefreshes: 8,
  clock,
});

const database = createProbe(readDatabaseHealth, {
  every: seconds(5),
  freshFor: seconds(15),
  scheduler,
});

const vendor = createProbe(readVendorQuota, {
  every: seconds(30),
  freshFor: minutes(2),
  scheduler,
});

await scheduler.close({ mode: "cancel-pending" }).orThrow();
```

This replaces `ProbeFactory` with a resource named for what is actually shared:
the due-time scheduler. Every probe still owns its read function, snapshot,
freshness, and lifecycle.

## Proposed shape

```ts
export type ProbeCurrent<Value> =
  | Readonly<{ type: "empty" }>
  | Readonly<{
      type: "value";
      value: Value;
      isFresh: boolean;
      sampledAt: number;
      generation: number;
    }>;

export interface Probe<Value> {
  current(): ProbeCurrent<Value>;
  snapshot(): ProbeSnapshot<Value>;
  refresh(): LimitfulPromise<Value, ProbeError>;
  subscribe(listener: (event: ProbeEvent<Value>) => void): () => void;
  close(): LimitfulPromise<void, CloseError>;
}

export declare const createProbe: <Value>(
  read: (context: Readonly<{ signal: AbortSignal }>) => Awaitable<Value>,
  options: ProbeOptions,
) => Probe<Value>;
```

Absence is a discriminated union, not `null`. A failed refresh retains the last
successful value and updates failure/freshness metadata. Before the first
success, `current()` returns `{ type: "empty" }`.

## Scheduling

A standalone probe owns at most one timer and one active read. If a manual
refresh or timer becomes due while a read is active, requests coalesce into one
following refresh.

The shared scheduler stores each probe's next due time in one ordered structure,
arms one timer for the earliest due probe, and runs up to
`maxConcurrentRefreshes` promise-returning reads. It does not calculate a common
tick interval and does not poll.

Timer lateness marks a refresh late but does not replay every missed interval.
Closing aborts active read signals cooperatively and releases the scheduler
registration.

## Consumption by a controller

```ts
const policy = createDefaultOverclockPolicy({
  maximum: 30,
  safety: () => healthProbe.current(),
});
```

A controller reads the retained value synchronously. It never triggers or awaits
a remote probe in its admission path.
