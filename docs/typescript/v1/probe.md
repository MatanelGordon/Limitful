# Probe

> **Not in the package yet.** This page describes the design.
> [TypeScript v1](./README.md) follows [Probe](../../utilities/probe.md), with the
> changes of [D-263](../../decisions.md#d-263-typescript-probe-has-retry-built-in)
> and [D-264](../../decisions.md#d-264-typescript-probe-behavior-timeouts-freshness-and-events).

`Probe<Value>` reads one asynchronous value periodically. It keeps the latest
successful value and knows how old it is. It works in browsers and in Node.js.

## Simple user: one probe

```ts
const probe = createProbe(({ signal }) => downstream.readHealth({ signal }), {
  every: seconds(5),
});

probe.current(); // { type: "empty" } until the first read succeeds

const result = await probe.refresh();
if (result.ok) use(result.value);
else report(result.error);
```

`current()` reads the stored value and never waits. `refresh()` returns a
[LimitfulPromise](./controller.md#results-and-promises), so
`await probe.refresh().orThrow()` gives you the value or throws.

Creation schedules the first refresh in a microtask, so you have the probe before
your function runs.

## Retry is built in

A refresh that fails is tried again, with the
[ordinary retry defaults](./retry-decorator.md): three attempts in total, 100 ms
apart. Exponential delay is available, but not the default.

If a whole round fails, the source counts as down. Each later round then makes
**one** attempt, until a read succeeds. Set `maxEvery` to also let the rounds slow
down while the source is down.

A failed refresh never removes the last successful value.

## Options

| Option | Default | Meaning |
| --- | --- | --- |
| `every` | **required** | The time between the end of one refresh and the next |
| `freshFor` | 3 x `every` | How long a value counts as fresh |
| `timeout` | `every` | The limit for a whole refresh round, with all its attempts |
| `attemptTimeout` | none | The limit for each attempt |
| `maxEvery` | none | Lets rounds slow down to this interval while the source is down |
| `scheduler` | a private one | Shares [one timer](#advanced-user-shared-due-time-scheduler) between probes |

The attempts, the delay and the classification of failures can be set as for
[`withRetry`](./retry-decorator.md#options).

## Events

| Event | When |
| --- | --- |
| `initialized` | The first value arrives. Once per probe |
| `updated` | Each later value arrives |
| `attempt-failed` | One attempt failed |
| `refresh-failed` | A whole round failed |
| `stale` | The value has become older than `freshFor` |
| `closed` | The probe is closed |

## In browsers and in Node.js

- In a browser, refreshing pauses while the tab is hidden. The probe reads again
  when the browser is back online.
- In Node.js, the timers do not keep the process alive.
- `close()` stops everything.

## Advanced user: shared due-time scheduler

```ts
const scheduler = createProbeScheduler({
  maxConcurrentRefreshes: 8,
  clock,
});

const database = createProbe(readDatabaseHealth, {
  every: seconds(5),
  scheduler,
});

const vendor = createProbe(readVendorQuota, {
  every: seconds(30),
  freshFor: minutes(2),
  scheduler,
});

await scheduler.close({ mode: "cancel-pending" }).orThrow();
```

The scheduler shares one timer and a limit on refreshes. Every probe still owns
its read function, value, freshness and lifecycle.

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

Absence is a discriminated union, not `null`.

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
  nominal: 20,
  safety: () => healthProbe.current(),
});
```

A controller reads the stored value synchronously. It never triggers or awaits a
remote probe in its admission path.
