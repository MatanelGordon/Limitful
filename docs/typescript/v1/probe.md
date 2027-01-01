# Probe

Reads a value again and again, and keeps the last good one.

```ts
const health = createProbe(({ signal }) => vendor.readHealth({ signal }), {
  every: seconds(5),
});

const first = await health.refresh();
if (first.ok) showHealth(first.value);
else report(first.error);

const latest = health.current();
if (latest.type === "value" && latest.isFresh) showHealth(latest.value);
```

`current()` returns the stored value. It never reads, waits or throws, so you can
call it as often as you like. `refresh()` reads now and returns a
[`LimitfulPromise`](./controller.md#results-and-promises).

The language-neutral rules are in [Probe](../../utilities/probe.md).

## The stored value

Before the first successful read, `current()` is `{ type: "empty" }`. After it,
you get:

| Field | Meaning |
| --- | --- |
| `value` | What the last successful read returned |
| `isFresh` | False once the value is as old as `freshFor` |
| `sampledAt` | When that read ended, in the milliseconds of the probe's clock |
| `generation` | 1 for the first value, and one higher for each later one |

A failed read never removes the last good value. Look at `isFresh` if an old value
is a problem.

## When it reads

- The first read starts right after you create the probe. A `refresh()` in the
  same step shares it.
- The next one starts `every` after the last one has **ended**. One probe never
  reads twice at the same time.
- `refresh()` does not wait for the interval. While a refresh is running, it asks
  for one more after it. All callers share that one.
- Nothing is made up for. If the event loop was blocked for a minute, one read
  follows, not twelve.

`update({ every })` changes the interval while the probe runs. `freshFor` and
`timeout` follow if you left them to their defaults.

## Retries and timeouts

A refresh makes up to **three attempts**, **100 ms** apart, as
[`withRetry`](./retry-decorator.md) does. You can change that:

```ts
const quota = createProbe(readVendorQuota, {
  every: seconds(30),
  timeout: seconds(20),
  attemptTimeout: seconds(3),
  backoff: exponentialBackoffPolicy({
    base: milliseconds(200),
    max: seconds(5),
  }),
  maxEvery: minutes(10),
  jitter: 0.2,
});
```

- `timeout` limits a whole refresh, with all attempts and waits. `attemptTimeout`
  limits each attempt. An attempt that takes too long is repeated like a failed
  one.
- After a refresh has failed, the source counts as down. Each later refresh then
  makes **one** attempt, until a read succeeds.
- `maxEvery` also slows the refreshes down while the source is down. The interval
  doubles with each further failed refresh, up to `maxEvery`.
- `jitter: 0.2` makes each interval up to 20% longer at random. It keeps many
  processes from reading at the same moment.

Pass the `signal` on. If your function ignores it, the refresh still ends on time,
but the next read waits until your function has really ended.

Your function may return the result of a
[controlled call](./controller.md#results-and-promises). The probe then stores its
value, and a failed result is a failed attempt. If the controller itself refused
the call, the attempt is not repeated unless `classify` says so.

## Errors

`refresh()` fails with one of these:

| Error | When |
| --- | --- |
| `retry-exhausted` | No attempt succeeded. `errors` holds the error of each |
| `timed-out`, stage `refresh` | `timeout` passed. `errors` holds the attempts that ended before |
| The failure itself | The first attempt failed and may not be repeated |
| `retry-policy-threw` | `classify` or `backoff` threw or returned something unusable |
| `cancelled` | The probe was closed |
| `controller-closed` | The probe had been closed before |

An attempt fails with `task-threw`, or with `timed-out` and the stage `attempt`.

Nobody has to call `refresh()` to hear about failures. Use the
[events](#events-and-snapshot).

## Options

| Option | Default | Meaning |
| --- | --- | --- |
| `every` | **required** | The wait between the end of one refresh and the start of the next |
| `freshFor` | 3 x `every` | How long a value counts as fresh |
| `timeout` | `every` | The most time for one refresh |
| `attemptTimeout` | none | The most time for one attempt. Not above `timeout` |
| `attempts` | 3 | The most attempts per refresh, including the first |
| `delay` | 100 ms | A fixed wait between attempts |
| `backoff` | none | Computes each wait instead |
| `classify` | as for [`withRetry`](./retry-decorator.md#what-is-retried), and a timed-out attempt is repeated | Says what a failure means |
| `maxEvery` | none | The longest interval while the source is down |
| `jitter` | 0 | The random share added to an interval, from 0 to 1 |
| `historyCapacity` | 1 | How many values `snapshot().history` keeps |
| `scheduler` | none | See [many probes](#many-probes) |
| `clock` | the system clock | The time source, for tests. Not together with `scheduler` |
| `random` | `Math.random` | The random source |
| `onListenerError` | none | Receives errors thrown by listeners and by `random` |

## Events and snapshot

```ts
const health = createProbe(({ signal }) => vendor.readHealth({ signal }), {
  every: seconds(5),
});

health.subscribe((event) => {
  if (event.type === "initialized") showHealth(event.value);
  if (event.type === "refresh-failed") report(event.error);
});
```

| Event | When |
| --- | --- |
| `initialized` | The first value arrived. Once per probe |
| `updated` | A later value arrived, also if it is the same |
| `attempt-failed` | One attempt failed. `nextDelay` is the wait before the next one |
| `refresh-failed` | A whole refresh failed |
| `stale` | The value is now as old as `freshFor` |
| `closed` | The probe has closed |

`snapshot()` has `state`, `current`, `history`, `lastAttemptAt`, `lastFailure` and
`isRefreshing`. A success clears `lastFailure`.

## Many probes

A scheduler gives several probes one timer and one limit on reads.

```ts
const scheduler = createProbeScheduler({ maxConcurrentRefreshes: 8 });

const database = createProbe(readDatabaseHealth, {
  every: seconds(5),
  scheduler,
});
const quota = createProbe(readVendorQuota, { every: seconds(30), scheduler });

await scheduler.close().orThrow();
```

- Each probe keeps its own interval, value and events.
- At most `maxConcurrentRefreshes` reads run at once. Without it there is no
  limit. A probe that waits between two attempts does not count.
- `close()` closes all its probes. `drain`, the default, first finishes running
  refreshes and those a caller waits for. `cancel-pending` cancels them.
- The `clock` belongs to the scheduler. Pass it to `createProbeScheduler`.

## In browsers and in Node.js

In a browser, a hidden tab does not refresh. If a refresh came due meanwhile, the
probe reads once when the tab is visible again. It also reads when the network is
back. The first read and your own `refresh()` calls run in a hidden tab too.

In Node.js, the timers of a probe do not keep the process alive. A script that
only awaits `probe.refresh()` can therefore end during the wait before a retry.

## Close

`close()` stops refreshing, aborts a running read and resolves when that has ended.
The last value stays readable. `close({ signal })` lets you stop waiting.

## Use the value in a controller

A probe can be the safety signal of an
[adaptive limit](./adaptive-capacity-policy.md#add-a-safety-signal).
