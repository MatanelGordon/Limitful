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

With the system clock, time in which the computer slept counts for `isFresh` too. So
does setting the computer's time forward: it makes values old. Neither of the two
causes a `stale` event at that moment.

`current()` and `snapshot()` return the same object until something in it changes. In
React, you can therefore pass them on:
`useSyncExternalStore(health.subscribe, health.current)`.

## When it reads

- The first read starts right after you create the probe. A `refresh()` in the
  same step shares it.
- The next one starts `every` after the last one has **ended**. One probe never
  reads twice at the same time.
- `refresh()` does not wait for the interval. If a refresh waits for its read, it
  shares that one. Once the refresh has begun to read, it asks for one more after it.
  All callers share that one.
- Nothing is made up for. If the event loop was blocked for a minute, one read
  follows, not twelve.

`update({ every })` changes the interval while the probe runs. `freshFor` and
`timeout` follow if you left them to their defaults.

Every read runs in the [async context](./controller.md#request-context) in which the
probe was created, not in that of the request that asked for the value first. So
create probes outside of request handling, for example when your program starts. One
created inside a request keeps the context of that request for as long as it lives, and
every read runs in it.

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

- `timeout` limits a whole refresh: all attempts, the waits between them and a wait
  for a place in a [scheduler](#many-probes).
- `attemptTimeout` limits each attempt. An attempt that takes too long is repeated
  like a failed one, unless `classify` says otherwise.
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
| `timed-out`, stage `queue-wait` | `timeout` passed, most of it in line for a place in the [scheduler](#many-probes). Nothing was read |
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
| `historyCapacity` | 1 | How many values `snapshot().history` keeps. Meant for tens or hundreds |
| `scheduler` | none | See [many probes](#many-probes) |
| `clock` | the system clock | The time source, for tests. Not together with `scheduler` |
| `random` | `Math.random` | The random source |
| `onListenerError` | none | Receives errors thrown by listeners, and by `random` for `jitter` |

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
| `refresh-failed` | A whole refresh failed. If it only waited for a place, at most once per `every` |
| `stale` | The value is now as old as `freshFor` |
| `closed` | The probe has closed |

`snapshot()` has `state`, `current`, `history`, `lastAttemptAt`, `lastFailure` and
`isRefreshing`. A success clears `lastFailure`. `isRefreshing` is also true while a
refresh waits for a place in a [scheduler](#many-probes) or for its next attempt.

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
- At most `maxConcurrentRefreshes` reads run at once. The default, `Infinity`, is no
  limit. A probe that waits between two attempts does not count.
- Probes wait in line for a place, in the order in which they came due. Only a
  repeated attempt goes ahead.
- A read that timed out counts until your function has really ended. Pass the
  `signal` on, or one hung read can hold up the other probes.
- A probe that finds no place within its `timeout` reports `refresh-failed` and keeps
  its turn. While it goes on waiting, it repeats that at most once per `every`, and
  `lastFailure` keeps an earlier error of the source. A `refresh()` still ends in time.
- A refresh that lost more than half of its `timeout` in line does not count as a
  failure of its source.
- `close()` closes all its probes. `drain`, the default, first finishes running
  refreshes and those a caller waits for. `cancel-pending` cancels them. Both wait
  for every read to end.
- The `clock` belongs to the scheduler. Pass it to `createProbeScheduler`.

## In browsers and in Node.js

In a browser, a hidden tab does not refresh. If a refresh came due meanwhile, the
probe reads once when the tab is visible again. It also reads when the network is
back. The first read and your own `refresh()` calls run in a hidden tab too. With
`maxConcurrentRefreshes`, they are put off until the tab is visible if they find no
place within their `timeout`.

In Node.js, the timers of a probe do not keep the process alive. A server does, so
this matters only for a script with nothing else to do. If a read fails there, Node
exits during the wait for the next attempt, with code 13 if a top-level `await` was
waiting. Keep a timer running until you have the result:

```ts
const health = createProbe(({ signal }) => vendor.readHealth({ signal }), {
  every: seconds(5),
});

const keepAlive = setInterval(() => {}, 1_000);
const result = await health.refresh();
clearInterval(keepAlive);
if (result.ok) showHealth(result.value);
```

## Types

`createProbe` finds the types from your function. A helper around it can return
`Probe<T>`, and options can be shared as `ProbeOptions`:

```ts
const watch = <T>(read: (context: ProbeContext) => Promise<T>): Probe<T> =>
  createProbe(read, { every: seconds(5), attemptTimeout: seconds(1) });
```

Such a helper is for functions that return the value itself. If it should also take
the result of a [controlled call](./controller.md#results-and-promises), let it return
`Probe<ProbeValue<T>, ProbeFailure<T>>`. Otherwise its type promises a result where the
probe holds the value in it.

`Returned` is what your function returns, awaited:

| Type | Meaning |
| --- | --- |
| `Probe<Value, Failure>` | The probe |
| `ProbeContext` | What your function receives |
| `ProbeOptions<Failure>` | The options. Without `Failure`, for functions that are not controlled |
| `ProbeValue<Returned>` | The type of the stored value |
| `ProbeFailure<Returned>` | The errors of one attempt |
| `ProbeClosedError` | The `controller-closed` error of a closed probe |

## Close

`close()` stops refreshing, aborts a running read and resolves when that has ended.
The last value stays readable. `close({ signal })` lets you stop waiting, for example
if your function ignores its signal.

Never await `probe.close()` inside the read function. Each would wait for the other
forever.

## Use the value in a controller

A probe can be the safety signal of an
[adaptive limit](./adaptive-capacity-policy.md#add-a-safety-signal).
