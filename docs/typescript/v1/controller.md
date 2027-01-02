# Controllers

This page covers what all controllers share. The limit itself is on the page of
each controller: [rate](./rate-controller.md), [throughput](./throughput-controller.md),
[grouped](./grouped-rate-controller.md) and [dynamic](./dynamic-group-controller.md).
The language-neutral rules are in the
[controller contract](../../subsystems/controller-contract.md).

```ts
const controller = createRateController({ concurrency: 8 });

const read = controller.wrap(readRecord);
const write = controller.wrap(writeRecord);

const record = await read({ id: "a" }).orThrow();
await write(record).orThrow();
await controller.close().orThrow();
```

One controller owns one limit, one queue, one event stream and one shutdown.
Every function it wraps shares them.

## Results and promises

A call returns a native promise with one extra method, `orThrow()`. Await the
promise to inspect a result. Call `orThrow()` to get the value or an exception.

| Expression | Type | On failure |
| --- | --- | --- |
| `loadUser(input)` | `LimitfulPromise<User>` | Fulfills with a failed result |
| `await pending` | `LimitfulResult<User>` | `{ ok: false, error, orThrow }` |
| `result.orThrow()` | `User` | Throws `LimitfulException` |
| `pending.orThrow()` | `Promise<User>` | Returns a separate promise that rejects |

Here `pending` is the return value of `loadUser(input)`, and `result` is its
settled value. You can read both as often as you like. That never runs the task
again.

```ts
const controller = createRateController({ concurrency: 8 });
const loadUser = controller.wrap(fetchUser);

try {
  render(await loadUser({ userId: "42" }).orThrow());
} catch (error) {
  if (!(error instanceof LimitfulException)) throw error;
  report(error.error);
}
```

The exception holds the original error object in `error`. A catch variable is
`unknown`, so narrow it before you read fields of your own errors. The result
path keeps the full type.

Only the promise that Limitful returns has `orThrow()`. Promises made from it by
`.then()`, `Promise.all()` or an `async` function do not. Unwrap before you
combine calls:

<!-- dx: continues -->
```ts
const users = await Promise.all(
  ["1", "2"].map((userId) => loadUser({ userId }).orThrow()),
);
```

A function of your own that only forwards a call keeps `orThrow()` if it returns
the pending call and is not `async`:

<!-- dx: continues -->
```ts
const loadOwner = (team: Readonly<{ ownerId: string }>) =>
  loadUser({ userId: team.ownerId });

render(await loadOwner({ ownerId: "7" }).orThrow());
```

The types:

<!-- dx: reference -->
```ts
export type Result<T, E extends object> =
  | Readonly<{ ok: true; value: T }>
  | Readonly<{ ok: false; error: E }>;

export type LimitfulResult<T, E extends object = LimitfulError> = Result<T, E> &
  Readonly<{ orThrow(): T }>;

export type LimitfulPromise<T, E extends object = LimitfulError> = Promise<
  LimitfulResult<T, E>
> &
  Readonly<{ orThrow(): Promise<T> }>;
```

## Choosing a wrapper

- `wrap` treats whatever the function returns as the value. An API response that
  happens to have an `ok` field stays intact.
- `wrapResult` is for functions that return a `Result`. Use it also for a
  function that another controller or `withRetry` has wrapped.

```ts
type Missing = Readonly<{ type: "not-found"; id: string }>;

async function findUser({
  userId,
}: Readonly<{ userId: string }>): Promise<Result<User, Missing>> {
  const user = await repository.find(userId);
  return user
    ? { ok: true, value: user }
    : { ok: false, error: { type: "not-found", id: userId } };
}

const controller = createRateController({ concurrency: 8 });
const lookup = controller.wrapResult(findUser);

const result = await lookup({ userId: "42" });
if (result.ok) render(result.value);
else if (result.error.type === "task-failed") showMissing(result.error.cause.id);
else report(result.error);
```

An error your function returns arrives as `{ type: "task-failed", cause }`. Your
own error is in `cause`, so it can never be mistaken for one of Limitful's. If
the function throws or rejects, both wrappers report `task-threw`.

A wrapped function takes exactly one object. It may use a second parameter, the
task context, with the `jobId` and an `AbortSignal`:

```ts
const controller = createRateController({ concurrency: 8 });

const loadUser = controller.wrap(
  async ({ userId }: Readonly<{ userId: string }>, { signal }: TaskContext) =>
    fetchUser({ userId }, { signal }),
);
```

`wrap` and `wrapResult` take these options:

| Option | Meaning |
| --- | --- |
| `name` | Names the function in events |
| `deduplicateBy` | [Refuses a call](#refuse-duplicates) while one with the same key is queued |
| `shareJobBy` | [Shares one job](#share-one-job-between-equal-calls) between calls with the same key |

## Call options

```ts
const controller = createRateController({ concurrency: 8 });
const loadUser = controller.wrap(fetchUser);

const result = await loadUser(
  { userId: "42" },
  {
    id: "request-7",
    signal: request.signal,
    priority: 2,
    startDeadline: startWithin(milliseconds(250)),
  },
);
```

| Option | Meaning |
| --- | --- |
| `id` | Your label for the call in events and errors. It does not remove duplicates. Generated if you leave it out |
| `signal` | Cancels the call |
| `priority` | A whole number. Higher starts sooner. Values beyond -5 to 5 count as the nearest bound. Defaults to 0 |
| `startDeadline` | `startWithin(duration)`: start this soon after the call, or not at all |
| `cost` | Credits to spend. Only for [throughput limits](./throughput-controller.md) |

Calls with the same priority start in the order they came. Every eighth start
goes to the call that has waited longest, so a low priority still gets its turn.
With `synchronization`, the order is not exact, because several calls wait for an
answer at the same time.
With static groups, that also holds within each group.

A wrong option gives an `invalid-call-options` error. The job does not run.

## Call a function for many items

Every wrapped function has a `map` method. It returns one promise per item, in
input order.

```ts
const controller = createRateController({ concurrency: 8 });
const upload = controller.wrap(uploadFile, { name: "upload" });

const results = await Promise.all(
  upload.map(files, { signal: request.signal }),
);
for (const result of results) {
  if (!result.ok) report(result.error);
}
```

Each promise is the same `LimitfulPromise` a single call returns. One failed item
does not stop the others. For a promise that rejects on the first failure, call
`orThrow()` on each: `Promise.all(upload.map(files).map((it) => it.orThrow()))`.

- `map` accepts any iterable.
- It submits gradually and waits for queue room, even if the controller refuses
  single calls when full. One `map` call keeps at most 16 items in the queue, so
  that other callers still find room.
- When `signal` aborts, unfinished items settle as cancelled. Finished results
  stay.
- `priority` and `cost` apply to every item. `id` and `startDeadline` belong to
  one call, so `map` throws a `TypeError` for them.

## Queue and admission

A call starts at once if the limit allows it. Otherwise it goes into the queue.

| Option | Default | Meaning |
| --- | --- | --- |
| `maxQueued` | 1024. **Required** for each group of a [DynamicGroupController](./dynamic-group-controller.md#what-you-have-to-decide) | Calls that may wait in the queue |
| `overflow` | `{ type: "reject" }` | What happens when the queue is full |
| `queueWaitTimeout` | none | The longest wait in the queue |
| `executionTimeout` | none | The longest run of a task |

A full queue refuses the new call with `queue-full`. It never drops a queued one.
With `synchronization`, calls that the scope sends back can make the queue
[longer than `maxQueued`](./synchronization-provider.md#what-changes-for-a-controller).
To let callers wait for room instead:

```ts
const controller = createRateController({
  concurrency: 8,
  maxQueued: 100,
  overflow: {
    type: "wait",
    maxWaiting: 50,
    preAdmissionTimeout: seconds(1),
  },
});
```

`maxWaiting` is required. One more caller gets `waiting-room-full`. You can pass
`"unbounded"`, but then nothing limits the memory that waiting callers use, and
the controller reports a [warning](#warnings).

`preAdmissionTimeout` is the longest wait for room in the queue. When it passes, the
call fails with `timed-out` and the stage `pre-admission`. Without it, a caller waits
until there is room, its signal aborts or the controller closes. `queueWaitTimeout`
starts later, when the call enters the queue.

### Ask before you call

`canStartNow()` tells whether a call would start immediately. `estimateStart()`
says when.

```ts
const controller = createThroughputController({
  limit: 100,
  per: seconds(1),
  strategy: { type: "sliding-window" },
});

const estimate = controller.estimateStart({ cost: 10 });
if (estimate.type === "at") console.log(`in ${estimate.startsIn} ms`);
```

The estimate is `now`, `at` or `unknown`. It is `unknown` when time alone does
not decide, as in a rate controller, where a running task has to end first. It is
also `unknown` when the queue is full, when callers wait for room, and always with
[`synchronization`](./synchronization-provider.md#what-changes-for-a-controller).
Neither method reserves anything.

An `at` estimate also has a `basis`. It is `computed`: the time follows from the
limit and the queue as they are now. The type also allows `statistical`, for an
estimate from past run times. No controller returns that today.

## Duplicate calls

A wrapped function can have one of two policies for calls with equal keys. The
key is a string that you choose. Limitful never derives one from the input.

### Refuse duplicates

```ts
const controller = createRateController({ concurrency: 8 });

const createInvoice = controller.wrap(issueInvoice, {
  deduplicateBy: (input) => input.idempotencyKey,
});
```

A second call gets `already-queued` while the first is still **queued**. Once the
first has started, a new call is accepted.

This is not idempotency. It cannot tell whether an earlier call reached the other
service. Send your idempotency key to that service as well.

### Share one job between equal calls

```ts
const controller = createRateController({ concurrency: 8 });

const loadSettings = controller.wrap(fetchSettings, {
  shareJobBy: ({ tenantId }) => tenantId,
});
```

Calls with the same key share one queued or running job and its outcome, also if
that is a failure. Nothing is cached. The next call after the outcome starts a
new job. Use this for reads that many callers need at once.

- Each caller keeps its own `id`, `signal` and `startDeadline`. A caller that
  cancels or runs out of time leaves alone. The job ends only when the last
  caller has left.
- The job itself has the `id` of its first caller. Callers that join appear in
  [`call-coalesced`](./observability.md#controller-events) events. One of them
  leaving emits no event.
- `priority` and `cost` are refused, because the job belongs to several callers.

With both policies, equal keys collide only within one wrapped function, and on
grouped controllers only within one group. A key function that throws or returns
no string gives `invalid-call-options`.

## Error model

Runtime failures are values with a `type`:

<!-- dx: reference -->
```ts
export type LimitfulError =
  | Readonly<{ type: "queue-full"; jobId: string }>
  | Readonly<{ type: "waiting-room-full"; jobId: string }>
  | Readonly<{ type: "deadline-unreachable"; jobId: string }>
  | Readonly<{
      type: "timed-out";
      stage: "pre-admission" | "queue-wait" | "execution";
      jobId: string;
    }>
  | Readonly<{
      type: "cancelled";
      stage: "pre-admission" | "queued" | "executing";
      reason: "caller" | "shutdown";
      jobId: string;
    }>
  | Readonly<{ type: "already-queued"; jobId: string; key: string }>
  | Readonly<{ type: "invalid-call-options"; jobId: string; reason: string }>
  | Readonly<{ type: "controller-closed"; jobId: string }>
  | Readonly<{ type: "task-threw"; jobId: string; cause: unknown }>;

export type TaskFailed<E extends object> = Readonly<{
  type: "task-failed";
  cause: E;
}>;
```

- `stage` says how far the job got. A job that was never `executing` or in
  `execution` did not run. One that was has nearly always run, but
  [not for certain](#between-the-turn-and-the-task). `pre-admission` is the wait for
  room in the queue, and `queued` or `queue-wait` is the wait in it. A call whose
  signal had already aborted is also cancelled at `pre-admission`.
- `reason` says who cancelled: the caller's signal, or the controller closing.
- `deadline-unreachable` means that the start deadline certainly cannot be met.
  The call is then refused at once. A rate controller can know that only for a
  deadline of zero. A deadline that passes later gives `timed-out`.
- JavaScript can throw anything, so the `cause` of `task-threw` is `unknown`.

[Grouped](./grouped-rate-controller.md#calls-without-a-group) and
[dynamic](./dynamic-group-controller.md#errors) controllers add errors about the
group of a call.

Invalid configuration throws a `TypeError` or `RangeError` at creation instead.

The optional `@limitful/neverthrow` package converts between these results and
neverthrow's:

<!-- dx: later -->
```ts
import { asResultAsync } from "@limitful/neverthrow";
import { createRateController } from "limitful";

const controller = createRateController({ concurrency: 8 });
const loadUser = asResultAsync(controller.wrap(fetchUser));

const name = await loadUser({ userId: "42" })
  .map((user) => user.name)
  .unwrapOr("unknown");
```

`asResult` converts a settled result. `fromResult` lets `wrapResult` control a
function that returns a neverthrow result.

## Cancellation and execution timeout

| When | The caller | The work |
| --- | --- | --- |
| Before or in the queue | Gets its outcome at once | Never starts |
| The caller cancels a running task | Gets `cancelled` at once | Its signal aborts at once |
| `executionTimeout` passes | Gets `timed-out` at once | Its signal aborts at once |
| The controller closes | See [closing](#lifecycle) | See [closing](#lifecycle) |

Use the signal in your task, or the work goes on unseen. Either way the task
keeps its slot until it has really ended. Otherwise more work than the limit
could be running.

### Between the turn and the task

A call that had to wait gets its turn first: a slot, or its credits. Its task is
called one microtask later, in the [context of its own caller](#request-context).
The call counts as started from its turn on. If it ends in that short gap, its task
is **never called**, and you see:

| Where | What |
| --- | --- |
| The outcome | `cancelled` with stage `executing`, or `timed-out` with stage `execution` |
| Events | `job-started` and `job-finished`, as for any job. Also `slot-acquired` and `slot-released`, or `credits-spent` |
| `totals` | It counts in `started`, and in `cancelled` or `timedOut` |
| The slot | Is free again right away, also in a shared limit |
| Credits and quota | Stay spent |

So these two stages say that the work may have happened, not that it did. This errs
on the safe side: no limit is exceeded because of it.

It takes code that runs in exactly that microtask, for example an `abort()` or a
`close({ mode: "cancel-pending" })` right after an `adjustQuota()` that gave the call
its credits. A `timed-out` also takes code that blocks for longer than the
`executionTimeout`.

A call that need not wait has no such gap. Its task is called before the call
returns, unless you call from an event listener or from the synchronous part of
another task. It can therefore overtake the task of a call that had its turn just
before. But also without a wait, listeners of `job-started` run before the task. If one
of them ends the call, the table applies.

## Request context

A task runs in the async context of its own call, also if it had to wait. So a
request id in an [`AsyncLocalStorage`](https://nodejs.org/api/async_context.html),
or the trace of a library such as OpenTelemetry, stays with the right request.
There is nothing to configure.

- Every item of `map` runs in the context of the `map` call.
- A job shared with `shareJobBy` runs in the context of the call that started it, also
  if that caller has left and only later ones still wait.
- Every attempt of [`withRetry`](./retry-decorator.md) runs in the context of its call.
- A batch of an [accumulator](./async-accumulator.md#request-context) and a read of a
  [probe](./probe.md#when-it-reads) belong to no single caller. They run in the context
  in which the accumulator or the probe was created.
- Event listeners run in the context of whatever caused the event. Use `jobId` there.

## Lifecycle

```ts
const controller = createRateController({
  concurrency: 8,
  gracefulShutdownPeriod: seconds(10),
});

await controller.close({ mode: "drain" }).orThrow();
```

`close()` refuses new calls with `controller-closed` and resolves when all work
has ended. You can call it again safely.

| | `drain` (default) | `cancel-pending` |
| --- | --- | --- |
| Queued calls | Start as usual | Cancelled |
| Running tasks, no `gracefulShutdownPeriod` | Finish | Signals abort at once |
| Running tasks, with one | Signals abort when it ends | Signals abort when it ends |

- Without a period, a drain waits for as long as the work takes.
- When the period of a drain ends, calls that are still queued are cancelled too.
- Callers that wait for queue room, and `map` items that are not submitted yet,
  are cancelled in both modes.
- `cancel-pending` during a drain cancels what is still queued. The period that
  began with the drain keeps counting. Without one, running tasks abort at once.
  A drain after `cancel-pending` changes nothing.
- `gracefulShutdownPeriod` belongs to the controller and has no default.
- With `synchronization`, closing also waits until the scope has taken everything
  back, but at most two seconds after the last task.
- `close({ signal })` lets you stop waiting. You then get `close-cancelled`, and
  the controller goes on closing.

### Stop on a process signal

Limitful never listens for process signals, so it works the same in a browser. In
Node.js, your application decides what each signal does:

| Signal | Recommended |
| --- | --- |
| `SIGTERM`, from a deploy or a stop | Drain with a grace period |
| `SIGINT`, from Ctrl+C | Drain. A second press is `cancel-pending` |
| `SIGABRT` | Nothing. You cannot rely on it |

```ts
const controller = createRateController({
  concurrency: 8,
  gracefulShutdownPeriod: seconds(10),
});

async function stop(mode: "drain" | "cancel-pending") {
  await controller.close({ mode });
  process.exit();
}

let firstPress: number | undefined;
process.on("SIGTERM", () => void stop("drain"));
process.on("SIGINT", () => {
  firstPress ??= Date.now();
  // npm can pass one Ctrl+C on twice.
  const isSecond = Date.now() - firstPress >= 500;
  void stop(isSecond ? "cancel-pending" : "drain");
});
```

A handler replaces the default of Node.js, which is to exit. End the process
yourself, as `stop` does, after you have closed everything else, such as your server.

The grace period belongs to the controller, so here it also applies to `SIGINT`. Keep
it shorter than the time your platform waits before it kills the process.

The package [`@limitful/node`](../../../typescript/node/README.md) handles the
signals and ends the process for you. It has a `gracePeriod` of its own, which
covers all controllers and applies to `SIGTERM` only. So do not set
`gracefulShutdownPeriod` on the controllers you give it.

## Options every controller takes

Next to the [queue options](#queue-and-admission):

| Option | Default | Meaning |
| --- | --- | --- |
| `gracefulShutdownPeriod` | none | See [closing](#lifecycle) |
| `onWarning` | none | Receives each configuration [warning](#warnings) |
| `onListenerError` | none | Receives errors thrown by [event](./observability.md) listeners |
| `clock` | the system clock | The time source, for tests |
| `synchronization` | none | A scope that [shares the limit](./synchronization-provider.md) with other controllers or processes. On a dynamic group controller, each group has its own |

Rate and throughput controllers also take
[`adaptive`](./adaptive-capacity-policy.md), which moves the limit with the load.
`adaptive` and `synchronization` together are refused.

The `id` of a controller is generated. Its events carry it as `controllerId`, so you
can tell controllers apart that share a listener.

### Warnings

Some configurations work but probably do not do what you want. They do not
throw. Read `controller.warnings`, or pass `onWarning`:

```ts
const controller = createGroupedRateController({
  groups: { free: { concurrency: 50 }, paid: { concurrency: 50 } },
  groupBy: ({ plan }: Readonly<{ plan: "free" | "paid" }>) => plan,
  globalConcurrency: 20,
  onWarning: ({ code, message }) => console.warn(code, message),
});
```

| Code | Meaning |
| --- | --- |
| `unbounded-waiting` | `maxWaiting` is `"unbounded"` |
| `group-limit-above-global` | A group can never reach its limit, as here |

[Adaptive policies](./adaptive-capacity-policy.md#warnings) and
[accumulators](./async-accumulator.md#warnings) add their own.

### Test with your own clock

A `Clock` has `now()`, in milliseconds, and `setTimer(callback, delay)`, which
returns an object with `cancel()`. Pass one to control time in your tests. The
default clock never goes backwards, so a corrected system time cannot release
work early.

The task of a call that waited is called [a microtask after its
turn](#between-the-turn-and-the-task). So after your test has fired a timer, let it
`await` once before it looks at the task. The results of calls take a few microtasks
more. Await the calls themselves for those.

## Composition rule

Put the retry outside the controller:

```ts
const controller = createRateController({ concurrency: 8 });

const resilient = withRetry(controller.wrap(fetchUser));
```

Every attempt goes through the queue, and nothing holds a slot between attempts.

The other order works too, and Limitful does not warn about it:

```ts
const controller = createRateController({ concurrency: 8 });

const slotHolding = controller.wrapResult(withRetry(fetchUser));
```

Here one slot is held for all attempts and the waits between them. Choose it only
if the whole sequence must count as one running job. With a throughput limit, the
later attempts are not counted at all.
