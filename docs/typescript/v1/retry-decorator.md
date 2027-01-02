# Retries

`withRetry` repeats a function's failed calls.

```ts
const loadUser = withRetry(fetchUser);

const result = await loadUser({ userId: "42" }, { signal: request.signal });
if (result.ok) render(result.value);
else report(result.error);
```

It makes up to **three attempts** in total and waits **100 ms** before each
retry. The promise settles once, with the final result.

The language-neutral rules are in
[RetryDecorator](../../utilities/retry-decorator.md).

## With a controller

Wrap the function with the controller first, and with the retry second:

```ts
const controller = createRateController({ concurrency: 8 });

const loadUser = withRetry(controller.wrap(fetchUser));
```

Every attempt goes through the queue. Nothing holds a slot between attempts.

The other order is allowed too:

```ts
const controller = createRateController({ concurrency: 8 });

const loadUser = controller.wrapResult(withRetry(fetchUser));
```

It holds **one slot** for all attempts and the waits between them. Choose it only
if the whole sequence must count as one running job. A throughput limit then
counts only the first attempt.

If such a call is cancelled or runs out of time, its caller hears at once. The slot
stays taken until your function has really ended, so the limit holds. In a function
of your own around the retried one, pass the `signal` of the task on:

```ts
const controller = createRateController({ concurrency: 8 });
const loadUser = withRetry(fetchUser);

const loadName = controller.wrap(
  async (input: Readonly<{ userId: string }>, { signal }) =>
    (await loadUser(input, { signal }).orThrow()).name,
);
```

## Choose the attempts and the waits

```ts
const loadUser = withRetry(fetchUser, {
  attempts: 5,
  backoff: exponentialBackoffPolicy({
    base: milliseconds(100),
    max: seconds(5),
    jitter: true,
  }),
});
```

- `attempts` includes the first call. One means no retry.
- Use either `delay`, a fixed wait, or `backoff`. Both together throw.
- `exponentialBackoffPolicy` doubles the wait each time, up to `max`. Set
  `factor` for another growth.
- There is **no jitter** unless you ask for it. With `jitter: true`, each wait is
  a random part of the computed one. That keeps clients that failed together from
  retrying together.

## What is retried

Without `classify`, a failure of the **task** is retried: a throw, a rejection, or
an error that a `wrapResult` task returned. That includes a `TypeError`, because
`fetch` reports network failures that way.

Without a controller, a function reports failure by throwing, or by returning the
result of a controlled function. Any other object it returns is its value, also
`{ ok: false }`. Use `controller.wrapResult` for a function that returns those.

Decisions of **Limitful** are not retried:

- a full queue and other refusals, because retrying adds load to an overload
- a wait or an execution that took too long, because the work may have happened
- the `retry-exhausted` of a nested retry

The same holds if such an error comes from another controller or retry inside the
task.

A cancellation that the task caused itself is an ordinary failure. An example is a
call of another controlled function that the task gives up on with a timeout signal
of its own. It is retried for as long as the caller has not cancelled.

Give `classify` to decide yourself:

```ts
type FetchFailure =
  | Readonly<{ type: "http"; status: number; retryAfterMs?: number }>
  | Readonly<{ type: "network"; cause: unknown }>;

async function fetchProfile({
  userId,
}: Readonly<{ userId: string }>): Promise<Result<User, FetchFailure>> {
  const response = await fetch(`/users/${userId}`);
  return response.ok
    ? { ok: true, value: (await response.json()) as User }
    : { ok: false, error: { type: "http", status: response.status } };
}

const controller = createRateController({ concurrency: 8 });

const loadProfile = withRetry(controller.wrapResult(fetchProfile), {
  classify: (error) => {
    if (error.type === "queue-full") return { type: "overloaded" };
    if (error.type === "task-threw") return { type: "transient-failure" };
    if (error.type !== "task-failed") return { type: "ignore" };
    const failure = error.cause;
    if (failure.type === "network") return { type: "transient-failure" };
    return failure.status === 429
      ? { type: "throttled" }
      : { type: "caller-error" };
  },
  backoff: ({ attempt, error, random }) =>
    error.type === "task-failed" &&
    error.cause.type === "http" &&
    error.cause.retryAfterMs !== undefined
      ? milliseconds(error.cause.retryAfterMs)
      : exponentialBackoff({
          attempt,
          base: milliseconds(100),
          max: seconds(5),
          jitter: random,
        }),
});
```

`throttled`, `overloaded` and `transient-failure` are retried. `caller-error`,
`ignore`, `cancelled` and `success` are not.

`classify` can turn on retries for refusals and timeouts. It cannot do so for a
cancelled call, a closed controller or invalid call options. A closed controller and
invalid call options also end the retry when they come from another controller
inside the task, and so does a call that such a controller cancelled by closing.

## Errors

| Error | When |
| --- | --- |
| The failure itself | The first attempt failed and may not be retried |
| `retry-exhausted` | No attempts are left, or a later failure may not be retried. `errors` holds the error of every attempt |
| `cancelled` | The signal aborted, also during a wait. The `stage` is `executing` if an attempt ran before that wait |
| `controller-closed` | The function's controller was closed before or between the attempts |
| `invalid-call-options` | The options of the call were wrong |
| `deadline-unreachable`, `timed-out` | No attempt could start before the `startDeadline` |
| `retry-policy-threw` | `classify`, `backoff`, `random` or the clock threw or returned something unusable. `errors` holds the errors so far |

The `reason` of `retry-exhausted` is `no-attempts-left`, or `not-retryable` if a
later failure was not worth repeating. With `attempts: 1`, a failure that is worth
repeating gives `retry-exhausted` too, and any other failure comes as it is.

Some errors always end the retry: a cancelled call, a closed controller and invalid
call options. You get them as they are, also after other attempts have failed. They
have no `errors` list. If one of them came from inside the task, you get the
`task-threw` or `task-failed` that holds it. Use `onEvent` to see the earlier
failures.

## Options

| Option | Default | Meaning |
| --- | --- | --- |
| `attempts` | 3 | The most attempts, including the first |
| `delay` | 100 ms | A fixed wait before each retry |
| `backoff` | none | Computes each wait instead |
| `classify` | see [above](#what-is-retried) | Says what a failure means |
| `retryPriority` | `{ type: "none" }` | Where a retry goes in the controller's queue |
| `onEvent` | none | Receives `attempt-failed` after every failed attempt. A cancelled call, a closed controller and invalid call options are not announced, unless they failed inside the task |
| `onListenerError` | none | Receives errors thrown by `onEvent` |
| `random` | `Math.random` | The random source |
| `clock` | the system clock | The time source, for tests. It is not taken from the controller |

`retryPriority` is `none`, `full` (ahead of queued work, at priority 5) or
`{ type: "probabilistic", probability }`. It needs a function that a controller
has wrapped, without `shareJobBy`. Otherwise `withRetry` throws.

## Call options

A retried function takes the [call options](./controller.md#call-options) of the
function it wraps. Without a controller there is no queue, so only `id` and
`signal` are accepted.

A `startDeadline` counts until the task starts for the first time. Later attempts do
not have to meet it. Until then, all refused attempts and the waits between them
count:

- If the deadline passes while an attempt is in the queue, the call ends with
  `timed-out`. It is not retried, whatever `classify` says.
- If the next attempt would come after the deadline, the call ends at once with
  `deadline-unreachable`.

`map` works as it does for [any wrapped function](./controller.md#call-a-function-for-many-items).
Without a controller, nothing limits it and all items start at once.

<a id="deferred-retries-are-a-resource"></a>

## Retry in the background

`createDeferredRetryQueue` runs jobs in the background. Use it when the caller
does not wait for the result.

```ts
const retries = createDeferredRetryQueue(processWebhook, {
  attempts: 8,
  backoff: exponentialBackoffPolicy({ base: seconds(1), max: minutes(5) }),
  onFinished: ({ jobId, input, result }) => {
    if (!result.ok) saveFailedWebhook(jobId, input, result.error);
  },
});

const accepted = await retries.submit({ webhook });
if (!accepted.ok) report(accepted.error);

await retries.close().orThrow();
```

`submit()` reports only whether the queue **accepted** the job. The first attempt
starts at once. The result comes in three ways:

- `onFinished` receives every accepted job once, when it has ended for good.
- The accepted job has a `done` promise. It never rejects, and you can await it at
  any time, so you cannot miss a result.
- Subscribers receive a `retry-finished` event.

```ts
const retries = createDeferredRetryQueue(processWebhook);

const job = await retries.submit({ webhook }, { id: "hook-7" }).orThrow();
console.log(job.status);

const result = await job.done;
if (!result.ok) report(result.error);
```

`status` is always current: `running`, `waiting` (between two attempts),
`succeeded`, `failed` or `cancelled`.

**Jobs live in memory.** Unfinished jobs are lost when the process stops. The
queue also keeps no failed jobs. Save those that you need in `onFinished`. For
delivery across restarts, use a durable job system and call `withRetry` in its
worker.

The queue takes the options of `withRetry`, except `onEvent`, and these:

| Option | Default | Meaning |
| --- | --- | --- |
| `maxQueued` | 1024 | The most unfinished jobs, including running ones |
| `onFinished` | none | See above |
| `gracefulShutdownPeriod` | none | How long running attempts may go on after `close()` |

- A full queue refuses a job at once with `queue-full`. It does not wait, and it
  never drops an older job.
- `submit()` accepts only `id` and `signal`. The signal cancels the job.
- The queue does not limit how many attempts run at once. Pass it a function that
  a controller has wrapped.
- `subscribe()` also delivers `attempt-failed`. `snapshot()` counts running and
  waiting jobs and the totals.
- `close()` drains by default: it finishes every job, including its retries.
  `cancel-pending` cancels them. When a `gracefulShutdownPeriod` ends, everything
  left is cancelled. The period is only for functions that run: `cancel-pending`
  cancels an attempt that is still in the queue of a controller at once.
- If a `clock` of your own throws, waiting jobs fail with `retry-policy-threw`. A
  `gracefulShutdownPeriod` cannot be measured then, so closing goes on as if there
  were none, and `onListenerError` receives the error.
- `close()` waits until running functions have ended. With a controlled function,
  a cancelled task belongs to the controller. Close the controller too, to wait
  for that task.
