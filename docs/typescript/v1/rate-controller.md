# RateController

> [TypeScript v1](./README.md) follows
> [RateController](../../utilities/rate-controller.md).

`RateController` bounds the number of unsettled asynchronous operations. The
name is retained for consistency with the C# API, even though JavaScript users
may initially read "rate" as "requests per second." Time-based starts belong to
[`ThroughputController`](./throughput-controller.md).

## Simple user: one function

```ts
type LoadUserInput = Readonly<{ userId: string }>;

const controller = createRateController({
  concurrency: 8,
  maxQueued: 100,
});

const loadUser = controller.wrap(({ userId }: LoadUserInput) =>
  repository.load(userId),
);

const result = await loadUser({ userId: "user-42" });

if (result.ok) {
  render(result.value);
} else {
  report(result.error);
}
```

Each call submits one operation. At most eight tasks run at once. Waiting
callers can still have pending promises. Each is a
[LimitfulPromise](./controller.md#results-and-promises). Choose the throwing
form at the call site if you prefer exceptions.

```ts
const user = await loadUser({ userId: "user-42" }).orThrow();
```

## Advanced user: shared concurrency

```ts
const controller = createRateController({
  concurrency: 32,
  maxQueued: 2_000,
  overflow: { type: "wait", maxWaiting: 500 },
  queueWaitTimeout: seconds(2),
  executionTimeout: seconds(15),
  clock,
  synchronization: paymentsSynchronization.scope("payments"),
});

const charge = controller.wrap(chargeCard, {
  name: "charge-card",
  deduplicateBy: (input) => input.idempotencyKey,
});

const refund = controller.wrap(refundCard, {
  name: "refund-card",
});

const unsubscribe = controller.subscribe((event) => telemetry.accept(event));

const payments = await Promise.all([
  charge(
    { paymentId: "pay-1", idempotencyKey: "checkout-20" },
    { signal: request.signal, priority: 2 },
  ),
  refund({ paymentId: "pay-2" }),
]);

unsubscribe();
await controller.close({ mode: "drain" }).orThrow();

for (const payment of payments) {
  if (!payment.ok) report(payment.error);
}
```

`Promise.all` collects both results even if a task fails. Call
`payment.orThrow()` to unwrap an individual result after settlement.
Thirty-two is the combined ceiling across `charge` and `refund`, not a ceiling
per wrapper.

## Proposed shape

```ts
export type RateControllerOptions = CommonControllerOptions &
  Readonly<{
    concurrency: number;
    adaptive?: AdaptiveCapacityPolicy;
  }>;

export interface RateController extends Controller<
  RateControllerSnapshot,
  RateControllerEvent
> {
  readonly kind: "rate-controller";
}

export declare const createRateController: (
  options: RateControllerOptions,
) => RateController;
```

`concurrency` and `maxQueued` are finite positive integers validated by the
creator. `cost` is not meaningful here and a call that supplies it fails with
`invalid-call-options`; weighted concurrency stays deferred.

## Event-loop scheduling

The controller does not create workers. Its scheduler is a short state machine:

1. A call starts immediately when `inFlight < concurrency` and all other gates
   grant it.
2. Otherwise it enters the bounded queue or follows the overflow policy.
3. The task is invoked outside the queue transition.
4. Its promise's terminal handler releases the slot and schedules one drain
   microtask.
5. That drain starts eligible queued work until the ceiling is reached again.

There is no sampling interval, queue poll, sleeping worker, or timer in the
ordinary path. Room is announced by the transition that created the room.

Promise concurrency helps asynchronous I/O overlap. If a task performs 100 ms of
synchronous CPU work before its first `await`, it blocks every other task and all
controller timers for those 100 ms. Use a worker pool for CPU execution.

The C# worker-count sampler has no TypeScript counterpart in this draft. A second
"worker count" below the concurrency ceiling would only add scheduling state on
the same event loop. An adaptive policy may lower the controller's effective
start ceiling, but it can never raise it above `concurrency`.

## Pending items

Pending calls are private immutable job envelopes held by a deque. Each envelope
stores its sequence, stable job ID, captured deadlines, wrapper identity,
priority band, deduplication key, and resolve function. It does not store a
started promise.

Cancellation and timeout may use tombstones rather than arbitrary middle-of-
deque deletion. Every envelope is revalidated before start, so a tombstoned call
is guaranteed never to execute. Maintained counters make `snapshot()` O(1)
without exposing the queue.

## Waiting for queue room

By default, a full queue returns a failed result with type `queue-full` immediately.

```ts
const controller = createRateController({
  concurrency: 8,
  maxQueued: 100,
  overflow: { type: "reject" },
});
```

Advanced wait mode is still event-driven:

```ts
const controller = createRateController({
  concurrency: 8,
  maxQueued: 100,
  overflow: { type: "wait", maxWaiting: 50 },
});
```

A full queue registers at most `maxWaiting` pending admission continuations.
When dequeueing frees a position, the controller wakes an eligible waiter. No
sampling is needed. Abort, timeout, or close removes the waiter and settles it
once.

## Cancellation and timeouts

```ts
const result = await loadUser(
  { userId: "user-42" },
  {
    signal: request.signal,
    startDeadline: startWithin(milliseconds(250)),
  },
);
```

- A queued cancellation removes/tombstones the job; it never starts later.
- When execution begins, the task receives a combined `AbortSignal` through its
  second context parameter.
- Execution timeout or cancellation may settle the caller before the task stops.
- The slot remains occupied until the physical task promise settles. This is
  what keeps the ceiling honest when code ignores abort.

## Deduplication versus idempotency

```ts
const updateUser = controller.wrap(writeUser, {
  deduplicateBy: (input) => `${input.tenantId}:${input.requestId}`,
});
```

The callback is the hashing/key seam: users select the stable fields and return
a string. The library never guesses an object hash. The first version rejects a
new job when the same key is already queued; it does not attach to the previous
promise and does not cover completed work.

For an external side effect, send the same idempotency key downstream. Queue
deduplication alone cannot resolve the classic "request committed but reply was
lost" case.

## Snapshot and events

```ts
const snapshot = controller.snapshot();

snapshot.inFlight;
snapshot.queued;
snapshot.waitingForQueue;
snapshot.concurrency;
```

Rate-specific events add `slot-acquired`, `slot-released`, and
`effective-concurrency-changed` to the common controller union. Subscriptions
are per controller, so they naturally aggregate every wrapped function sharing
the limit. See [observability.md](./observability.md).

## Deliberate boundaries

- No retry option: compose [`withRetry`](./retry-decorator.md) outside.
- No time window: use `ThroughputController`.
- No worker-count or worker-sampling API.
- No independent per-group controllers under an accidental summed ceiling: use
  `GroupedRateController` or `DynamicGroupController` with a global ceiling.
- No actual threads or parallel CPU execution.
