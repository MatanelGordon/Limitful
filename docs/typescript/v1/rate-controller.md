# RateController

Runs at most `concurrency` tasks at the same time and queues the rest.

```ts
const controller = createRateController({ concurrency: 8 });

const loadUser = controller.wrap(({ userId }: Readonly<{ userId: string }>) =>
  repository.load(userId),
);

const result = await loadUser({ userId: "42" });
if (result.ok) render(result.value);
else report(result.error);
```

It limits running work, not calls per second. For that, use a
[ThroughputController](./throughput-controller.md).

[Controllers](./controller.md) explains results, call options, queues, timeouts
and shutdown. The language-neutral rules are in
[RateController](../../utilities/rate-controller.md).

## Share the limit

Thirty-two is the limit for `charge` and `refund` together.

```ts
const controller = createRateController({
  concurrency: 32,
  maxQueued: 2_000,
  overflow: { type: "wait", maxWaiting: 500 },
  queueWaitTimeout: seconds(2),
  executionTimeout: seconds(15),
});

const charge = controller.wrap(chargeCard, {
  name: "charge-card",
  deduplicateBy: (input) => input.idempotencyKey,
});
const refund = controller.wrap(refundCard, { name: "refund-card" });

const payments = await Promise.all([
  charge(
    { paymentId: "pay-1", idempotencyKey: "checkout-20" },
    { signal: request.signal, priority: 2 },
  ),
  refund({ paymentId: "pay-2" }),
]);
for (const payment of payments) {
  if (!payment.ok) report(payment.error);
}
```

`Promise.all` gives you both results, even if one call fails.

## Run a list

```ts
const controller = createRateController({ concurrency: 4 });
const upload = controller.wrap(uploadFile);

const results = await Promise.all(upload.map(files));
```

Four uploads run at a time. See [`map`](./controller.md#call-a-function-for-many-items).

## Options

| Option | Default | Meaning |
| --- | --- | --- |
| `concurrency` | **required** | The most tasks that may run at the same time. A whole number of at least 1 |
| `adaptive` | none | A policy that [moves the limit with the load](./adaptive-capacity-policy.md), never above `concurrency` |

Plus the [queue options](./controller.md#queue-and-admission) and the
[options every controller takes](./controller.md#options-every-controller-takes).

Every call counts as one. A `cost` does not compile, and in JavaScript it gives
`invalid-call-options`.

## When a slot is free again

A slot is free when the task's promise settles, not when its caller has an
outcome. A task that ignores its `AbortSignal` after a timeout therefore keeps
its slot. That is how the limit stays true.

The next queued call then starts by itself. The controller does not poll.

If a task does 100 ms of CPU work, every other task and timer waits for those
100 ms. Use a [worker pool](./parallel-workers.md#integrating-a-real-worker-pool)
for CPU work.

## Snapshot and events

```ts
const controller = createRateController({ concurrency: 8 });

const { concurrency, inFlight, queued, waitingForQueue } =
  controller.snapshot();
```

With an [adaptive policy](./adaptive-capacity-policy.md#see-what-it-does),
`effectiveConcurrency` is the limit in force now, and `adaptive` says why. Without
one, `effectiveConcurrency` equals `concurrency`.

`slot-acquired` and `slot-released` come in addition to the
[common events](./observability.md#controller-events). They follow the task, not
its caller.

## What it does not do

- It does not retry. Put [`withRetry`](./retry-decorator.md) around the wrapped
  function.
- It has no time window. Use a `ThroughputController`.
- It has no limits per group. Use a
  [GroupedRateController](./grouped-rate-controller.md). Separate controllers
  would add up their limits.
