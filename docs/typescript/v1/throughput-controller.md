# ThroughputController

> [TypeScript v1](./README.md) follows
> [ThroughputController](../../utilities/throughput-controller.md).

`ThroughputController` controls how much work may **start over time**. It does
not limit how many started promises remain unsettled; compose it with a
`RateController` when both properties are required.

## Simple user: starts per period

The strategy is explicit. There is no hidden fixed-window default.

```ts
const controller = createThroughputController({
  limit: 100,
  per: seconds(1),
  strategy: { type: "sliding-window" },
  maxQueued: 500,
});

const send = controller.wrap(({ message }: Readonly<{ message: Message }>) =>
  provider.send(message),
);

const receipt = await send({ message }).orThrow();
```

## Advanced user: cost, pacing, and shared functions

```ts
const controller = createThroughputController({
  limit: 10_000,
  per: minutes(1),
  strategy: {
    type: "token-bucket",
    capacity: 2_000,
    initialTokens: 1_000,
  },
  maxQueued: 20_000,
  minimumStartSpacing: milliseconds(2),
  smooth: true,
  queueWaitTimeout: seconds(30),
  synchronization: apiSynchronization.scope("vendor-api"),
});

const upload = controller.wrap(uploadAsset, { name: "upload-asset" });
const transform = controller.wrap(requestTransform, {
  name: "request-transform",
});

await upload(
  { asset },
  { cost: asset.estimatedCredits, signal: request.signal },
);
```

Both functions spend the same controller's credit budget. Cost is computed from
the `CallOptions` captured at submission and is spent once when launch commits.
It is never refunded because an external side effect may already have happened.

## Proposed shape

```ts
export type ThroughputStrategy =
  | Readonly<{ type: "fixed-window" }>
  | Readonly<{ type: "sliding-window" }>
  | Readonly<{
      type: "token-bucket";
      capacity: number;
      initialTokens?: number;
    }>;

export type Quota =
  | Readonly<{
      type: "manual";
      capacity: number;
      initialCredits: number;
    }>
  | Readonly<{
      type: "refill";
      capacity: number;
      initialCredits: number;
      credits: number;
      every: Duration;
    }>
  | Readonly<{
      type: "reset";
      capacity: number;
      credits: number;
      every: Duration;
    }>;

export type ThroughputControllerOptions = CommonControllerOptions &
  Readonly<{
    limit: number;
    per: Duration;
    strategy: ThroughputStrategy;
    minimumStartSpacing?: Duration;
    smooth?: boolean;
    quota?: Quota;
    adaptive?: AdaptiveCapacityPolicy;
  }>;

export interface ThroughputController extends Controller<
  ThroughputSnapshot,
  ThroughputEvent
> {
  readonly kind: "throughput-controller";
  update(next: ThroughputUpdate): LimitfulPromise<void, UpdateError>;
  adjustQuota(
    adjustment: QuotaAdjustment,
  ): LimitfulPromise<void, QuotaAdjustmentError>;
}

export declare const createThroughputController: (
  options: ThroughputControllerOptions,
) => ThroughputController;
```

Strategy options form a discriminated union. Token-bucket fields cannot be
supplied accidentally to a sliding-window controller. Invalid numeric values
throw at creation.

Quota is optional and independent from the selected throughput strategy. Manual,
refill, and reset are separate variants; when pacing and quota are both enabled,
the stricter gate wins. Refill/reset state advances lazily from elapsed time and
is capped at capacity.

## Scheduler design

One controller owns one event-driven scheduler:

- It keeps at most one timer for the earliest known eligibility, deadline, or
  quota boundary.
- Enqueue, cancellation, update, quota adjustment, and synchronization recovery
  wake the same loop.
- Refill/reset math is derived lazily from monotonic elapsed time. No repeating
  timer increments a counter while idle.
- Several immediately eligible jobs are committed in a bounded dispatch batch,
  then control returns to the event loop before continuing.
- There is never one timer, sleep, or worker per queued item.

If the event loop wakes late, work may start late but never early. Smooth pacing
uses the actual resume time as its new baseline; it does not replay missed ticks
as a catch-up burst.

## Queue, deadlines, and estimates

The shared bounded queue and wait-room behavior from
[controller.md](./controller.md#queue-and-admission) applies. Time-derived
eligibility allows this controller to return a computed estimate:

```ts
const estimate = controller.estimateStart({ cost: 10 });

switch (estimate.type) {
  case "now":
    break;
  case "at":
    console.log(estimate.startsIn);
    break;
  case "unknown":
    break;
}
```

The estimate is advisory and reserves nothing. A start deadline that is already
provably unreachable can fail at submission without occupying the queue.

## Concurrency warning

At 100 starts per second, calls that each take ten seconds can build toward
roughly 1,000 concurrent operations. A throughput configuration is not a memory
or connection bound.

The explicit functional composition is:

```ts
const concurrency = createRateController({
  concurrency: 32,
  maxQueued: 1_000,
});

const throughput = createThroughputController({
  limit: 100,
  per: seconds(1),
  strategy: { type: "sliding-window" },
  maxQueued: 1_000,
});

const callVendor = throughput.wrapResult(concurrency.wrap(rawVendorCall));
```

The inner call already returns a [LimitfulResult](./controller.md#results-and-promises).
`wrapResult` propagates its value or error without a second result layer.
This order avoids holding a concurrency slot while waiting for time permission,
but the inner concurrency queue can delay the ultimate function start. Reversing
the order produces the inverse trade-off. Exact atomic enforcement of both gates
requires a future composite admission protocol; ordinary function composition
must not pretend otherwise.

## Live update

Mutable public option objects are not retained. Advanced reconfiguration submits
one complete immutable update:

```ts
await controller.update({
  expectedGeneration: 4,
  limit: 200,
  per: seconds(1),
  strategy: { type: "token-bucket", capacity: 200 },
}).orThrow();
```

Validation happens before an atomic state swap. Increasing a rate creates no
retroactive credits; lowering a queue bound drops no accepted job; a committed
start is never revoked. Distributed updates use an epoch so a stale process
cannot increase capacity.

## Snapshot and events

Snapshots add current strategy, credit state, next eligibility, committed
starts, effective limit, and configuration generation. Events add
`credits-spent`, `eligibility-delayed`, `quota-adjusted`, and
`configuration-updated`. Raw user input is not included.

## Composition with retries

```ts
const resilient = withRetry(callVendor, {
  attempts: 3,
  delay: milliseconds(100),
});
```

The `callVendor` above already includes both controllers. Every attempt spends its own throughput cost and re-enters normal admission.
Putting retry inside `wrap` would let later attempts bypass the time gate.
