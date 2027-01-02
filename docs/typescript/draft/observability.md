# Observability — TypeScript-native draft

> Competing draft; see [README.md](./README.md). Canonical behavior remains in
> [observability.md](../../subsystems/observability.md).

Every stateful utility exposes two dependency-free surfaces:

- `snapshot()` returns an immutable point-in-time value.
- `subscribe(listener)` receives a readonly discriminated event union and
  returns an idempotent unsubscribe function.

The core does not depend on Node's `EventEmitter`, a logger, OpenTelemetry, or a
reactive-stream library.

## Simple metric collection

```ts
const controller = createRateController({
  concurrency: 8,
  maxQueued: 100,
});

const unsubscribe = controller.subscribe((event) => {
  switch (event.type) {
    case "job-started":
      metrics.increment("limitful.jobs.started");
      return;
    case "job-finished":
      metrics.observe("limitful.job.duration", event.durationMs);
      return;
    case "job-rejected":
      metrics.increment("limitful.jobs.rejected", { reason: event.reason });
      return;
    default:
      return assertNever(event);
  }
});
```

## Shared event envelope

```ts
type ControllerEvent =
  | Readonly<{
      type: "job-queued";
      controllerId: string;
      taskName?: string;
      jobId: string;
      queueDepth: number;
      occurredAt: number;
    }>
  | Readonly<{
      type: "job-started";
      controllerId: string;
      taskName?: string;
      jobId: string;
      queuedForMs: number;
      occurredAt: number;
    }>
  | Readonly<{
      type: "job-finished";
      controllerId: string;
      taskName?: string;
      jobId: string;
      outcome: "succeeded" | "failed" | "cancelled" | "timed-out";
      durationMs: number;
      occurredAt: number;
    }>
  | Readonly<{
      type: "job-rejected";
      controllerId: string;
      taskName?: string;
      jobId: string;
      reason: "queue-full" | "waiting-room-full" | "deadline-unreachable";
      occurredAt: number;
    }>
  | Readonly<{
      type: "controller-state-changed";
      controllerId: string;
      from: ControllerState;
      to: ControllerState;
      occurredAt: number;
    }>;
```

Concrete utilities extend this union with bounded, utility-specific variants.
Event types and reason values are string unions, not numeric enums.

## Delivery contract

- Scheduler state is committed before an event is delivered.
- Listener code never runs inside a scheduling critical section.
- A listener that throws cannot alter the task outcome or stop the controller.
- Events from one controller are observed in commit order. Delivery across
  different controllers has no global order.
- With no subscribers, no rich event payload is allocated on the hot path beyond
  counters already required for snapshots.
- The library never logs automatically.

The implementation should report listener failures to an optional
`onListenerError` hook. Silently rethrowing on a later tick would turn telemetry
code into an application crash.

## Snapshot example

```ts
type RateControllerSnapshot = Readonly<{
  state: "running" | "draining" | "cancelling" | "closed";
  concurrency: number;
  inFlight: number;
  queued: number;
  waitingForQueue: number;
  totals: Readonly<{
    accepted: number;
    started: number;
    succeeded: number;
    failed: number;
    rejected: number;
    cancelled: number;
    timedOut: number;
  }>;
  synchronization: SynchronizationSnapshot;
}>;
```

Snapshots contain no mutable arrays, task inputs, error objects, or controller
internals. High-cardinality identifiers belong in raw events and are excluded
from metric dimensions by default.

## OpenTelemetry adapter

```ts
import { instrumentController } from "@limitful/opentelemetry";

const stopInstrumentation = instrumentController(controller, {
  meter,
  tracer,
  attributes: { component: "payments" },
  allowTaskNames: ["charge-card", "refund-charge"],
});
```

The adapter consumes public events and snapshots. Removing it changes no queue,
timer, cancellation, or retry behavior. User-function spans remain the dominant
trace; targeted library spans cover admission wait, batch formation, and retry
backoff only.
