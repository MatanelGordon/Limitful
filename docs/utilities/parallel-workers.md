# ParallelWorkers

**Responsibility.** Run a recurring task across a dynamically adjusted number of
concurrent workers, where the desired worker count comes from a user-supplied
sampling function.

`ParallelWorkers` is a core primitive. `RateController` and the accumulators are
both built on it.

- [Scope](#scope)
- [Public behavior](#public-behavior)
- [TypeScript availability](#typescript-availability)
- [Worker lifecycle](#worker-lifecycle)
- [Sampling and scaling](#sampling-and-scaling)
- [Defaults](#defaults)
- [Advanced options](#advanced-options)
- [Lifecycle, cancellation, and timeouts](#lifecycle-cancellation-and-timeouts)
- [Composition](#composition)
- [Invariants](#invariants)
- [Events and metrics](#events-and-metrics)
- [Test coverage](#test-coverage)
- [Open items](#open-items)

## Scope

| Owns | Does not own |
| --- | --- |
| Worker creation, drain, and teardown | Queue capacity or overflow policy |
| The sampled desired worker count and clamping | Global concurrency ceilings — the owner clamps ([INV-4](../architecture.md#invariants)) |
| Scaling delta per sampling interval | What the work is |
| Repeated function invocation across workers | Retries ([retry-decorator.md](./retry-decorator.md)) |
| Per-invocation error reporting | Worker-loop supervision or replacement |

It is useful on its own for maximizing CPU utilization and throughput in
high-concurrency environments, not only as an internal building block.

## Public behavior

> Illustrative pseudocode. Each binding uses its own language conventions.

```text
workers = parallelWorkers({
  work: async ctx => { await synchronizeInventory(ctx); await delay(seconds(30)) },
  minWorkers: 1,
  maxWorkers: 16,
  sample: ctx => ctx.backlog > 1000 ? 16 : 4,
  sampleInterval: seconds(5),
})
```

Each worker repeatedly calls the same function. The operation itself owns any
pacing and any input acquisition it needs. `ParallelWorkers` does not accept
items one at a time, correlate per-item results, or own an admission queue; those
are controller responsibilities.

## TypeScript availability

`ParallelWorkers` is intentionally absent from the TypeScript binding
([D-216](../decisions.md#d-216-typescript-does-not-expose-parallelworkers)). An
ordinary function running in one JavaScript runtime can overlap asynchronous
work, but it does not provide the genuinely parallel scheduled execution this
utility represents. Node worker threads and browser Web Workers require a
separate environment and transport design, which is not part of the core
TypeScript package.

TypeScript callers that need to bound concurrent function calls use
[`RateController`](./rate-controller.md). A TypeScript implementation may reuse
private scheduling machinery without exporting `ParallelWorkers`.

## Worker lifecycle

A worker moves through explicit states. There is no transition back from
`Dead` — **a worker marked dead is never revived**
([D-022](../decisions.md#d-022-workers-drain-gracefully-and-are-never-revived),
[INV-8](../architecture.md#invariants)). If capacity is needed again, a *fresh*
worker is started. Kill and recreate, never resurrect — this keeps the state
machine simple.

```mermaid
stateDiagram-v2
  [*] --> Starting: scale up decision
  Starting --> Idle: OnWorkerStart emitted
  Idle --> Working: invoke work function
  Working --> Idle: OnTaskComplete emitted
  Working --> Faulted: invocation threw

  Faulted --> Idle: failure isolated, worker keeps looping

  Idle --> Draining: scale down decision
  Working --> Draining: scale down decision

  state Draining {
    [*] --> StopRepeating
    StopRepeating --> FinishCurrent: never cancelled mid-invocation
    FinishCurrent --> [*]
  }

  Draining --> Dead: OnWorkerStop emitted
  Dead --> [*]

  note right of Draining
    Patience: a retiring worker stops making
    new invocations, finishes its current call,
    and only then disappears
  end note
  note right of Dead
    Terminal. Capacity returns only by
    starting a fresh worker - INV-8
  end note
```

**Patience with dying workers** is a hard rule: a worker selected for removal
does not begin another invocation, finishes the call in progress, and only then
disappears. It is never cancelled mid-work.

**Invocation failure is isolated:** the worker catches it, emits the error event,
and continues looping ([INV-12](../architecture.md#invariants)). A worker loop is
an internal protected `try`/`catch`/`finally` mechanism and is not expected to
escape or die. Consequently Parallel Workers exposes no worker-supervision,
replacement, backoff, or stop-on-worker-failure API ([D-176](../decisions.md#d-176-parallelworkers-does-not-model-worker-loop-failure)).

Outcome classification remains separate from invocation handling: for example, a
downstream `429` may guide an adaptive policy without terminating a worker.

## Sampling and scaling

The number of active workers is decided by a **user-supplied sampling function**
evaluated on a configurable interval
([D-020](../decisions.md#d-020-worker-count-comes-from-a-user-sampling-function)).
The function receives a context of metrics and data and returns the desired number
of active workers at that moment.

Only a valid completed sample may change the worker count
([D-183](../decisions.md#d-183-invalid-missing-failed-or-timed-out-samples-hold-worker-count)):

- an absent or invalid value is discarded;
- a thrown error is discarded and emits the ordinary error event;
- a timed-out sample is discarded; and
- in every case the current worker count holds until a later valid sample.

The sampler timeout defaults to the sampling interval. A new sample never starts
while a previous sample is still running, including a sample awaiting timeout.

When a sampler is configured, it runs **immediately when the worker pool first
starts** by default, before the first sampling interval elapses
([D-170](../decisions.md#d-170-parallelworkers-makes-startup-sampling-configurable)).
Callers may instead defer the first sample until after one full interval. The
recurring schedule begins from the initial evaluation in either mode.

```mermaid
flowchart LR
  TICK["Sampling interval elapses"] --> CTX["Build context: metrics, errors, current count"]
  CTX --> FN["Call the user sampling function"]
  FN --> DESIRED["Desired worker count"]
  DESIRED --> CLAMP["Clamp to min, max, and the owner's ceiling"]
  CLAMP --> DELTA["Limit the change to the scaling delta"]
  DELTA --> CMP{"Compare with current count"}
  CMP -->|"more needed"| UP["Start fresh workers"]
  CMP -->|"fewer needed"| DOWN["Mark workers for graceful drain"]
  CMP -->|"equal"| NOOP["No change"]
  UP --> EV["Emit worker-count change"]
  DOWN --> EV
```

**Scaling cap.** By default the worker count changes by **one at a time per
sample** — analogous to Kubernetes scaling pods one at a time. The user may
optionally define a **max delta**: the maximum number of worker changes, adding
or retiring, allowed per sampling interval
([D-021](../decisions.md#d-021-worker-count-changes-by-one-per-sample-by-default)).

**Clamping is the owner's job.** When `ParallelWorkers` runs inside
`RateController`, the sampled count is clamped so that total allowed in-flight
work never exceeds `N`
([D-002](../decisions.md#d-002-n-is-the-hard-global-in-flight-ceiling)). The
sampler divides a fixed budget; it never enlarges it.

**Sampling pauses during a resize.** While a scale-up or graceful scale-down is
still transitioning the worker count, scheduled sampling ticks are skipped rather
than evaluated or queued ([D-171](../decisions.md#d-171-parallelworkers-skips-sampling-during-worker-count-transitions)). Once the
transition settles, the next regular tick may sample again. This prevents
overlapping decisions from acting on a count that has not yet become real.

## Defaults

| Option | Default | Notes |
| --- | --- | --- |
| `work` | **Required** | The loop body |
| Min workers | 1 | The pool never scales itself to zero ([D-172](../decisions.md#d-172-parallelworkers-defaults-to-one-minimum-worker)) |
| Max workers | **Required** | Finite explicit bound; never inferred from CPU capacity ([D-173](../decisions.md#d-173-parallelworkers-requires-an-explicit-maximum-worker-count)) |
| Sampling function | A fixed count | Absent a sampler, the count does not change |
| Sampling interval | 1 second | Used when a sampler is supplied; configurable ([D-174](../decisions.md#d-174-parallelworkers-defaults-sampling-to-one-second)) |
| Sampler timeout | Sampling interval | A timed-out sample holds the current count |
| Startup sampling | Immediate | May be deferred until after the first full interval |
| Scaling delta | 1 per sample | ([D-021](../decisions.md#d-021-worker-count-changes-by-one-per-sample-by-default)) |
| Clock | System clock | Injectable ([D-103](../decisions.md#d-103-the-clock-is-public-api)) |
| Synchronization provider | None | In-process by default; opt in for cross-instance membership/allocation ([SynchronizationProvider](./synchronization-provider.md)) |

## Advanced options

| Option | Shape | Effect |
| --- | --- | --- |
| Sampling function | `ctx -> number` | Dynamic worker count from live metrics |
| Sampling interval | duration | Evaluation frequency |
| Sampler timeout | duration | Bounds one sampler evaluation; evaluations never overlap |
| Startup sampling | immediate or deferred | Whether the sampler runs at first start or after the first full interval |
| Max scaling delta | number | More than one change per interval |
| Min / max workers | numbers | Hard bounds around the sampled value |
| Event handlers | callbacks | `OnWorkerStart`, `OnWorkerStop`, `OnWorkerError`, `OnTaskComplete`, worker-count change |
| Clock / scheduler | injected | Deterministic sampling in tests |
| Synchronization provider | injected | Coordinated membership and worker allocation across instances ([SynchronizationProvider](./synchronization-provider.md#parallelworkers)) |
| Synchronization scope | caller-defined string | Namespaces one shared worker group |
| Adaptive capacity policy | injected, off by default | Adjusts the desired worker target within min/max/owner bounds ([AdaptiveCapacityPolicy](./adaptive-capacity-policy.md)) |

## Lifecycle, cancellation, and timeouts

- Shutdown drains every worker: stop repeating, finish the current invocation, stop
  ([D-022](../decisions.md#d-022-workers-drain-gracefully-and-are-never-revived)).
- Direct `ParallelWorkers` has no pending-work queue, so cancel-pending has no
  separate direct-use behavior. An owning controller or accumulator applies its
  own queue shutdown contract ([D-070](../decisions.md#d-070-shutdown-is-either-drain-or-cancel-pending)).
- Disposal waits for every worker to reach `Dead` before releasing resources, and
  removes synchronized membership on the way out
  ([SynchronizationProvider](./synchronization-provider.md#shared-contract)).
- `ParallelWorkers` enforces no invocation timeout of its own. A direct caller
  handles timing inside the recurring function; an owning utility applies its
  own timeout contract.

## Composition

> Illustrative only.

```text
# What RateController does internally: workers pull from a bounded queue
# and the sampled count is clamped to N.

# What AsyncAccumulator does internally: each worker is a long-lived
# batching worker that accumulates items and invokes the batch function.
```

Both uses are documented in [rate-controller.md](./rate-controller.md) and
[async-accumulator.md](./async-accumulator.md). Direct use is equally valid for
recurring background work.

An optional [AdaptiveCapacityPolicy](./adaptive-capacity-policy.md) may
guide worker-target selection from saturation signals. It composes with, rather
than replaces, the user sampling function and normal clamp/scaling-delta rules.
When owned by `RateController`, it can never raise total in-flight work above
hard ceiling `N`. When used alongside `ThroughputController`, extra workers can
only consume work already released by the throughput credit scheduler.

## Invariants

- A dead worker is never revived ([INV-8](../architecture.md#invariants)).
- A retiring worker is never cancelled mid-invocation.
- The worker count never exceeds the owner's ceiling
  ([INV-4](../architecture.md#invariants)).
- Worker-count changes per sample never exceed the scaling delta.
- A failed invocation never stops a worker's loop ([INV-12](../architecture.md#invariants)).

## Events and metrics

`OnWorkerStart`, `OnWorkerStop`, `OnWorkerError`, `OnTaskComplete`, worker
increment, worker-count change, and the periodic sample event. Snapshots expose
the current and desired worker counts. See
[observability.md](../subsystems/observability.md).

## Test coverage

Case IDs `PW-xxx` in [testing.md § ParallelWorkers](../testing.md#parallelworkers-pw).

## Open items

| Item | Status |
| --- | --- |
| Ownership of the first-item accumulation window when several batching workers are idle | Not decided ([async-accumulator.md](./async-accumulator.md#open-items)) |
