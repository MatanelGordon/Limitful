# Events and snapshots

Every controller and accumulator reports what it does in two ways:

- `subscribe(listener)` calls you for each event, and returns a function that
  unsubscribes.
- `snapshot()` returns the current state.

```ts
const controller = createRateController({ concurrency: 8 });

const unsubscribe = controller.subscribe((event) => {
  switch (event.type) {
    case "job-started":
      metrics.observe("queue_time_ms", event.queuedForMs);
      break;
    case "job-finished":
      metrics.observe("run_time_ms", event.durationMs);
      break;
    case "job-rejected":
      metrics.increment("rejected", { reason: event.reason });
      break;
  }
});

await controller.close().orThrow();
unsubscribe();
```

Limitful never logs by itself. The language-neutral rules are in
[observability](../../subsystems/observability.md).

## Controller events

Every event has a `type`, the `controllerId` and `occurredAt`. Events about a job
also have its `jobId`, the `taskName` if you gave `wrap` a `name`, and the `group`
on grouped controllers.

| Event | Extra fields | When |
| --- | --- | --- |
| `job-queued` | `queueDepth` | A call enters the queue |
| `job-started` | `queuedForMs` | The call has its turn. Its task is called [right after](./controller.md#between-the-turn-and-the-task) |
| `job-finished` | `outcome`, `durationMs`, `error?` | The caller has its outcome |
| `job-rejected` | `reason` | The call was refused |
| `call-coalesced` | `callId` | A call joined the job `jobId` through `shareJobBy` |
| `controller-state-changed` | `from`, `to` | Closing begins or ends |
| `synchronization-degraded`, `synchronization-recovered` | `instances` | A shared limit became a [local share](./synchronization-provider.md#when-the-backend-is-lost), or is shared again |
| `synchronization-failed` | `operation`, `error` | A synchronization scope broke its contract. `operation` is `claim`, `release`, `forget-rule` or `disconnect` |

`job-finished` is about the **caller**. A task that timed out or was cancelled may
still run. `durationMs` counts from `job-started`, and is 0 without one.

A call that ends right after its `job-started` may never have its task called. It
still counts as started, and the other events follow as usual. See
[between the turn and the task](./controller.md#between-the-turn-and-the-task).

The `reason` of a rejection is the `type` of its [error](./controller.md#error-model).

Rate and grouped controllers add:

| Event | Extra fields | When |
| --- | --- | --- |
| `slot-acquired`, `slot-released` | `inFlight` | A call has its turn, or its task has really ended |

Throughput controllers add:

| Event | Extra fields | When |
| --- | --- | --- |
| `credits-spent` | `cost` | A call has its turn |
| `eligibility-delayed` | `waitMs` | Queued work has to wait for the limit |
| `quota-adjusted` | `balance`, `previousBalance` | `adjustQuota()` succeeded |
| `configuration-updated` | `generation`, `previousGeneration` | `update()` succeeded |

Controllers with an [adaptive policy](./adaptive-capacity-policy.md#see-what-it-does)
add:

| Event | Extra fields | When |
| --- | --- | --- |
| `capacity-changed` | `previousCapacity`, `effectiveCapacity`, `nominalCapacity`, `phase`, `reason`, `proposedCapacity?`, `error?` | The limit in force changed |
| `adaptation-rejected` | `effectiveCapacity`, `reason`, `proposedCapacity?`, `error?` | A proposal had no effect, or the policy failed |

Dynamic group controllers add:

| Event | Extra fields | When |
| --- | --- | --- |
| `group-created` | `group`, `policy` | The first call for a key |
| `group-evicted` | `group`, `policy`, `idleForMs` | An idle group was removed |
| `group-capacity-reached` | `group`, `jobId`, `maxActiveGroups` | A call needed a group while all were in use |

Their groups also emit the slot events or the `credits-spent` and
`eligibility-delayed` events, depending on their kind of limit.

Events of the [accumulator](./async-accumulator.md#snapshot-and-events), of
[probes](./probe.md#events-and-snapshot) and of [retries](./retry-decorator.md) are on
their own pages.

## Snapshots

Every controller snapshot has these fields:

| Field | Meaning |
| --- | --- |
| `state` | `running`, `draining`, `cancelling` or `closed` |
| `inFlight` | Tasks that have not ended, also if their caller has an outcome already |
| `queued` | Calls in the queue |
| `waitingForQueue` | Callers that wait for room in the queue |
| `totals` | `accepted`, `started`, `succeeded`, `failed`, `rejected`, `cancelled` and `timedOut` since creation. `started` counts the `job-started` events |
| `synchronization` | How the limit is shared. `{ type: "none" }` for one process |

The pages of the controllers list what they add. Snapshots and events are
read-only.

The library does not put the input of a call into them, with one exception: the
`retry-finished` event of a [deferred retry queue](./retry-decorator.md#retry-in-the-background)
has the `input` of its job. An `error` holds whatever your task threw, and the
events of a [probe](./probe.md#events-and-snapshot) hold its values. Look at both
before you send events elsewhere.

## What listeners can rely on

- Listeners run synchronously, after the change is complete. They may call the
  controller again.
- One controller delivers its events in order. There is no order between
  different controllers.
- A listener that throws affects neither the job nor other listeners. Pass
  `onListenerError` to hear about it. Without it the error is dropped.
- Without subscribers, no event objects are created.

Do not use `jobId` as a metric label. It has too many different values. `type`,
`reason`, `outcome` and your own `taskName` are safe. The `group` of a
[DynamicGroupController](./dynamic-group-controller.md) is not.

## Forward to OpenTelemetry

`limitful` does not depend on OpenTelemetry. A package for it is not available yet.
Pass the events to your own instruments:

```ts
const controller = createRateController({ concurrency: 8 });
const finished = meter.createCounter("limitful.jobs.finished");

controller.subscribe((event) => {
  if (event.type === "job-finished") {
    finished.add(1, { outcome: event.outcome, task: event.taskName ?? "none" });
  }
});
```
