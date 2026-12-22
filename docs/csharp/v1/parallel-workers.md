# ParallelWorkers in C#

The C# surface of [ParallelWorkers](../../utilities/parallel-workers.md). Behavior is
defined there; this page defines how it looks in C#. Shared conventions (Result,
`TimeProvider`, options, events) are in [README.md](./README.md).

> Intended public surface. Illustrative until the binding exists.

- [The idea](#the-idea)
- [Simple user](#simple-user)
- [Advanced user](#advanced-user)
- [Type reference](#type-reference)
- [Lifecycle](#lifecycle)
- [Errors](#errors)
- [With the Generic Host](#with-the-generic-host)
- [Testing](#testing)
- [Mapping to the spec](#mapping-to-the-spec)
- [Decisions to confirm](#decisions-to-confirm)

## The idea

`ParallelWorkers` is **scheduled parallel work**. You give it one function, and it
runs that function over and over on several workers at the same time. The number of
workers can follow the load through a sampling function.

It takes no items. There is no queue, no channel and no `Enqueue`
([D-215](../../decisions.md#d-215-c-parallelworkers-runs-a-recurring-function-and-takes-no-items)).
If the work needs input, the function fetches it itself (polls a queue, reads a
table, calls an API). To hand in items one by one and get each one's result back,
use [RateController](./rate-controller.md).

A worker is a long-lived async loop on the thread pool, not a dedicated thread.

## Simple user

### Run a function on several workers

```csharp
await using var workers = ParallelWorkers.Start(8, async ct =>
{
    await SyncNextBatch(ct);
});
```

Eight workers each call `SyncNextBatch` again and again until `workers` is disposed.
That's the whole API for the simple user:

- `8` is the maximum number of workers, the only required setting
  ([D-173](../../decisions.md#d-173-parallelworkers-requires-an-explicit-maximum-worker-count)).
- A call that throws never stops a worker. The worker just calls the function again
  ([INV-12](../../architecture.md#invariants)).
- `await using` stops cleanly. Each worker finishes its current call and stops; a
  call is never cut off in the middle
  ([D-022](../../decisions.md#d-022-workers-drain-gracefully-and-are-never-revived)).
  A call stuck for more than 30 seconds stops being waited for
  ([Lifecycle](#lifecycle)).

### Scale up and down

One more argument lets the worker count follow the load:

```csharp
await using var workers = ParallelWorkers.Start(16, SyncNextBatch,
    sample: s => backlog.Count > 1_000 ? 16 : 2);
```

`SyncNextBatch` is an ordinary `Task`-returning method that takes a
`CancellationToken`, so the method group works directly. The sample function runs
every second and returns how many workers you want now. The pool moves toward that
number one worker at a time, staying between 1 and the maximum.

## Advanced user

### Configure, subscribe, then start

```csharp
var workers = ParallelWorkers.Create(new ParallelWorkersOptions<IngestState>(
    work: async (ctx, ct) =>
    {
        var batch = await source.Fetch(ctx.State.BatchSize, ct);
        await Store(batch, ct);
    },
    maxWorkers: 32)
{
    MinWorkers = 2,
    Sampler = Sampler.From(async (s, ct) =>
    {
        long lag = await kafka.GetConsumerLag(ct);
        return lag switch
        {
            > 100_000 => s.MaxWorkers,
            > 10_000 => s.CurrentWorkers + 2,
            _ => null, // no opinion: keep the current count
        };
    }),
    SamplingInterval = TimeSpan.FromSeconds(5),
    SamplerTimeout = TimeSpan.FromSeconds(2),
    StartupSampling = StartupSampling.Deferred,
    MaxScalingDelta = 4,
    State = () => new IngestState(BatchSize: config.CurrentBatchSize),
    ShutdownTimeout = TimeSpan.FromSeconds(15),
    Time = timeProvider,
    Synchronization = ingestWorkers, // null by default; a scope-bound provider
});

workers.WorkerStarted += (_, e) => log.Info($"worker {e.WorkerId} started");
workers.WorkerStopped += (_, e) => log.Info($"worker {e.WorkerId} stopped: {e.Reason}");
workers.WorkerError += (_, e) => log.Error(e.Exception, $"run failed on {e.WorkerId}");
workers.TaskCompleted += (_, e) => histogram.Record(e.Duration);
workers.WorkerCountChanged += (_, e) => gauge.Set(e.Current);
workers.Sampled += (_, e) => log.Debug($"sample {e.Desired} -> {e.Applied}");

await workers.StartAsync(ct);
```

`Create` starts nothing ([PW-014](../../testing.md#parallelworkers-pw)), so every
event subscribed before `StartAsync` is seen.

### The context each call receives

```csharp
work: async (ctx, ct) =>
{
    // ctx.WorkerId      - this worker's identity; a fresh worker gets a new one
    // ctx.State         - the latest state snapshot, refreshed between calls
    // ctx.StopRequested - set when this worker has been chosen to stop
    // ct - cancelled only when the token passed to StartAsync is cancelled, or
    //      when a shutdown stops waiting for running calls (see Lifecycle)
}
```

A call that waits for a long time (for example a long poll) should watch
`ctx.StopRequested` and return early. The pool never interrupts a call. During
normal running, a call that never returns keeps its worker busy.

### Read the current state

```csharp
ParallelWorkersSnapshot s = workers.Snapshot();
// s.CurrentWorkers, s.BusyWorkers, s.DesiredWorkers, s.DrainingWorkers,
// s.MinWorkers, s.MaxWorkers, s.Completed, s.Failed, s.LastSampleAt, s.IsRunning
```

## Type reference

```csharp
public sealed class ParallelWorkers : IAsyncDisposable
{
    // Simple: create and start in one call
    public static ParallelWorkers Start(int maxWorkers,
        Func<CancellationToken, Task> work,
        Func<ParallelWorkersSnapshot, int>? sample = null);

    // Advanced: create, then start explicitly
    public static ParallelWorkers Create(ParallelWorkersOptions options);
    public static ParallelWorkers Create<TState>(ParallelWorkersOptions<TState> options)
        where TState : class;
    public Task StartAsync(CancellationToken ct = default);
    public Task StopAsync(CancellationToken ct = default); // graceful; ct cancelled = stop waiting
    public ValueTask DisposeAsync();                       // StopAsync bounded by ShutdownTimeout

    public ParallelWorkersSnapshot Snapshot();

    public event EventHandler<WorkerStartedEvent>? WorkerStarted;
    public event EventHandler<WorkerStoppedEvent>? WorkerStopped;
    public event EventHandler<WorkerErrorEvent>? WorkerError;
    public event EventHandler<TaskCompletedEvent>? TaskCompleted;
    public event EventHandler<WorkerCountChangedEvent>? WorkerCountChanged;
    public event EventHandler<SampledEvent>? Sampled;
}

public sealed record ParallelWorkersOptions<TState> where TState : class
{
    public ParallelWorkersOptions(Func<WorkerContext<TState>, CancellationToken, Task> work, int maxWorkers);

    public Func<WorkerContext<TState>, CancellationToken, Task> Work { get; init; }
    public int MaxWorkers { get; init; }
    public int MinWorkers { get; init; } = 1;
    public Sampler? Sampler { get; init; }                         // null: fixed at MaxWorkers
    public TimeSpan SamplingInterval { get; init; } = TimeSpan.FromSeconds(1);
    public TimeSpan? SamplerTimeout { get; init; }                 // null: the interval
    public StartupSampling StartupSampling { get; init; } = StartupSampling.Immediate;
    public int MaxScalingDelta { get; init; } = 1;
    public Func<TState>? State { get; init; }                      // read between calls
    public TimeSpan ShutdownTimeout { get; init; } = TimeSpan.FromSeconds(30);
    public TimeProvider Time { get; init; } = TimeProvider.System;
    public SynchronizationProvider? Synchronization { get; init; } // carries its own scope
    public AdaptiveCapacityPolicy? AdaptiveCapacity { get; init; }  // off by default
}
// ParallelWorkersOptions is the same without State; its work receives a WorkerContext.

public readonly record struct WorkerId(Guid Value);
public sealed record WorkerContext<TState>(WorkerId WorkerId, TState State,
    CancellationToken StopRequested) where TState : class;
public enum StartupSampling { Immediate, Deferred }
public enum WorkerStopReason { ScaledDown, Shutdown, Abandoned }
```

`Sampler.From` accepts `Func<ParallelWorkersSnapshot, int?>` or
`Func<ParallelWorkersSnapshot, CancellationToken, Task<int?>>`. Returning `null`
keeps the current count, the same as an invalid value
([D-183](../../decisions.md#d-183-invalid-missing-failed-or-timed-out-samples-hold-worker-count)).

Callbacks return `Task`, so existing async methods can be passed as method groups.
Required values are constructor parameters
([D-225](../../decisions.md#d-225-c-options-take-required-values-as-constructor-parameters)).

`TState` must be a reference type, following the shared "objects, not primitives"
rule ([D-211](../../decisions.md#d-211-c-worker-inputs-and-expected-failures-are-reference-types)).
There are no items, so there is no item type to constrain.

## Lifecycle

```mermaid
stateDiagram-v2
  [*] --> Created: Create
  Created --> Running: StartAsync
  [*] --> Running: Start
  Running --> Stopping: StopAsync or DisposeAsync
  Stopping --> Stopped: every worker finished its current call
  Stopping --> Stopped: ShutdownTimeout elapsed or StopAsync token cancelled
  Stopped --> [*]
```

- **Scale-down and shutdown are graceful.** A worker chosen to stop isn't called
  again. It finishes the call in hand and stops; it's never cut off mid-call
  ([D-022](../../decisions.md#d-022-workers-drain-gracefully-and-are-never-revived)).
- **Waiting is bounded**
  ([D-227](../../decisions.md#d-227-c-shutdown-waits-for-running-work-only-up-to-a-timeout)).
  If calls are still running when `ShutdownTimeout` elapses (for `DisposeAsync`), or
  when `StopAsync`'s token is cancelled:
  - each running call's `ct` is cancelled;
  - those workers stop with `WorkerStopReason.Abandoned`;
  - shutdown returns without waiting for them.

  `ShutdownTimeout = Timeout.InfiniteTimeSpan` waits forever.
- **A stopped worker is never reused.** Scaling up starts a fresh worker with a new
  `WorkerId` ([INV-8](../../architecture.md#invariants)).
- **No pending work to cancel.** There is no queue, so there is no cancel-pending
  mode. Stopping only waits for the calls already running.
- `DisposeAsync` returns after every worker has stopped or been abandoned
  ([PW-013](../../testing.md#parallelworkers-pw); see
  [Decisions to confirm](#decisions-to-confirm)), and after synchronized membership
  has been removed. Calling it more than once is safe.

## Errors

| Situation | Surface |
| --- | --- |
| Invalid configuration (`maxWorkers <= 0`, `MinWorkers > MaxWorkers`, negative interval) | Throws `ArgumentOutOfRangeException` from `Start` / `Create` ([PW-029](../../testing.md#parallelworkers-pw)) |
| A call to the work function throws | `WorkerError` event with the exception; the worker calls the function again ([PW-010](../../testing.md#parallelworkers-pw)) |
| The sampler throws, times out, or returns `null` / an invalid value | Current count kept; a throw also raises `WorkerError` ([D-183](../../decisions.md#d-183-invalid-missing-failed-or-timed-out-samples-hold-worker-count)) |
| An event handler throws | Isolated; never affects the pool |

`ParallelWorkers` has no caller waiting for any single run, so it returns no
`Result` values. Failures are reported through events.

## With the Generic Host

`ParallelWorkers` is the natural fit for a host: it is recurring background work,
like a `BackgroundService` but with a dynamic number of parallel loops.

```csharp
var builder = Host.CreateApplicationBuilder(args);

// Simple: 8 workers. IngestService is resolved in a new scope for every run.
builder.Services.AddParallelWorkers<IngestService>(
    "ingest",
    (service, ct) => service.IngestNextBatchAsync(ct),
    maxWorkers: 8);

// Advanced: state, sampling and synchronization from the container
builder.Services.AddParallelWorkers<ReindexService, ReindexState>(
    "reindex",
    (service, ctx, ct) => service.ReindexAsync(ctx.State.BatchSize, ct),
    maxWorkers: 32,
    configure: (sp, options) => options with
    {
        MinWorkers = 2,
        Sampler = Sampler.From(s => sp.GetRequiredService<Backlog>().Count > 10_000 ? s.MaxWorkers : 4),
        State = () => new ReindexState(BatchSize: sp.GetRequiredService<IOptionsMonitor<ReindexSettings>>().CurrentValue.BatchSize),
        Time = sp.GetRequiredService<TimeProvider>(),
        Synchronization = sp.GetKeyedService<SynchronizationProvider>("reindex"),
    });

await builder.Build().RunAsync();
```

- **Start and stop follow the host.**
  - The pool starts when the host starts. There is no `StartAsync` to call.
  - It stops gracefully when the host stops: each worker finishes its current run.
    The wait is bounded by `HostOptions.ShutdownTimeout`; after that, each running
    call's `ct` is cancelled and the worker is abandoned
    ([Lifecycle](#lifecycle)).
- **Each run gets its own scope.** A new async scope per run means scoped services,
  such as a `DbContext`, are fresh for every run and never shared between workers.
- **`configure` uses `with`.** It receives the options already built from the work
  and `maxWorkers`, and returns a copy with the rest set.
- **Pools are keyed by name.** Inject one to read its state, for example in a health
  endpoint:

```csharp
public sealed class IngestHealth([FromKeyedServices("ingest")] ParallelWorkers ingest) : IHealthCheck
{
    public Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken ct = default)
    {
        ParallelWorkersSnapshot s = ingest.Snapshot();
        return Task.FromResult(s.IsRunning
            ? HealthCheckResult.Healthy($"{s.CurrentWorkers} workers, {s.Failed} failed runs")
            : HealthCheckResult.Unhealthy("ingest workers are not running"));
    }
}
```

## Testing

```csharp
var time = new FakeTimeProvider();
var workers = ParallelWorkers.Create(new ParallelWorkersOptions(
    work: (ctx, ct) => Task.CompletedTask,
    maxWorkers: 8)
{
    Sampler = Sampler.From(_ => 8),
    Time = time,
});

await workers.StartAsync();             // immediate startup sample: 1 -> 2
time.Advance(TimeSpan.FromSeconds(1));  // next sample: 2 -> 3
Assert.Equal(3, workers.Snapshot().CurrentWorkers);
```

## Mapping to the spec

| Spec | C# |
| --- | --- |
| `work` (the recurring function) | `work` (parameter of `Start` and of the options constructor) |
| Min / max workers | `MinWorkers` (default 1), `maxWorkers` (required) |
| Sampling function | `sample` / `Sampler` (`null` result = keep) |
| Sampling interval / sampler timeout | `SamplingInterval` (1 s) / `SamplerTimeout` (= interval) |
| Startup sampling | `StartupSampling.Immediate` / `Deferred` |
| Scaling delta | `MaxScalingDelta` (1) |
| State snapshots | `State`, read between calls, exposed as `ctx.State` |
| Clock / scheduler | `Time` (`TimeProvider`) |
| Synchronization provider / scope | `Synchronization` (`null`); the scope is part of the provider ([synchronization-provider.md](./synchronization-provider.md)) |
| Adaptive capacity policy | `AdaptiveCapacity` (`null`) |
| `OnWorkerStart` / `OnWorkerStop` | `WorkerStarted` / `WorkerStopped` |
| `OnWorkerError` | `WorkerError` |
| `OnTaskComplete` | `TaskCompleted` |
| Worker increment / worker-count change | `WorkerCountChanged` (previous, current, desired) |
| Periodic sample | `Sampled` |
| Snapshot | `Snapshot()` |
| (C# only) bounded shutdown | `ShutdownTimeout` (30 s) |

## Decisions to confirm

1. **Back-to-back or on a schedule.** As written, a worker calls the function again
   immediately after each call returns, so pacing is the function's job (for
   example `await Task.Delay(...)` inside it). An optional `Interval` option could
   make each worker wait between calls instead.
2. **Configuration errors throw** instead of returning a `Result`, reading D-185 as
   not covering programmer mistakes.
3. **Worker increment** is folded into `WorkerCountChanged` rather than being a
   separate event.
4. **`Limitful.Extensions.Hosting`**, the optional package that runs pools with the
   host ([§ With the Generic Host](#with-the-generic-host)).
5. **Bounded shutdown changes PW-013.** "Dispose returns only after every worker
   has stopped" becomes "...or after `ShutdownTimeout`". The shared spec needs the
   same change
   ([D-227](../../decisions.md#d-227-c-shutdown-waits-for-running-work-only-up-to-a-timeout)).
