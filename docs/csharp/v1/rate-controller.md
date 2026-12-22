# RateController in C#

The C# surface of [RateController](../../utilities/rate-controller.md): at most `N`
calls in flight at once. It limits **how many run together**, not how many start
per second (that is [ThroughputController](./throughput-controller.md)). The shared
pieces (the controller and limiter split, the input rule, function shapes, job options,
cancellation, errors, events, shutdown) are in [controller.md](./controller.md). The
TypeScript counterpart is
[typescript/v1/rate-controller.md](../../typescript/v1/rate-controller.md).

> Local rate control is implemented in `Limitful.Core`. See the
> [implementation status](#implementation-status) for current scope.

## Simple user

### Limit one operation

```csharp
await using var loadUser = RateController.Create(
    (LoadUser input, CancellationToken executionToken) => repository.LoadUserAsync(input, executionToken),
    concurrency: 8);

User user = await loadUser.RunAsync(new LoadUser("user-42")).OrThrow();
```

At most eight `LoadUserAsync` calls run at once. The rest wait in a bounded queue
and start as slots free up. `concurrency` is the only required setting. A failing
call releases its slot and affects no other call. Nothing is retried
([D-004](../../decisions.md#d-004-ratecontroller-never-retries)).

`OrThrow()` is the simple user's choice. Without it, `RunAsync` returns a `Result`
to handle ([controller.md § Outcomes and errors](./controller.md#outcomes-and-errors)).

The typed lambda lets the compiler infer the generic arguments. Use the
[method-group form](./controller.md#functions-you-can-control) if you prefer
to specify them explicitly. When the owning scope ends, `await using` disposes
the controller and gives it up to its shutdown timeout to drain.

### Cancel the wait

```csharp
var outcome = await loadUser.RunAsync(
    new LoadUser("user-42"), waitCancellationToken: requestAborted);
```

Cancellation removes a queued call. Once the call starts, cancellation returns
`CancelledError(Running)` to the caller while the operation continues and holds its
slot until it finishes. The operation's `executionToken` is controlled by Limitful
for execution timeouts and shutdown. See [Cancellation](./controller.md#cancellation).

### Limit several operations together

```csharp
await using var database = RateLimiter.Create(concurrency: 8);

var load = database.Wrap(
    (LoadUser input, CancellationToken executionToken) => repository.LoadUserAsync(input, executionToken));
var save = database.Wrap<SaveUser>(repository.SaveUserAsync);

User user = await load.RunAsync(new LoadUser("user-42"), ct).OrThrow();
await save.RunAsync(new SaveUser(user), ct).OrThrow();
```

The limiter owns the queue and the eight slots shared by `load` and `save`.
Disposing it closes both wrappers to new calls.

## Advanced user

```csharp
await using var github = RateLimiter.Create(new RateControllerOptions(concurrency: 20)
{
    MaxQueued = 200,
    Overflow = Overflow.Wait(maxWaiting: 100, timeout: TimeSpan.FromMilliseconds(250)),
    QueueWaitTimeout = TimeSpan.FromSeconds(2),
    ExecutionTimeout = TimeSpan.FromSeconds(10),
    Deduplication = Deduplication.By<GetRepo>(input => input.FullName),
    ConcurrencySampler = ConcurrencySampler.Every(
        TimeSpan.FromSeconds(5),
        s => s.Queued > 100 ? 20 : 8), // at most Concurrency, never above it
    ShutdownTimeout = TimeSpan.FromSeconds(10),
    Time = timeProvider,
});

var getRepo = github.Wrap<GetRepo, Repo>(api.GetRepoAsync, name: "get-repo");

github.JobRejected += (_, e) => metrics.Increment("github.rejected", e.Function, e.Reason);

if (!github.CanStartNow()) return Results.StatusCode(429); // advisory, reserves nothing

var repo = await getRepo.RunAsync(new GetRepo("dotnet/runtime"), new JobOptions
{
    Priority = 2,
    Deadline = StartDeadline.Within(TimeSpan.FromSeconds(1)),
}, ct);

RateControllerSnapshot s = github.Snapshot();
// s.Concurrency, s.EffectiveConcurrency, s.AvailableSlots, s.InFlight, s.Queued, ...

await github.StopAsync(ShutdownMode.CancelPending, shutdownToken);
```

## Type reference

```csharp
public static class RateController
{
    // One function shape per entry point (controller.md § Functions you can control).
    // Each entry point also has an overload taking RateControllerOptions instead of concurrency.
    public static RateController<TIn, TOut> Create<TIn, TOut>(
        Func<TIn, CancellationToken, Task<TOut>> work, int concurrency) where TIn : class;
    public static RateController<TIn, Unit> Create<TIn>(
        Func<TIn, CancellationToken, Task> work, int concurrency) where TIn : class;
    public static RateController<TIn, TOut, TFailure> CreateFallible<TIn, TOut, TFailure>(
        Func<TIn, CancellationToken, Task<Result<TOut, TFailure>>> work, int concurrency)
        where TIn : class where TFailure : class;
    public static RateController<TIn, Unit, TFailure> CreateFallible<TIn, TFailure>(
        Func<TIn, CancellationToken, Task<UnitResult<TFailure>>> work, int concurrency)
        where TIn : class where TFailure : class;
}

public sealed class RateController<TIn, TOut> : ILimitfulController<TIn, TOut>
    where TIn : class
{
    public RateControllerSnapshot Snapshot(); // IControllerResource.Snapshot() is explicit
    // RunAsync, CanStartNow, EstimatedStartAt, StopAsync, DisposeAsync, events
}

public sealed class RateController<TIn, TOut, TFailure> : ILimitfulController<TIn, TOut, TFailure>
    where TIn : class where TFailure : class { /* the same */ }

public sealed class RateLimiter : ILimitfulLimiter
{
    public static RateLimiter Create(int concurrency);
    public static RateLimiter Create(RateControllerOptions options);

    public RateControllerSnapshot Snapshot();
    // Wrap, WrapFallible, CanStartNow, EstimatedStartAt, StopAsync, DisposeAsync, events
}

public sealed record RateControllerOptions
{
    public RateControllerOptions(int concurrency);              // required values are parameters

    public int Concurrency { get; init; }
    public int? MaxQueued { get; init; }                        // null uses the portable default of 1024
    public Overflow Overflow { get; init; } = Overflow.Reject;
    public TimeSpan? QueueWaitTimeout { get; init; }            // null: no limit on waiting in the queue
    public TimeSpan? ExecutionTimeout { get; init; }            // null: no execution timeout (D-240)
    public Deduplication? Deduplication { get; init; }          // off by default
    public ConcurrencySampler? ConcurrencySampler { get; init; } // null: always Concurrency
    public TimeSpan ShutdownTimeout { get; init; } = TimeSpan.FromSeconds(30);
    public TimeProvider Time { get; init; } = TimeProvider.System;
}

public sealed record RateControllerSnapshot(...) : ControllerSnapshot(...)
{
    public int Concurrency { get; init; }
    public int EffectiveConcurrency { get; init; } // the sampler or an adaptive policy may lower it
    public int AvailableSlots { get; init; }
}

public abstract record Overflow
{
    public static Overflow Reject { get; }
    public static Overflow Wait(int maxWaiting, TimeSpan? timeout = null,
        WaitingRoomFull whenWaitingRoomFull = WaitingRoomFull.Reject);
    public static Overflow WaitUnbounded(TimeSpan? timeout = null); // explicit; gives up the memory bound
}
```

A call goes through three timed stages, and each has its own setting:

| Stage | Setting | On expiry |
| --- | --- | --- |
| Waiting for room in a full queue (wait mode only) | `Overflow.Wait(..., timeout:)` | `TimedOutError(PreAdmission)`; the call never entered the queue |
| Waiting in the queue | `QueueWaitTimeout` | `TimedOutError(QueueWait)`; the call is removed and will never run |
| Running | `ExecutionTimeout` | `TimedOutError(Execution)`; the token your function received is cancelled |

The pre-admission timeout lives on `Overflow.Wait` because it only exists in wait
mode: with `Overflow.Reject` a call is never waiting to get in
([timeout stages](../../subsystems/queue-and-admission.md#timeout-stages)).

```csharp

public sealed record ConcurrencySampler
{
    public static ConcurrencySampler Every(TimeSpan interval, Func<RateControllerSnapshot, int?> sample);
    public static ConcurrencySampler Every(TimeSpan interval,
        Func<RateControllerSnapshot, CancellationToken, Task<int?>> sample);
}
```

Options take their required values as constructor parameters and everything else
as `init` properties, so consumers on C# 9 or later can use them, including
`netstandard2.0` consumers
([D-225](../../decisions.md#d-225-c-options-take-required-values-as-constructor-parameters)).

## Rate-specific rules

- **`JobOptions.Cost` is rejected.** Any explicit cost, even `1`, returns
  `InvalidJobOptionsError` until weighted concurrency is decided
  ([D-116](../../decisions.md#d-116-weighted-concurrency-cost-for-ratecontroller-is-deferred)).
- **`EstimatedStartAt` usually returns `null`.** A slot frees when your code
  finishes, which the controller can't predict. It never invents a number
  ([D-114](../../decisions.md#d-114-estimatedstartat-is-best-effort-and-may-be-absent)).
- **Deadlines are rejected at submission only when provably impossible**, such as a
  queue too deep to clear. Otherwise the queue-wait deadline handles it.
- **`ConcurrencySampler` lowers the limit; it never raises it.** It is the spec's
  worker sampler, named for what it changes. A sample above `Concurrency` is
  capped at `Concurrency`. `null`, an invalid
  value, a throw or a timeout keeps the current value
  ([INV-4](../../architecture.md#invariants),
  [D-183](../../decisions.md#d-183-invalid-missing-failed-or-timed-out-samples-hold-worker-count)).
  TypeScript doesn't expose this
  ([D-216](../../decisions.md#d-216-typescript-does-not-expose-parallelworkers)).
- **Across instances**, an accurate synchronizer keeps `N` exact and a loose one
  divides it
  ([D-204](../../decisions.md#d-204-every-backend-has-an-accurate-and-a-loose-synchronizer)).

## With the Generic Host

The proposed DI integration gives an application service the same dependency
whether its operation has a dedicated limit or shares one with other work.

```csharp
public sealed class UserProfiles(IControlled<LoadUser, UserDto> loadUser)
{
    public Task<Result<UserDto, LimitfulError>> FindAsync(Guid id, CancellationToken ct) =>
        loadUser.RunAsync(new LoadUser(id), ct);
}
```

### Start with a dedicated controller

Register the store and bind the operation. The controller is a singleton.
Each execution resolves the store in a fresh scope.

```csharp
builder.Services.AddScoped<IUserStore, SqlUserStore>();
builder.Services.AddScoped<UserProfiles>();

builder.Services.AddRateController<IUserStore, LoadUser, UserDto>(
    (store, input, ct) => store.LoadAsync(input, ct),
    concurrency: 8);
```

This shortcut exposes the controller as `IControlled<LoadUser, UserDto>`.
Code that needs its snapshot can also inject `RateController<LoadUser, UserDto>`.
Both access the same queue.

### Share the eight slots with writes

Replace the `AddRateController` call with the following registration. Keep the
store, `UserProfiles`, and its callers as written above.

```csharp
builder.Services.AddLimitful()
    .Rate("database", concurrency: 8)
    .For<IUserStore>()
    .Wrap<LoadUser, UserDto>(store => store.LoadAsync)
    .Wrap<SaveUser, UserDto>(store => store.SaveAsync);
```

The two operations share a `RateLimiter`. For a snapshot across reads and
writes, inject `[FromKeyedServices("database")] RateLimiter`. See
[the complete DI example](./dependency-injection.md) for the store contract,
configuration, scope ownership, and graceful shutdown.

## Defaults

| Option | Default | Status |
| --- | --- | --- |
| `Concurrency` | Required (constructor parameter) | Decided |
| `MaxQueued` | 1,024 | Decided ([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)) |
| `Overflow` | `Overflow.Reject` | Decided ([D-030](../../decisions.md#d-030-a-full-queue-rejects-immediately-by-default)) |
| `QueueWaitTimeout` | `null` (no limit) | Decided |
| `ExecutionTimeout` | `null` (none) | Decided (D-240) |
| Pre-admission timeout | `null`, on `Overflow.Wait(..., timeout:)` | Decided |
| Deduplication | Off | Decided ([D-184](../../decisions.md#d-184-optional-queued-job-deduplication-rejects-duplicates)) |
| `ConcurrencySampler` | Off: always `Concurrency` | Decided |
| `ShutdownTimeout` | 30 seconds | Proposed ([D-227](../../decisions.md#d-227-c-shutdown-waits-for-running-work-only-up-to-a-timeout)) |
| `Time` | `TimeProvider.System` | Decided ([D-210](../../decisions.md#d-210-c-uses-timeprovider-for-time)) |
| `Synchronization` (planned) | `null` | Decided ([D-207](../../decisions.md#d-207-no-synchronization-by-default)) |
| Retries | None, not configurable | Decided |


## Implementation status

The local implementation supports bounded queues and overflow waiting, the three
timeout stages, deadlines, priority, queued deduplication, capacity sampling,
snapshots, events, composition, and bounded disposal. Distributed coordination,
adaptive capacity, hosting registration, analyzers, and the standalone
`ParallelWorkers` utility are planned.

The local implementation makes the following choices where the shared contract
leaves details open.

- `MaxQueued = 0` disables the queue. Use `Overflow.WaitUnbounded()` only when the
  caller provides a separate memory bound.
- Priorities are clamped to eleven bands from −5 to 5. Each band is FIFO. Every
  eighth queued launch selects the oldest job across all bands.
- Shutdown cancels callers still waiting for admission in both modes. They have
  not entered the queue. Cancellation, timeout and claim compete under one
  scheduler lock, and the scheduler checks cancellation and deadlines at claim.
- Job events are delivered asynchronously in scheduler order for each resource.
  A handler should return promptly because delivery to later handlers waits.
- Local capacity sampling starts after the first interval, allows one sample at
  a time, and uses the interval as its timeout. The local scheduler tracks slots
  directly while the standalone worker utility is pending.
- A deduplication selector applies to wrappers with compatible input types. Its
  key is scoped to the shared queue while a call is queued.
