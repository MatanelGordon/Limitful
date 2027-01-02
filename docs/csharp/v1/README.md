# C# developer experience

How Limitful should look and feel to a C# developer. These pages describe the
**public surface**, written as the code a user would write. Local
`RateController` and `RateLimiter` are available in the development checkout.
Other surfaces are design targets. See the
[RateController implementation status](./rate-controller.md#implementation-status).

Behavior is defined by the language-neutral docs. These pages only decide how that
behavior is expressed in idiomatic C#
([D-101](../../decisions.md#d-101-api-surfaces-are-idiomatic-per-language),
[architecture.md § Implementation strategy](../../architecture.md#implementation-strategy)).

| Utility | Page |
| --- | --- |
| ParallelWorkers | [parallel-workers.md](./parallel-workers.md) |
| Controllers: the shared abstraction (controllers and limiters) | [controller.md](./controller.md) |
| RateController | [rate-controller.md](./rate-controller.md) |
| Dependency injection and hosting (proposed) | [dependency-injection.md](./dependency-injection.md) |
| `SelectControlled` (proposed) | [linq-control.md](./linq-control.md) |
| GroupedRateController | [grouped-rate-controller.md](./grouped-rate-controller.md) |
| ThroughputController | [throughput-controller.md](./throughput-controller.md) |
| DynamicGroupController | [dynamic-group-controller.md](./dynamic-group-controller.md) |
| Synchronization: the backend-neutral contract | [synchronization-provider.md](./synchronization-provider.md) |
| Redis synchronization | [redis-synchronization.md](./redis-synchronization.md) |

## Two kinds of user

Every page designs for both:

- **The simple user** wants one obvious call that works, with safe defaults, and
  never sees options they didn't ask for.
- **The advanced user** wants every seam: options objects, events, snapshots,
  injected time, synchronization, and error handling without exceptions.

The simple path is a strict subset of the advanced one. Nothing the simple user
writes has to be rewritten when they later need an advanced option.

## Shared conventions

### Target and language

- The library targets `net8.0` and `netstandard2.0`, is built with C# 12, and has
  nullable reference types enabled.
- **Consumers need C# 9 or later**, including `netstandard2.0` consumers such as
  .NET Framework or Unity. C# 9 is what lets them set `init` properties. The public
  API never uses `required` members, which need C# 11
  ([D-225](../../decisions.md#d-225-c-options-take-required-values-as-constructor-parameters)).
  The compiler-support types `init` needs on `netstandard2.0` are internal to the
  package.
- On `netstandard2.0` the binding depends on small first-party Microsoft packages
  for types that are built into `net8.0`. The rate slice uses
  `Microsoft.Bcl.TimeProvider` and its transitive `Microsoft.Bcl.AsyncInterfaces`
  dependency
  ([D-210](../../decisions.md#d-210-c-uses-timeprovider-for-time)).

### Results: CSharpFunctionalExtensions

Expected outcomes return `Result<T, LimitfulError>` from
[CSharpFunctionalExtensions](https://github.com/vkhorikov/CSharpFunctionalExtensions),
which has a `neverthrow`-style functional API
([D-209](../../decisions.md#d-209-c-results-use-csharpfunctionalextensions)). A call
with no value returns `Result<Unit, LimitfulError>`, where `Unit` is Limitful's own
type. Throwing is opt-in.

```csharp
Result<Order, LimitfulError> result = await loadOrder.RunAsync(new LoadOrder(id), ct);

// Advanced: stay in the Result pipeline
string message = result.Match(
    onSuccess: order => $"loaded {order.Id}",
    onFailure: error => error switch
    {
        QueueFullError => "busy, try later",
        TaskFailedError failed => $"failed: {failed.Cause.Message}",
        _ => error.Message,
    });

// Simple: opt into throwing
Order order = await loadOrder.RunAsync(new LoadOrder(id), ct).OrThrow(); // throws LimitfulException
```

A function that returns its own typed failures gets them back typed, as
`ControlledError<TFailure>` instead of `LimitfulError`
([controller.md § Functions that return failures](./controller.md#functions-that-return-failures)).

`LimitfulError` is a **closed** hierarchy: an abstract record whose constructor is
`private protected`, with one sealed record per semantic category. Only Limitful
can add a case:

```csharp
public abstract record LimitfulError
{
    private protected LimitfulError(string message);
    public string Message { get; }
}

// Base constructor calls are elided below.
public sealed record QueueFullError : LimitfulError;
public sealed record WaitingRoomFullError : LimitfulError;
public sealed record TimedOutError(TimeoutStage Stage) : LimitfulError;         // PreAdmission, QueueWait, Execution
public sealed record CancelledError(CancellationStage Stage) : LimitfulError;   // Queued, Running, Shutdown
public sealed record AlreadyQueuedError : LimitfulError;
public sealed record InvalidJobOptionsError(string Reason) : LimitfulError;
public sealed record ContractViolationError : LimitfulError;
public sealed record TaskFailedError(Exception Cause) : LimitfulError;          // your function threw
public sealed record UnmatchedGroupError<TGroup>(IReadOnlyList<TGroup> CheckedGroups) : LimitfulError
    where TGroup : struct, Enum;                                                 // grouped only
public sealed record GroupMatcherFailedError<TGroup>(TGroup Group, Exception Cause) : LimitfulError
    where TGroup : struct, Enum;                                                 // grouped only
```

C# doesn't check that a `switch` over a class hierarchy covers every case, so a
`_` arm is still needed. Because the hierarchy is closed, that arm can only ever
receive these errors.

**Configuration mistakes throw.** An impossible configuration (for example a
negative `MaxWorkers`) is a bug in the caller's code, not an expected runtime
outcome, so `Create` and `Start` throw `ArgumentException` /
`ArgumentOutOfRangeException` immediately. `Result` is reserved for outcomes a
correct program must handle. This matches TypeScript, which throws a synchronous
`TypeError` for invalid configuration.

### Time: `TimeProvider`

Limitful defines **no clock interface of its own** in C#. Every utility accepts
.NET's `System.TimeProvider` and defaults to `TimeProvider.System`
([D-210](../../decisions.md#d-210-c-uses-timeprovider-for-time),
[D-103](../../decisions.md#d-103-the-clock-is-public-api)). `TimeProvider` supplies
both the clock and the scheduling: timestamps, elapsed time, and timers. Tests use
`FakeTimeProvider` from `Microsoft.Extensions.TimeProvider.Testing` and advance time
by hand.

```csharp
var time = new FakeTimeProvider();
var workers = ParallelWorkers.Create(new ParallelWorkersOptions(work: ..., maxWorkers: 4) { Time = time });
time.Advance(TimeSpan.FromSeconds(1)); // runs the next sample deterministically
```

### Generic constraints: objects, not primitives

Item inputs and expected failures are reference types, constrained with
`where ... : class`, matching TypeScript's rule that inputs are objects
([D-211](../../decisions.md#d-211-c-worker-inputs-and-expected-failures-are-reference-types)):

```csharp
public sealed class RateController<TIn, TOut> where TIn : class
```

A primitive job is wrapped in a record, such as `record SquareJob(int Value)`.
Results may be any type. The constraint can't exclude `string`, arrays or
delegates, so the bundled analyzer warns on them (LIM002).

### Options

- Options are `sealed record` types. They're immutable after construction and can
  be copied with `with`.
- **Required values are constructor parameters**; everything else is an `init`
  property with a default:
  `new RateControllerOptions(concurrency: 10) { MaxQueued = 500 }`. A missing
  required value is a compile error on every supported C# version
  ([D-225](../../decisions.md#d-225-c-options-take-required-values-as-constructor-parameters)).
- Durations are `TimeSpan`, never "milliseconds as int".
- Policies are delegates (`Func<...>`), per
  [D-104](../../decisions.md#d-104-prefer-functions-and-events-over-object-orientation).
  Enums are used only for genuinely closed sets.

### Async

- **Every user callback returns `Task`** and receives a `CancellationToken` last.
  Existing async methods can be passed as method groups. `ValueTask` work adapts
  with `.AsTask()`. Each entry point accepts exactly one callback shape, so a call
  is never ambiguous
  ([D-224](../../decisions.md#d-224-c-has-one-function-shape-per-entry-point-and-typed-expected-failures)).
- Where a callback has an obvious synchronous form (for example a sampler that just
  returns a number), there's also a synchronous convenience overload.
- Lifecycle is `IAsyncDisposable`, and `await using` is the normal shape.
  `DisposeAsync` can safely be called more than once.
- **Shutdown is bounded.** Running work is never cut off, but disposal stops
  waiting after `ShutdownTimeout` (30 seconds by default), and `StopAsync` stops
  waiting when its token is cancelled
  ([D-227](../../decisions.md#d-227-c-shutdown-waits-for-running-work-only-up-to-a-timeout)).

### Events and snapshots

- Events are standard C# `event EventHandler<TArgs>` members, where `TArgs` is an
  immutable `sealed record`. A throwing handler never breaks the utility
  ([observability.md](../../subsystems/observability.md#events)).
- Utilities are **lazy**: `Create` starts nothing, and work starts on first use, so
  an advanced user can subscribe to events right after `Create` and see everything.
- `Snapshot()` returns an immutable record of current state.

### Dependency injection and the Generic Host

[Register a shared limit](./dependency-injection.md) for several methods
and inject each as `IControlled<TIn, TOut>`. A service can use the same
constructor when it [moves from a dedicated controller to a shared limiter](./rate-controller.md#with-the-generic-host).

### Synchronization

Every coordinated utility exposes `SynchronizationProvider? Synchronization`,
`null` by default ([D-207](../../decisions.md#d-207-no-synchronization-by-default)).
A provider is bound to its synchronization scope when it's created, so there is no
separate scope option. See [synchronization-provider.md](./synchronization-provider.md) for the
contract and [redis-synchronization.md](./redis-synchronization.md) for Redis.

### Analyzers

The core package ships Roslyn analyzers
([D-228](../../decisions.md#d-228-c-ships-roslyn-analyzers-with-the-core-package),
[controller.md § Analyzers](./controller.md#analyzers)):

- LIM001 warns when a `Result` is ignored.
- LIM002 warns on `string`, array or delegate inputs.
- LIM003 warns when a function's return value would be thrown away.
- LIM004 reports a required option missing from an options initializer.

### Style

Code samples follow the project convention: every block uses braces, except an
`if` that returns immediately on one line.
