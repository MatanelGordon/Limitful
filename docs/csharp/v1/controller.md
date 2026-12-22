# Controllers in C#: the shared abstraction

The C# version of the [shared controller contract](../../subsystems/controller-contract.md)
defines two roles across the controller policies. A controller binds one
operation. A limiter owns the scheduling state shared by several wrapped
operations ([D-220](../../decisions.md#d-220-c-separates-one-operation-controllers-from-shared-limiters)).

> Local `RateController` and `RateLimiter` implement the controller call and
> lifecycle surfaces below. Hosting, analyzers, and the other policies are design
> targets.

- [Two roles](#two-roles)
- [The input rule](#the-input-rule)
- [Functions you can control](#functions-you-can-control)
- [Functions that return failures](#functions-that-return-failures)
- [Job options](#job-options)
- [Cancellation](#cancellation)
- [Outcomes and errors](#outcomes-and-errors)
- [Shared interfaces](#shared-interfaces)
- [Lifecycle and shutdown](#lifecycle-and-shutdown)
- [Snapshots and events](#snapshots-and-events)
- [Composing controllers](#composing-controllers)
- [Analyzers](#analyzers)
- [Dependency injection and the Generic Host](#dependency-injection-and-the-generic-host)
- [Differences from TypeScript](#differences-from-typescript)
- [Decisions to confirm](#decisions-to-confirm)

## Two roles

Every policy (rate, throughput, grouped rate) has two public types:

| Type | Bound to | You call | Use when |
| --- | --- | --- | --- |
| `*Controller<TIn, TOut>` | **One function**, given at creation | `RunAsync(input)` | You want to limit one operation |
| `*Limiter` | **No function**. It owns one queue and one budget | `Wrap(function)`, then `RunAsync` on what it returns | Several operations must share one limit |

```csharp
// Controller: one function
await using var loadUser = RateController.Create<LoadUser, User>(repository.LoadUserAsync, concurrency: 8);
Result<User, LimitfulError> user = await loadUser.RunAsync(new LoadUser("user-42"), ct);

// Limiter: many functions, one shared limit
await using var database = RateLimiter.Create(concurrency: 8);
var load = database.Wrap<LoadUser, User>(repository.LoadUserAsync, name: "load-user");
var save = database.Wrap<SaveUser>(repository.SaveUserAsync, name: "save-user");

Result<User, LimitfulError> loaded = await load.RunAsync(new LoadUser("user-42"), ct);
Result<Unit, LimitfulError> saved = await save.RunAsync(new SaveUser(loaded.Value), ct);
```

`load` and `save` compete for the **same** eight slots. Two limiters with the
same numbers are still two separate budgets. No type has both `RunAsync` and
`Wrap`.

`Wrap` returns a `Controlled<TIn, TOut>`. It is a small object, not a delegate, so:

- it has the same `RunAsync` overloads as a controller;
- it has a `Name`, which every event it causes carries.

Code that wants a plain delegate can use the method group: `Func<LoadUser,
CancellationToken, Task<Result<User, LimitfulError>>> f = load.RunAsync;`.

Neither type has a public constructor. A static `Create` is the only way to get one.

## The input rule

A controlled function takes **exactly one input, and it must be an object**
(`where TIn : class`), the C# form of TypeScript's rule
([D-211](../../decisions.md#d-211-c-worker-inputs-and-expected-failures-are-reference-types),
[D-217](../../decisions.md#d-217-typescript-controlled-tasks-use-one-object-input)).
The cancellation token does not count as an input.

```csharp
public sealed record LoadUser(string UserId);

Task<User> LoadUserAsync(LoadUser input, CancellationToken ct);       // accepted
Task<User> LoadUserAsync(string userId, CancellationToken ct);        // warning LIM002
Task<Page> SearchAsync(string query, int page, CancellationToken ct); // does not compile
```

`where TIn : class` cannot exclude `string`, arrays or delegates, so the bundled
analyzer warns on those ([Analyzers](#analyzers)).

Results (`TOut`) may be anything, including primitives.

## Functions you can control

Each entry point accepts **exactly one function shape**: the function takes the
input and a `CancellationToken` and returns a `Task`.

| Your function | Entry point | Each call returns |
| --- | --- | --- |
| `Func<TIn, CancellationToken, Task<TOut>>` | `Create<TIn, TOut>` / `Wrap<TIn, TOut>` | `Result<TOut, LimitfulError>` |
| `Func<TIn, CancellationToken, Task>` (no value) | `Create<TIn>` / `Wrap<TIn>` | `Result<Unit, LimitfulError>` |
| `Func<TIn, CancellationToken, Task<Result<TOut, TFailure>>>` | `CreateFallible<TIn, TOut, TFailure>` / `WrapFallible<...>` | `Result<TOut, ControlledError<TFailure>>` |
| `Func<TIn, CancellationToken, Task<UnitResult<TFailure>>>` | `CreateFallible<TIn, TFailure>` / `WrapFallible<...>` | `Result<Unit, ControlledError<TFailure>>` |

One shape per entry point means:

- No call is ever ambiguous (CS0121).
- A plain function can never be mistaken for a Result-returning one.
- Compiler errors name the one shape that was expected.
- Result-returning functions get their own name (`Fallible`), because C# can't
  reliably choose between a `Task<TOut>` overload and a
  `Task<Result<TOut, TFailure>>` overload
  ([D-224](../../decisions.md#d-224-c-has-one-function-shape-per-entry-point-and-typed-expected-failures)).

Other shapes adapt in a one-line lambda:

```csharp
// No CancellationToken
RateController.Create<LoadUser, User>((input, _) => legacy.LoadAsync(input), concurrency: 8);

// ValueTask
RateController.Create<LoadUser, User>((input, ct) => cache.GetAsync(input, ct).AsTask(), concurrency: 8);

// Synchronous work
RateController.Create<Resize, Image>((input, _) => Task.FromResult(Resizer.Resize(input)), concurrency: 4);
```

**Type arguments.** C# can't infer `TIn` from a method group, so a method group
needs its type arguments written out: `Create<LoadUser, User>(...)`. A lambda with
typed parameters infers them:

```csharp
await using var loadUser = RateController.Create(
    (LoadUser input, CancellationToken executionToken) => repository.LoadUserAsync(input, executionToken),
    concurrency: 8);
```

**No result.** A function with no result uses `Create<TIn>`, and its success value
is `Limitful.Unit`. CSharpFunctionalExtensions has `UnitResult<E>` but no `Unit`
value type that can stand in for `TOut`. Passing a
value-returning function to `Create<TIn>` compiles and throws the value away. The
analyzer warns (LIM003).

## Functions that return failures

A function that reports expected failures as a `Result` uses the `Fallible` entry
points. Your failure type stays your type. It is never boxed into a `LimitfulError`:

```csharp
public sealed record NotFound(string UserId);

Task<Result<User, NotFound>> FindUserAsync(LoadUser input, CancellationToken ct);

await using var findUser = RateController.CreateFallible<LoadUser, User, NotFound>(
    repository.FindUserAsync, concurrency: 8);

Result<User, ControlledError<NotFound>> outcome = await findUser.RunAsync(new LoadUser("user-42"), ct);

string text = outcome.Match(
    onSuccess: user => user.Name,
    onFailure: error => error.Match(
        expected: notFound => $"no user {notFound.UserId}",
        library: limitful => limitful switch
        {
            QueueFullError => "busy",
            TaskFailedError failed => $"crashed: {failed.Cause.Message}",
            _ => limitful.Message,
        }));
```

```csharp
public abstract record ControlledError<TFailure> where TFailure : class
{
    private protected ControlledError() { }

    // Your function returned this failure.
    public sealed record Expected(TFailure Failure) : ControlledError<TFailure>;

    // Limitful's own outcome (queue full, timed out, cancelled...), or your function threw.
    public sealed record Library(LimitfulError Error) : ControlledError<TFailure>;

    public TResult Match<TResult>(Func<TFailure, TResult> expected, Func<LimitfulError, TResult> library);
}
```

- `Match` has two arms and covers every case without a `_` arm.
- Pattern matching works too: `ControlledError<NotFound>.Expected { Failure: var nf }`.
- `TFailure` must be a reference type
  ([D-211](../../decisions.md#d-211-c-worker-inputs-and-expected-failures-are-reference-types)).

## Job options

Every `RunAsync`, on a controller or a wrapped function, has two overloads, so the
simple call never sees options:

```csharp
await loadUser.RunAsync(new LoadUser("user-42"));                 // simple
await loadUser.RunAsync(new LoadUser("user-42"), ct);             // with cancellation
await loadUser.RunAsync(new LoadUser("user-42"), new JobOptions   // advanced
{
    Id = "load-42",
    Priority = 5,
    Deadline = StartDeadline.Within(TimeSpan.FromMilliseconds(500)),
}, ct);

await load.RunAsync(new LoadUser("user-42"), new JobOptions { Priority = 1 }, ct); // wrapped: the same
```

```csharp
public sealed record JobOptions
{
    public string? Id { get; init; }            // correlation only, not a dedup key
    public int? Priority { get; init; }         // band rules from the shared contract
    public int? Cost { get; init; }             // means something different per controller
    public StartDeadline? Deadline { get; init; }
}
```

Cancellation is the `CancellationToken` parameter, not a field, because that's
where C# callers expect it. Invalid options never throw. They return
`InvalidJobOptionsError`. Omit the second argument for the default token, or
use `waitCancellationToken: default` to select the token overload explicitly.

## Cancellation

There are two tokens, and they are never the same token
([D-226](../../decisions.md#d-226-c-caller-cancellation-never-reaches-running-work)):

| Token | Owned by | What cancelling it does |
| --- | --- | --- |
| The `waitCancellationToken` you pass to `RunAsync` | The caller | **While queued:** the call is removed and returns `CancelledError(Queued)`. **While running:** the call returns `CancelledError(Running)` immediately. The work keeps running and holds its slot until it returns, and its result is thrown away ([D-182](../../decisions.md#d-182-queued-cancellation-wins-the-caller-outcome-without-stopping-running-work)) |
| The execution token your function receives | The controller | Cancelled only when the call's execution timeout fires ([timeout stages](../../subsystems/queue-and-admission.md#timeout-stages)), or when a shutdown stops waiting for running work ([Lifecycle](#lifecycle-and-shutdown)). Never because a caller cancelled |

Pass a request token by name when you want cancellation at the call site:

```csharp
var outcome = await loadUser.RunAsync(
    new LoadUser("user-42"), waitCancellationToken: requestAborted);
```

If the request ends after execution starts, the caller receives
`CancelledError(Running)` and the work continues to occupy its slot.

**When your function throws `OperationCanceledException`:**

- If the controller's token was cancelled, the outcome is `TimedOutError(Execution)`
  or `CancelledError(Shutdown)`, depending on which one cancelled it.
- Otherwise it's `TaskFailedError`. An `OperationCanceledException` from your own
  `HttpClient` timeout is a failure in your code, not a Limitful cancellation.

If the caller has already cancelled, they already have `CancelledError(Running)`.
Whatever the function does afterwards shows up only in events.

## Outcomes and errors

Every call returns `Task<Result<...>>` and never throws for an expected outcome
([D-185](../../decisions.md#d-185-expected-outcomes-use-semantic-library-errors-and-result-values),
[D-209](../../decisions.md#d-209-c-results-use-csharpfunctionalextensions)).

```csharp
var outcome = await loadUser.RunAsync(new LoadUser("user-42"), ct);

string text = outcome.Match(
    onSuccess: user => user.Name,
    onFailure: error => error switch
    {
        QueueFullError => "busy",
        TimedOutError t => $"timed out in {t.Stage}",
        CancelledError c => $"cancelled while {c.Stage}",
        TaskFailedError t => $"crashed: {t.Cause.Message}",
        _ => error.Message,
    });

User user = await loadUser.RunAsync(new LoadUser("user-42"), ct).OrThrow(); // the opt-in throw
```

`OrThrow()` throws `LimitfulException`, carrying the error. When your function
threw, the original exception is its `InnerException`. On a `Fallible` call it
throws `ControlledFailureException<TFailure>` for your own failures.

| Error | When |
| --- | --- |
| `QueueFullError` | The queue is full and the overflow setting is reject |
| `WaitingRoomFullError` | Wait mode, and the waiting room is full too |
| `TimedOutError(Stage)` | `PreAdmission`, `QueueWait`, or `Execution` |
| `CancelledError(Stage)` | `Queued` or `Running` (the caller's token), or `Shutdown` (the controller is stopping or stopped) |
| `AlreadyQueuedError` | Deduplication found the same key already queued |
| `InvalidJobOptionsError(Reason)` | Bad or unsupported job options |
| `TaskFailedError(Cause)` | Your function threw |
| `UnmatchedGroupError<TGroup>`, `GroupMatcherFailedError<TGroup>` | Grouped controllers only: no group matched, or a group's predicate threw |
| `ControlledError<TFailure>.Expected` | `Fallible` functions only: your function returned a failure |

The `LimitfulError` hierarchy is closed: its constructor is `private protected`, so
only Limitful defines new errors. C# still asks for a `_` arm in a `switch` over a
class hierarchy, but no unknown error can ever reach it.

**Configuration mistakes throw** `ArgumentException` from `Create`, matching
TypeScript's synchronous `TypeError`. They are bugs, not runtime outcomes.

## Shared interfaces

Every public resource is a **sealed class**: `RateController<TIn, TOut>`,
`RateLimiter`, and so on. A few small interfaces let other utilities, and
your own code, depend on "a controller" without knowing which policy it is (for
example an [AsyncAccumulator](../../utilities/async-accumulator.md) that takes an
injected limiter). These are the `ILimitfulController` named by the
shared contract.

```csharp
// Anything you can call
public interface IControlled<TIn, TOut> where TIn : class
{
    string? Name { get; }
    Task<Result<TOut, LimitfulError>> RunAsync(TIn input, CancellationToken waitCancellationToken = default);
    Task<Result<TOut, LimitfulError>> RunAsync(TIn input, JobOptions options, CancellationToken waitCancellationToken = default);
}

public interface IControlled<TIn, TOut, TFailure> where TIn : class where TFailure : class
{
    string? Name { get; }
    Task<Result<TOut, ControlledError<TFailure>>> RunAsync(TIn input, CancellationToken waitCancellationToken = default);
    Task<Result<TOut, ControlledError<TFailure>>> RunAsync(TIn input, JobOptions options, CancellationToken waitCancellationToken = default);
}

// Anything that owns a queue and a budget
public interface IControllerResource : IAsyncDisposable
{
    bool CanStartNow(AdmissionOptions? options = null);
    StartEstimate? EstimatedStartAt(AdmissionOptions? options = null);
    ControllerSnapshot Snapshot();
    Task StopAsync(ShutdownMode mode = ShutdownMode.Drain, CancellationToken ct = default);
}

public interface ILimitfulController<TIn, TOut> : IControlled<TIn, TOut>, IControllerResource
    where TIn : class;

public interface ILimitfulController<TIn, TOut, TFailure> : IControlled<TIn, TOut, TFailure>, IControllerResource
    where TIn : class where TFailure : class;

public interface ILimitfulLimiter : IControllerResource
{
    Controlled<TIn, TOut> Wrap<TIn, TOut>(
        Func<TIn, CancellationToken, Task<TOut>> work, string? name = null) where TIn : class;
    Controlled<TIn, Unit> Wrap<TIn>(
        Func<TIn, CancellationToken, Task> work, string? name = null) where TIn : class;
    Controlled<TIn, TOut, TFailure> WrapFallible<TIn, TOut, TFailure>(
        Func<TIn, CancellationToken, Task<Result<TOut, TFailure>>> work, string? name = null)
        where TIn : class where TFailure : class;
    Controlled<TIn, Unit, TFailure> WrapFallible<TIn, TFailure>(
        Func<TIn, CancellationToken, Task<UnitResult<TFailure>>> work, string? name = null)
        where TIn : class where TFailure : class;

    // Composition: wrap something that is already controlled (see below)
    Controlled<TIn, TOut> Wrap<TIn, TOut>(IControlled<TIn, TOut> inner, string? name = null)
        where TIn : class;
    Controlled<TIn, TOut, TFailure> Wrap<TIn, TOut, TFailure>(IControlled<TIn, TOut, TFailure> inner, string? name = null)
        where TIn : class where TFailure : class;
}

public sealed class Controlled<TIn, TOut> : IControlled<TIn, TOut> where TIn : class { }
public sealed class Controlled<TIn, TOut, TFailure> : IControlled<TIn, TOut, TFailure>
    where TIn : class where TFailure : class { }
```

**Snapshots without hiding.** Each concrete type returns its own snapshot from a
public `Snapshot()` (for example `RateControllerSnapshot`) and implements
`IControllerResource.Snapshot()` explicitly. Code holding the interface gets the
shared `ControllerSnapshot`. Code holding the concrete type gets everything, with no
`new` hiding.

Grouped types implement `IControlled` and `IAsyncDisposable` but not
`IControllerResource`, because their admission questions need a group
([grouped-rate-controller.md](./grouped-rate-controller.md)).

Admission queries are advisory and never reserve anything
([D-113](../../decisions.md#d-113-admission-estimation-is-advisory-and-never-reserves-capacity)).
`EstimatedStartAt` returns `null` when no honest estimate exists. The value says
whether it was computed or statistical:

```csharp
public abstract record StartEstimate(TimeSpan StartsIn);
public sealed record ComputedEstimate(TimeSpan StartsIn) : StartEstimate(StartsIn);
public sealed record StatisticalEstimate(TimeSpan StartsIn, int SampleSize) : StartEstimate(StartsIn);
```

## Lifecycle and shutdown

- **Lazy.** `Create` starts nothing. The first call does.
- **`StopAsync(ShutdownMode.Drain)`** (also what `DisposeAsync` does):
  - stops accepting calls; new calls return `CancelledError(Shutdown)`
    ([D-071](../../decisions.md#d-071-enqueues-stop-immediately-once-shutdown-begins));
  - runs everything already queued;
  - waits for running calls.
- **`StopAsync(ShutdownMode.CancelPending)`**:
  - stops accepting calls;
  - returns `CancelledError(Shutdown)` to every queued call;
  - waits for running calls
    ([D-070](../../decisions.md#d-070-shutdown-is-either-drain-or-cancel-pending)).
- **A drain can escalate, never relax.** `StopAsync(ShutdownMode.CancelPending)`
  during a drain cancels the calls still queued, and running calls finish. A
  later `StopAsync(ShutdownMode.Drain)` changes nothing ([D-241](../../decisions.md#d-241-a-drain-may-escalate-to-cancel-pending-never-the-reverse)).
- **Shutdown doesn't wait forever**
  ([D-227](../../decisions.md#d-227-c-shutdown-waits-for-running-work-only-up-to-a-timeout)).
  Running calls are never cut off, but a stuck call must not hang the process:
  - **When `StopAsync`'s token is cancelled, shutdown escalates:**
    1. Queued calls are cancelled, as with `CancelPending`.
    2. The token each running function received is cancelled.
    3. `StopAsync` returns without waiting any longer.
    4. Callers still waiting on those running calls get `CancelledError(Shutdown)`.
       Anything the calls return later is thrown away and reported only in events.

    This is the same contract as `IHostedService.StopAsync`.
  - **`DisposeAsync` has no token.** It waits up to the `ShutdownTimeout` option
    (default 30 seconds, the same as the .NET generic host's default) and then
    escalates the same way. `ShutdownTimeout = Timeout.InfiniteTimeSpan` waits
    forever.
- **`DisposeAsync` can safely be called more than once**, as .NET's dispose
  guidelines require.
- **Stopping a limiter** stops every function it wrapped. Calling one afterwards
  returns `CancelledError(Shutdown)` immediately.

## Snapshots and events

`Snapshot()` returns an immutable record. Every controller's snapshot extends:

```csharp
public record ControllerSnapshot(
    ControllerState State, int Queued, int InFlight, int WaitingForAdmission,
    long Accepted, long Rejected, long Completed, long Failed);

public enum ControllerState { Created, Running, Draining, Cancelling, Disposed }
```

Events are C# events with immutable record arguments, shared by every controller.
Each one carries `Function`, the `name` given to `Wrap` (`null` for a
single-function controller), so a limiter's events show which function they came
from:

```csharp
database.JobStarted   += (_, e) => ...; // e.JobId, e.Function
database.JobCompleted += (_, e) => ...; // e.JobId, e.Function, e.Duration, e.Discarded
database.JobFailed    += (_, e) => ...; // e.JobId, e.Function, e.Source (Threw or Returned),
                                         // e.Exception or e.ReturnedFailure, e.Discarded
database.JobRejected  += (_, e) => ...; // e.JobId, e.Function, e.Reason (a LimitfulError)
database.JobCancelled += (_, e) => ...; // e.JobId, e.Function, e.Stage
database.JobTimedOut  += (_, e) => ...; // e.JobId, e.Function, e.Stage
```

`JobCompleted` and `JobFailed` fire when the work actually returns.
`e.Discarded` is `true` when the caller had already received a cancellation or
timeout, so the result reached no one. `e.ReturnedFailure` is an `object` because
one limiter wraps functions with different failure types.

A limiter's snapshot and events cover every function it wrapped. A throwing event
handler never affects the controller.

## Composing controllers

A wrapped function, and a single-function controller, are both `IControlled`.
`Wrap` accepts one directly, infers its types, and merges its errors into one
Result instead of nesting one Result inside another:

```csharp
var paced = throughput.Wrap<CallApi, Response>(client.CallAsync, name: "call-api");
var limited = connections.Wrap(paced); // Controlled<CallApi, Response>, named "call-api"
```

A `Fallible` function keeps its `ControlledError<TFailure>` through every layer.
The outer layer's own errors arrive as `ControlledError<TFailure>.Library`.

As in the [throughput spec](../../utilities/throughput-controller.md#composition-and-chaining),
the order matters, and neither order is one atomic gate. Here a rate slot is held
while waiting for throughput credit.

## Analyzers

The core package ships Roslyn analyzers in its NuGet `analyzers` folder, so there's
nothing extra to install
([D-228](../../decisions.md#d-228-c-ships-roslyn-analyzers-with-the-core-package)):

| ID | Severity | Catches |
| --- | --- | --- |
| LIM001 | Warning | A `Result` from `RunAsync` is ignored, as in `await load.RunAsync(input);` used as a statement, so a failure would disappear silently. Use the value, call `.OrThrow()`, or discard on purpose with `_ =` |
| LIM002 | Warning | `TIn` or `TFailure` is `string`, an array, or a delegate, which `where ... : class` cannot exclude |
| LIM003 | Warning | A function that returns a value is passed to `Create<TIn>` / `Wrap<TIn>`, which throws the value away |
| LIM004 | Error | A required option set in an initializer is missing, such as `Groups` on grouped options or `GroupBy` on dynamic group options. `Create` would throw |

## Dependency injection and the Generic Host

Use `IControlled<TIn, TOut>` when a service only needs to call an operation.
Both a single-function controller and a function wrapped by a shared limiter
implement it. This lets an app move from a dedicated limit to a shared one
by changing registration alone.

The proposed [DI and hosting design](./dependency-injection.md) shows how
to register a group of operations, bind configuration, and keep scoped
dependencies alive through cancellation. It also covers the
[project and host lifetime](./dependency-injection.md#project-and-host-lifetime).

### Other policy registrations

The policy pages also sketch direct `IServiceCollection` extensions.
`Add*Controller<TService, TIn, TOut>` binds one operation.
`Add*Limiter` registers a shared limiter, optionally keyed by name. Each
resource has one container-owned lifetime. Resolve its options once from
the root provider and resolve the work service in a fresh execution scope.
The proposed host coordinator starts registered worker pools at host startup
and stops controllers and workers before their synchronization providers,
health checks, and adapters.

- [Rate control](./rate-controller.md#with-the-generic-host)
- [Throughput control](./throughput-controller.md#with-the-generic-host)
- [Grouped rate control](./grouped-rate-controller.md#with-the-generic-host)
- [Dynamic groups](./dynamic-group-controller.md#with-the-generic-host)
- [Parallel workers](./parallel-workers.md#with-the-generic-host)
- [Redis synchronization](./redis-synchronization.md#with-the-generic-host)

## Differences from TypeScript

| Topic | TypeScript | C# |
| --- | --- | --- |
| Creation | `createRateController(work, options)` | `RateController.Create(work, ...)` |
| Wrapped function | A function returning `ResultAsync` | A `Controlled<TIn, TOut>` object with `RunAsync` and a `Name` |
| Result-returning functions | Overload inference | Separate `CreateFallible` / `WrapFallible`, because C# overloads on `Task<T>` and `Task<Result<T, E>>` are ambiguous |
| Expected failure | `task-failed` with `source: "returned-error"` | `ControlledError<TFailure>.Expected`, typed |
| Job options | Attachment point still open; no second argument allowed | A second `RunAsync` overload |
| Cancellation | `AbortSignal` (open) | The caller's token, separate from the token the work receives |
| Events | One `subscribe` with a discriminated union | Named C# events with record arguments |
| Group names | String-literal union | An enum; otherwise the same grouped shape ([grouped-rate-controller.md § Differences](./grouped-rate-controller.md#differences-from-typescript)) |

## Decisions to confirm

1. **`JobOptions` as a second `RunAsync` overload.** TypeScript ruled out a second
   argument for its own reasons. In C#, an overload is the normal idiom and keeps
   the simple call unchanged.
2. **Bounded shutdown**
   ([D-227](../../decisions.md#d-227-c-shutdown-waits-for-running-work-only-up-to-a-timeout)).
   A 30-second `ShutdownTimeout` adds to the shared shutdown rule (D-070), so the
   other languages need the same rule.
3. **Returning `CancelledError(Running)` right away**
   ([D-226](../../decisions.md#d-226-c-caller-cancellation-never-reaches-running-work)).
   The shared rule (D-182) says cancellation wins the caller's outcome but doesn't
   say when that outcome is delivered. C# delivers it immediately, matching
   AsyncAccumulator
   ([D-187](../../decisions.md#d-187-accumulator-item-and-instance-signals-have-distinct-effects)).
4. **Hosting package boundary.** The [DI proposal](./dependency-injection.md#project-and-host-lifetime)
   bundles host coordination with registration. [D-234](../../decisions.md#d-234-c-hosting-integration-registers-singletons-and-stops-them-with-the-host)
   sketches a separate hosting package.
