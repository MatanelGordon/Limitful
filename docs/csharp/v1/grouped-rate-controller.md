# GroupedRateController in C#

The C# surface of [GroupedRateController](../../utilities/grouped-rate-controller.md):
different concurrency limits for a **fixed** set of groups. For example, premium
work gets 8 slots and free work gets 2, with an optional limit on the total. The
shared pieces are in [controller.md](./controller.md).

This page mirrors the TypeScript design section by section
([typescript/v1/grouped-rate-controller.md](../../typescript/v1/grouped-rate-controller.md),
[D-219](../../decisions.md#d-219-typescript-grouped-rate-control-uses-a-common-static-routing-shape)).
Every difference is listed in [Differences from TypeScript](#differences-from-typescript)
([D-221](../../decisions.md#d-221-c-grouped-rate-control-mirrors-the-typescript-routing-shape)).

> Intended public surface. Illustrative until the binding exists.

Like the other controllers, it has two separate public types:

- `GroupedRateController<TIn, TOut, TGroup>` binds one function and exposes
  `RunAsync(input)`.
- `GroupedRateLimiter<TRouting, TGroup>` owns one grouped scheduling
  budget and exposes `Wrap(function)` for multiple functions.

No type exposes both operations.

## Static groups, not dynamic keys

Groups are declared once at creation and are never added, removed, or reconfigured
([D-060](../../decisions.md#d-060-groups-are-static)):

| Use | Appropriate utility |
| --- | --- |
| A known set such as premium, free and internal | `GroupedRateController` |
| Unbounded runtime values such as tenant IDs, API keys, or IP addresses | [`DynamicGroupController`](../../utilities/dynamic-group-controller-draft.md) |

Routing is by **per-group predicate**. `groupBy`, a function that returns a key,
belongs to `DynamicGroupController`, where the keys aren't known in advance.

## Group names are an enum

TypeScript infers a string-literal union from the group names. The C# equivalent
is an enum, so names such as `Tier.Premium` are checked by the compiler in
admission queries, snapshots and errors:

```csharp
public enum Tier { Premium, Free, Internal }
```

One C#-only caution: an enum field that is never set holds 0, here `Premium`. A
predicate such as `input.Tier == Tier.Premium` would then match calls that never
chose a tier. Where that can happen, start the enum at 1 or make 0 an explicit
`Unknown`.

## The simple user: one grouped function

```csharp
public sealed record SendMessage(Tier Tier, Message Message);

await using var send = GroupedRateController.Create<SendMessage, Tier>(
    messenger.SendAsync,
    groups:
    [
        new(Tier.Premium, concurrency: 8, matches: input => input.Tier == Tier.Premium),
        new(Tier.Free, concurrency: 2, matches: input => input.Tier == Tier.Free),
    ]);

await send.RunAsync(new SendMessage(Tier.Premium, message), ct).OrThrow();
```

The controller captures one function. `RunAsync` receives one input object, and the
group predicates inspect that same object before the call is queued.

Without `GlobalConcurrency`, the two groups are independent and can reach ten
in-flight calls in total. Each group's own limit is always enforced.

## The advanced user: many functions sharing grouped limits

A grouped limiter needs one common routing shape, because every group predicate
must be able to inspect every wrapped function's input. Individual functions can
add their own fields, but they must keep the shared routing fields:

```csharp
public interface IRequestRouting
{
    Tier Tier { get; }
}

public sealed record LoadUser(Tier Tier, string UserId) : IRequestRouting;
public sealed record SaveReport(Tier Tier, Report Report) : IRequestRouting;

await using var limiter = GroupedRateLimiter.Create(new GroupedRateLimiterOptions<IRequestRouting, Tier>
{
    Groups =
    [
        new(Tier.Premium, concurrency: 8, matches: input => input.Tier == Tier.Premium),
        new(Tier.Free, concurrency: 2, matches: input => input.Tier == Tier.Free),
    ],
    DefaultGroup = new(Tier.Internal, concurrency: 4),
    GlobalConcurrency = 10,
    MaxQueuedPerGroup = 100,
});

var loadUser = limiter.Wrap<LoadUser, User>(repository.LoadUserAsync, name: "load-user");
var saveReport = limiter.Wrap<SaveReport>(repository.SaveReportAsync, name: "save-report");

var user = await loadUser.RunAsync(new LoadUser(Tier.Premium, "user-42"), ct);
var saved = await saveReport.RunAsync(new SaveReport(Tier.Free, report), ct);
```

`Groups` is set in the initializer like every other option. A limiter that needs
nothing but groups has a shorthand, the same way `RateLimiter.Create(concurrency: 8)`
does:

```csharp
await using var limiter = GroupedRateLimiter.Create<IRequestRouting, Tier>(groups:
[
    new(Tier.Premium, concurrency: 8, matches: input => input.Tier == Tier.Premium),
    new(Tier.Free, concurrency: 2, matches: input => input.Tier == Tier.Free),
]);
```

The premium limit of eight applies to premium `loadUser` and `saveReport` calls
combined. The free limit works the same way, and no more than ten calls run in
total.

A function without the routing fields doesn't compile:

```csharp
public sealed record LoadProfile(string UserId); // does not implement IRequestRouting

// Compile error: LoadProfile does not satisfy 'where TIn : class, IRequestRouting'.
var invalid = limiter.Wrap<LoadProfile, Profile>(repository.LoadProfileAsync);
```

## Proposed public shape

```csharp
public sealed record GroupDefinition<TRouting, TGroup>
    where TRouting : class where TGroup : struct, Enum
{
    public GroupDefinition(TGroup name, int concurrency, Func<TRouting, bool> matches);

    public TGroup Name { get; }
    public int Concurrency { get; }
    public Func<TRouting, bool> Matches { get; }
    public int? MaxQueued { get; init; }               // overrides MaxQueuedPerGroup
    public Overflow? Overflow { get; init; }           // overrides Overflow
    public TimeSpan? QueueWaitTimeout { get; init; }   // overrides QueueWaitTimeout
    public TimeSpan? ExecutionTimeout { get; init; }   // overrides ExecutionTimeout
}

public sealed record DefaultGroupDefinition<TGroup> where TGroup : struct, Enum
{
    public DefaultGroupDefinition(TGroup name, int concurrency);

    public TGroup Name { get; }
    public int Concurrency { get; }
    public int? MaxQueued { get; init; }
    public Overflow? Overflow { get; init; }
    public TimeSpan? QueueWaitTimeout { get; init; }
    public TimeSpan? ExecutionTimeout { get; init; }
}

// The scheduling options shared by the controller and the limiter
public abstract record GroupedRateSchedulingOptions<TRouting, TGroup>
    where TRouting : class where TGroup : struct, Enum
{
    public IReadOnlyList<GroupDefinition<TRouting, TGroup>> Groups { get; init; } = []; // non-empty; copied at creation
    public DefaultGroupDefinition<TGroup>? DefaultGroup { get; init; }      // null: unmatched calls fail
    public int? GlobalConcurrency { get; init; }                            // null: groups are independent
    public int? MaxQueuedPerGroup { get; init; }
    public Overflow Overflow { get; init; } = Overflow.Reject;
    public TimeSpan? QueueWaitTimeout { get; init; }
    public TimeSpan? ExecutionTimeout { get; init; }
    public TimeSpan ShutdownTimeout { get; init; } = TimeSpan.FromSeconds(30);
    public TimeProvider Time { get; init; } = TimeProvider.System;
    public SynchronizationProvider? Synchronization { get; init; } // carries its own scope
}

// One-function controller: may deduplicate by the full input
public sealed record GroupedRateControllerOptions<TIn, TGroup>
    : GroupedRateSchedulingOptions<TIn, TGroup>
    where TIn : class where TGroup : struct, Enum
{
    public Func<TIn, string>? DeduplicateBy { get; init; }
}

// Limiter: no deduplication here; see WithDeduplication
public sealed record GroupedRateLimiterOptions<TRouting, TGroup>
    : GroupedRateSchedulingOptions<TRouting, TGroup>
    where TRouting : class where TGroup : struct, Enum;

public static class GroupedRateController
{
    // Each entry point has a groups-only overload and an options overload.
    public static GroupedRateController<TIn, TOut, TGroup> Create<TIn, TOut, TGroup>(
        Func<TIn, CancellationToken, Task<TOut>> work,
        IReadOnlyList<GroupDefinition<TIn, TGroup>> groups)
        where TIn : class where TGroup : struct, Enum;

    public static GroupedRateController<TIn, TOut, TGroup> Create<TIn, TOut, TGroup>(
        Func<TIn, CancellationToken, Task<TOut>> work,
        GroupedRateControllerOptions<TIn, TGroup> options)
        where TIn : class where TGroup : struct, Enum;

    // Create<TIn, TGroup> for functions with no value, and
    // CreateFallible<TIn, TOut, TFailure, TGroup> / CreateFallible<TIn, TFailure, TGroup>
    // for Result-returning functions (controller.md § Functions you can control).
}

public sealed class GroupedRateController<TIn, TOut, TGroup> : IControlled<TIn, TOut>, IAsyncDisposable
    where TIn : class where TGroup : struct, Enum
{
    // RunAsync(input, ct) and RunAsync(input, JobOptions, ct)
    public bool CanStartNowFor(TGroup group);
    public StartEstimate? EstimatedStartAtFor(TGroup group);
    public GroupedRateControllerSnapshot<TGroup> Snapshot();
    public Task StopAsync(ShutdownMode mode = ShutdownMode.Drain, CancellationToken ct = default);
    // events: see Snapshot and events
}

public static class GroupedRateLimiter
{
    public static GroupedRateLimiter<TRouting, TGroup> Create<TRouting, TGroup>(
        IReadOnlyList<GroupDefinition<TRouting, TGroup>> groups)
        where TRouting : class where TGroup : struct, Enum;

    public static GroupedRateLimiter<TRouting, TGroup> Create<TRouting, TGroup>(
        GroupedRateLimiterOptions<TRouting, TGroup> options)
        where TRouting : class where TGroup : struct, Enum;
}

public sealed class GroupedRateLimiter<TRouting, TGroup> : IAsyncDisposable
    where TRouting : class where TGroup : struct, Enum
{
    public GroupedRateLimiterView<TIn, TGroup> WithDeduplication<TIn>(
        Func<TIn, string> selectKey) where TIn : class, TRouting;

    public Controlled<TIn, TOut> Wrap<TIn, TOut>(
        Func<TIn, CancellationToken, Task<TOut>> work, string? name = null) where TIn : class, TRouting;
    public Controlled<TIn, Unit> Wrap<TIn>(
        Func<TIn, CancellationToken, Task> work, string? name = null) where TIn : class, TRouting;
    // WrapFallible and Wrap(IControlled) as in controller.md, with the same TRouting constraint

    public bool CanStartNowFor(TGroup group);
    public StartEstimate? EstimatedStartAtFor(TGroup group);
    public GroupedRateControllerSnapshot<TGroup> Snapshot();
    public Task StopAsync(ShutdownMode mode = ShutdownMode.Drain, CancellationToken ct = default);
    // events: see Snapshot and events
}

// A typed view over the same limiter: Wrap only
public sealed class GroupedRateLimiterView<TIn, TGroup>
    where TIn : class where TGroup : struct, Enum
{
    public Controlled<TTask, TOut> Wrap<TTask, TOut>(
        Func<TTask, CancellationToken, Task<TOut>> work, string? name = null) where TTask : class, TIn;
    // the same other Wrap / WrapFallible shapes
}
```

None of these types has a public constructor or can be subclassed, and a live
controller's groups and bound function can't be replaced.

## Queued deduplication

A one-function grouped controller sets `DeduplicateBy` in its options. The selector
receives the full input, including both the routing and the operation fields:

```csharp
await using var send = GroupedRateController.Create<SendMessage, Tier>(
    messenger.SendAsync,
    new GroupedRateControllerOptions<SendMessage, Tier>
    {
        Groups = groups,
        DeduplicateBy = input => input.Message.Id,
    });
```

A grouped limiter uses an explicitly typed view, the C# form of TypeScript's
`withDeduplication`
([D-222](../../decisions.md#d-222-typescript-factory-deduplication-uses-typed-configuration-views)).
The selected input must extend the limiter's routing shape, so the resulting
wrapper is still valid for the group predicates:

```csharp
var sendMessage = limiter
    .WithDeduplication<SendMessage>(input => input.Message.Id)
    .Wrap<SendMessage>(messageProvider.SendAsync);
```

The view shares the original limiter's per-group queues, group limits, optional
global limit, events, snapshot, and shutdown. It doesn't create another set of
groups. The selector returns an exact string and runs once, when the call is
submitted.

Still open in the shared design: whether deduplication keys are global across
groups or scoped to each group, and whether they are coordinated across processes.

## Configuration validation

`Create` throws `ArgumentException` before any resource exists when:

- `Groups` is empty or was never set. C# can't require a non-empty list at compile
  time, as TypeScript's tuple type does, so `Groups` is an ordinary initializer
  property, checked here, rather than a constructor parameter
  ([D-225](../../decisions.md#d-225-c-options-take-required-values-as-constructor-parameters));
- a group name is duplicated, including the default group's name;
- `TGroup` is a `[Flags]` enum;
- a concurrency or queue bound is not a positive integer;
- `GlobalConcurrency` is set but invalid;
- synchronization is configured with a provider that can't claim a group slot and
  a global slot atomically.

The group list and definitions are copied at creation. Changing the caller's list
afterwards can't reconfigure a live controller.

`MaxQueuedPerGroup`, `Overflow`, `QueueWaitTimeout` and `ExecutionTimeout` are defaults
for every group. A group
or the default group can override them for itself. All of these are static: none
can change after creation.

## Matching and unmatched input

- Predicates must be pure and synchronous, run only when a call is submitted, and
  never do I/O.
- The list keeps declaration order, but whether the first match wins when several
  match is still open in the shared spec. Until that's settled, predicates must be
  mutually exclusive, and callers must not depend on overlap order.
- If no predicate matches:
  - a configured `DefaultGroup` receives the call; or
  - the call returns `UnmatchedGroupError<TGroup>`, listing the groups it was
    checked against.
- The spec calls the second case "throw". C# returns it as an expected error, like
  TypeScript's `Err`. `.OrThrow()` is the opt-in throw
  ([D-061](../../decisions.md#d-061-unmatched-items-route-to-a-default-group-or-throw)).
- A predicate that throws fails that call before it enters any queue, with
  `GroupMatcherFailedError<TGroup>`. Later predicates are not tried: that could
  silently route a call after a broken policy check.

```csharp
public sealed record UnmatchedGroupError<TGroup>(IReadOnlyList<TGroup> CheckedGroups) : LimitfulError
    where TGroup : struct, Enum;

public sealed record GroupMatcherFailedError<TGroup>(TGroup Group, Exception Cause) : LimitfulError
    where TGroup : struct, Enum;
```

## Admission queries

An unqualified `CanStartNow()` would be misleading, because whether a call can
start depends on its group. The grouped types therefore ask for a group, with the
same names as TypeScript:

```csharp
limiter.CanStartNowFor(Tier.Premium);
limiter.EstimatedStartAtFor(Tier.Free);
```

These queries don't run predicates, reserve capacity, or submit work. They're
advisory. A rate-based completion time is generally unknowable, so
`EstimatedStartAtFor` normally returns `null`.

## Snapshot and events

```csharp
public sealed record GroupSnapshot<TGroup>(
    TGroup Name, int Concurrency, int InFlight, int Queued, int WaitingForAdmission,
    int AvailableSlots, long Accepted, long Rejected, long Completed, long Failed)
    where TGroup : struct, Enum;

public sealed record GlobalSnapshot(int Concurrency, int InFlight, int AvailableSlots);

public sealed record GroupedRateControllerSnapshot<TGroup>(
    ControllerState State,
    int InFlight,
    int Queued,
    IReadOnlyList<GroupSnapshot<TGroup>> Groups, // declaration order, default group last
    GlobalSnapshot? Global,                      // null: no global limit
    SynchronizationEnforcement? Synchronization) // null: no provider
    where TGroup : struct, Enum
{
    public GroupSnapshot<TGroup> For(TGroup group);
}
```

Groups appear as an ordered list, as in TypeScript, and `For` looks one up by name.

Every job event that happens after routing carries the group. Routing failures have
their own events:

```csharp
limiter.JobStarted         += (_, e) => ...; // e.JobId, e.Function, e.Group
limiter.JobCompleted       += (_, e) => ...; // ... e.Group
// JobFailed, JobRejected, JobCancelled, JobTimedOut likewise carry e.Group
limiter.GroupUnmatched     += (_, e) => ...; // e.JobId, e.Function, e.CheckedGroups
limiter.GroupMatcherFailed += (_, e) => ...; // e.JobId, e.Function, e.Group, e.Exception
```

A limiter's snapshot and events cover every function it wrapped. A one-function
controller reports only its bound function.

## Scheduling and lifecycle

- Every call first takes a slot in its group.
- With `GlobalConcurrency`, every call also takes a global slot, in the same atomic
  step.
- When the global limit is the bottleneck, the longest-waiting eligible call starts
  next, whatever its group
  ([D-186](../../decisions.md#d-186-grouped-global-ceiling-is-optional-with-global-fcfs-contention)).
- A full group is skipped while other groups' calls proceed.
- `StopAsync(Drain)` and `StopAsync(CancelPending)` apply to every group and, for a
  limiter, to every wrapped function. Shutdown is bounded the same way as the other
  controllers ([controller.md § Lifecycle](./controller.md#lifecycle-and-shutdown)).
- Stopping a single group isn't offered, because what it would mean is still open.
- Reserved shares aren't offered; the feature is deferred
  ([D-132](../../decisions.md#d-132-reserved-group-shares-are-accepted-in-direction-and-deferred-in-scope)).

## With the Generic Host

```csharp
var builder = Host.CreateApplicationBuilder(args);

// Simple: one grouped function. Messenger is resolved per call.
builder.Services.AddGroupedRateController<Messenger, SendMessage, Tier>(
    (messenger, input, ct) => messenger.SendAsync(input, ct),
    groups:
    [
        new(Tier.Premium, concurrency: 8, matches: input => input.Tier == Tier.Premium),
        new(Tier.Free, concurrency: 2, matches: input => input.Tier == Tier.Free),
    ]);

// Advanced: one grouped budget for every API call, with options from the container
builder.Services.AddGroupedRateLimiter(sp => new GroupedRateLimiterOptions<IRequestRouting, Tier>
{
    Groups =
    [
        new(Tier.Premium, concurrency: 8, matches: input => input.Tier == Tier.Premium),
        new(Tier.Free, concurrency: 2, matches: input => input.Tier == Tier.Free),
    ],
    DefaultGroup = new(Tier.Internal, concurrency: 4),
    GlobalConcurrency = 10,
    Time = sp.GetRequiredService<TimeProvider>(),
    Synchronization = sp.GetKeyedService<SynchronizationProvider>("api-tiers"),
});

builder.Services.AddHostedService<RequestProcessor>();

await builder.Build().RunAsync();
```

```csharp
public sealed class RequestProcessor(
    GroupedRateController<SendMessage, Unit, Tier> send,
    GroupedRateLimiter<IRequestRouting, Tier> api,
    UserRepository repository) : BackgroundService
{
    private readonly Controlled<LoadUser, User> _loadUser =
        api.Wrap<LoadUser, User>(repository.LoadUserAsync, name: "load-user");

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!api.CanStartNowFor(Tier.Free)) return; // advisory

        var user = await _loadUser.RunAsync(new LoadUser(Tier.Free, "user-42"), stoppingToken);
        // ...
    }
}
```

- **No key is needed for the limiter.** Its type,
  `GroupedRateLimiter<IRequestRouting, Tier>`, already identifies it. Add a
  key only to register two grouped limiters with the same routing type and enum.
- **Lifetime and shutdown** follow
  [controller.md § Dependency injection](./controller.md#dependency-injection-and-the-generic-host).

## Defaults and unresolved behavior

| Option | C# surface | Shared status |
| --- | --- | --- |
| Groups | `Groups` initializer property; required and non-empty (checked at creation) | Static groups decided |
| Group names | An enum (`TGroup`) | Duplicate-name validation proposed |
| Group concurrency | Required positive integer per group | Decided |
| Default group | None | Unmatched behavior decided; C# returns `UnmatchedGroupError<TGroup>` |
| Global concurrency | None | Optional and off by default |
| Global contention | Longest-waiting eligible call | Decided |
| Predicate overlap | Predicates must be mutually exclusive | First match versus multiple matches is open |
| Queue storage | Bounded per group | Implementation decision |
| Group shutdown | Not offered | Open |
| Reserved shares | Not offered | Deferred |
| Adaptive capacity | Not offered | Per-group versus global adaptation not defined |
| Per-call `JobOptions` | Second `RunAsync` overload | TypeScript's attachment point is still open |
| Queued deduplication | `DeduplicateBy` for a controller; `WithDeduplication<TIn>` view for a limiter | Scope across groups, in flight, and across processes is open |
| `ShutdownTimeout` | 30 seconds | Proposed ([D-227](../../decisions.md#d-227-c-shutdown-waits-for-running-work-only-up-to-a-timeout)) |

## Differences from TypeScript

| Topic | TypeScript | C# |
| --- | --- | --- |
| Group names | String-literal union inferred from the tuple | An enum |
| Non-empty groups | Compile-time tuple type | Checked at creation |
| Result-returning functions | `wrap` overload | `WrapFallible` / `CreateFallible` ([controller.md](./controller.md#functions-you-can-control)) |
| Routing errors | `unmatched-group` / `group-matcher-failed` in the error union | `UnmatchedGroupError<TGroup>` / `GroupMatcherFailedError<TGroup>` |
| Global snapshot | `{ enabled: false }` or `{ enabled: true, ... }` | `GlobalSnapshot?`, `null` when off |
| Events | `subscribe` with group-tagged events | Named C# events whose arguments carry `Group` |
| Per-call `JobOptions` | Not yet exposed | Second `RunAsync` overload (D-220, open) |
| Clock | `clock` and `scheduler` | `Time` (`TimeProvider`) |
| Shutdown | `shutdown(mode)` | `StopAsync(mode, ct)` plus `ShutdownTimeout` |
