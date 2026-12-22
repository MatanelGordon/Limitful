# DynamicGroupController in C#

The C# surface of the draft
[DynamicGroupController utility](../../utilities/dynamic-group-controller-draft.md).
It runs one rate or throughput controller per **dynamic group**: a tenant, API key,
customer, IP address or shard discovered at runtime. The name is accepted by
[D-229](../../decisions.md#d-229-dynamic-keyed-grouping-is-named-dynamicgroupcontroller).
Each dynamic group controller is either **rate** or **throughput** for all its
groups, and you choose which explicitly when you create it
([D-236](../../decisions.md#d-236-a-dynamic-group-controller-has-one-explicit-policy)).

This page mirrors the TypeScript design section by section
([typescript/v1/dynamic-group-controller.md](../../typescript/v1/dynamic-group-controller.md)).
Every difference is listed in [Differences from TypeScript](#differences-from-typescript)
([D-231](../../decisions.md#d-231-c-dynamicgroupcontroller-mirrors-the-typescript-surface)).
Shared pieces (function shapes, errors, cancellation, shutdown) are in
[controller.md](./controller.md).

> Intended public surface. Illustrative until the binding exists.

The dynamic group controller manages the lifecycle of the per-group controllers;
it does no scheduling itself. Each group's child controller owns admission,
queueing, timeouts and running your function. The dynamic group controller owns:

- choosing each call's group, and configuring it;
- creating a group's controller on first use;
- keeping the number of groups bounded, and evicting idle ones;
- aggregate snapshots, events, and shutdown.

- [Static groups versus dynamic keys](#static-groups-versus-dynamic-keys)
- [The two roles](#the-two-roles)
- [The simple user](#the-simple-user-one-function-per-dynamic-group)
- [The advanced user](#the-advanced-user-multiple-functions-per-dynamic-group)
- [Input and group-key rules](#input-and-group-key-rules)
- [Rate or throughput: chosen once, explicitly](#rate-or-throughput-chosen-once-explicitly)
- [Proposed public shape](#proposed-public-shape)
- [Queued deduplication](#queued-deduplication)
- [Group lifecycle and capacity](#group-lifecycle-and-capacity)
- [Typed outcomes](#typed-outcomes)
- [Snapshots and events](#snapshots-and-events)
- [Configuration validation](#configuration-validation)
- [With the Generic Host](#with-the-generic-host)
- [Defaults](#defaults)
- [Differences from TypeScript](#differences-from-typescript)
- [Decisions to confirm](#decisions-to-confirm)

## Static groups versus dynamic keys

| Use | Utility |
| --- | --- |
| A fixed set such as premium, free and internal | [`GroupedRateController`](./grouped-rate-controller.md) |
| Runtime values such as tenant IDs, API keys and IP addresses | `DynamicGroupController` |

Group keys can be attacker-controlled: a client can send a new API key with every
request. So `IdleTimeToLive` and `MaxActiveGroups` are required even on the simple
path. Nothing can be configured to keep unlimited groups or never expire them
([D-121](../../decisions.md#d-121-idle-ttl-and-maximum-active-groups-are-mandatory)).

## The two roles

| Type | Binds work | You call |
| --- | --- | --- |
| `DynamicGroupController<TIn, TOut, TKey>` | One function, at creation | `RunAsync(input)` |
| `DynamicGroupLimiter<TRouting, TKey>` | One function per `Wrap` call | `RunAsync` on what `Wrap` returns |

No type exposes both. Neither has a public constructor; static `Create` methods are
the only entry point.

## The simple user: one function per dynamic group

```csharp
public readonly record struct TenantId(string Value);

public sealed record SendMessage(TenantId TenantId, Message Message);

await using var messages = DynamicGroupController.Create<SendMessage, TenantId>(
    provider.SendAsync,
    groupBy: input => input.TenantId,
    configureRateGroup: tenant => new RateGroupOptions { Limit = ConcurrencyFor(tenant) },
    idleTimeToLive: TimeSpan.FromMinutes(10),
    maxActiveGroups: 5_000);

await messages.RunAsync(new SendMessage(tenantId, message), ct).OrThrow();
```

`configureRateGroup` makes this a rate controller: each tenant gets a concurrency
limit.

- The first call for a tenant creates that tenant's controller, with
  `ConcurrencyFor(tenant)` as its concurrency, and submits the call.
- Later calls for that tenant reuse the same controller and queue.
- Each other tenant gets its own independent group and limit.

The four named arguments are all required, so leaving one out is a compile error.
For a per-tenant rate instead, the third argument is
`configureThroughputGroup: tenant => new ThroughputGroupOptions { ... }`.

The dynamic group controller never hands out a group's child controller. Code
holding one could bypass eviction, or keep using a controller after its group was
evicted.

## The advanced user: multiple functions per dynamic group

A dynamic group limiter uses one common routing shape, just like a static grouped
limiter. A wrapped function's input can add fields, but it must keep the fields
`GroupBy` reads:

```csharp
public interface ITenantRouting
{
    TenantId TenantId { get; }
}

public sealed record LoadUser(TenantId TenantId, string UserId) : ITenantRouting;
public sealed record SaveReport(TenantId TenantId, Report Report) : ITenantRouting;

await using var tenants = DynamicGroupLimiter.Create(new DynamicGroupLimiterOptions<ITenantRouting, TenantId>
{
    GroupBy = input => input.TenantId,
    ConfigureThroughputGroup = tenant => new ThroughputGroupOptions
    {
        Limit = CreditsFor(tenant),
        Per = TimeSpan.FromMinutes(1),
        Strategy = ThroughputStrategy.SlidingWindow,
        MaxQueued = QueueSizeFor(tenant),
        Overflow = Overflow.Reject,
        QueueWaitTimeout = TimeSpan.FromSeconds(2),
        ExecutionTimeout = TimeSpan.FromSeconds(30),
        MinimumStartSpacing = TimeSpan.FromMilliseconds(25),
        Time = childTime,
        Synchronization = tenantSync,     // a scope-bound provider; per-tenant scopes are open
        PriorityScheduling = priorityScheduling,
        AdaptiveCapacity = adaptiveCapacity,
    },
    IdleTimeToLive = TimeSpan.FromMinutes(10),
    MaxActiveGroups = 5_000,
    GlobalConcurrency = 200,
    Time = lifecycleTime,
});

var loadUser = tenants.Wrap<LoadUser, User>(repository.LoadUserAsync, name: "load-user");
var saveReport = tenants.Wrap<SaveReport>(repository.SaveReportAsync, name: "save-report");

var user = await loadUser.RunAsync(new LoadUser(tenantId, "user-42"), ct);
```

- For one tenant, `loadUser` and `saveReport` share one throughput controller and
  one credit schedule. Different tenants use different groups.
- `GlobalConcurrency` applies across every group and every wrapped function, even
  for groups that limit throughput rather than concurrency.
- Each group's child is a limiter, so one group can serve several
  wrapped functions. The simple path uses the same mechanism and wraps only its one
  function.
- Creating the limiter creates no child controllers, and `Wrap` starts no work. A
  group's child is created on the first call for that group.

The options set everything in the initializer, like `GroupedRateController`'s
`Groups`. The required ones (`GroupBy`, exactly one of `ConfigureRateGroup` and
`ConfigureThroughputGroup`, `IdleTimeToLive` and `MaxActiveGroups`) are checked at
`Create`. Analyzer LIM004 reports a missing one
at compile time
([D-228](../../decisions.md#d-228-c-ships-roslyn-analyzers-with-the-core-package)).

## Input and group-key rules

Every controlled function still takes exactly one object input
(`where TIn : class`,
[D-211](../../decisions.md#d-211-c-worker-inputs-and-expected-failures-are-reference-types)).

The group key is constrained to compare by value:

```csharp
where TKey : notnull, IEquatable<TKey>
```

Groups are looked up in a dictionary. A class without value equality compares by
reference, so a `GroupBy` that builds a fresh key object on every call would
silently create a new group every time, which is the memory-growth failure the
utility exists to prevent. The constraint turns that mistake into a compile error,
while still allowing:

- `string`, `Guid` and `int`;
- records and record structs, which have value equality. A strongly typed ID such
  as `readonly record struct TenantId(string Value)` is the recommended key.

TypeScript gets the same protection by restricting keys to strings.

`GroupBy` runs exactly once per call. It must be synchronous, pure, cheap, and do
no I/O. Normalizing a key (case folding, IP prefix grouping, tenant aliases) is
`GroupBy`'s job. If `GroupBy` throws, that call fails with
`GroupSelectorFailedError` before any child lookup or queue.

## Rate or throughput: chosen once, explicitly

A dynamic group controller has **one policy for all its groups**. You choose it by
setting exactly one of two properties, each named for its policy and each accepting
only its own options type:

| You set | Every group is a | `Limit` means | Required in the options | Extra options |
| --- | --- | --- | --- | --- |
| `ConfigureRateGroup = key => new RateGroupOptions { ... }` | `RateController` | Maximum concurrent calls | `Limit` | None |
| `ConfigureThroughputGroup = key => new ThroughputGroupOptions { ... }` | `ThroughputController` | Credits per `Per` | `Limit`, `Per`, `Strategy` | `MinimumStartSpacing`, `Quota` |

```csharp
// Rate: at most N calls in flight per tenant
ConfigureRateGroup = tenant => new RateGroupOptions { Limit = ConcurrencyFor(tenant) },

// Throughput: at most N calls started per minute per tenant
ConfigureThroughputGroup = tenant => new ThroughputGroupOptions
{
    Limit = CreditsFor(tenant),
    Per = TimeSpan.FromMinutes(1),
    Strategy = ThroughputStrategy.SlidingWindow,
},
```

- **Mixing policies doesn't compile.** `ConfigureRateGroup` is a
  `Func<TKey, RateGroupOptions>`, so a lambda that sometimes returns
  `ThroughputGroupOptions` is a compile error. Reading the options tells you the
  policy of every group.
- **Exactly one must be set.** Setting both, or neither, throws at `Create`, and
  analyzer LIM004 reports it at compile time.
- **What varies per tenant is the numbers**, not the kind of limit: each tenant's
  `Limit`, queue size, timeouts and so on.
- **Two kinds of limit need two controllers.** If some tenants need a concurrency
  limit and others a rate, create one of each and route between them. If every
  tenant needs both, compose them as with the other controllers
  ([controller.md § Composing controllers](./controller.md#composing-controllers)).

The options themselves:

- Every value, required or not, is an init property.
- `Strategy` is required on `ThroughputGroupOptions`, so there's no hidden default
  strategy.
- Throughput-only options exist only on `ThroughputGroupOptions`.
- Both types share the full controller configuration: bounded queue, overflow,
  timeouts, clock, synchronization, priority scheduling and adaptive capacity.

The configure function runs exactly once each time a group's child is created. It
doesn't run again while the group stays active, and a group that is evicted and
comes back is configured afresh.

It must be synchronous, pure, cheap and do no I/O. Tenant settings that come from a
remote source should be loaded into a local cache before the first call.

- If it throws, the call fails with `GroupConfigurationFailedError<TKey>` and no
  group is kept.
- If it returns an invalid value, such as `Limit = 0` or a missing `Strategy`, the
  call fails with `InvalidGroupConfigurationError<TKey>`. That is a returned error,
  not an exception, because the group didn't exist when the controller was created.
  LIM004 catches a missing required value at compile time.

There is no callback for supplying your own child controller. The first design
creates only rate or throughput children.

## Proposed public shape

```csharp
// ---- Per-group configuration: what ConfigureRateGroup / ConfigureThroughputGroup return ----

public abstract record DynamicGroupOptions
{
    private protected DynamicGroupOptions();                   // only the two types below

    public int Limit { get; init; }                            // required, positive

    public int? MaxQueued { get; init; }
    public Overflow? Overflow { get; init; }                   // null: Overflow.Reject
    public TimeSpan? QueueWaitTimeout { get; init; }
    public TimeSpan? ExecutionTimeout { get; init; }
    public TimeProvider? Time { get; init; }                   // null: the owner's Time
    public SynchronizationProvider? Synchronization { get; init; } // carries its own scope
    public PriorityScheduling? PriorityScheduling { get; init; }
    public AdaptiveCapacityPolicy? AdaptiveCapacity { get; init; }
}

public sealed record RateGroupOptions : DynamicGroupOptions;      // Limit = concurrency

public sealed record ThroughputGroupOptions : DynamicGroupOptions
{
    public TimeSpan Per { get; init; }                         // required, positive
    public ThroughputStrategy Strategy { get; init; } = null!; // required; no default strategy
    public TimeSpan? MinimumStartSpacing { get; init; }
    public Quota? Quota { get; init; }
}

// ---- Owner configuration ----

public abstract record DynamicGroupSchedulingOptions<TRouting, TKey>
    where TRouting : class where TKey : notnull, IEquatable<TKey>
{
    public Func<TRouting, TKey> GroupBy { get; init; }                     // required
    public Func<TKey, RateGroupOptions>? ConfigureRateGroup { get; init; }             // exactly one of
    public Func<TKey, ThroughputGroupOptions>? ConfigureThroughputGroup { get; init; } // these two
    public TimeSpan IdleTimeToLive { get; init; }                          // required, positive, finite
    public int MaxActiveGroups { get; init; }                              // required, positive
    public int? GlobalConcurrency { get; init; }                           // null: no global limit
    public TimeSpan ShutdownTimeout { get; init; } = TimeSpan.FromSeconds(30);
    public TimeProvider Time { get; init; } = TimeProvider.System;         // lifecycle clock, child default
}

public sealed record DynamicGroupControllerOptions<TIn, TKey>
    : DynamicGroupSchedulingOptions<TIn, TKey>
    where TIn : class where TKey : notnull, IEquatable<TKey>
{
    public Func<TIn, string>? DeduplicateBy { get; init; }
}

public sealed record DynamicGroupLimiterOptions<TRouting, TKey>
    : DynamicGroupSchedulingOptions<TRouting, TKey>
    where TRouting : class where TKey : notnull, IEquatable<TKey>;

// ---- Entry points ----

public static class DynamicGroupController
{
    // Simple: the required values as named arguments; the third one picks the policy
    public static DynamicGroupController<TIn, TOut, TKey> Create<TIn, TOut, TKey>(
        Func<TIn, CancellationToken, Task<TOut>> work,
        Func<TIn, TKey> groupBy,
        Func<TKey, RateGroupOptions> configureRateGroup,
        TimeSpan idleTimeToLive,
        int maxActiveGroups)
        where TIn : class where TKey : notnull, IEquatable<TKey>;

    public static DynamicGroupController<TIn, TOut, TKey> Create<TIn, TOut, TKey>(
        Func<TIn, CancellationToken, Task<TOut>> work,
        Func<TIn, TKey> groupBy,
        Func<TKey, ThroughputGroupOptions> configureThroughputGroup,
        TimeSpan idleTimeToLive,
        int maxActiveGroups)
        where TIn : class where TKey : notnull, IEquatable<TKey>;

    // Advanced: an options object
    public static DynamicGroupController<TIn, TOut, TKey> Create<TIn, TOut, TKey>(
        Func<TIn, CancellationToken, Task<TOut>> work,
        DynamicGroupControllerOptions<TIn, TKey> options)
        where TIn : class where TKey : notnull, IEquatable<TKey>;

    // Create<TIn, TKey> for functions with no value, and
    // CreateFallible<TIn, TOut, TFailure, TKey> / CreateFallible<TIn, TFailure, TKey>
    // for Result-returning functions (controller.md § Functions you can control).
}

public sealed class DynamicGroupController<TIn, TOut, TKey> : IControlled<TIn, TOut>, IAsyncDisposable
    where TIn : class where TKey : notnull, IEquatable<TKey>
{
    // RunAsync(input, ct) and RunAsync(input, JobOptions, ct)
    public DynamicGroupControllerSnapshot Snapshot();
    public DynamicGroupChildSnapshot? SnapshotFor(TKey group);
    public Task StopAsync(ShutdownMode mode = ShutdownMode.Drain, CancellationToken ct = default);
    // events: see Snapshots and events
}

public static class DynamicGroupLimiter
{
    public static DynamicGroupLimiter<TRouting, TKey> Create<TRouting, TKey>(
        DynamicGroupLimiterOptions<TRouting, TKey> options)
        where TRouting : class where TKey : notnull, IEquatable<TKey>;
}

public sealed class DynamicGroupLimiter<TRouting, TKey> : IAsyncDisposable
    where TRouting : class where TKey : notnull, IEquatable<TKey>
{
    public DynamicGroupLimiterView<TIn, TKey> WithDeduplication<TIn>(
        Func<TIn, string> selectKey) where TIn : class, TRouting;

    public Controlled<TIn, TOut> Wrap<TIn, TOut>(
        Func<TIn, CancellationToken, Task<TOut>> work, string? name = null) where TIn : class, TRouting;
    public Controlled<TIn, Unit> Wrap<TIn>(
        Func<TIn, CancellationToken, Task> work, string? name = null) where TIn : class, TRouting;
    // WrapFallible and Wrap(IControlled) as in controller.md, with the same TRouting constraint

    public DynamicGroupControllerSnapshot Snapshot();
    public DynamicGroupChildSnapshot? SnapshotFor(TKey group);
    public Task StopAsync(ShutdownMode mode = ShutdownMode.Drain, CancellationToken ct = default);
    // events: see Snapshots and events
}

// A typed view over the same limiter: Wrap only
public sealed class DynamicGroupLimiterView<TIn, TKey>
    where TIn : class where TKey : notnull, IEquatable<TKey>
{
    public Controlled<TTask, TOut> Wrap<TTask, TOut>(
        Func<TTask, CancellationToken, Task<TOut>> work, string? name = null) where TTask : class, TIn;
    // the same other Wrap / WrapFallible shapes
}
```

`DynamicGroupOptions` only holds the settings both policies share. It can't be
extended outside the library, because its constructor is `private protected`.

## Queued deduplication

The same two placements as the other controllers
([D-222](../../decisions.md#d-222-typescript-factory-deduplication-uses-typed-configuration-views)):

```csharp
// One function: in the options
await using var messages = DynamicGroupController.Create<SendMessage, TenantId>(
    provider.SendAsync,
    new DynamicGroupControllerOptions<SendMessage, TenantId>
    {
        GroupBy = input => input.TenantId,
        ConfigureRateGroup = _ => new RateGroupOptions { Limit = 10 },
        IdleTimeToLive = TimeSpan.FromMinutes(10),
        MaxActiveGroups = 5_000,
        DeduplicateBy = input => input.Message.Id,
    });

// A limiter: a typed view, then Wrap
public sealed record SendTenantMessage(TenantId TenantId, Message Message) : ITenantRouting;

var sendMessage = tenants
    .WithDeduplication<SendTenantMessage>(input => input.Message.Id)
    .Wrap<SendTenantMessage>(provider.SendAsync);
```

The view shares the limiter's groups, events, snapshot and shutdown. Whether keys
are deduplicated per group or across groups is still open in the shared design.

## Group lifecycle and capacity

- Concurrent first calls for one group create exactly one child controller.
- A group is idle only when its child has nothing queued and nothing running. Only
  an idle group can expire, and an active group is never evicted
  ([D-122](../../decisions.md#d-122-eviction-never-discards-live-work)).
- An expired idle group may be evicted. Its child is shut down through its normal
  disposal path; there's nothing to drain.
- At `MaxActiveGroups`, expired idle groups are evicted to make room before a new
  group is refused.
- If no group can safely be evicted, the new group's call fails with
  `DynamicGroupAtCapacityError<TKey>`. That error is distinct from a full queue, so
  "this tenant is overloaded" and "we are tracking too many tenants" look different
  ([D-123](../../decisions.md#d-123-at-capacity-refusal-is-distinct-from-queue-overflow)).
- Eviction, the capacity check, reviving a group, and creating a child happen as one
  atomic step. Your functions and event handlers always run outside it.
- Looking up an existing group is lock-free on the hot path. Only creation,
  eviction and the capacity decision synchronize.
- Expiry is lazy, checked when groups are accessed. There's no timer per group, and
  nothing runs before the first call.
- **Shutdown propagates.** `StopAsync(mode)` and `DisposeAsync` stop accepting calls
  and new groups immediately. They then stop every live child in that mode and
  return once all have stopped, bounded by `ShutdownTimeout`
  ([D-124](../../decisions.md#d-124-dynamic-group-controller-disposal-propagates-and-evictions-are-observable),
  [controller.md § Lifecycle](./controller.md#lifecycle-and-shutdown)).
- Cancellation and timeouts belong entirely to the child. The dynamic group
  controller adds no stage or deadline of its own.

## Typed outcomes

The dynamic group controller adds four errors to the ones its children can return:

```csharp
public sealed record GroupSelectorFailedError(Exception Cause) : LimitfulError;

public sealed record GroupConfigurationFailedError<TKey>(TKey Group, Exception Cause) : LimitfulError
    where TKey : notnull;

public sealed record InvalidGroupConfigurationError<TKey>(TKey Group, string Property, object? Received)
    : LimitfulError where TKey : notnull;

public sealed record DynamicGroupAtCapacityError<TKey>(TKey Group, int ActiveGroups, int MaxActiveGroups)
    : LimitfulError where TKey : notnull;
```

```csharp
var outcome = await messages.RunAsync(new SendMessage(tenantId, message), ct);

string text = outcome.Match(
    onSuccess: _ => "sent",
    onFailure: error => error switch
    {
        DynamicGroupAtCapacityError<TenantId> full => $"tracking too many tenants ({full.ActiveGroups})",
        QueueFullError => "this tenant is busy",
        _ => error.Message,
    });
```

- A throwing `GroupBy` or configure function becomes a returned error. `RunAsync`
  never throws for it.
- An invalid owner configuration still throws from `Create`, as everywhere else.
- In a `Fallible` call, these errors arrive as `ControlledError<TFailure>.Library`.

## Snapshots and events

```csharp
public sealed record DynamicGroupControllerSnapshot(
    ControllerState State,
    GroupPolicy Policy,                                 // Rate or Throughput, fixed at creation
    int ActiveGroups,
    int HighWaterActiveGroups, int MaxActiveGroups,
    long Created, long Evicted, long Refused,
    int Queued, int InFlight,
    ConcurrencyExposure ConcurrencyExposure);

public abstract record ConcurrencyExposure(int InFlight)
{
    // GlobalConcurrency is set
    public sealed record Bounded(int Limit, int InFlight, int AvailableSlots) : ConcurrencyExposure(InFlight);
    // A rate controller without GlobalConcurrency: the sum of the active groups' limits
    public sealed record ActiveRateGroupSum(int Limit, int InFlight) : ConcurrencyExposure(InFlight);
    // A throughput controller without GlobalConcurrency: starts are limited, running calls are not
    public sealed record Unbounded(int InFlight) : ConcurrencyExposure(InFlight);
}

public enum GroupPolicy { Rate, Throughput }

public abstract record DynamicGroupChildSnapshot
{
    public sealed record Rate(RateControllerSnapshot Snapshot) : DynamicGroupChildSnapshot;
    public sealed record Throughput(ThroughputControllerSnapshot Snapshot) : DynamicGroupChildSnapshot;
}
```

Aggregate concurrency exposure is always reported, as bounded, a computed sum, or
explicitly unbounded. Without `GlobalConcurrency`, 5,000 tenants at 10 each is
50,000 concurrent calls; read the draft's
[aggregate exposure](../../utilities/dynamic-group-controller-draft.md#aggregate-exposure--read-this-before-shipping)
section before shipping.

`SnapshotFor(group)` is one direct lookup. It returns `null` for a group that isn't
active. Its case always matches the controller's `Policy`:

```csharp
if (tenants.SnapshotFor(tenantId) is DynamicGroupChildSnapshot.Rate { Snapshot: var rate })
{
    gauge.Set(rate.InFlight);
}
```

There's no way to list every group. Listing tens of thousands of attacker-chosen
groups would itself be an operational hazard.

Events:

```csharp
tenants.GroupCreated += (_, e) => ...;  // e.Group
tenants.GroupEvicted += (_, e) => ...;  // e.Group
tenants.GroupRefused += (_, e) => ...;  // e.Group, e.Reason (MaxActiveGroups)

tenants.JobStarted   += (_, e) => ...;  // e.Group, plus the shared job fields
// JobCompleted, JobFailed, JobRejected, JobCancelled, JobTimedOut likewise
```

Every event from a child carries its group. Raw group keys may appear in
local events and errors. The OpenTelemetry package exports counts and bounded
dimensions only, and never uses a group key as a metric label by default
([observability.md](../../subsystems/observability.md)).

## Configuration validation

`Create` throws `ArgumentException` before anything exists when:

- `GroupBy` is missing;
- neither or both of `ConfigureRateGroup` and `ConfigureThroughputGroup` are set;
- `IdleTimeToLive` is zero, negative, or `Timeout.InfiniteTimeSpan` (there is no
  "never expire",
  [DGC-008](../../testing.md#dynamicgroupcontroller-dgc));
- `MaxActiveGroups` is zero or negative;
- `GlobalConcurrency` is set but not a positive integer.

LIM004 reports the missing-required-value cases at compile time, so in practice
only invalid values reach `Create`.

## With the Generic Host

```csharp
var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddSingleton<TenantLimits>(); // an in-memory cache of per-tenant limits

// Simple: one function per tenant. MessageProvider is resolved per call.
builder.Services.AddDynamicGroupController<MessageProvider, SendMessage, TenantId>(
    (provider, input, ct) => provider.SendAsync(input, ct),
    groupBy: input => input.TenantId,
    configureRateGroup: tenant => new RateGroupOptions { Limit = 10 },
    idleTimeToLive: TimeSpan.FromMinutes(10),
    maxActiveGroups: 5_000);

// Advanced: several functions per tenant, with group configuration from a service
builder.Services.AddDynamicGroupLimiter(sp =>
{
    var limits = sp.GetRequiredService<TenantLimits>();
    return new DynamicGroupLimiterOptions<ITenantRouting, TenantId>
    {
        GroupBy = input => input.TenantId,
        ConfigureRateGroup = tenant => limits.For(tenant), // returns RateGroupOptions; synchronous, cheap, no I/O
        IdleTimeToLive = TimeSpan.FromMinutes(10),
        MaxActiveGroups = 5_000,
        GlobalConcurrency = 200,
        Time = sp.GetRequiredService<TimeProvider>(),
    };
});

builder.Services.AddHostedService<TenantSync>();

await builder.Build().RunAsync();
```

```csharp
public sealed class TenantSync(
    DynamicGroupLimiter<ITenantRouting, TenantId> tenants,
    UserRepository repository,
    ILogger<TenantSync> log) : BackgroundService
{
    private readonly Controlled<LoadUser, User> _loadUser =
        tenants.Wrap<LoadUser, User>(repository.LoadUserAsync, name: "load-user");

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        tenants.GroupRefused += (_, e) => log.LogWarning("Too many active tenants; refused {Tenant}", e.Group);

        var user = await _loadUser.RunAsync(new LoadUser(new TenantId("acme"), "user-42"), stoppingToken);
        // ...
    }
}
```

- **Per-call scope.** `MessageProvider` is resolved in a new scope for each call.
- **Group configuration comes from a singleton.** The configure function is not
  given a scope: it runs inside group creation, so it must use a singleton such as
  `TenantLimits`, never a scoped service or I/O.
- **Shutdown** stops every live tenant's child under the host's shutdown timeout
  ([controller.md § Dependency injection](./controller.md#dependency-injection-and-the-generic-host)).

## Defaults

| Option | Default | Status |
| --- | --- | --- |
| `GroupBy` | Required | Decided |
| `ConfigureRateGroup` / `ConfigureThroughputGroup` | Exactly one required | Proposed ([D-236](../../decisions.md#d-236-a-dynamic-group-controller-has-one-explicit-policy)) |
| `IdleTimeToLive` | Required, finite | Decided ([D-121](../../decisions.md#d-121-idle-ttl-and-maximum-active-groups-are-mandatory)) |
| `MaxActiveGroups` | Required | Decided |
| `GlobalConcurrency` | None | Whether it should be mandatory is open |
| Throughput strategy | Required on `ThroughputGroupOptions` | Decided; no hidden default |
| Group `Overflow` | `Overflow.Reject` | Decided |
| Group `MaxQueued` | 32 | Decided; smaller than a standalone queue's 1,024 because it is multiplied by the active-group cap ([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)) |
| `Time` | `TimeProvider.System` | Decided |
| Synchronization | None | Group state stays in the process unless a group sets a provider |
| `ShutdownTimeout` | 30 seconds | Proposed ([D-227](../../decisions.md#d-227-c-shutdown-waits-for-running-work-only-up-to-a-timeout)) |
| When idle time starts | When the child becomes empty | Working draft, as in TypeScript; open in the shared spec |
| Which group to evict | The oldest expired idle group, when one slot is needed | Working draft; open |
| Evicting early | No; lazily, on access and at capacity | Working draft; open |

## Differences from TypeScript

| Topic | TypeScript | C# |
| --- | --- | --- |
| Group key | `string` (branded IDs allowed) | Any `TKey : notnull, IEquatable<TKey>`; a record struct ID is recommended |
| Group policy | Chosen per group: `configureGroup` returns a union with `per?: null` or `per: Duration` | One policy per controller: `ConfigureRateGroup` or `ConfigureThroughputGroup`. TypeScript should follow if D-236 is accepted |
| Simple path | One options object | Four named arguments; the options object is the advanced path |
| Required owner options | Required object properties | Initializer properties, checked at `Create` and by LIM004 |
| Clock | `clock` and `scheduler` | `Time` (`TimeProvider`) |
| Child events | One `child-controller-event` wrapping the child's event | The shared job events, carrying `Group` |
| Result-returning functions | `wrap` overload | `WrapFallible` / `CreateFallible` |
| Per-call `JobOptions` | Not yet exposed | Second `RunAsync` overload (D-220, open) |
| Shutdown | `shutdown(mode)` | `StopAsync(mode, ct)` plus `ShutdownTimeout` |
| Generic parameter order | `<Input, GroupKey, Value, Cause>` | `<TIn, TOut, TKey>`, matching `GroupedRateController<TIn, TOut, TGroup>` |

## Decisions to confirm

1. **Initializer-style required options.** Owner options set their required values
   in the initializer, as `GroupedRateController`'s `Groups` already does, with
   `Create` checks and LIM004 standing in for constructor parameters. If you like
   this style, `RateControllerOptions(concurrency: ...)` and the throughput options
   could switch too, so every options type looks the same
   ([D-225](../../decisions.md#d-225-c-options-take-required-values-as-constructor-parameters)).
2. **`IEquatable<TKey>` instead of `string` keys.** TypeScript's string-only rule is
   still marked TypeScript-specific and unaccepted. C# gets the same safety from the
   constraint without forcing string IDs.
3. **`PriorityScheduling`** appears on the group options because the shared group
   configuration includes it. The C# rate and throughput pages don't have it yet.
4. **One policy per controller**
   ([D-236](../../decisions.md#d-236-a-dynamic-group-controller-has-one-explicit-policy)).
   This narrows D-230, which let each group choose rate or throughput through `per`.
   It applies to every language, so TypeScript would change too.
5. **Still open in the shared spec**, inherited unchanged:
   - whether `GlobalConcurrency` is mandatory;
   - when idle time starts counting;
   - which group is evicted first, and whether eviction can happen early;
   - whether each group needs its own synchronization scope, and the cost at
     thousands of groups;
   - whether deduplication is scoped per group or across groups.
