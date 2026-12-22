# Synchronization in C#

The C# surface of the backend-neutral
[SynchronizationProvider](../../utilities/synchronization-provider.md) contract. It
mirrors the TypeScript design
([typescript/v1/synchronization-provider.md](../../typescript/v1/synchronization-provider.md)),
and every difference is listed in [Differences from TypeScript](#differences-from-typescript)
([D-232](../../decisions.md#d-232-c-synchronization-mirrors-the-typescript-provider-model)).
The first backend is Redis: [redis-synchronization.md](./redis-synchronization.md).

> Intended public surface. Illustrative until the binding exists.

A synchronization provider coordinates **permission and shared state** across
processes, never the work itself. Queues, timeouts, cancellation and your functions
stay in the process that received the call. Controllers never see a Redis client, a
command, or a database handle.

- [Who uses what](#who-uses-what)
- [The simple user: no synchronization](#the-simple-user-no-synchronization)
- [The distributed user: one scope-bound provider](#the-distributed-user-one-scope-bound-provider)
- [Connecting providers to controllers](#connecting-providers-to-controllers)
- [Membership domain and synchronization scope](#membership-domain-and-synchronization-scope)
- [Accurate and loose](#accurate-and-loose)
- [Capabilities](#capabilities)
- [Health, snapshots and events](#health-snapshots-and-events)
- [Outage and recovery](#outage-and-recovery)
- [Lifecycle](#lifecycle)
- [Failure rules](#failure-rules)
- [The provider-author SPI](#the-provider-author-spi)
- [How a controller uses a provider](#how-a-controller-uses-a-provider)
- [Testing](#testing)
- [Differences from TypeScript](#differences-from-typescript)
- [Decisions to confirm](#decisions-to-confirm)

## Who uses what

| User | Sees |
| --- | --- |
| Simple user | Nothing. `Synchronization` is `null` by default |
| Distributed user | Creates a backend's healthcheck and providers once, then sets `Synchronization = provider` on the controllers that should share a limit |
| Provider author | Writes a backend: a healthcheck driver and an admission driver. The core wraps them, so health states, the outage fallback, idempotency, events and lifecycle behave the same for every backend |

Application code never calls admission, claim or release. Those operations belong
to the controllers and the provider SPI.

## The simple user: no synchronization

```csharp
await using var messages = RateController.Create<SendMessage>(messenger.SendAsync, concurrency: 20);
```

There is no provider, nothing is created behind the scenes, and no synchronization
call is ever made ([D-207](../../decisions.md#d-207-no-synchronization-by-default),
[SP-028](../../testing.md#synchronizationprovider-sp)).

## The distributed user: one scope-bound provider

```csharp
await using var redis = new StackExchangeRedisAdapter("redis:6379");

// Once per process: membership and heartbeats for this service
await using var health = RedisHealthcheck.Create(new RedisHealthcheckOptions
{
    Adapter = redis,
    Domain = "billing-api:production",
});

// One provider per shared limit
await using var stripeCalls = RedisSynchronization.Create(new RedisSynchronizationOptions
{
    Healthcheck = health,
    Scope = "stripe:outbound-calls",
});

await using var stripe = RateLimiter.Create(new RateControllerOptions(concurrency: 20)
{
    Synchronization = stripeCalls,
});
```

Every `billing-api` instance running this code shares one limit of 20 calls in
flight to Stripe.

- **The provider is bound to its scope when it's created.** The controller takes
  only `Synchronization`: there is no separate scope string, no adapter, and no
  `Accurate = true` flag that could disagree with the provider actually passed in.
- **Choosing the class chooses the behavior.** `RedisSynchronization` is accurate;
  `LooseRedisSynchronization` divides the limit locally
  ([D-204](../../decisions.md#d-204-every-backend-has-an-accurate-and-a-loose-synchronizer)).
- **Sharing a provider means sharing a budget.** Several controllers given the same
  provider share one budget, deliberately. A controller given no provider stays
  local, even when another controller in the same process is coordinated.

## Connecting providers to controllers

Three levels of the same idea. Each one adds to the previous one, and nothing written
at an earlier level has to change. The examples use Redis; any backend looks the
same from the controller's side.

### Easy: one limit across the pods of one service

`billing-api` runs on 3 pods, and Stripe allows it 20 concurrent calls in total:

```csharp
await using var redis = new StackExchangeRedisAdapter("redis:6379");

await using var health = RedisHealthcheck.Create(new RedisHealthcheckOptions
{
    Adapter = redis,
    Domain = "billing-api:production",
});

await using var stripeCalls = RedisSynchronization.Create(new RedisSynchronizationOptions
{
    Healthcheck = health,
    Scope = "stripe:outbound-calls",
});

await using var charge = RateController.Create<Charge, Receipt>(
    stripe.ChargeAsync,
    new RateControllerOptions(concurrency: 20) { Synchronization = stripeCalls });

Receipt receipt = await charge.RunAsync(new Charge(orderId, amount), ct).OrThrow();
```

The only line that touches the controller is `Synchronization = stripeCalls`.
Everything else about calling it stays exactly as before.

What it looks like at one moment under load:

| Pod | Running Stripe calls | Waiting in its own queue |
| --- | --- | --- |
| billing-api-a | 9 | 4 |
| billing-api-b | 6 | 0 |
| billing-api-c | 5 | 12 |
| **Total** | **20**, never more while Redis is healthy | Each pod queues its own calls |

When any pod finishes a call, the next waiting call on *any* pod may claim the
freed slot. Which pod gets it depends on who asks first; global FIFO is not
promised. If `billing-api-c` crashes, its 5 claims stay counted until a peer sees
its heartbeat go stale (20 seconds by default) and removes them.

### Moderate: several limits, several services, dependency injection

Two services, `billing-api` (3 pods) and `orders-api` (2 pods), share Stripe and an
analytics endpoint. Each service registers the same providers:

```csharp
// Program.cs, the same in both services
builder.Services
    .AddLimitfulRedis(sp => new RedisHealthcheckOptions
    {
        Adapter = new StackExchangeRedisAdapter("redis:6379"),
        Domain = "shop:production",               // both services count as peers
    })
    .AddRedisSynchronization("stripe", new RedisSynchronizationOptions { Scope = "stripe:outbound-calls" })
    .AddLooseRedisSynchronization("analytics", new LooseRedisSynchronizationOptions { Scope = "analytics:events" });

builder.Services.AddRateLimiter("stripe", sp => new RateControllerOptions(concurrency: 20)
{
    Synchronization = sp.GetRequiredKeyedService<SynchronizationProvider>("stripe"),
});

builder.Services.AddThroughputLimiter("analytics", sp => new ThroughputControllerOptions(
    credits: 1_000, per: TimeSpan.FromSeconds(1), strategy: ThroughputStrategy.SlidingWindow)
{
    Synchronization = sp.GetRequiredKeyedService<SynchronizationProvider>("analytics"),
});
```

```csharp
public sealed class CheckoutService(
    [FromKeyedServices("stripe")] RateLimiter stripe,
    [FromKeyedServices("analytics")] ThroughputLimiter analytics)
{
    private readonly Controlled<Charge, Receipt> _charge = stripe.Wrap<Charge, Receipt>(Stripe.ChargeAsync, name: "charge");
    private readonly Controlled<Refund, Receipt> _refund = stripe.Wrap<Refund, Receipt>(Stripe.RefundAsync, name: "refund");
    private readonly Controlled<TrackEvent, Unit> _track = analytics.Wrap<TrackEvent>(Analytics.SendAsync, name: "track");
}
```

What it looks like:

| Scope | Provider | Who shares it | Enforcement |
| --- | --- | --- | --- |
| `stripe:outbound-calls` | Accurate | `charge` and `refund`, in both services, on all 5 pods | 20 in flight in total, exact: one Redis claim per call |
| `analytics:events` | Loose | `track` on all 5 pods | 1,000 per second ÷ 5 live pods = 200 per second on each pod, no Redis call per event |

- One healthcheck per process, so each pod heartbeats once for both scopes.
- `charge` and `refund` share one budget because they are wrapped by one limiter
  that has one provider.
- **The domain matters for loose providers.** `analytics` divides by the live pods in
  `shop:production`. If each service had its own domain, billing would divide 1,000
  by 3 and orders by 2, for 2,000 per second in total. A loose scope shared across
  services needs those services in one domain. An accurate scope doesn't care,
  because Redis counts every claim.

### Advanced: grouped limits, workers, outages and observability

```csharp
// Accurate and grouped: one Redis script checks the tier limit and the global limit together
await using var tiersSync = RedisSynchronization.Create(new RedisSynchronizationOptions
{
    Healthcheck = health,
    Scope = "api:tiers",
    OutageDefaultLimit = 2,                  // a pod starting while Redis is down runs only 2 per group
});

await using var api = GroupedRateLimiter.Create(new GroupedRateLimiterOptions<IRequestRouting, Tier>
{
    Groups =
    [
        new(Tier.Premium, concurrency: 40, matches: r => r.Tier == Tier.Premium),
        new(Tier.Free, concurrency: 10, matches: r => r.Tier == Tier.Free),
    ],
    GlobalConcurrency = 45,
    Synchronization = tiersSync,             // needs AtomicMultiLimitClaim: Redis has it
});

// Loose: worker allocation divided across pods, no Redis call per run
await using var ingestSync = LooseRedisSynchronization.Create(new LooseRedisSynchronizationOptions
{
    Healthcheck = health,
    Scope = "ingest:workers",
    SamplingInterval = TimeSpan.FromSeconds(15),
});

await using var workers = ParallelWorkers.Create(new ParallelWorkersOptions(work: IngestNextBatch, maxWorkers: 32)
{
    Synchronization = ingestSync,            // 32 workers in total across the live pods
});

// Observe: logs, metrics and a readiness endpoint
tiersSync.HealthChanged += (_, e) => log.Warn($"tiers sync {e.Previous} -> {e.Current}");
tiersSync.EnforcementChanged += (_, e) => metrics.Set("limitful.tiers.exact", e.Current == SynchronizationEnforcement.GloballyExact ? 1 : 0);

app.MapGet("/health/limits", () =>
{
    SynchronizationProviderSnapshot s = tiersSync.Snapshot();
    return Results.Ok(new
    {
        s.Health,                            // Healthy, Degraded or Reconciling
        s.Enforcement,                       // GloballyExact or LocallyDivided
        s.ActiveClaims,
        s.UncertainClaims,
        LivePods = s.LastKnownLiveInstances,
        ControllerEnforcement = api.Snapshot().Synchronization,
    });
});
```

A provider that can't do what a controller needs fails at creation, not at the
first call:

```csharp
// InMemorySynchronization has no AtomicMultiLimitClaim
GroupedRateLimiter.Create(new GroupedRateLimiterOptions<IRequestRouting, Tier>
{
    Groups = groups,
    Synchronization = InMemorySynchronization.Create(new() { Scope = "api:tiers" }),
});
// SynchronizationCapabilityException: GroupedRateController requires AtomicMultiLimitClaim,
// which the provider for scope 'api:tiers' does not declare.
```

What an outage looks like for `api:tiers` with 3 pods:

| Time | Redis | Health | Enforcement | Premium limit per pod | Calls |
| --- | --- | --- | --- | --- | --- |
| 10:00 | Up | `Healthy` | `GloballyExact` | 40 shared exactly by all pods | Never fail |
| 10:05 | Down, or a call takes over 500 ms | `Degraded` | `LocallyDivided` | 40 ÷ 3 ≈ 13 each, from the last known count | Never fail |
| 10:06 | Down; a 4th pod starts | `Degraded` | `LocallyDivided` | The new pod runs `OutageDefaultLimit` = 2; the others keep 13 (frozen membership) | Never fail |
| 10:09 | Back up | `Reconciling` | `LocallyDivided` | No pod's share grows until uncertain claims and stale peers are reconciled | Never fail |
| 10:09 | Up | `Healthy` | `GloballyExact` | 40 shared exactly by all 4 pods | Never fail |

The same outage can be reproduced in a test with `FakeRedis`
([redis-synchronization.md § Testing](./redis-synchronization.md#testing)).

## Membership domain and synchronization scope

### What a scope is

A **scope is the name of one shared limit.** It answers: "which other controllers,
in which other processes, am I counting together with?"

- **Same scope, same budget.** Every provider created with the same scope, against
  the same Redis and key prefix, draws from **one** budget, whichever process,
  service or machine it runs in.
- **Different scope, separate budget.** A different scope is a separate budget, even
  on the same Redis.
- **The number comes from the controller.** The scope says *which* budget, while the
  limit itself (`concurrency: 20`) comes from the controller. Every instance sharing
  a scope should configure the same number.

Example: Stripe allows your company 20 concurrent calls. `billing-api` (3 pods) and
`orders-api` (2 pods) both call it, and both also call GitHub, which you want capped
at 10:

| Provider scope | Used by | Shared budget |
| --- | --- | --- |
| `stripe:outbound-calls` | Both services, 5 pods | 20 in flight across all 5 pods |
| `github:outbound-calls` | Both services, 5 pods | 10 in flight across all 5 pods, independent of Stripe |

In Redis, the scope becomes part of the keys that hold the claims. "Same scope"
literally means "the same set of claims". A scope is **not** a service, a
controller or a process. It's a name you choose for a limit, like naming a
distributed semaphore.

### Scope versus membership domain

The **membership domain** answers a different question: "which processes are alive
right now?" It belongs to the healthcheck, and each process heartbeats in it once.
Loose providers use its live count to divide a limit, and every provider uses it to
clean up after crashed peers.

Two identities, so a process heartbeats once while each controller keeps its own
budget:

| Identity | Type | Example | Means |
| --- | --- | --- | --- |
| Membership domain | `MembershipDomain` | `billing-api:production` | Which instances count as peers; one heartbeat per process. Belongs to the healthcheck |
| Synchronization scope | `SynchronizationScope` | `stripe:outbound-calls` | Which controllers share claims, limits and configuration epochs. Belongs to the provider |

```csharp
public readonly record struct MembershipDomain(string Value)
{
    public static implicit operator MembershipDomain(string value) => new(value);
}

public readonly record struct SynchronizationScope(string Value)
{
    public static implicit operator SynchronizationScope(string value) => new(value);
}
```

A plain string converts implicitly, so options read as `Scope = "stripe:outbound-calls"`.
The value is checked by `Create`, which throws `ArgumentException` when it is empty
or malformed. Keeping these as their own types means a domain can't be passed where
a scope is expected.

Two providers with different scopes on one healthcheck share the same live instance
count, but never share claims, reservations or configuration. Neither identity is
ever inferred from a function, class or controller name. Two processes coordinate
only when their configured identities match.

## Accurate and loose

```csharp
public enum SynchronizationMode { Accurate, Loose }

public enum SynchronizationEnforcement { GloballyExact, LocallyDivided }
```

| Provider | Mode | Normal enforcement | Per-item backend call |
| --- | --- | --- | --- |
| `RedisSynchronization` | `Accurate` | `GloballyExact`: the backend answers every admission | Yes, plus a release |
| `LooseRedisSynchronization` | `Loose` | `LocallyDivided`: limit ÷ live instances, answered in memory | No; only the healthcheck talks to the backend |
| `InMemorySynchronization` | `Loose` | `LocallyDivided` by a fixed count of 1, so the full limit locally | No backend at all |

An accurate provider falls back to `LocallyDivided` while its backend is down. The
snapshot always says whether `LocallyDivided` is the loose mode or a degraded
accurate provider, and never calls a local share global.

`InMemorySynchronization` is the base that loose providers build on. It's useful in
tests and rarely chosen directly.

## Capabilities

A provider declares what it can do. A controller requires what it needs, and
`Create` throws when they don't match
([D-150](../../decisions.md#d-150-providers-declare-capabilities-and-insufficient-providers-fail-configuration)):

```csharp
[Flags]
public enum SynchronizationCapabilities
{
    None                  = 0,
    AtomicClaim           = 1 << 0,
    AtomicMultiLimitClaim = 1 << 1,  // group limit and global ceiling in one claim
    Leases                = 1 << 2,
    Membership            = 1 << 3,
    IdempotentIdentities  = 1 << 4,
    AuthoritativeTime     = 1 << 5,
    ConfigurationEpoch    = 1 << 6,
    HealthSignal          = 1 << 7,
}
```

`AtomicMultiLimitClaim` is separate from `AtomicClaim`, so a provider that can claim
only one limit is rejected by `GroupedRateController`, which must check a group and
the global ceiling together ([SP-014](../../testing.md#synchronizationprovider-sp)).

The capabilities each controller needs from an **accurate** provider (every
coordinated controller also needs `Membership | HealthSignal`):

| Controller | Also requires |
| --- | --- |
| `RateController` | `AtomicClaim`, `IdempotentIdentities`, `Leases` |
| `ThroughputController` | `AtomicClaim`, `AuthoritativeTime`, `IdempotentIdentities`, `ConfigurationEpoch` |
| `GroupedRateController` | `AtomicMultiLimitClaim`, `IdempotentIdentities`, `Leases` |
| `ParallelWorkers` | `IdempotentIdentities`, `Leases` |
| `DynamicGroupController` | Whatever each group's rate or throughput policy requires |

A mismatch throws `SynchronizationCapabilityException`, an `ArgumentException` that
names the controller and every missing capability. This happens at `Create`, never
at the first contended call.

## Health, snapshots and events

```csharp
public abstract record SynchronizationHealth
{
    public sealed record Healthy(int LiveInstances) : SynchronizationHealth;
    public sealed record Degraded(DegradationReason Reason, int? LiveInstancesAtDegradation,
        DateTimeOffset Since) : SynchronizationHealth;
    public sealed record Reconciling(int LiveInstances, DateTimeOffset Since) : SynchronizationHealth;
}

public enum DegradationReason { BackendUnavailable, BackendTimeout, InvalidResponse }

public sealed record SynchronizationProviderSnapshot(
    SynchronizationMode Mode,
    SynchronizationScope Scope,
    SynchronizationEnforcement Enforcement,
    SynchronizationHealth Health,
    SynchronizationCapabilities Capabilities,
    int ActiveClaims,
    int UncertainClaims,
    int? LastKnownLiveInstances,
    string? ConfigurationEpoch);
```

```csharp
stripeCalls.HealthChanged      += (_, e) => ...; // e.Previous, e.Current
stripeCalls.EnforcementChanged += (_, e) => ...; // e.Previous, e.Current
stripeCalls.PeerEvicted        += (_, e) => ...; // e.InstanceId
stripeCalls.ClaimReconciled    += (_, e) => ...; // e.RequestId, e.Outcome (Retained, Released, NotFound)
```

A coordinated controller's own snapshot also says how its limit is currently
enforced: `ControllerSnapshot.Synchronization` is a `SynchronizationEnforcement?`,
`null` when the controller has no provider
([controller.md § Snapshots](./controller.md#snapshots-and-events)).

Snapshots are immutable copies. None of these types carries a backend-specific
field.

## Outage and recovery

Losing the backend never stops the application, and never fails a call
([D-199](../../decisions.md#d-199-losing-the-synchronization-backend-never-stops-the-application)):

```text
Healthy, GloballyExact
  -> the backend fails, or a call exceeds CallTimeout (500 ms by default)
Degraded, LocallyDivided   last known limit ÷ last known instances
  -> the backend is reachable again
Reconciling                capacity may not grow yet
  -> stale peers, claims, leases and epochs reconciled
Healthy, GloballyExact
```

- A backend failure is a health transition, visible in snapshots and events. It is
  never an error returned from `RunAsync`.
- A claim whose call timed out is *uncertain*. The call proceeds under the local
  share, and the claim is reconciled once with the same request ID after recovery
  ([SP-034](../../testing.md#synchronizationprovider-sp)).
- An instance that starts during an outage has no last known share. It uses the
  provider's `OutageDefaultLimit`, or the controller's own limit when that's not set
  ([SP-021](../../testing.md#synchronizationprovider-sp)).

## Lifecycle

Shared resources are **borrowed, never owned**:

- A controller borrows its provider. Stopping the controller releases its live
  claims, but never disposes a provider that others may share.
- A provider borrows its healthcheck. Disposing the provider detaches it, but the
  process heartbeat keeps running for other providers.
- Dispose controllers first, then providers, then the healthcheck. `await using`
  declarations in that order do this automatically, because .NET disposes them in
  reverse. A DI container disposes in reverse creation order too.
- The healthcheck starts lazily, when the first provider first needs it. Nothing
  runs before then.
- Disposing the healthcheck removes this instance's membership and its claims
  before it returns ([RDS-009](../../testing.md#redis-synchronization-rds)).
  `DisposeAsync` can be called more than once.

## Failure rules

| Situation | What happens |
| --- | --- |
| Empty or malformed domain or scope, non-positive `OutageDefaultLimit` or timeout | `ArgumentException` from `Create` |
| Provider missing a capability the controller requires | `SynchronizationCapabilityException` from the controller's `Create` |
| The provider denies admission because capacity is unavailable | The call stays in the controller's bounded queue. Not an error |
| Backend failure, timeout, or malformed reply | The provider becomes `Degraded` and enforces `LocallyDivided`, with an event. Calls carry on |
| A controller calls a provider that has been disposed | The call returns `SynchronizationDisposedError` (a `LimitfulError`). This is a lifecycle mistake: dispose controllers first |
| A provider driver throws | Caught at the SPI boundary and turned into a `SynchronizationDriverError` |

## The provider-author SPI

A backend implements two drivers. The core wraps each one in a provider or
healthcheck that owns everything the contract guarantees:

- health transitions;
- the 500 ms timeout;
- the local-share fallback;
- reconciliation order;
- idempotent retries;
- events and snapshots.

A backend can't get any of these wrong, because it never implements them.

```csharp
// Admission against one scope
public interface ISynchronizationDriver
{
    ValueTask<Result<AdmissionDecision, SynchronizationDriverError>> AdmitAsync(
        SynchronizationAdmissionRequest request, CancellationToken ct);
    ValueTask<Result<Unit, SynchronizationDriverError>> ReleaseAsync(
        ReleaseToken token, CancellationToken ct);
    ValueTask<Result<Unit, SynchronizationDriverError>> ReconcileAsync(
        IReadOnlyCollection<string> uncertainRequestIds, CancellationToken ct);
}

// Membership for one domain
public interface IHealthcheckDriver
{
    ValueTask<Result<Unit, SynchronizationDriverError>> HeartbeatAsync(InstanceId self, CancellationToken ct);
    ValueTask<Result<int, SynchronizationDriverError>> CountLiveAsync(CancellationToken ct);
    ValueTask<Result<IReadOnlyList<InstanceId>, SynchronizationDriverError>> EvictStaleAsync(
        TimeSpan stalenessThreshold, CancellationToken ct);  // removes dead peers and everything they owned
    ValueTask<Result<Unit, SynchronizationDriverError>> LeaveAsync(InstanceId self, CancellationToken ct);
}
```

The token each driver call receives is cancelled at `CallTimeout`, so a driver never
needs its own timer.

```csharp
public abstract record SynchronizationAdmissionRequest(string RequestId)
{
    public sealed record Concurrency(string RequestId, int Limit)
        : SynchronizationAdmissionRequest(RequestId);
    public sealed record GroupedConcurrency(string RequestId, string Group, int GroupLimit, int? GlobalLimit)
        : SynchronizationAdmissionRequest(RequestId);
    public sealed record Throughput(string RequestId, int Credits, TimeSpan Period, int Cost,
        ThroughputStrategy Strategy, string ConfigurationEpoch)
        : SynchronizationAdmissionRequest(RequestId);
}

public abstract record AdmissionDecision(SynchronizationEnforcement Enforcement)
{
    public sealed record Granted(SynchronizationEnforcement Enforcement, ReleaseToken? Token)
        : AdmissionDecision(Enforcement);                 // null token: nothing to release (throughput)
    public sealed record Denied(SynchronizationEnforcement Enforcement, TimeSpan? RetryAfter)
        : AdmissionDecision(Enforcement);                 // measured on the backend's clock
}

public abstract record SynchronizationDriverError
{
    public sealed record BackendUnavailable(Exception? Cause) : SynchronizationDriverError;
    public sealed record BackendTimeout(TimeSpan Timeout) : SynchronizationDriverError;
    public sealed record InvalidResponse(string Detail) : SynchronizationDriverError;
}

public readonly record struct ReleaseToken(string Value);
public readonly record struct InstanceId(string Name, Guid Incarnation); // a new incarnation per process start
```

- **What crosses the boundary.** A request carries only permission data: request
  ID, limits, cost and group name. Your input, your function and its result never
  cross ([SP-016](../../testing.md#synchronizationprovider-sp)).
- **Retries reuse the request ID.** The same stable `RequestId` is reused whenever
  an uncertain operation is retried, and releasing the same token twice is
  harmless ([SP-006 to SP-008](../../testing.md#synchronizationprovider-sp)).
- **Hot path.** The SPI uses `ValueTask`. A loose provider answers in memory, so it
  allocates nothing on the hot path.

The core turns drivers into providers. A backend package usually wraps this in its
own named type, as `RedisSynchronization` does:

```csharp
public abstract class SynchronizationProvider : IAsyncDisposable
{
    protected SynchronizationProvider(ISynchronizationDriver driver, SynchronizationProviderOptions options);

    public SynchronizationMode Mode { get; }
    public SynchronizationScope Scope { get; }
    public SynchronizationCapabilities Capabilities { get; }
    public SynchronizationProviderSnapshot Snapshot();
    // events above; DisposeAsync
    // Admission members are internal to Limitful: controllers use them, applications can't.
}

public readonly record struct SynchronizationProviderOptions
{
    public SynchronizationMode Mode { get; init; }                         // required
    public SynchronizationScope Scope { get; init; }                       // required
    public SynchronizationCapabilities Capabilities { get; init; }         // required, declared
    public SynchronizationHealthcheck Healthcheck { get; init; } = null!;  // required
    public int? OutageDefaultLimit { get; init; }                          // null: the controller's own limit
    public TimeSpan CallTimeout { get; init; } = TimeSpan.FromMilliseconds(500);
    public TimeProvider Time { get; init; } = TimeProvider.System;
}

public abstract class SynchronizationHealthcheck : IAsyncDisposable
{
    protected SynchronizationHealthcheck(IHealthcheckDriver driver, HealthcheckOptions options);

    public MembershipDomain Domain { get; }
    public InstanceId Instance { get; }
    public SynchronizationHealth Health { get; }
    // MembersChanged, PeerEvicted, HealthChanged events; DisposeAsync
}
```

`SynchronizationProvider` has no public members to override. A subclass only names
the type and supplies the driver; behavior stays in the core
([SP-017](../../testing.md#synchronizationprovider-sp)). A loose provider for a new
backend needs no admission driver at all: it derives from `InMemorySynchronization`
and passes its healthcheck.

## How a controller uses a provider

The provider adds no queue of its own:

1. The controller picks its next queued call under its usual rule.
2. It asks the provider whether that call may start.
3. A grant claims global or divided capacity, and the call starts.
4. A denial leaves the call in the controller's bounded queue. With a
   `RetryAfter`, the controller arms one wake-up. Otherwise it waits for a provider
   or local capacity signal.
5. A concurrency claim is released on the controller's normal completion path,
   including failure and cancellation after the call started.

Global FIFO and global priority are not promised. Queue order stays local to each
process.

## Testing

`InMemorySynchronization.Create(new InMemorySynchronizationOptions { Scope = "..." })`
gives any controller a provider with no backend, for tests that only need the
coordination path exercised. For outages and recovery, each
backend ships a fake. Redis has `FakeRedis`, driven by `FakeTimeProvider`
([redis-synchronization.md § Testing](./redis-synchronization.md#testing)). The C#
binding runs every `SP-xxx` case, plus compile-time tests that:

- controller options accept `SynchronizationProvider` and no backend type;
- application code can't reach admission, claim or release;
- health, decision and driver-error records cover every case in a `switch`.

## Differences from TypeScript

| Topic | TypeScript | C# |
| --- | --- | --- |
| Provider type | Structural interface returned by `createSynchronizationProvider(driver, options)` | Abstract `SynchronizationProvider` class with a protected constructor; backends derive named types such as `RedisSynchronization` |
| Capabilities | `ReadonlySet` of string literals | `[Flags]` enum |
| Identities | Branded strings with parser functions | `MembershipDomain` / `SynchronizationScope` record structs, converted implicitly from a string and validated by `Create` |
| Retry time on denial | Absolute `CoordinationInstant` (`retryAt`) | Relative `TimeSpan? RetryAfter`, computed on the backend's clock, so no cross-machine clock comparison |
| Driver results | `ResultAsync` | `ValueTask<Result<...>>` |
| Shutdown | `shutdown()` returning `ResultAsync` | `IAsyncDisposable`; `DisposeAsync` is idempotent ([D-227](../../decisions.md#d-227-c-shutdown-waits-for-running-work-only-up-to-a-timeout)) |
| Events | `subscribe` | Named C# events |

## Decisions to confirm

1. **Both TypeScript recommendations adopted.** The membership domain is separate
   from the synchronization scope, and shared resources are borrowed. If you accept
   them, they become cross-language decisions, and the canonical pages, which
   currently use "scope" for both identities, need updating.
2. **`SynchronizationScope` is removed from every C# controller option.** The scope
   now travels with the provider.
3. **A disposed provider returns `SynchronizationDisposedError`** rather than
   quietly falling back to local enforcement. That matches TypeScript's "typed
   lifecycle error".
4. **Still open in the shared spec:**
   - whether one provider may coordinate several scopes atomically;
   - the exact diagnostics;
   - the degraded defaults per utility;
   - what a scope means inside `DynamicGroupController`.
