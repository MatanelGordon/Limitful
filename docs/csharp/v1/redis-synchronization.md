# Redis synchronization in C#

The C# surface of [Redis synchronization](../../subsystems/redis-synchronization.md),
the first backend for the [synchronization contract](./synchronization-provider.md). Neither
binding had designed Redis before this page
([D-233](../../decisions.md#d-233-c-redis-synchronization-uses-a-script-only-adapter)).

> Intended public surface. Illustrative until the binding exists.

| Type | Role |
| --- | --- |
| `RedisHealthcheck` | Membership, heartbeats and peer cleanup for one membership domain. One per process |
| `RedisSynchronization` | **Accurate.** Every call asks Redis for permission, and the limit holds exactly across instances |
| `LooseRedisSynchronization` | **Loose.** Each instance enforces limit ÷ live instances in memory. Redis sees only heartbeats |
| `IRedisAdapter` | How Limitful talks to your Redis client: one method |

- [Packages](#packages)
- [Simple user](#simple-user)
- [Advanced user](#advanced-user)
- [Choosing accurate or loose](#choosing-accurate-or-loose)
- [The adapter](#the-adapter)
- [Type reference](#type-reference)
- [With the Generic Host](#with-the-generic-host)
- [Keys and cluster compliance](#keys-and-cluster-compliance)
- [Outage behavior](#outage-behavior)
- [Testing](#testing)
- [Defaults](#defaults)
- [Decisions to confirm](#decisions-to-confirm)

## Packages

| Package | Contains | Depends on |
| --- | --- | --- |
| `Limitful` | The neutral contract, `InMemorySynchronization` | Nothing Redis-related |
| `Limitful.Redis` | `RedisHealthcheck`, `RedisSynchronization`, `LooseRedisSynchronization`, `IRedisAdapter` | No Redis client |
| `Limitful.Redis.StackExchange` | `StackExchangeRedisAdapter`, from a connection string or your own `IConnectionMultiplexer` | StackExchange.Redis |
| `Limitful.Redis.Testing` | `FakeRedis`, an in-memory adapter driven by `FakeTimeProvider` | Nothing Redis-related |

Limitful still doesn't control which Redis client you use
([D-085](../../decisions.md#d-085-redis-access-goes-through-a-user-supplied-adapter)).
`Limitful.Redis` talks only to `IRedisAdapter`. The StackExchange adapter is an
optional convenience for the client almost every .NET service already uses, and
any other client needs one small class.

## Simple user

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
    Scope = "stripe:outbound-calls",   // the name of the shared limit
});

await using var stripe = RateLimiter.Create(new RateControllerOptions(concurrency: 20)
{
    Synchronization = stripeCalls,
});
```

Every `billing-api` instance shares 20 calls in flight to Stripe:

- **Heartbeats** start lazily, on the first call that needs them.
- **Losing Redis never stops a call.** Each instance carries on with its last known
  share.
- **No connection code.** The adapter takes a connection string and connects on
  first use. If Redis is down at startup, the application still starts.
- **Disposal is ordered.** The `await using` declarations dispose in reverse:
  1. the controller;
  2. the provider;
  3. the healthcheck, which removes this instance from Redis;
  4. the adapter, which closes the connection.

For high volume, swap the class: `LooseRedisSynchronization.Create(new
LooseRedisSynchronizationOptions { Healthcheck = health, Scope =
"stripe:outbound-calls" })` divides the 20 across live instances in memory, and
makes no Redis call per item.

`Scope` names the shared limit: every provider with the same scope, in any process,
counts against one budget
([synchronization-provider.md § What a scope is](./synchronization-provider.md#what-a-scope-is)).
For worked examples at three levels (one service, several services with DI, and
grouped limits with outages and observability), see
[synchronization-provider.md § Connecting providers to controllers](./synchronization-provider.md#connecting-providers-to-controllers).

## Advanced user

```csharp
await using var health = RedisHealthcheck.Create(new RedisHealthcheckOptions
{
    Adapter = new StackExchangeRedisAdapter(app.Multiplexer, database: 2), // reuse the app's own connection
    Domain = "billing-api:production",
    KeyPrefix = "billing:limitful",
    InstanceName = Environment.MachineName,          // the pod name on Kubernetes
    HeartbeatInterval = TimeSpan.FromSeconds(5),
    StalenessThreshold = TimeSpan.FromSeconds(20),
    CallTimeout = TimeSpan.FromMilliseconds(500),
    Time = timeProvider,
});

health.MembersChanged += (_, e) => gauge.Set("limitful.instances", e.LiveInstances);
health.PeerEvicted    += (_, e) => log.Warn($"evicted dead peer {e.InstanceId}");

await using var stripeCalls = RedisSynchronization.Create(new RedisSynchronizationOptions
{
    Healthcheck = health,
    Scope = "stripe:outbound-calls",
    OutageDefaultLimit = 5,                           // an instance starting during an outage runs 5
    OutageMembership = OutageMembership.Frozen,
});

await using var analytics = LooseRedisSynchronization.Create(new LooseRedisSynchronizationOptions
{
    Healthcheck = health,
    Scope = "analytics:events",
    SamplingInterval = TimeSpan.FromSeconds(30),      // re-read the live count more often than the default
});

stripeCalls.HealthChanged += (_, e) => log.Warn($"stripe sync: {e.Previous} -> {e.Current}");

SynchronizationProviderSnapshot s = stripeCalls.Snapshot();
// s.Enforcement, s.Health, s.ActiveClaims, s.UncertainClaims, s.LastKnownLiveInstances
```

Both providers use the one healthcheck: one heartbeat, one membership entry, the
same live count ([SP-031](../../testing.md#synchronizationprovider-sp)).

## Choosing accurate or loose

| | `RedisSynchronization` | `LooseRedisSynchronization` |
| --- | --- | --- |
| Limit across instances | Exact while Redis is healthy | Approximate: briefly over when instances join or leave, until the next sample |
| Redis calls per item | One atomic script to claim, one to release | None |
| Item rate | Bounded by Redis throughput and round-trip time | Not limited by Redis |
| Capabilities | All, including `AtomicMultiLimitClaim` and `AuthoritativeTime` | `Membership`, `HealthSignal` |
| Works with | Every coordinated controller | Every coordinated controller |
| During an outage | Falls back to the loose share, then reconciles | Keeps its last share |

Rule of thumb: an external quota that must never be exceeded calls for accurate. A
large internal workload where a short overshoot is harmless calls for loose.

## The adapter

```csharp
public interface IRedisAdapter
{
    // Runs one Limitful script atomically. All keys of one call hash to one slot.
    Task<RedisReply> EvaluateAsync(
        RedisScript script, IReadOnlyList<string> keys, IReadOnlyList<string> args,
        CancellationToken ct);
}

public sealed record RedisScript(string Name, int Version, string Source, string Sha1);

public abstract record RedisReply
{
    public sealed record Integer(long Value) : RedisReply;
    public sealed record Bulk(string? Value) : RedisReply;
    public sealed record Array(IReadOnlyList<RedisReply> Items) : RedisReply;
    public sealed record Nil : RedisReply;
}
```

**Every Redis operation Limitful performs is one of its own Lua scripts**,
including heartbeats, claims, releases, peer cleanup and rate reservations. So the
adapter needs exactly one method, which answers the shared spec's open question
about how multi-key and scripted operations are expressed across clients:

- **Atomicity.** Each operation is atomic by construction.
- **Time.** Scripts read Redis server time with `TIME`, so coordination time never
  comes from a local clock.
- **Cluster.** In a cluster, the adapter routes by the first key, and Limitful
  guarantees every key of a call shares one hash slot.
- **Script caching.** Using `EVALSHA` with the `Sha1`, and falling back to `EVAL`,
  is the adapter's job.

Server requirement: Redis 5 or later, or a compatible server such as Valkey.
Scripts that read `TIME` and then write need script effects replication, which is
the default from Redis 5.

### The StackExchange adapter

```csharp
public sealed class StackExchangeRedisAdapter : IRedisAdapter, IAsyncDisposable
{
    // Opens and owns its own connection
    public StackExchangeRedisAdapter(string configuration, int database = -1);       // "redis:6379,password=..."
    public StackExchangeRedisAdapter(ConfigurationOptions configuration, int database = -1);

    // Borrows a connection your application already has
    public StackExchangeRedisAdapter(IConnectionMultiplexer multiplexer, int database = -1);
}
```

- **A connection string is enough.** `new StackExchangeRedisAdapter("redis:6379")`
  needs no `ConnectionMultiplexer` code and no `await`.
- **The connection opens lazily**, on the first Limitful call, with
  `AbortOnConnectFail = false`. A Redis that is down at startup is therefore just an
  outage: the application starts, and the providers run on their local share or
  `OutageDefaultLimit` until Redis answers
  ([D-199](../../decisions.md#d-199-losing-the-synchronization-backend-never-stops-the-application)).
  Connection attempts count against `CallTimeout` like any other call.
- **Ownership.** An adapter that opened its connection closes it on `DisposeAsync`.
  An adapter given a multiplexer never closes it.
- **Disposal order.** Dispose the adapter after the healthcheck, because the
  healthcheck needs Redis to remove this instance. Declaring the adapter first with
  `await using` does this.
- **Reusing a connection.** If the application already has an
  `IConnectionMultiplexer`, pass it in. StackExchange.Redis recommends one
  connection per process.

A custom adapter for another client is a few lines: evaluate the script and map the
reply.

## Type reference

```csharp
public sealed class RedisHealthcheck : SynchronizationHealthcheck
{
    public static RedisHealthcheck Create(RedisHealthcheckOptions options);
}

public readonly record struct RedisHealthcheckOptions
{
    public RedisHealthcheckOptions();                           // applies the defaults below

    public IRedisAdapter Adapter { get; init; } = null!;        // required
    public MembershipDomain Domain { get; init; }               // required
    public string KeyPrefix { get; init; } = "limitful";        // no '{' or '}'
    public string InstanceName { get; init; } = Environment.MachineName;
    public TimeSpan HeartbeatInterval { get; init; } = TimeSpan.FromSeconds(5);
    public TimeSpan StalenessThreshold { get; init; } = TimeSpan.FromSeconds(20); // > 2 × HeartbeatInterval
    public TimeSpan CallTimeout { get; init; } = TimeSpan.FromMilliseconds(500);
    public TimeProvider Time { get; init; } = TimeProvider.System;
}

public sealed class RedisSynchronization : SynchronizationProvider
{
    public static RedisSynchronization Create(RedisSynchronizationOptions options);
}

public readonly record struct RedisSynchronizationOptions
{
    public RedisSynchronizationOptions();

    public RedisHealthcheck Healthcheck { get; init; } = null!; // required
    public SynchronizationScope Scope { get; init; }            // required
    public int? OutageDefaultLimit { get; init; }               // null: the controller's own limit
    public OutageMembership OutageMembership { get; init; } = OutageMembership.Frozen;
    public TimeSpan? CallTimeout { get; init; }                 // null: the healthcheck's
    public IRedisAdapter? Adapter { get; init; }                // null: the healthcheck's
}

public class LooseRedisSynchronization : InMemorySynchronization
{
    public static LooseRedisSynchronization Create(LooseRedisSynchronizationOptions options);
}

public readonly record struct LooseRedisSynchronizationOptions
{
    public LooseRedisSynchronizationOptions();

    public RedisHealthcheck Healthcheck { get; init; } = null!; // required
    public SynchronizationScope Scope { get; init; }            // required
    public TimeSpan SamplingInterval { get; init; } = TimeSpan.FromMinutes(1);
    public int? OutageDefaultLimit { get; init; }
    public OutageMembership OutageMembership { get; init; } = OutageMembership.Frozen;
}

public enum OutageMembership { Frozen }   // the non-frozen policy is added once it's defined
```

- **Options.** Each `Create` takes exactly one options record struct, and every
  option is an init property. Required ones (`Adapter` and `Domain`, or
  `Healthcheck` and `Scope`) are checked at `Create` and reported by analyzer
  LIM004. `default(RedisSynchronizationOptions)` skips the declared constructor,
  so it has no defaults and fails validation; always write `new() { ... }`.
- **Validation.** `Create` throws `ArgumentException` when:
  - the key prefix contains a brace (it would break hash tags);
  - `StalenessThreshold` isn't more than twice `HeartbeatInterval`;
  - any duration is zero or negative;
  - `OutageDefaultLimit` isn't positive.
- **`OutageDefaultLimit` applies to every controller using this provider.** Two
  controllers with different limits can share one provider and leave it `null`, so
  each falls back to its own limit. Alternatively, give them separate providers:
  they cost nothing extra, because they share the healthcheck.

## With the Generic Host

```csharp
var builder = Host.CreateApplicationBuilder(args);

builder.Services
    .AddLimitfulRedis(sp => new RedisHealthcheckOptions
    {
        Adapter = new StackExchangeRedisAdapter(builder.Configuration.GetConnectionString("Redis")!),
        Domain = "billing-api:production",
        Time = sp.GetRequiredService<TimeProvider>(),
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

builder.Services.AddHealthChecks().AddLimitfulSynchronization(); // Degraded while any provider runs on a local share

await builder.Build().RunAsync();
```

- **Registrations.** `AddLimitfulRedis` registers the one `RedisHealthcheck` as a
  singleton. Each provider is a keyed singleton, and its `Healthcheck` is filled in
  from the container.
- **Adapter ownership.** An adapter created inside the `AddLimitfulRedis` factory is
  owned by the registration and disposed last. To share the application's
  connection instead, write
  `new StackExchangeRedisAdapter(sp.GetRequiredService<IConnectionMultiplexer>())`.
- **Stop order.** On host shutdown the Limitful hosted service stops resources in
  dependency order, whatever order they were registered in:
  1. controllers drain, releasing their claims;
  2. providers detach;
  3. the healthcheck removes this instance from Redis;
  4. the adapter closes its connection.
- **Health checks.** `AddLimitfulSynchronization()` reports `Degraded` to ASP.NET
  Core health checks while a provider is degraded or reconciling, and `Healthy`
  otherwise. It never reports `Unhealthy`, because losing Redis never stops the
  application.

## Keys and cluster compliance

Cluster compliance is a hard requirement
([D-087](../../decisions.md#d-087-cluster-compliance-requires-deliberate-selective-slotting-and-a-user-prefix)).
Every key starts with `KeyPrefix`.

- **Membership:** one sorted set per membership domain. The member is the instance
  ID, and the score is Redis server time at its last heartbeat
  ([D-201](../../decisions.md#d-201-redis-membership-and-heartbeats-live-in-one-sorted-set)).
  It is touched on its own, so it slots naturally.
- **Claims:** one claims key per scope. Each claim is the request ID, tagged with
  its owner instance. Counting is by cardinality, never `INCR`/`DECR`
  ([D-082](../../decisions.md#d-082-distributed-counting-is-set-based-never-increment-or-decrement)).
- **Grouped claims:** the group's claims and the global claims of one scope are
  read together, so they share a hash tag built from the prefix and scope, as in
  `{billing:limitful:stripe:outbound-calls}:group:premium`. This is the one place
  where slotting is deliberate.

Still to design with the implementation, as the shared spec says:

- How a dead peer's claims in each scope are removed when the membership key sits in
  another slot. One option is for claims to carry a lease that the owner's
  heartbeat extends.
- How a scope counts only the instances that actually use it.

Both are listed under [Decisions to confirm](#decisions-to-confirm).

## Outage behavior

As the [neutral contract](./synchronization-provider.md#outage-and-recovery) defines:

- **Detection.** A Redis call that fails or takes longer than `CallTimeout` marks
  Redis down. The provider then enforces the last known limit ÷ last known
  instances, locally.
- **Accurate provider.** `RedisSynchronization` behaves like the loose one until
  Redis recovers and reconciliation finishes. Then it returns to per-item claims.
- **Frozen membership.** During the outage a share may shrink but never grow, and
  instances that appear add no capacity
  ([D-084](../../decisions.md#d-084-membership-during-an-outage-is-configurable-frozen-is-defined)).
- **Starting during an outage.** An instance that starts while Redis is down uses
  `OutageDefaultLimit`, or the controller's own limit.

Calls never fail because of Redis. Snapshots and events show the degradation.

## Testing

`Limitful.Redis.Testing` ships `FakeRedis`, an `IRedisAdapter` that runs Limitful's
scripts as in-memory C# by script name. Its server time comes from a
`FakeTimeProvider`. It lets the business suite, and your own tests, drive outages
deterministically:

```csharp
var time = new FakeTimeProvider();
var redis = new FakeRedis(time);

await using var a = RedisHealthcheck.Create(new RedisHealthcheckOptions
{
    Adapter = redis, Domain = "svc", InstanceName = "a", Time = time,
});
await using var b = RedisHealthcheck.Create(new RedisHealthcheckOptions
{
    Adapter = redis, Domain = "svc", InstanceName = "b", Time = time,
});

redis.GoDown();                           // every call now fails: degraded, local share
time.Advance(TimeSpan.FromSeconds(10));
redis.ComeBack();                         // reconciling, then healthy
redis.Latency = TimeSpan.FromSeconds(1);  // slower than CallTimeout: treated as down
Assert.Equal(2, redis.Members("svc").Count);
```

Two healthchecks on one `FakeRedis` act as two processes. Every `RDS-xxx` case runs
this way, with no real Redis
([testing.md § Redis synchronization](../../testing.md#redis-synchronization-rds)). A
separate technical suite runs against a real Redis cluster.

## Defaults

| Option | Default | Status |
| --- | --- | --- |
| Synchronization on a controller | `null` | Decided ([D-207](../../decisions.md#d-207-no-synchronization-by-default)) |
| `CallTimeout` | 500 ms | Decided ([D-208](../../decisions.md#d-208-backend-calls-time-out-after-500-ms-and-a-timeout-means-the-backend-is-down)) |
| `SamplingInterval` (loose) | 1 minute | Decided ([D-083](../../decisions.md#d-083-a-redis-outage-fails-open-to-local-continuation)) |
| `KeyPrefix` | `limitful` | Proposed; undecided in the shared spec |
| `HeartbeatInterval` | 5 seconds | Proposed; undecided in the shared spec |
| `StalenessThreshold` | 20 seconds (4 missed heartbeats) | Proposed; undecided in the shared spec |
| `OutageMembership` | `Frozen` | Proposed; the only fully defined policy |
| `InstanceName` | `Environment.MachineName` | Proposed; a new incarnation GUID is added per process start |
| `OutageDefaultLimit` | `null`: the controller's own limit | Decided |

## Decisions to confirm

1. **Script-only adapter.** One `EvaluateAsync` method, with every operation as a
   Limitful Lua script. This answers the shared spec's open adapter question.
2. **Packages.** A `Limitful.Redis.StackExchange` adapter package, and a
   `Limitful.Redis.Testing` package with `FakeRedis`.
3. **Proposed defaults:** key prefix `limitful`, a 5-second heartbeat, a 20-second
   staleness threshold, and `Frozen` membership during an outage.
4. **Which instances count for a scope.** Membership is per domain, so a loose
   provider divides by every live instance in the domain. If only some services in
   a domain use a scope, they get too small a share. Two fixes:
   - give each service its own domain (works today);
   - track per scope which instances joined it, so the count is "joined and alive".
     This costs one idempotent set per scope, with no extra heartbeats.
5. **Dead peers' claims in a cluster.** A claim key and the membership key can sit
   in different slots, so one script can't clean both. The proposal is claims as
   leases, renewed by the owner's heartbeat, which keeps cleanup inside each
   scope's own slot.
6. **Redis Streams** for instant join and leave announcements stay unused until a
   need appears (open in the shared spec).
