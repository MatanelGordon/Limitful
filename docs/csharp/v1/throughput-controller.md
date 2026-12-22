# ThroughputController in C#

The C# surface of [ThroughputController](../../utilities/throughput-controller.md): it
limits **when** calls may start (for example 100 per second), not how many run at
once (that is [RateController](./rate-controller.md)). The shared pieces are in
[controller.md](./controller.md). The TypeScript counterpart is
[typescript/v1/throughput-controller.md](../../typescript/v1/throughput-controller.md).

> Intended public surface. Illustrative until the binding exists.

## Simple user

### Limit one operation

```csharp
await using var sendEvent = ThroughputController.Create<SendEvent>(
    analytics.SendAsync,
    credits: 100,
    per: TimeSpan.FromSeconds(1),
    strategy: ThroughputStrategy.FixedWindow);

await sendEvent.RunAsync(new SendEvent("signed-in", userId), ct).OrThrow();
```

At most 100 calls start in each one-second window. The rest wait in a bounded queue
and start when the next window allows. There's no default strategy: the caller
picks one of the three that ship
([D-178](../../decisions.md#d-178-throughputcontroller-ships-caller-selected-throughput-strategies)).

### Limit several operations with one budget

```csharp
await using var provider = ThroughputLimiter.Create(
    credits: 600, per: TimeSpan.FromMinutes(1), strategy: ThroughputStrategy.SlidingWindow);

var sendEvent = provider.Wrap<SendEvent>(client.SendEventAsync);
var uploadReport = provider.Wrap<UploadReport>(client.UploadReportAsync);
```

Both functions spend from the same 600 credits per minute.

## Advanced user

```csharp
await using var provider = ThroughputLimiter.Create(new ThroughputControllerOptions(
    credits: 600,
    per: TimeSpan.FromMinutes(1),
    strategy: ThroughputStrategy.TokenBucket(capacity: 100))
{
    MinimumStartSpacing = TimeSpan.FromMilliseconds(25),
    Quota = Quota.Refill(
        capacity: 10_000,
        speed: new QuotaSpeed { Amount = 10_000, Every = TimeSpan.FromDays(1) }), // daily cap on top of the rate
    MaxQueued = 2_000,
    Overflow = Overflow.Wait(maxWaiting: 500),
    QueueWaitTimeout = TimeSpan.FromSeconds(30),
    Time = timeProvider,
    Synchronization = providerCalls,  // accurate: exact global rate; loose: rate ÷ instances
    AdaptiveCapacity = saturationPolicy,
});

var upload = provider.Wrap<UploadReport>(client.UploadReportAsync, name: "upload-report");

// A big upload costs 10 credits
var uploaded = await upload.RunAsync(new UploadReport(report), new JobOptions { Cost = 10 }, ct);

// Computed, not guessed: the schedule is known
if (provider.EstimatedStartAt(new AdmissionOptions { Cost = 10 }) is ComputedEstimate e
    && e.StartsIn > TimeSpan.FromSeconds(5))
{
    return Results.StatusCode(429);
}

ThroughputControllerSnapshot s = provider.Snapshot();
// s.Strategy, s.NominalCredits, s.EffectiveCredits, s.QueuedCost,
// s.NextEligibilityIn, s.Quota?.Balance, ...
```

## Type reference

```csharp
public static class ThroughputController
{
    // One function shape per entry point (controller.md § Functions you can control).
    // Each entry point also has an overload taking ThroughputControllerOptions.
    public static ThroughputController<TIn, TOut> Create<TIn, TOut>(
        Func<TIn, CancellationToken, Task<TOut>> work,
        int credits, TimeSpan per, ThroughputStrategy strategy) where TIn : class;
    public static ThroughputController<TIn, Unit> Create<TIn>(
        Func<TIn, CancellationToken, Task> work,
        int credits, TimeSpan per, ThroughputStrategy strategy) where TIn : class;
    // CreateFallible<TIn, TOut, TFailure> and CreateFallible<TIn, TFailure> likewise
}

public sealed class ThroughputController<TIn, TOut> : ILimitfulController<TIn, TOut>
    where TIn : class
{
    public ThroughputControllerSnapshot Snapshot(); // IControllerResource.Snapshot() is explicit
}
// ThroughputController<TIn, TOut, TFailure> : ILimitfulController<TIn, TOut, TFailure> likewise

public sealed class ThroughputLimiter : ILimitfulLimiter
{
    public static ThroughputLimiter Create(int credits, TimeSpan per, ThroughputStrategy strategy);
    public static ThroughputLimiter Create(ThroughputControllerOptions options);

    public ThroughputControllerSnapshot Snapshot();
}

public sealed record ThroughputControllerOptions
{
    public ThroughputControllerOptions(int credits, TimeSpan per, ThroughputStrategy strategy);

    public int Credits { get; init; }
    public TimeSpan Per { get; init; }
    public ThroughputStrategy Strategy { get; init; }
    public TimeSpan? MinimumStartSpacing { get; init; }       // off by default
    public Quota? Quota { get; init; }                        // off by default
    public int? MaxQueued { get; init; }                      // null uses the portable default of 1024
    public Overflow Overflow { get; init; } = Overflow.Reject;
    public TimeSpan? QueueWaitTimeout { get; init; }            // null: no limit on waiting in the queue
    public TimeSpan? ExecutionTimeout { get; init; }            // null: no execution timeout (D-240)
    public TimeSpan ShutdownTimeout { get; init; } = TimeSpan.FromSeconds(30);
    public TimeProvider Time { get; init; } = TimeProvider.System;
    public SynchronizationProvider? Synchronization { get; init; } // carries its own scope
    public AdaptiveCapacityPolicy? AdaptiveCapacity { get; init; } // off by default
}

public abstract record ThroughputStrategy
{
    public static ThroughputStrategy FixedWindow { get; }
    public static ThroughputStrategy SlidingWindow { get; }
    public static ThroughputStrategy TokenBucket(int capacity);
}

public abstract record Quota
{
    public static Quota Manual(int capacity, int? initial = null);                   // initial: null = capacity
    public static Quota Refill(int capacity, QuotaSpeed speed, int? initial = null);
    public static Quota Reset(int capacity, int to, TimeSpan every);
}

// How fast a Refill quota grows: Amount credits every Every, capped at capacity
public sealed record QuotaSpeed
{
    public int Amount { get; init; }       // required, positive
    public TimeSpan Every { get; init; }   // required, positive
}
```

A quota is an optional stored balance of credits, separate from `Credits` / `Per`.
Each call spends its cost from the balance when it starts. A call starts only when
both the rate and the quota allow it; the stricter one wins
([quota and reservoir behavior](../../utilities/throughput-controller.md#quota-and-reservoir-behavior)).

| Mode | The balance |
| --- | --- |
| `Manual` | Changes only when you add, subtract or reset it |
| `Refill` | Grows by `speed.Amount` every `speed.Every`, up to `capacity` |
| `Reset` | Is replaced with `to` at every `every`; unused credits are discarded |

`initial` defaults to `capacity`, so a new controller starts with a full balance.
LIM004 reports a `QuotaSpeed` missing `Amount` or `Every`.

`ThroughputStrategy` is a closed set. It has no public constructor, so no custom
strategy can be passed until that question is decided
([D-178](../../decisions.md#d-178-throughputcontroller-ships-caller-selected-throughput-strategies)).
Required values are constructor parameters
([D-225](../../decisions.md#d-225-c-options-take-required-values-as-constructor-parameters)).

## Throughput-specific rules

- **Cost is spent once, at start.** An omitted cost is `1`. Cost is never refunded
  when the call finishes, fails or is cancelled after it started. Cancelling before
  it starts spends nothing.
- **A cost that can never fit** (larger than the quota could ever hold) returns
  `InvalidJobOptionsError` and is never queued.
- **Estimates are computed.** `EstimatedStartAt` returns a `ComputedEstimate` from
  the schedule and quota, or `null`. It never returns a statistical guess.
- **Deadlines are rejected at submission** when the schedule proves the call can't
  start in time, and checked again just before it starts.
- **No burst catch-up.** Idle or late time is never repaid as a burst.
- **Across instances**, an accurate synchronizer keeps the global rate exact. A
  loose one divides it by the number of live instances
  ([D-204](../../decisions.md#d-204-every-backend-has-an-accurate-and-a-loose-synchronizer)).

## Combining with RateController

Throughput limits starts. It doesn't stop slow calls piling up. When both matter,
wrap one controller's function with the other
([controller.md § Composing controllers](./controller.md#composing-controllers)):

```csharp
var paced = provider.Wrap<CallApi, Response>(client.CallAsync, name: "call-api");
var limited = connections.Wrap(paced); // ≤ 8 in flight, ≤ 100 starts per second
```

## With the Generic Host

```csharp
var builder = Host.CreateApplicationBuilder(args);

// Simple: one function with no result. AnalyticsClient is resolved per call.
builder.Services.AddThroughputController<AnalyticsClient, SendEvent>(
    (client, input, ct) => client.SendAsync(input, ct),
    credits: 100, per: TimeSpan.FromSeconds(1), strategy: ThroughputStrategy.FixedWindow);

// Advanced: one provider budget shared by several functions
builder.Services.AddThroughputLimiter("provider-api", sp => new ThroughputControllerOptions(
    credits: 600, per: TimeSpan.FromMinutes(1), strategy: ThroughputStrategy.SlidingWindow)
{
    Quota = Quota.Reset(capacity: 10_000, to: 10_000, every: TimeSpan.FromDays(1)),
    MaxQueued = 2_000,
    Time = sp.GetRequiredService<TimeProvider>(),
});

builder.Services.AddHostedService<ReportUploader>();

await builder.Build().RunAsync();
```

```csharp
public sealed class ReportUploader(
    ThroughputController<SendEvent, Unit> sendEvent,
    [FromKeyedServices("provider-api")] ThroughputLimiter providerApi,
    ProviderClient client) : BackgroundService
{
    private readonly Controlled<UploadReport, Unit> _upload =
        providerApi.Wrap<UploadReport>(client.UploadReportAsync, name: "upload-report");

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await foreach (var report in client.PendingReportsAsync(stoppingToken))
        {
            await _upload.RunAsync(new UploadReport(report), new JobOptions { Cost = 10 }, stoppingToken).OrThrow();
            await sendEvent.RunAsync(new SendEvent("report-uploaded", report.Id), stoppingToken).OrThrow();
        }
    }
}
```

A no-value function registers as `ThroughputController<SendEvent, Unit>`, so that's
the type to inject. Lifetime and shutdown follow
[controller.md § Dependency injection](./controller.md#dependency-injection-and-the-generic-host).

## Defaults

| Option | Default | Status |
| --- | --- | --- |
| `Credits`, `Per`, `Strategy` | Required (constructor parameters) | Decided. `Per` is the spec's name; TypeScript uses `period` and should align |
| Cost | `1` | Decided |
| Minimum spacing, quota | Off | Decided |
| `MaxQueued` | 1,024 | Decided ([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)) |
| `Overflow` | `Overflow.Reject` | Decided |
| `ShutdownTimeout` | 30 seconds | Proposed ([D-227](../../decisions.md#d-227-c-shutdown-waits-for-running-work-only-up-to-a-timeout)) |
| Adaptive capacity, overclock | Off | Decided |
| Custom strategies | Not offered | Open (D-178) |
