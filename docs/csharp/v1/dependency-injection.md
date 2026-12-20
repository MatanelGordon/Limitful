# Share a concurrency limit across services

> C# design proposal. `RateLimiter`, `RateController`, and `IControlled` exist in
> Core. The DI extensions and [`SelectControlled`](./linq-control.md) are proposed.

## One database, eight slots

The web API loads users. A background import saves them. Both use the same
database, so the app gives them **eight slots in total**. The two operations
share a queue because they appear under the same `Rate` call in `Program.cs`.

```csharp
builder.Services.AddScoped<IUserStore, SqlUserStore>();

builder.Services.AddLimitful()
    .Rate("database", concurrency: 8)
    .For<IUserStore>()
    .Wrap<LoadUser, UserDto>(store => store.LoadAsync)
    .Wrap<SaveUser, UserDto>(store => store.SaveAsync);

builder.Services.AddScoped<UserProfiles>();
```

Each `Wrap` makes one typed operation injectable. If the app starts with
reads alone, adding writes later takes one more `Wrap` line. The service
that loads profiles only needs the read operation.

```csharp
public sealed class UserProfiles(IControlled<LoadUser, UserDto> loadUser)
{
    public Task<Result<UserDto, LimitfulError>> FindAsync(
        Guid id, CancellationToken requestAborted) =>
        loadUser.RunAsync(new LoadUser(id), requestAborted);
}
```

With five saves running and an empty queue, three loads can start immediately.
Either operation can take the next free slot. Each application instance has
its own eight slots. Only calls made through the registered operations count
toward the limit. Calling `IUserStore` directly bypasses it.

### What the store looks like

The store uses ordinary async methods. The input records identify each
operation in DI and carry the data it needs when it eventually runs.

```csharp
public sealed record LoadUser(Guid Id);
public sealed record SaveUser(UserDto User);
public sealed record UserDto(Guid Id, string DisplayName);

public interface IUserStore
{
    Task<UserDto> LoadAsync(LoadUser query, CancellationToken ct);
    Task<UserDto> SaveAsync(SaveUser command, CancellationToken ct);
}
```

`For<IUserStore>()` tells DI which service to resolve when work starts.
`store => store.LoadAsync` selects the method **inside the execution scope**.
An existing store that takes a bare ID can adapt at registration with
`.Wrap<LoadUser, UserDto>(store => (query, ct) => store.LoadAsync(query.Id, ct))`.

For a method returning `Task`, use `Wrap<TIn>` and inject
`IControlled<TIn, Unit>`. For typed failures, `WrapFallible<TIn, TOut, TFailure>`
registers `IControlled<TIn, TOut, TFailure>` and preserves
[the operation's failure type](./controller.md#functions-that-return-failures).

## Use the same registration from HTTP and a worker

An ASP.NET Core endpoint can inject the application service normally.

```csharp
app.MapGet("/users/{id:guid}", async (
    Guid id, UserProfiles profiles, CancellationToken requestAborted) =>
{
    var result = await profiles.FindAsync(id, requestAborted);
    if (result.IsSuccess)
        return Results.Ok(result.Value);

    return result.Error is QueueFullError or WaitingRoomFullError
        ? Results.StatusCode(StatusCodes.Status503ServiceUnavailable)
        : Results.Problem();
});
```

The import worker can use the same registrations for a whole collection.
Here the proposed LINQ overload submits saves through the injected operation.
The worker and the endpoint compete for the same eight slots.

```csharp
public sealed class UserImportWorker(
    IImportFeed feed,
    IControlled<SaveUser, UserDto> saveUser,
    ILogger<UserImportWorker> log) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await foreach (var page in feed.ReadPagesAsync(stoppingToken))
        {
            var results = await page
                .Select(user => new SaveUser(user))
                .SelectControlled(saveUser, stoppingToken);

            foreach (var result in results.Where(r => r.IsFailure))
                log.LogWarning("Could not save user: {Reason}", result.Error.Message);
        }
    }
}
```

Register the worker with `builder.Services.AddHostedService<UserImportWorker>()`
and supply a singleton-safe `IImportFeed` that yields finite pages of
`UserDto`. For one record, the same dependency supports
`await saveUser.RunAsync(new SaveUser(user), stoppingToken)`.
[Using an existing controller with LINQ](./linq-control.md#reuse-a-controller-across-calls)

## Configure the limit once

To move the limit into `appsettings.json`, pass a configuration section to
`Rate`. This example also caps the queue at 64 jobs and the queue wait at
two seconds.

```json
{
  "Limits": {
    "Database": {
      "Concurrency": 8,
      "MaxQueued": 64,
      "QueueWaitTimeout": "00:00:02"
    }
  }
}
```

```csharp
var limits = builder.Services.AddLimitful();
var database = limits.Rate("database",
    builder.Configuration.GetRequiredSection("Limits:Database"));

database.For<IUserStore>()
    .Wrap<LoadUser, UserDto>(store => store.LoadAsync)
    .Wrap<SaveUser, UserDto>(store => store.SaveAsync);
```

`database` is a registration handle. Use it again to bind operations from
other services to this queue. For example, `database.For<IAuditStore>()`
can attach audit writes. A separate `limits.Rate("uploads", concurrency: 4)`
creates an independent queue.

### Build options from DI

When settings depend on other services, the same `Rate` call accepts an
options factory. This version uses the app's configuration and clock.

```csharp
builder.Services.AddSingleton(TimeProvider.System);

var database = limits.Rate("database", services =>
{
    var config = services.GetRequiredService<IConfiguration>()
        .GetRequiredSection("Limits:Database");

    return new RateControllerOptions(config.GetValue<int>("Concurrency"))
    {
        MaxQueued = config.GetValue<int?>("MaxQueued"),
        QueueWaitTimeout = config.GetValue<TimeSpan?>("QueueWaitTimeout"),
        Time = services.GetRequiredService<TimeProvider>()
    };
});
```

Choose one registration per limit. The factory runs once per root provider.
Use singleton-safe dependencies here, such as `IOptions<T>.Value` or
`IOptionsMonitor<T>.Get(name)`. Resolve scoped dependencies in the store.
The host validates the resulting options at startup, including a positive
`Concurrency`. A standalone provider validates on first resolution. Settings
apply for the lifetime of the queue. Restart the app to pick up changed
limits. [Options in .NET](https://learn.microsoft.com/en-us/dotnet/core/extensions/options)

## Which instance does DI inject?

| Registration | What a consumer injects | Sharing |
| --- | --- | --- |
| `Rate("database", …)` | `[FromKeyedServices("database")] RateLimiter` for snapshots and admission queries | One scheduler per name per root provider |
| `Wrap<LoadUser, UserDto>(…)` | `IControlled<LoadUser, UserDto>` | Singleton operation on the database queue |
| `Wrap<SaveUser, UserDto>(…)` | `IControlled<SaveUser, UserDto>` | Singleton operation on the same queue |
| `AddScoped<IUserStore, SqlUserStore>()` | `IUserStore` inside the admitted callback | A fresh scope for each execution |

The **limit name** selects the queue. The **input and output types** identify
the operation. Most consumers only need the types. If two stores both expose
`LoadUser → UserDto`, key the additional operation explicitly.

```csharp
limits.Rate("archive", concurrency: 2)
    .For<IArchiveStore>()
    .Wrap<LoadUser, UserDto>(store => store.LoadAsync, key: "historical");
```

A consumer can then inject both in the same constructor.

```csharp
public sealed class ProfileHistory(
    IControlled<LoadUser, UserDto> current,
    [FromKeyedServices("historical")] IControlled<LoadUser, UserDto> historical)
{
    public Task<Result<UserDto, LimitfulError>> FindAsync(
        Guid id, bool archived, CancellationToken ct) =>
        (archived ? historical : current).RunAsync(new LoadUser(id), ct);
}
```

Register `IArchiveStore` separately. A repeated limit name or duplicate
operation type and key fails registration with the conflicting names.
This catches two modules accidentally registering the same operation.
[Keyed services in .NET](https://learn.microsoft.com/en-us/dotnet/core/extensions/dependency-injection#keyed-services)

## What happens when a request ends?

Suppose a load waits in the queue for 200 ms, starts a query, and then the
browser disconnects.

1. **While queued**, the job holds the input record. Cancelling here removes
   the job before DI creates a store.
2. **At execution**, Limitful creates an async scope and resolves
   `IUserStore`. DI supplies its normal constructor dependencies, including
   a scoped database context, logger, and options. The store receives the
   controller's execution token.
3. **On disconnect**, the waiting caller receives `CancelledError(Running)`.
   The query keeps its scope and its slot. Limitful awaits the store method
   and asynchronous scope disposal before releasing the slot.

The execution scope is independent of the HTTP request scope. Pass tenant
or user IDs as input data. If two writes must share a transaction, put both
inside one controlled method. Return a DTO the caller can use after disposal.
[Cancellation semantics](./controller.md#cancellation) ·
[Scoped services in a worker](https://learn.microsoft.com/en-us/dotnet/core/extensions/scoped-service)

## Project and host lifetime

The proposed project, `csharp/Limitful.Extensions.DependencyInjection`, sits
beside `Limitful.Core` in `Limitful.sln`. It targets `net8.0` and
`netstandard2.0` with Microsoft.Extensions 8 for keyed services. The examples
use C# 12 and ASP.NET Core 8. The integration owns registration and scope
creation. Core owns queueing, outcomes, and concurrency enforcement.

`AddLimitful()` and the [dedicated controller shortcut](./rate-controller.md#start-with-a-dedicated-controller)
register one host coordinator per provider, even across multiple modules.
The container owns the resources. At shutdown, the coordinator calls
`StopAsync(ShutdownMode.Drain, hostToken)` on every controller and limiter
before awaiting the drains together. If the deadline expires, Core
signals running work and releases the shutdown wait. A callback that ignores
cancellation may still be running. Standalone providers use asynchronous
disposal. [Core shutdown](./controller.md#lifecycle-and-shutdown) ·
[Hosted services in ASP.NET Core](https://learn.microsoft.com/en-us/aspnet/core/fundamentals/host/hosted-services?view=aspnetcore-8.0)

This draft keeps the singleton and per-execution scope rules from
[D-234](../../decisions.md#d-234-c-hosting-integration-registers-singletons-and-stops-them-with-the-host).
It proposes bundling the host coordinator with DI. The package split remains
open.
