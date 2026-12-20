# Limitful.Core

Load-leveling primitives for .NET 8 and .NET Standard 2.0.

The development package supports local rate control. Create a controller for one
operation or a limiter when several operations need to share a concurrency
budget.

```csharp
using Limitful;

await using var database = RateLimiter.Create(concurrency: 8);
var loadUser = database.Wrap(
    (LoadUser input, CancellationToken executionToken) =>
        repository.LoadUserAsync(input, executionToken));

var user = await loadUser.RunAsync(new LoadUser("user-42")).OrThrow();
```

Each call returns a typed result. The example opts into exceptions through
`OrThrow()`. If you pass a `waitCancellationToken`, cancelling it stops the
caller's wait. Work that already started still holds its slot until it finishes.

See the [C# rate controller guide](https://github.com/MatanelGordon/Limitful/blob/master/docs/csharp/v1/rate-controller.md)
for configuration, deadlines, and shutdown behavior.
