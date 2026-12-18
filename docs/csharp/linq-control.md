# Limit concurrency in a LINQ async projection

> Proposed C# API.

## Limit database concurrency for one request

Pass a selector that returns a task and set the maximum number of concurrent
operations in the options record. Await the call to get the results in source order.

```csharp
var results = await userIds.SelectControlled(
    usersRepository.LoadAsync,
    new() { Concurrency = 8 });

foreach (var result in results)
{
    if (result.IsSuccess)
        Render(result.Value);
    else
        Log(result.Error);
}
```

In this example, `LoadAsync` takes just the user ID. The call owns a local
`RateController`. As soon as a query finishes, the next item can take its
slot. A slow query occupies one slot while the rest keep working. Use parallel
queries only with a data-access API that supports concurrent operations.

## Upload files and optionally cancel the call

```csharp
var uploads = await files
    .Where(file => file.NeedsUpload)
    .SelectControlled(UploadAsync, new() { Concurrency = 8, Token = requestAborted });

foreach (var upload in uploads)
    Console.WriteLine(upload.OrThrow().Id);
```

`UploadAsync` takes one file. If `cover.jpg` finishes while `video.mp4`
is still uploading, the next file can take the freed slot. Awaiting the
operation returns once all selected uploads have settled. An upload exception
becomes a failed result for that item, and other uploads can still finish.
The example opts into throwing when it reads a failed result.

The optional `Token` cancels the overall call. The returned task is
cancelled, so awaiting it throws `OperationCanceledException`. Limitful stops
reading new items and cancels queued submissions from this call. Uploads that
already started keep their slots until they finish. Cancellation returns no
partial result list.

## Reuse a controller across calls

Pass an existing controller when several collections should share its
queue, settings, and concurrency budget. The controller already binds the
operation, so the call takes the controller directly.

```csharp
await using var uploadController = RateController.Create(
    (UploadFile file, CancellationToken executionToken) =>
        storage.UploadAsync(file, executionToken),
    concurrency: 4);

var originals = originalFiles.SelectControlled(uploadController);
var thumbnails = thumbnailFiles.SelectControlled(uploadController, requestAborted);

await Task.WhenAll(originals, thumbnails);
```

The caller owns the controller and keeps it alive until both calls finish.
Cancelling one projection cancels its pending submissions and leaves the
other projection and the controller available.

The same overload accepts an operation wrapped by a `RateLimiter`. This
also lets different operations share one limit.

```csharp
await using var uploads = RateLimiter.Create(concurrency: 4);
var uploadOriginal = uploads.Wrap<UploadFile, UploadReceipt>(UploadOriginalAsync);
var uploadThumbnail = uploads.Wrap<UploadFile, UploadReceipt>(UploadThumbnailAsync);

var originals = originalFiles.SelectControlled(uploadOriginal);
var thumbnails = thumbnailFiles.SelectControlled(uploadThumbnail);

await Task.WhenAll(originals, thumbnails);
```

See [controller roles](./controller.md#two-roles).

## API shape

```csharp
public sealed record ControlledOptions
{
    public int Concurrency { get; init; }
    public CancellationToken Token { get; init; }
}
```

- **Local budget** uses `SelectControlled(selector, ControlledOptions)`. The
  selector is `Func<TSource, Task<TOut>>`. Set a positive `Concurrency`.
  `Token` defaults to `CancellationToken.None`.
- **Existing controller** uses
  `SelectControlled(IControlled<TSource, TOut>, CancellationToken = default)`.
  This accepts either a controller or a wrapped operation. Its configuration
  and budget come from the resource that owns it.
- The proposed return type is
  `Task<IReadOnlyList<Result<TOut, LimitfulError>>>`. The operator bounds how
  much work it submits ahead of completion. The result list retains one
  outcome per input, so this API is intended for finite sequences.
- Limitful receives the selector before any upload starts. With
  `items.Select(UploadAsync).ToArray()`, materializing the projection invokes
  the selector and may start all the uploads before a limiter can admit them.
  [Microsoft Learn on Enumerable.Select](https://learn.microsoft.com/en-us/dotnet/api/system.linq.enumerable.select)
