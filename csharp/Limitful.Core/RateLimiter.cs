using CSharpFunctionalExtensions;

namespace Limitful;

public sealed class RateLimiter : ILimitfulLimiter
{
    private readonly object eventSender;
    private readonly Deduplication? deduplication;
    private readonly RateScheduler scheduler;

    internal RateLimiter(RateControllerOptions options, object? eventSender = null)
    {
        this.eventSender = eventSender ?? this;
        scheduler = new RateScheduler(options, CaptureEvent);
        deduplication = options.Deduplication;
    }

    public static RateLimiter Create(int concurrency) => Create(new RateControllerOptions(concurrency));
    public static RateLimiter Create(RateControllerOptions options) => new(options);

    public event EventHandler<JobEvent>? JobStarted;
    public event EventHandler<JobCompletedEvent>? JobCompleted;
    public event EventHandler<JobFailedEvent>? JobFailed;
    public event EventHandler<JobRejectedEvent>? JobRejected;
    public event EventHandler<JobCancelledEvent>? JobCancelled;
    public event EventHandler<JobTimedOutEvent>? JobTimedOut;

    public RateControllerSnapshot Snapshot() => scheduler.Snapshot();
    ControllerSnapshot IControllerResource.Snapshot() => Snapshot();

    public bool CanStartNow(AdmissionOptions? options = null) => scheduler.CanStartNow(options);
    public StartEstimate? EstimatedStartAt(AdmissionOptions? options = null) => null;
    public Task StopAsync(ShutdownMode mode = ShutdownMode.Drain, CancellationToken ct = default) =>
        scheduler.StopAsync(mode, ct);
    public ValueTask DisposeAsync() => scheduler.DisposeAsync();

    public Controlled<TIn, TOut> Wrap<TIn, TOut>(
        Func<TIn, CancellationToken, Task<TOut>> work, string? name = null) where TIn : class
    {
        if (work is null) throw new ArgumentNullException(nameof(work));
        return WrapResult<TIn, TOut>(async (input, token) =>
            Result.Success<TOut, LimitfulError>(await work(input, token).ConfigureAwait(false)), name);
    }

    public Controlled<TIn, Unit> Wrap<TIn>(
        Func<TIn, CancellationToken, Task> work, string? name = null) where TIn : class
    {
        if (work is null) throw new ArgumentNullException(nameof(work));
        return Wrap<TIn, Unit>(async (input, token) =>
        {
            await work(input, token).ConfigureAwait(false);
            return Unit.Value;
        }, name);
    }

    public Controlled<TIn, TOut, TFailure> WrapFallible<TIn, TOut, TFailure>(
        Func<TIn, CancellationToken, Task<Result<TOut, TFailure>>> work, string? name = null)
        where TIn : class where TFailure : class
    {
        if (work is null) throw new ArgumentNullException(nameof(work));
        return WrapControlledResult<TIn, TOut, TFailure>(async (input, token) =>
        {
            var result = await work(input, token).ConfigureAwait(false);
            return result.IsSuccess
                ? Result.Success<TOut, ControlledError<TFailure>>(result.Value)
                : Result.Failure<TOut, ControlledError<TFailure>>(new ControlledError<TFailure>.Expected(result.Error));
        }, name);
    }

    public Controlled<TIn, Unit, TFailure> WrapFallible<TIn, TFailure>(
        Func<TIn, CancellationToken, Task<UnitResult<TFailure>>> work, string? name = null)
        where TIn : class where TFailure : class
    {
        if (work is null) throw new ArgumentNullException(nameof(work));
        return WrapFallible<TIn, Unit, TFailure>(async (input, token) =>
        {
            var result = await work(input, token).ConfigureAwait(false);
            return result.IsSuccess ? Result.Success<Unit, TFailure>(Unit.Value) : Result.Failure<Unit, TFailure>(result.Error);
        }, name);
    }

    public Controlled<TIn, TOut> Wrap<TIn, TOut>(IControlled<TIn, TOut> inner, string? name = null) where TIn : class
    {
        if (inner is null) throw new ArgumentNullException(nameof(inner));
        if (inner is Controlled<TIn, TOut> controlled && ReferenceEquals(scheduler, controlled.Scheduler))
            throw new ArgumentException("An operation cannot be wrapped in the same limiter twice.", nameof(inner));
        return WrapResult<TIn, TOut>(inner.RunAsync, name ?? inner.Name);
    }

    public Controlled<TIn, TOut, TFailure> Wrap<TIn, TOut, TFailure>(IControlled<TIn, TOut, TFailure> inner,
        string? name = null) where TIn : class where TFailure : class
    {
        if (inner is null) throw new ArgumentNullException(nameof(inner));
        if (inner is Controlled<TIn, TOut, TFailure> controlled && ReferenceEquals(scheduler, controlled.Scheduler))
            throw new ArgumentException("An operation cannot be wrapped in the same limiter twice.", nameof(inner));
        return WrapControlledResult<TIn, TOut, TFailure>(inner.RunAsync, name ?? inner.Name);
    }

    private Controlled<TIn, TOut> WrapResult<TIn, TOut>(
        Func<TIn, CancellationToken, Task<Result<TOut, LimitfulError>>> work, string? name) where TIn : class
    {
        var key = KeySelector<TIn>();
        return new(scheduler, name, (input, options, token) =>
            scheduler.Submit(execution => work(input, execution), static error => error, static error => error,
                options, name, key is null ? null : () => key(input), token));
    }

    private Controlled<TIn, TOut, TFailure> WrapControlledResult<TIn, TOut, TFailure>(
        Func<TIn, CancellationToken, Task<Result<TOut, ControlledError<TFailure>>>> work, string? name)
        where TIn : class where TFailure : class
    {
        var key = KeySelector<TIn>();
        return new(scheduler, name, (input, options, token) =>
            scheduler.Submit(execution => work(input, execution),
                static error => new ControlledError<TFailure>.Library(error),
                static error => error.Match<object>(failure => failure, library => library),
                options, name, key is null ? null : () => key(input), token));
    }

    private Func<TIn, string>? KeySelector<TIn>() where TIn : class
    {
        if (deduplication is null || !deduplication.InputType.IsAssignableFrom(typeof(TIn)))
            return null;
        return input => deduplication.Key(input);
    }

    private Action? CaptureEvent(JobEvent item) =>
        item switch
        {
            JobCompletedEvent completed => Capture(JobCompleted, completed),
            JobFailedEvent failed => Capture(JobFailed, failed),
            JobRejectedEvent rejected => Capture(JobRejected, rejected),
            JobCancelledEvent cancelled => Capture(JobCancelled, cancelled),
            JobTimedOutEvent timedOut => Capture(JobTimedOut, timedOut),
            _ => Capture(JobStarted, item)
        };

    private Action? Capture<T>(EventHandler<T>? handlers, T item) =>
        handlers is null ? null : () => Notify(handlers, item);

    private void Notify<T>(EventHandler<T> handlers, T item)
    {
        foreach (EventHandler<T> handler in handlers.GetInvocationList())
        {
            try { handler(eventSender, item); }
            catch (Exception) { /* Observers cannot affect scheduling or other observers. */ }
        }
    }
}
