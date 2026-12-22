using CSharpFunctionalExtensions;

namespace Limitful;

public static class RateController
{
    public static RateController<TIn, TOut> Create<TIn, TOut>(
        Func<TIn, CancellationToken, Task<TOut>> work, int concurrency) where TIn : class =>
        Create<TIn, TOut>(work, new RateControllerOptions(concurrency));

    public static RateController<TIn, TOut> Create<TIn, TOut>(
        Func<TIn, CancellationToken, Task<TOut>> work, RateControllerOptions options) where TIn : class =>
        new(options, limiter => limiter.Wrap<TIn, TOut>(work));

    public static RateController<TIn, Unit> Create<TIn>(
        Func<TIn, CancellationToken, Task> work, int concurrency) where TIn : class =>
        Create<TIn>(work, new RateControllerOptions(concurrency));

    public static RateController<TIn, Unit> Create<TIn>(
        Func<TIn, CancellationToken, Task> work, RateControllerOptions options) where TIn : class =>
        new(options, limiter => limiter.Wrap<TIn>(work));

    public static RateController<TIn, TOut, TFailure> CreateFallible<TIn, TOut, TFailure>(
        Func<TIn, CancellationToken, Task<Result<TOut, TFailure>>> work, int concurrency) where TIn : class where TFailure : class =>
        CreateFallible<TIn, TOut, TFailure>(work, new RateControllerOptions(concurrency));

    public static RateController<TIn, TOut, TFailure> CreateFallible<TIn, TOut, TFailure>(
        Func<TIn, CancellationToken, Task<Result<TOut, TFailure>>> work, RateControllerOptions options) where TIn : class where TFailure : class =>
        new(options, limiter => limiter.WrapFallible<TIn, TOut, TFailure>(work));

    public static RateController<TIn, Unit, TFailure> CreateFallible<TIn, TFailure>(
        Func<TIn, CancellationToken, Task<UnitResult<TFailure>>> work, int concurrency) where TIn : class where TFailure : class =>
        CreateFallible<TIn, TFailure>(work, new RateControllerOptions(concurrency));

    public static RateController<TIn, Unit, TFailure> CreateFallible<TIn, TFailure>(
        Func<TIn, CancellationToken, Task<UnitResult<TFailure>>> work, RateControllerOptions options) where TIn : class where TFailure : class =>
        new(options, limiter => limiter.WrapFallible<TIn, TFailure>(work));
}

public sealed class RateController<TIn, TOut> : ILimitfulController<TIn, TOut>
    where TIn : class
{
    private readonly RateLimiter limiter;
    private readonly Controlled<TIn, TOut> operation;

    internal RateController(RateControllerOptions options, Func<RateLimiter, Controlled<TIn, TOut>> wrap)
    {
        limiter = new RateLimiter(options, this);
        operation = wrap(limiter);
    }

    public string? Name => operation.Name;

    public Task<Result<TOut, LimitfulError>> RunAsync(TIn input, CancellationToken waitCancellationToken = default) =>
        operation.RunAsync(input, waitCancellationToken);

    public Task<Result<TOut, LimitfulError>> RunAsync(
        TIn input, JobOptions options, CancellationToken waitCancellationToken = default) =>
        operation.RunAsync(input, options, waitCancellationToken);

    public RateControllerSnapshot Snapshot() => limiter.Snapshot();
    ControllerSnapshot IControllerResource.Snapshot() => Snapshot();
    public bool CanStartNow(AdmissionOptions? options = null) => limiter.CanStartNow(options);
    public StartEstimate? EstimatedStartAt(AdmissionOptions? options = null) => limiter.EstimatedStartAt(options);
    public Task StopAsync(ShutdownMode mode = ShutdownMode.Drain, CancellationToken ct = default) =>
        limiter.StopAsync(mode, ct);
    public ValueTask DisposeAsync() => limiter.DisposeAsync();

    public event EventHandler<JobEvent>? JobStarted
    {
        add => limiter.JobStarted += value;
        remove => limiter.JobStarted -= value;
    }

    public event EventHandler<JobCompletedEvent>? JobCompleted
    {
        add => limiter.JobCompleted += value;
        remove => limiter.JobCompleted -= value;
    }

    public event EventHandler<JobFailedEvent>? JobFailed
    {
        add => limiter.JobFailed += value;
        remove => limiter.JobFailed -= value;
    }

    public event EventHandler<JobRejectedEvent>? JobRejected
    {
        add => limiter.JobRejected += value;
        remove => limiter.JobRejected -= value;
    }

    public event EventHandler<JobCancelledEvent>? JobCancelled
    {
        add => limiter.JobCancelled += value;
        remove => limiter.JobCancelled -= value;
    }

    public event EventHandler<JobTimedOutEvent>? JobTimedOut
    {
        add => limiter.JobTimedOut += value;
        remove => limiter.JobTimedOut -= value;
    }
}

public sealed class RateController<TIn, TOut, TFailure> : ILimitfulController<TIn, TOut, TFailure>
    where TIn : class where TFailure : class
{
    private readonly RateLimiter limiter;
    private readonly Controlled<TIn, TOut, TFailure> operation;

    internal RateController(RateControllerOptions options, Func<RateLimiter, Controlled<TIn, TOut, TFailure>> wrap)
    {
        limiter = new RateLimiter(options, this);
        operation = wrap(limiter);
    }

    public string? Name => operation.Name;

    public Task<Result<TOut, ControlledError<TFailure>>> RunAsync(TIn input, CancellationToken waitCancellationToken = default) =>
        operation.RunAsync(input, waitCancellationToken);

    public Task<Result<TOut, ControlledError<TFailure>>> RunAsync(
        TIn input, JobOptions options, CancellationToken waitCancellationToken = default) =>
        operation.RunAsync(input, options, waitCancellationToken);

    public RateControllerSnapshot Snapshot() => limiter.Snapshot();
    ControllerSnapshot IControllerResource.Snapshot() => Snapshot();
    public bool CanStartNow(AdmissionOptions? options = null) => limiter.CanStartNow(options);
    public StartEstimate? EstimatedStartAt(AdmissionOptions? options = null) => limiter.EstimatedStartAt(options);
    public Task StopAsync(ShutdownMode mode = ShutdownMode.Drain, CancellationToken ct = default) =>
        limiter.StopAsync(mode, ct);
    public ValueTask DisposeAsync() => limiter.DisposeAsync();

    public event EventHandler<JobEvent>? JobStarted
    {
        add => limiter.JobStarted += value;
        remove => limiter.JobStarted -= value;
    }

    public event EventHandler<JobCompletedEvent>? JobCompleted
    {
        add => limiter.JobCompleted += value;
        remove => limiter.JobCompleted -= value;
    }

    public event EventHandler<JobFailedEvent>? JobFailed
    {
        add => limiter.JobFailed += value;
        remove => limiter.JobFailed -= value;
    }

    public event EventHandler<JobRejectedEvent>? JobRejected
    {
        add => limiter.JobRejected += value;
        remove => limiter.JobRejected -= value;
    }

    public event EventHandler<JobCancelledEvent>? JobCancelled
    {
        add => limiter.JobCancelled += value;
        remove => limiter.JobCancelled -= value;
    }

    public event EventHandler<JobTimedOutEvent>? JobTimedOut
    {
        add => limiter.JobTimedOut += value;
        remove => limiter.JobTimedOut -= value;
    }
}
