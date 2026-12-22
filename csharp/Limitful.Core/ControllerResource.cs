using CSharpFunctionalExtensions;

namespace Limitful;

public enum ControllerState { Created, Running, Draining, Cancelling, Disposed }

public record ControllerSnapshot(
    ControllerState State, int Queued, int InFlight, int WaitingForAdmission,
    long Accepted, long Rejected, long Completed, long Failed);

public sealed record RateControllerSnapshot(
    ControllerState State, int Queued, int InFlight, int WaitingForAdmission,
    long Accepted, long Rejected, long Completed, long Failed,
    int Concurrency, int EffectiveConcurrency, int AvailableSlots)
    : ControllerSnapshot(State, Queued, InFlight, WaitingForAdmission, Accepted, Rejected, Completed, Failed);

public enum JobFailureSource { Threw, Returned }

public record JobEvent(string JobId, string? Function);
public sealed record JobCompletedEvent(string JobId, string? Function, TimeSpan Duration, bool Discarded)
    : JobEvent(JobId, Function);
public sealed record JobFailedEvent(
    string JobId, string? Function, TimeSpan Duration, JobFailureSource Source,
    Exception? Exception, object? ReturnedFailure, bool Discarded) : JobEvent(JobId, Function);
public sealed record JobRejectedEvent(string JobId, string? Function, LimitfulError Reason) : JobEvent(JobId, Function);
public sealed record JobCancelledEvent(string JobId, string? Function, CancellationStage Stage) : JobEvent(JobId, Function);
public sealed record JobTimedOutEvent(string JobId, string? Function, TimeoutStage Stage) : JobEvent(JobId, Function);

public interface IControlled<TIn, TOut> where TIn : class
{
    string? Name { get; }
    Task<Result<TOut, LimitfulError>> RunAsync(TIn input, CancellationToken waitCancellationToken = default);
    Task<Result<TOut, LimitfulError>> RunAsync(TIn input, JobOptions options, CancellationToken waitCancellationToken = default);
}

public interface IControlled<TIn, TOut, TFailure> where TIn : class where TFailure : class
{
    string? Name { get; }
    Task<Result<TOut, ControlledError<TFailure>>> RunAsync(TIn input, CancellationToken waitCancellationToken = default);
    Task<Result<TOut, ControlledError<TFailure>>> RunAsync(TIn input, JobOptions options, CancellationToken waitCancellationToken = default);
}

public interface IControllerResource : IAsyncDisposable
{
    bool CanStartNow(AdmissionOptions? options = null);
    StartEstimate? EstimatedStartAt(AdmissionOptions? options = null);
    ControllerSnapshot Snapshot();
    Task StopAsync(ShutdownMode mode = ShutdownMode.Drain, CancellationToken ct = default);
}

public interface ILimitfulController<TIn, TOut> : IControlled<TIn, TOut>, IControllerResource where TIn : class;
public interface ILimitfulController<TIn, TOut, TFailure> : IControlled<TIn, TOut, TFailure>, IControllerResource
    where TIn : class where TFailure : class;

public interface ILimitfulLimiter : IControllerResource
{
    Controlled<TIn, TOut> Wrap<TIn, TOut>(
        Func<TIn, CancellationToken, Task<TOut>> work, string? name = null) where TIn : class;
    Controlled<TIn, Unit> Wrap<TIn>(
        Func<TIn, CancellationToken, Task> work, string? name = null) where TIn : class;
    Controlled<TIn, TOut, TFailure> WrapFallible<TIn, TOut, TFailure>(
        Func<TIn, CancellationToken, Task<Result<TOut, TFailure>>> work, string? name = null)
        where TIn : class where TFailure : class;
    Controlled<TIn, Unit, TFailure> WrapFallible<TIn, TFailure>(
        Func<TIn, CancellationToken, Task<UnitResult<TFailure>>> work, string? name = null)
        where TIn : class where TFailure : class;
    Controlled<TIn, TOut> Wrap<TIn, TOut>(IControlled<TIn, TOut> inner, string? name = null) where TIn : class;
    Controlled<TIn, TOut, TFailure> Wrap<TIn, TOut, TFailure>(IControlled<TIn, TOut, TFailure> inner, string? name = null)
        where TIn : class where TFailure : class;
}
