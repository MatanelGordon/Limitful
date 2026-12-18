using CSharpFunctionalExtensions;

namespace Limitful;

public readonly record struct Unit
{
    public static Unit Value => default;
}

public enum TimeoutStage { PreAdmission, QueueWait, Execution }
public enum CancellationStage { Queued, Running, Shutdown }

public abstract record LimitfulError
{
    private protected LimitfulError(string message) => Message = message;

    public string Message { get; }
}

public sealed record QueueFullError() : LimitfulError("The queue is full.");
public sealed record WaitingRoomFullError() : LimitfulError("The admission waiting room is full.");
public sealed record TimedOutError(TimeoutStage Stage) : LimitfulError($"The job timed out during {Stage}.");
public sealed record CancelledError(CancellationStage Stage) : LimitfulError($"The job was cancelled during {Stage}.");
public sealed record AlreadyQueuedError() : LimitfulError("A job with the same deduplication key is already queued.");
public sealed record InvalidJobOptionsError(string Reason) : LimitfulError(Reason);
public sealed record ContractViolationError(string Reason) : LimitfulError(Reason);
public sealed record TaskFailedError(Exception Cause) : LimitfulError(Cause.Message);

public abstract record ControlledError<TFailure> where TFailure : class
{
    private ControlledError() { }

    public sealed record Expected(TFailure Failure) : ControlledError<TFailure>;
    public sealed record Library(LimitfulError Error) : ControlledError<TFailure>;

    public TResult Match<TResult>(Func<TFailure, TResult> expected, Func<LimitfulError, TResult> library) =>
        this switch
        {
            Expected error => expected(error.Failure),
            Library error => library(error.Error),
            _ => throw new InvalidOperationException("Unknown controlled error.")
        };
}

public sealed class LimitfulException(LimitfulError error)
    : Exception(error.Message, (error as TaskFailedError)?.Cause)
{
    public LimitfulError Error { get; } = error;
}

public sealed class ControlledFailureException<TFailure>(TFailure failure)
    : Exception("The controlled operation returned an expected failure.") where TFailure : class
{
    public TFailure Failure { get; } = failure;
}

public static class LimitfulResultExtensions
{
    public static T OrThrow<T>(this Result<T, LimitfulError> result) =>
        result.IsSuccess ? result.Value : throw new LimitfulException(result.Error);

    public static async Task<T> OrThrow<T>(this Task<Result<T, LimitfulError>> result) =>
        (await result.ConfigureAwait(false)).OrThrow();

    public static T OrThrow<T, TFailure>(this Result<T, ControlledError<TFailure>> result) where TFailure : class =>
        result.IsSuccess
            ? result.Value
            : throw result.Error.Match<Exception>(
                failure => new ControlledFailureException<TFailure>(failure),
                error => new LimitfulException(error));

    public static async Task<T> OrThrow<T, TFailure>(this Task<Result<T, ControlledError<TFailure>>> result)
        where TFailure : class =>
        (await result.ConfigureAwait(false)).OrThrow();
}
