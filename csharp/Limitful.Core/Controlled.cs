using CSharpFunctionalExtensions;

namespace Limitful;

public sealed class Controlled<TIn, TOut> : IControlled<TIn, TOut> where TIn : class
{
    private readonly Func<TIn, JobOptions, CancellationToken, Task<Result<TOut, LimitfulError>>> run;

    internal Controlled(RateScheduler scheduler, string? name,
        Func<TIn, JobOptions, CancellationToken, Task<Result<TOut, LimitfulError>>> run)
    {
        Scheduler = scheduler;
        Name = name;
        this.run = run;
    }

    internal RateScheduler Scheduler { get; }
    public string? Name { get; }

    public Task<Result<TOut, LimitfulError>> RunAsync(TIn input, CancellationToken waitCancellationToken = default) =>
        RunAsync(input, new JobOptions(), waitCancellationToken);

    public Task<Result<TOut, LimitfulError>> RunAsync(
        TIn input, JobOptions options, CancellationToken waitCancellationToken = default)
    {
        if (input is null) throw new ArgumentNullException(nameof(input));
        if (options is null) throw new ArgumentNullException(nameof(options));
        return run(input, options, waitCancellationToken);
    }
}

public sealed class Controlled<TIn, TOut, TFailure> : IControlled<TIn, TOut, TFailure>
    where TIn : class where TFailure : class
{
    private readonly Func<TIn, JobOptions, CancellationToken, Task<Result<TOut, ControlledError<TFailure>>>> run;

    internal Controlled(RateScheduler scheduler, string? name,
        Func<TIn, JobOptions, CancellationToken, Task<Result<TOut, ControlledError<TFailure>>>> run)
    {
        Scheduler = scheduler;
        Name = name;
        this.run = run;
    }

    internal RateScheduler Scheduler { get; }
    public string? Name { get; }

    public Task<Result<TOut, ControlledError<TFailure>>> RunAsync(TIn input, CancellationToken waitCancellationToken = default) =>
        RunAsync(input, new JobOptions(), waitCancellationToken);

    public Task<Result<TOut, ControlledError<TFailure>>> RunAsync(
        TIn input, JobOptions options, CancellationToken waitCancellationToken = default)
    {
        if (input is null) throw new ArgumentNullException(nameof(input));
        if (options is null) throw new ArgumentNullException(nameof(options));
        return run(input, options, waitCancellationToken);
    }
}
