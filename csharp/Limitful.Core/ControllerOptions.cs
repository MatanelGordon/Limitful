namespace Limitful;

public sealed record JobOptions
{
    public string? Id { get; init; }
    public int? Priority { get; init; }
    public int? Cost { get; init; }
    public StartDeadline? Deadline { get; init; }
}

public sealed record AdmissionOptions
{
    public int? Cost { get; init; }
}

public abstract record StartDeadline
{
    private StartDeadline() { }

    public static StartDeadline Within(TimeSpan duration) => new Relative(duration);
    public static StartDeadline At(DateTimeOffset instant) => new Absolute(instant);

    internal sealed record Relative(TimeSpan Duration) : StartDeadline;
    internal sealed record Absolute(DateTimeOffset Instant) : StartDeadline;
}

public abstract record StartEstimate(TimeSpan StartsIn);
public sealed record ComputedEstimate(TimeSpan StartsIn) : StartEstimate(StartsIn);
public sealed record StatisticalEstimate(TimeSpan StartsIn, int SampleSize) : StartEstimate(StartsIn);

public enum ShutdownMode { Drain, CancelPending }
public enum WaitingRoomFull { Reject, WaitUnbounded }

public abstract record Overflow
{
    private Overflow() { }

    public static Overflow Reject { get; } = new RejectPolicy();

    public static Overflow Wait(int maxWaiting, TimeSpan? timeout = null,
        WaitingRoomFull whenWaitingRoomFull = WaitingRoomFull.Reject) =>
        new WaitPolicy(maxWaiting, timeout, whenWaitingRoomFull);

    public static Overflow WaitUnbounded(TimeSpan? timeout = null) =>
        new WaitPolicy(0, timeout, WaitingRoomFull.WaitUnbounded);

    internal sealed record RejectPolicy : Overflow;
    internal sealed record WaitPolicy(int MaxWaiting, TimeSpan? Timeout, WaitingRoomFull WhenFull) : Overflow;
}

public sealed record Deduplication
{
    private Deduplication(Type inputType, Func<object, string> key)
    {
        InputType = inputType;
        Key = key;
    }

    internal Type InputType { get; }
    internal Func<object, string> Key { get; }

    public static Deduplication By<TIn>(Func<TIn, string> key) where TIn : class
    {
        if (key is null) throw new ArgumentNullException(nameof(key));
        return new Deduplication(typeof(TIn), input => key((TIn)input));
    }
}

public sealed record RateControllerOptions
{
    public RateControllerOptions(int concurrency) => Concurrency = concurrency;

    public int Concurrency { get; init; }

    public int? MaxQueued { get; init; }
    public Overflow Overflow { get; init; } = Overflow.Reject;
    public TimeSpan? QueueWaitTimeout { get; init; }
    public TimeSpan? ExecutionTimeout { get; init; }
    public Deduplication? Deduplication { get; init; }
    public ConcurrencySampler? ConcurrencySampler { get; init; }
    public TimeSpan ShutdownTimeout { get; init; } = TimeSpan.FromSeconds(30);
    public TimeProvider Time { get; init; } = TimeProvider.System;
}

public sealed record ConcurrencySampler
{
    private ConcurrencySampler(TimeSpan interval, Func<RateControllerSnapshot, CancellationToken, Task<int?>> sample)
    {
        Interval = interval;
        Sample = sample;
    }

    internal TimeSpan Interval { get; }
    internal Func<RateControllerSnapshot, CancellationToken, Task<int?>> Sample { get; }

    public static ConcurrencySampler Every(TimeSpan interval, Func<RateControllerSnapshot, int?> sample)
    {
        if (sample is null) throw new ArgumentNullException(nameof(sample));
        return Every(interval, (snapshot, _) => Task.FromResult(sample(snapshot)));
    }

    public static ConcurrencySampler Every(TimeSpan interval,
        Func<RateControllerSnapshot, CancellationToken, Task<int?>> sample)
    {
        if (sample is null) throw new ArgumentNullException(nameof(sample));
        return new ConcurrencySampler(interval, sample);
    }
}
