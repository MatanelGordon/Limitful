using CSharpFunctionalExtensions;

namespace Limitful;

internal sealed class RateScheduler
{
    private const int DefaultMaxQueued = 1024;
    private const int PriorityBands = 11;
    private const int NeutralBand = 5;
    private const int FairServiceInterval = 8;
    private static readonly TimeSpan MaximumTimerInterval = TimeSpan.FromMilliseconds(uint.MaxValue - 1);

    private readonly object gate = new();
    private readonly RateControllerOptions options;
    private readonly int maxQueued;
    private readonly LinkedList<Job>[] queue = Enumerable.Range(0, PriorityBands)
        .Select(_ => new LinkedList<Job>()).ToArray();
    private readonly LinkedList<Job> waiting = new();
    private readonly HashSet<Job> running = new();
    private readonly HashSet<string> queuedKeys = new(StringComparer.Ordinal);
    private readonly TaskCompletionSource<bool> stopped = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly Queue<Action> events = new();
    private readonly Func<JobEvent, Action?> captureEvent;

    private ControllerState state;
    private int effectiveConcurrency;
    private int queued;
    private int priorityStarts;
    private long sequence;
    private long accepted;
    private long rejected;
    private long completed;
    private long failed;
    private bool deliveringEvents;
    private ITimer? samplerTimer;
    private ITimer? shutdownTimer;
    private CancellationTokenSource? sampleCancellation;
    private Task? sampleShutdownSignal;

    public RateScheduler(RateControllerOptions options, Func<JobEvent, Action?> captureEvent)
    {
        if (options is null) throw new ArgumentNullException(nameof(options));
        if (options.Concurrency <= 0)
            throw new ArgumentOutOfRangeException(nameof(options), "Concurrency must be positive.");
        if (options.MaxQueued is < 0)
            throw new ArgumentOutOfRangeException(nameof(options), "MaxQueued cannot be negative.");
        if (options.Time is null || options.Overflow is null)
            throw new ArgumentException("Time and Overflow must be provided.", nameof(options));
        if (options.Overflow is Overflow.WaitPolicy wait)
        {
            if (wait.MaxWaiting < 0 || !Enum.IsDefined(typeof(WaitingRoomFull), wait.WhenFull))
                throw new ArgumentException("Overflow requires a nonnegative waiting capacity and a valid policy.", nameof(options));
            ValidateTimeout(wait.Timeout, "Overflow timeout");
        }

        ValidateTimeout(options.QueueWaitTimeout, nameof(options.QueueWaitTimeout));
        ValidateTimeout(options.ExecutionTimeout, nameof(options.ExecutionTimeout));
        if (options.ShutdownTimeout < TimeSpan.Zero && options.ShutdownTimeout != Timeout.InfiniteTimeSpan)
            throw new ArgumentOutOfRangeException(nameof(options), "ShutdownTimeout must be nonnegative or infinite.");
        if (options.ConcurrencySampler is { } sampler)
        {
            ValidateTimeout(sampler.Interval, "Sampler interval");
            if (sampler.Interval > MaximumTimerInterval)
                throw new ArgumentOutOfRangeException(nameof(options), "Sampler interval exceeds the system timer range.");
        }

        this.options = options;
        this.captureEvent = captureEvent;
        maxQueued = options.MaxQueued ?? DefaultMaxQueued;
        effectiveConcurrency = options.Concurrency;
    }

    private static void ValidateTimeout(TimeSpan? timeout, string name)
    {
        if (timeout <= TimeSpan.Zero)
            throw new ArgumentOutOfRangeException(name, "The duration must be positive.");
    }

    public RateControllerSnapshot Snapshot()
    {
        lock (gate)
        {
            return new(state, queued, running.Count, waiting.Count, accepted, rejected, completed, failed,
                options.Concurrency, effectiveConcurrency, Math.Max(0, effectiveConcurrency - running.Count));
        }
    }

    public bool CanStartNow(AdmissionOptions? admission)
    {
        lock (gate)
        {
            return Accepting && admission?.Cost is null && queued == 0 && waiting.Count == 0 &&
                running.Count < effectiveConcurrency;
        }
    }

    private bool Accepting => state is ControllerState.Created or ControllerState.Running;
    private bool CanLaunch => Accepting || state == ControllerState.Draining;
    private TimeProvider Time => options.Time;

    public async Task<Result<T, TError>> Submit<T, TError>(
        Func<CancellationToken, Task<Result<T, TError>>> work, Func<LimitfulError, TError> libraryError,
        Func<TError, object?> returnedFailure, JobOptions jobOptions, string? name,
        Func<string?>? keySelector, CancellationToken waitToken)
    {
        var submitted = Time.GetTimestamp();
        var deadline = jobOptions.Deadline switch
        {
            StartDeadline.Relative relative => relative.Duration,
            StartDeadline.Absolute absolute => absolute.Instant - Time.GetUtcNow(),
            _ => (TimeSpan?)null
        };
        var job = new TypedJob<T, TError>(work, libraryError, returnedFailure)
        {
            Id = jobOptions.Id ?? Guid.NewGuid().ToString("N"),
            Name = name,
            Submitted = submitted,
            Deadline = deadline,
            Band = Math.Min(5, Math.Max(-5, jobOptions.Priority ?? 0)) + NeutralBand,
            WaitToken = waitToken,
            Context = ExecutionContext.Capture()
        };

        LimitfulError? invalid = jobOptions.Cost is null
            ? null
            : new InvalidJobOptionsError("Rate control does not accept an explicit job cost.");
        bool accepting;
        lock (gate)
            accepting = Accepting;

        if (accepting && invalid is null && !waitToken.IsCancellationRequested && keySelector is not null)
        {
            try
            {
                job.Key = keySelector();
                if (job.Key is null)
                    invalid = new ContractViolationError("The deduplication selector returned null.");
            }
            catch (Exception error)
            {
                invalid = new TaskFailedError(error);
            }
        }

        using var registration = waitToken.Register(() => CancelWait(job));
        lock (gate)
        {
            if (!Accepting)
                Reject(job, new CancelledError(CancellationStage.Shutdown));
            else if (waitToken.IsCancellationRequested)
                Reject(job, new CancelledError(CancellationStage.Queued));
            else if (invalid is not null)
                Reject(job, invalid);
            else if (DeadlineRemaining(job) <= TimeSpan.Zero)
                Reject(job, new TimedOutError(TimeoutStage.QueueWait));
            else
                Submit(job);
        }

        return await job.Outcome.Task.ConfigureAwait(false);
    }

    private void Submit(Job job)
    {
        if (state == ControllerState.Created)
        {
            state = ControllerState.Running;
            if (options.ConcurrencySampler is { } sampler)
                samplerTimer = CreateTimer(_ => SampleConcurrency(), null, sampler.Interval, sampler.Interval);
        }

        if (running.Count < effectiveConcurrency && queued == 0 && waiting.Count == 0)
        {
            accepted++;
            Launch(job);
        }
        else if (queued < maxQueued)
        {
            Enqueue(job);
            Pump();
        }
        else if (job.Key is not null && queuedKeys.Contains(job.Key))
            Reject(job, new AlreadyQueuedError());
        else if (options.Overflow is not Overflow.WaitPolicy wait)
            Reject(job, new QueueFullError());
        else if (waiting.Count >= wait.MaxWaiting && wait.WhenFull == WaitingRoomFull.Reject)
            Reject(job, new WaitingRoomFullError());
        else
        {
            job.Stage = JobStage.Waiting;
            job.StageStarted = Time.GetTimestamp();
            job.Node = waiting.AddLast(job);
            ArmTimer(job);
        }
    }

    private void Enqueue(Job job)
    {
        if (job.Key is not null && !queuedKeys.Add(job.Key))
        {
            Reject(job, new AlreadyQueuedError());
            return;
        }

        accepted++;
        queued++;
        job.Stage = JobStage.Queued;
        job.StageStarted = Time.GetTimestamp();
        job.Sequence = ++sequence;
        job.Node = queue[job.Band].AddLast(job);
        ArmTimer(job);
    }

    private void Pump()
    {
        while (CanLaunch && running.Count < effectiveConcurrency && queued != 0)
        {
            var job = NextQueued();
            var failure = PendingFailure(job);
            RemovePending(job);
            if (failure is null)
                Launch(job);
            else
                Fail(job, failure);
        }

        while (Accepting && waiting.First is { Value: var job })
        {
            var canStart = queued == 0 && running.Count < effectiveConcurrency;
            if (!canStart && queued >= maxQueued)
                break;

            var failure = PendingFailure(job);
            RemovePending(job);
            if (failure is not null)
                Fail(job, failure);
            else if (canStart)
            {
                accepted++;
                Launch(job);
            }
            else
                Enqueue(job);
        }

        if (!Accepting && queued == 0 && running.Count == 0)
            CompleteStop();
    }

    private Job NextQueued()
    {
        // Reserve every eighth launch for the oldest queued job across all bands.
        if (++priorityStarts == FairServiceInterval)
        {
            priorityStarts = 0;
            return queue.Where(band => band.First is not null)
                .Select(band => band.First!.Value).Aggregate((a, b) => a.Sequence < b.Sequence ? a : b);
        }

        for (var band = PriorityBands - 1; band >= 0; band--)
            if (queue[band].First is { Value: var job })
                return job;

        throw new InvalidOperationException("No queued job is available for selection.");
    }

    private LimitfulError? PendingFailure(Job job)
    {
        if (job.WaitToken.IsCancellationRequested)
            return new CancelledError(CancellationStage.Queued);
        var deadline = DeadlineRemaining(job);
        var stage = StageRemaining(job);
        if (stage <= TimeSpan.Zero && (deadline is null || stage <= deadline))
            return new TimedOutError(job.Stage == JobStage.Waiting ? TimeoutStage.PreAdmission : TimeoutStage.QueueWait);
        if (deadline <= TimeSpan.Zero)
            return new TimedOutError(TimeoutStage.QueueWait);
        return null;
    }

    private void RemovePending(Job job)
    {
        job.Timer?.Dispose();
        job.Timer = null;
        job.Node!.List!.Remove(job.Node);
        job.Node = null;
        if (job.Stage == JobStage.Queued)
        {
            queued--;
            if (job.Key is not null)
                queuedKeys.Remove(job.Key);
        }
    }

    private void Launch(Job job)
    {
        job.Execution = new CancellationTokenSource();
        job.Stage = JobStage.Running;
        job.StageStarted = Time.GetTimestamp();
        running.Add(job);
        ArmTimer(job);
        Emit(new JobEvent(job.Id, job.Name));
        // Each operation sees the context of its own submitter, including when
        // a different request releases the slot that lets it start.
        ThreadPool.UnsafeQueueUserWorkItem(state =>
        {
            if (job.Context is { } context)
                ExecutionContext.Run(context, contextState => { _ = Execute(job); }, null);
            else
                _ = Execute(job);
        }, null);
    }

    private async Task Execute(Job job)
    {
        var source = job.Execution!;
        Finished? result = null;
        Exception? thrown = null;
        try
        {
            result = await job.Invoke(source.Token).ConfigureAwait(false);
        }
        catch (Exception error)
        {
            thrown = error;
        }

        Task? cancellationDelivery;
        lock (gate)
        {
            if (job.WaitToken.IsCancellationRequested)
                Fail(job, new CancelledError(CancellationStage.Running));
            else if (StageRemaining(job) <= TimeSpan.Zero)
                Fail(job, new TimedOutError(TimeoutStage.Execution));

            var discarded = job.HasOutcome;
            var duration = Time.GetElapsedTime(job.StageStarted);
            if (thrown is not null || result!.IsFailure)
            {
                failed++;
                Emit(new JobFailedEvent(job.Id, job.Name, duration,
                    thrown is null ? JobFailureSource.Returned : JobFailureSource.Threw,
                    thrown, result?.ReturnedFailure, discarded));
            }
            else
            {
                completed++;
                Emit(new JobCompletedEvent(job.Id, job.Name, duration, discarded));
            }

            if (!discarded)
            {
                if (thrown is null)
                    result!.Resolve();
                else
                    job.Fail(new TaskFailedError(thrown));
            }

            job.Timer?.Dispose();
            job.Timer = null;
            job.Stage = JobStage.Finished;
            cancellationDelivery = job.CancellationDelivery;
            running.Remove(job);
            Pump();
        }

        if (cancellationDelivery is not null)
            await cancellationDelivery.ConfigureAwait(false);
        source.Dispose();
    }

    private void CancelWait(Job job)
    {
        lock (gate)
        {
            if (job.Stage == JobStage.Running)
                Fail(job, new CancelledError(CancellationStage.Running));
            else if (job.Stage is JobStage.Queued or JobStage.Waiting)
            {
                RemovePending(job);
                Fail(job, new CancelledError(CancellationStage.Queued));
                Pump();
            }
        }
    }

    private TimeSpan? DeadlineRemaining(Job job) => job.Deadline switch
    {
        { } duration when duration > TimeSpan.Zero => duration - Time.GetElapsedTime(job.Submitted),
        { } => TimeSpan.Zero,
        _ => null
    };

    private TimeSpan Remaining(TimeSpan duration, long since)
    {
        var elapsed = Time.GetElapsedTime(since);
        return duration <= elapsed ? TimeSpan.Zero : duration - elapsed;
    }

    private TimeSpan? StageRemaining(Job job)
    {
        var duration = job.Stage switch
        {
            JobStage.Waiting => (options.Overflow as Overflow.WaitPolicy)?.Timeout,
            JobStage.Queued => options.QueueWaitTimeout,
            JobStage.Running => options.ExecutionTimeout,
            _ => null
        };
        return duration is { } timeout ? timeout - Time.GetElapsedTime(job.StageStarted) : null;
    }

    private void ArmTimer(Job job)
    {
        var stage = job.Stage;
        var due = UntilTimer(job);
        if (due == Timeout.InfiniteTimeSpan)
            return;

        job.Timer = CreateTimer(_ => TimerElapsed(job, stage), null, due, Timeout.InfiniteTimeSpan);
    }

    private TimeSpan UntilTimer(Job job)
    {
        var stage = StageRemaining(job);
        var deadline = job.Stage is JobStage.Queued or JobStage.Waiting ? DeadlineRemaining(job) : null;
        var remaining = stage is null || deadline < stage ? deadline : stage;
        return remaining is { } due ? TimerDue(due) : Timeout.InfiniteTimeSpan;
    }

    private ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan due, TimeSpan period)
    {
        if (ExecutionContext.IsFlowSuppressed())
            return Time.CreateTimer(callback, state, due, period);

        using var flow = ExecutionContext.SuppressFlow();
        return Time.CreateTimer(callback, state, due, period);
    }

    private static TimeSpan TimerDue(TimeSpan due) =>
        TimeSpan.FromTicks(Math.Min(MaximumTimerInterval.Ticks, Math.Max(TimeSpan.TicksPerMillisecond, due.Ticks)));

    private void TimerElapsed(Job job, JobStage stage)
    {
        lock (gate)
        {
            if (job.Stage != stage || job.Timer is null)
                return;

            if (stage == JobStage.Running && StageRemaining(job) <= TimeSpan.Zero)
            {
                job.Timer.Dispose();
                job.Timer = null;
                Fail(job, new TimedOutError(TimeoutStage.Execution));
                SignalExecution(job);
            }
            else if (stage != JobStage.Running && PendingFailure(job) is { } failure)
            {
                RemovePending(job);
                Fail(job, failure);
                Pump();
            }
            else
                job.Timer.Change(UntilTimer(job), Timeout.InfiniteTimeSpan);
        }
    }

    private void Reject(Job job, LimitfulError reason)
    {
        rejected++;
        Emit(new JobRejectedEvent(job.Id, job.Name, reason));
        Fail(job, reason);
    }

    private void Fail(Job job, LimitfulError error)
    {
        if (!job.Fail(error))
            return;
        if (job.Stage != JobStage.Running)
            job.Stage = JobStage.Finished;
        if (error is CancelledError cancelled)
            Emit(new JobCancelledEvent(job.Id, job.Name, cancelled.Stage));
        if (error is TimedOutError timedOut)
            Emit(new JobTimedOutEvent(job.Id, job.Name, timedOut.Stage));
    }

    public async Task StopAsync(ShutdownMode mode, CancellationToken token)
    {
        if (mode is not (ShutdownMode.Drain or ShutdownMode.CancelPending))
            throw new ArgumentOutOfRangeException(nameof(mode));

        lock (gate)
        {
            BeginStop(mode);
            if (token.IsCancellationRequested)
                Escalate();
            else
                Pump();
        }

        using var registration = token.Register(Escalate);
        await stopped.Task.ConfigureAwait(false);
    }

    public ValueTask DisposeAsync()
    {
        lock (gate)
        {
            BeginStop(ShutdownMode.Drain);
            Pump();
            if (!stopped.Task.IsCompleted && shutdownTimer is null &&
                options.ShutdownTimeout != Timeout.InfiniteTimeSpan)
            {
                if (options.ShutdownTimeout == TimeSpan.Zero)
                    Escalate();
                else
                {
                    var start = Time.GetTimestamp();
                    shutdownTimer = CreateTimer(_ => ShutdownElapsed(start), null,
                        TimerDue(options.ShutdownTimeout), Timeout.InfiniteTimeSpan);
                }
            }
            return new ValueTask(stopped.Task);
        }
    }

    private void BeginStop(ShutdownMode mode)
    {
        if (Accepting)
        {
            state = ControllerState.Draining;
            samplerTimer?.Dispose();
            samplerTimer = null;
            if (sampleCancellation is { } sampling)
                sampleShutdownSignal = Task.Run(() => Signal(sampling));
            CancelPending(waiting);
        }

        if (mode == ShutdownMode.CancelPending && state == ControllerState.Draining)
            CancelQueue();
    }

    private void ShutdownElapsed(long start)
    {
        lock (gate)
        {
            if (shutdownTimer is null)
                return;
            var remaining = Remaining(options.ShutdownTimeout, start);
            if (remaining <= TimeSpan.Zero)
                Escalate();
            else
                shutdownTimer.Change(TimerDue(remaining), Timeout.InfiniteTimeSpan);
        }
    }

    private void CompleteStop()
    {
        shutdownTimer?.Dispose();
        shutdownTimer = null;
        state = ControllerState.Disposed;
        stopped.TrySetResult(true);
    }

    private void Escalate()
    {
        lock (gate)
        {
            if (stopped.Task.IsCompleted)
                return;
            CancelQueue();
            foreach (var job in running)
            {
                job.Timer?.Dispose();
                job.Timer = null;
                Fail(job, new CancelledError(CancellationStage.Shutdown));
                SignalExecution(job);
            }
            CompleteStop();
        }
    }

    private void CancelQueue()
    {
        state = ControllerState.Cancelling;
        foreach (var band in queue)
            CancelPending(band);
    }

    private void CancelPending(LinkedList<Job> jobs)
    {
        while (jobs.First is { Value: var job })
        {
            RemovePending(job);
            Fail(job, new CancelledError(CancellationStage.Shutdown));
        }
    }

    private static void SignalExecution(Job job)
    {
        var source = job.Execution!;
        job.CancellationDelivery ??= Task.Run(() => Signal(source));
    }

    private static void Signal(CancellationTokenSource source)
    {
        try { source.Cancel(); }
        catch (AggregateException) { /* Exceptions from user cancellation callbacks must not escape. */ }
        catch (ObjectDisposedException) { /* The sampler or shutdown wait already finished. */ }
    }

    private void SampleConcurrency()
    {
        lock (gate)
        {
            if (!Accepting || sampleCancellation is not null)
                return;
            var source = new CancellationTokenSource();
            sampleCancellation = source;
            _ = Task.Run(() => ApplySample(source));
        }
    }

    private async Task ApplySample(CancellationTokenSource source)
    {
        var sampler = options.ConcurrencySampler!;
        var started = Time.GetTimestamp();
        var timeout = CreateTimer(_ => Signal(source), null, sampler.Interval, Timeout.InfiniteTimeSpan);
        int? value = null;
        try
        {
            value = await sampler.Sample(Snapshot(), source.Token).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // A failed sample leaves the effective limit unchanged.
        }
        finally
        {
            await timeout.DisposeAsync().ConfigureAwait(false);
            Task? shutdownSignal;
            lock (gate)
            {
                sampleCancellation = null;
                shutdownSignal = sampleShutdownSignal;
                sampleShutdownSignal = null;
                if (Accepting && !source.IsCancellationRequested &&
                    Time.GetElapsedTime(started) < sampler.Interval && value is > 0)
                {
                    effectiveConcurrency = Math.Min(options.Concurrency, value.Value);
                    Pump();
                }
            }
            if (shutdownSignal is not null)
                await shutdownSignal.ConfigureAwait(false);
            source.Dispose();
        }
    }

    private void Emit(JobEvent item)
    {
        var delivery = captureEvent(item);
        if (delivery is null)
            return;
        events.Enqueue(delivery);
        if (deliveringEvents)
            return;
        deliveringEvents = true;
        ThreadPool.UnsafeQueueUserWorkItem(_ => DeliverEvents(), null);
    }

    private void DeliverEvents()
    {
        while (true)
        {
            Action deliver;
            lock (gate)
            {
                if (events.Count == 0)
                {
                    deliveringEvents = false;
                    return;
                }
                deliver = events.Dequeue();
            }
            deliver();
        }
    }

    private enum JobStage { New, Waiting, Queued, Running, Finished }

    private sealed record Finished(bool IsFailure, object? ReturnedFailure, Action Resolve);

    private abstract class Job
    {
        public string Id { get; init; } = "";
        public string? Name { get; init; }
        public string? Key { get; set; }
        public long Submitted { get; init; }
        public TimeSpan? Deadline { get; init; }
        public int Band { get; init; }
        public CancellationToken WaitToken { get; init; }
        public ExecutionContext? Context { get; init; }
        public JobStage Stage { get; set; }
        public long StageStarted { get; set; }
        public long Sequence { get; set; }
        public ITimer? Timer { get; set; }
        public LinkedListNode<Job>? Node { get; set; }
        public CancellationTokenSource? Execution { get; set; }
        public Task? CancellationDelivery { get; set; }
        public abstract bool HasOutcome { get; }
        public abstract bool Fail(LimitfulError error);
        public abstract Task<Finished> Invoke(CancellationToken token);
    }

    private sealed class TypedJob<T, TError>(
        Func<CancellationToken, Task<Result<T, TError>>> work,
        Func<LimitfulError, TError> libraryError,
        Func<TError, object?> returnedFailure) : Job
    {
        public TaskCompletionSource<Result<T, TError>> Outcome { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public override bool HasOutcome => Outcome.Task.IsCompleted;
        public override bool Fail(LimitfulError error) => Outcome.TrySetResult(Result.Failure<T, TError>(libraryError(error)));

        public override async Task<Finished> Invoke(CancellationToken token)
        {
            var result = await work(token).ConfigureAwait(false);
            return new Finished(result.IsFailure, result.IsFailure ? returnedFailure(result.Error) : null,
                () => Outcome.TrySetResult(result));
        }
    }
}
