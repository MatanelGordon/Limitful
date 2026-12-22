using CSharpFunctionalExtensions;
using Microsoft.Extensions.Time.Testing;
using Xunit;

namespace Limitful.Tests;

public sealed class RateControllerTests
{
    private static CancellationToken TestToken => TestContext.Current.CancellationToken;

    private sealed record Request(int Value);
    private sealed record Missing(int Value);

    [Fact] // RC-001, RC-005, RC-011, RC-012, RC-013, QA-021
    public async Task Wrapped_operations_share_capacity_after_caller_cancellation()
    {
        await using var limiter = RateLimiter.Create(1);
        using var wait = new CancellationTokenSource();
        var started = Gate<CancellationToken>();
        var release = Gate<bool>();
        var read = limiter.Wrap(async (Request request, CancellationToken executionToken) =>
        {
            started.SetResult(executionToken);
            await release.Task;
            return request.Value;
        }, name: "read");
        var write = limiter.Wrap<Request>((_, _) => Task.CompletedTask, name: "write");
        var running = read.RunAsync(new Request(42), waitCancellationToken: wait.Token);
        var executionToken = await Within(started.Task);
        var queued = write.RunAsync(new Request(0), TestToken);

        try
        {
            wait.Cancel();
            Assert.Equal(CancellationStage.Running, Assert.IsType<CancelledError>((await Within(running)).Error).Stage);
            Assert.False(executionToken.IsCancellationRequested);
            Assert.Equal(1, limiter.Snapshot().InFlight);
            Assert.Equal(1, limiter.Snapshot().Queued);
            Assert.False(queued.IsCompleted);
        }
        finally
        {
            release.TrySetResult(true);
        }

        Assert.True((await Within(queued)).IsSuccess);
    }

    [Fact] // RC-006, RC-007, RC-009, ER-001, ER-002, ER-004, ER-005
    public async Task A_failure_preserves_its_cause_and_does_not_poison_the_queue()
    {
        var cause = new InvalidOperationException("test failure");
        var attempts = 0;
        await using var controller = RateController.Create((Request request, CancellationToken _) =>
        {
            Interlocked.Increment(ref attempts);
            return request.Value == 1 ? Task.FromException<int>(cause) : Task.FromResult(request.Value);
        }, concurrency: 1);

        var failure = await Within(controller.RunAsync(new Request(1), TestToken));
        Assert.Same(cause, Assert.IsType<TaskFailedError>(failure.Error).Cause);
        var thrown = await Assert.ThrowsAsync<LimitfulException>(() => Task.FromResult(failure.OrThrow()));
        Assert.Same(cause, thrown.InnerException);
        Assert.Equal(2, await Within(controller.RunAsync(new Request(2), TestToken).OrThrow()));
        Assert.Equal(2, attempts);
    }

    [Fact] // RC-012, ER-001
    public async Task Fallible_operations_preserve_the_expected_error_type()
    {
        await using var controller = RateController.CreateFallible(
            (Request request, CancellationToken _) =>
                Task.FromResult(Result.Failure<int, Missing>(new Missing(request.Value))),
            concurrency: 1);

        var outcome = await Within(controller.RunAsync(new Request(7), TestToken));
        Assert.Equal(new Missing(7), Assert.IsType<ControlledError<Missing>.Expected>(outcome.Error).Failure);
    }

    [Fact] // QA-001, QA-002, QA-003, QA-009, QA-010, QA-011
    public async Task Reject_overflow_keeps_queued_work_and_cancellation_frees_queue_space()
    {
        var release = Gate<int>();
        var controller = RateController.Create(
            (Request request, CancellationToken _) => request.Value == 0 ? release.Task : Task.FromResult(request.Value),
            new RateControllerOptions(1) { MaxQueued = 1 });
        await using var owner = controller;
        using var wait = new CancellationTokenSource();
        var running = controller.RunAsync(new Request(0), TestToken);
        var queued = controller.RunAsync(new Request(1), wait.Token);
        Task<Result<int, LimitfulError>> replacement;
        try
        {
            Assert.IsType<QueueFullError>((await Within(controller.RunAsync(new Request(2), TestToken))).Error);
            wait.Cancel();
            Assert.Equal(CancellationStage.Queued, Assert.IsType<CancelledError>((await Within(queued)).Error).Stage);
            replacement = controller.RunAsync(new Request(3), TestToken);
        }
        finally
        {
            release.TrySetResult(0);
        }

        Assert.Equal(0, (await Within(running)).Value);
        Assert.Equal(3, (await Within(replacement)).Value);
    }

    [Fact] // RC-002, RC-010, JO-013, JO-014
    public async Task Concurrent_burst_keeps_the_hard_ceiling_without_start_spacing()
    {
        var initialStarts = Gate<bool>();
        var release = Gate<bool>();
        var count = 0;
        var active = 0;
        var overshot = 0;
        await using var controller = RateController.Create(async (Request request, CancellationToken _) =>
        {
            if (Interlocked.Increment(ref active) > 4)
                Interlocked.Increment(ref overshot);
            if (Interlocked.Increment(ref count) == 4)
                initialStarts.TrySetResult(true);
            await release.Task;
            Interlocked.Decrement(ref active);
            return request.Value;
        }, concurrency: 4);
        Assert.True(controller.CanStartNow());
        Assert.True(controller.CanStartNow());
        Assert.Null(controller.EstimatedStartAt());

        var tasks = Enumerable.Range(0, 1000)
            .Select(index => Task.Run(() => controller.RunAsync(new Request(index), TestToken), TestToken))
            .ToArray();
        try
        {
            await Within(initialStarts.Task);
            Assert.False(controller.CanStartNow());
        }
        finally
        {
            release.TrySetResult(true);
        }
        Assert.Equal(Enumerable.Range(0, 1000), (await Within(Task.WhenAll(tasks))).Select(result => result.Value));
        Assert.Equal(0, overshot);
    }

    [Fact] // QA-004, QA-005, QA-007, QA-013, QA-015
    public async Task Waiting_room_admits_once_space_opens_and_expires_on_its_own_clock()
    {
        var time = new FakeTimeProvider();
        var release = Gate<int>();
        var options = new RateControllerOptions(1)
        {
            MaxQueued = 1,
            Overflow = Overflow.Wait(1, TimeSpan.FromSeconds(2)),
            QueueWaitTimeout = TimeSpan.FromSeconds(10),
            Time = time
        };
        await using var controller = RateController.Create(
            (Request request, CancellationToken _) => request.Value == 0 ? release.Task : Task.FromResult(request.Value),
            options);
        using var cancel = new CancellationTokenSource();
        var running = controller.RunAsync(new Request(0), TestToken);
        var queued = controller.RunAsync(new Request(1), TestToken);
        var cancelled = controller.RunAsync(new Request(2), cancel.Token);

        Task<Result<int, LimitfulError>> admitted;
        try
        {
            Assert.Equal(1, controller.Snapshot().WaitingForAdmission);
            Assert.IsType<WaitingRoomFullError>((await Within(controller.RunAsync(new Request(3), TestToken))).Error);
            cancel.Cancel();
            Assert.IsType<CancelledError>((await Within(cancelled)).Error);
            var expiring = controller.RunAsync(new Request(4), TestToken);
            time.Advance(TimeSpan.FromSeconds(2));
            Assert.Equal(TimeoutStage.PreAdmission, Assert.IsType<TimedOutError>((await Within(expiring)).Error).Stage);
            Assert.False(queued.IsCompleted);
            admitted = controller.RunAsync(new Request(5), TestToken);
        }
        finally
        {
            release.TrySetResult(0);
        }

        Assert.Equal(0, (await Within(running)).Value);
        Assert.Equal(1, (await Within(queued)).Value);
        Assert.Equal(5, (await Within(admitted)).Value);
    }

    [Fact] // QA-008, QA-014, QA-015, JO-019, JO-020
    public async Task Start_deadline_removes_queued_work_and_execution_timeout_signals_only_running_work()
    {
        var time = new FakeTimeProvider();
        var executing = Gate<bool>();
        var executionCancelled = Gate<bool>();
        var release = Gate<bool>();
        var started = new List<int>();
        await using var controller = RateController.Create(async (Request request, CancellationToken executionToken) =>
        {
            started.Add(request.Value);
            if (request.Value == 0)
            {
                using var registration = executionToken.Register(() => executionCancelled.TrySetResult(true));
                executing.TrySetResult(true);
                await release.Task;
            }
            return request.Value;
        }, new RateControllerOptions(1) { Time = time, ExecutionTimeout = TimeSpan.FromSeconds(5) });
        var running = controller.RunAsync(new Request(0), TestToken);
        await Within(executing.Task);
        var expired = controller.RunAsync(new Request(1), new JobOptions
        {
            Deadline = StartDeadline.Within(TimeSpan.FromSeconds(2))
        }, TestToken);
        var next = controller.RunAsync(new Request(2), TestToken);

        try
        {
            time.Advance(TimeSpan.FromSeconds(2));
            Assert.Equal(TimeoutStage.QueueWait, Assert.IsType<TimedOutError>((await Within(expired)).Error).Stage);
            Assert.False(executionCancelled.Task.IsCompleted);
            time.Advance(TimeSpan.FromSeconds(3));
            Assert.Equal(TimeoutStage.Execution, Assert.IsType<TimedOutError>((await Within(running)).Error).Stage);
            await Within(executionCancelled.Task);
            Assert.False(next.IsCompleted);
        }
        finally
        {
            release.TrySetResult(true);
        }

        Assert.Equal(2, (await Within(next)).Value);
        Assert.Equal(new[] { 0, 2 }, started);
    }

    [Theory] // RC-014, QA-016, LC-001, LC-002, LC-003, LC-004, LC-006
    [InlineData(ShutdownMode.Drain)]
    [InlineData(ShutdownMode.CancelPending)]
    public async Task Shutdown_closes_admission_and_respects_the_pending_work_mode(ShutdownMode mode)
    {
        var release = Gate<int>();
        await using var controller = RateController.Create(
            (Request request, CancellationToken _) => request.Value == 0 ? release.Task : Task.FromResult(request.Value),
            concurrency: 1);
        var running = controller.RunAsync(new Request(0), TestToken);
        var queued = controller.RunAsync(new Request(1), TestToken);
        var stopped = controller.StopAsync(mode, TestToken);

        try
        {
            var rejected = await Within(controller.RunAsync(new Request(2), TestToken));
            Assert.Equal(CancellationStage.Shutdown, Assert.IsType<CancelledError>(rejected.Error).Stage);
            Assert.False(stopped.IsCompleted);
            if (mode == ShutdownMode.CancelPending)
                Assert.Equal(CancellationStage.Shutdown, Assert.IsType<CancelledError>((await Within(queued)).Error).Stage);
            else
                Assert.False(queued.IsCompleted);
        }
        finally
        {
            release.TrySetResult(0);
        }

        Assert.Equal(0, (await Within(running)).Value);
        if (mode == ShutdownMode.Drain)
            Assert.Equal(1, (await Within(queued)).Value);
        await stopped.WaitAsync(TimeSpan.FromSeconds(5), TestToken);
        await controller.DisposeAsync();
        Assert.Equal(ControllerState.Disposed, controller.Snapshot().State);
    }

    [Fact] // LC-010, LC-011
    public async Task Cancel_pending_escalates_a_drain_and_a_later_drain_restores_nothing()
    {
        var release = Gate<int>();
        await using var controller = RateController.Create(
            (Request request, CancellationToken _) => request.Value == 0 ? release.Task : Task.FromResult(request.Value),
            concurrency: 1);
        var running = controller.RunAsync(new Request(0), TestToken);
        var queued = controller.RunAsync(new Request(1), TestToken);
        var draining = controller.StopAsync(ShutdownMode.Drain, TestToken);
        Task cancelling;
        Task relaxing;
        try
        {
            Assert.False(queued.IsCompleted);
            cancelling = controller.StopAsync(ShutdownMode.CancelPending, TestToken);
            Assert.Equal(CancellationStage.Shutdown, Assert.IsType<CancelledError>((await Within(queued)).Error).Stage);
            relaxing = controller.StopAsync(ShutdownMode.Drain, TestToken);
            Assert.False(running.IsCompleted);
        }
        finally
        {
            release.TrySetResult(0);
        }

        Assert.Equal(0, (await Within(running)).Value);
        await Task.WhenAll(draining, cancelling, relaxing).WaitAsync(TimeSpan.FromSeconds(5), TestToken);
        Assert.Equal(CancellationStage.Shutdown, Assert.IsType<CancelledError>((await queued).Error).Stage);
    }

    [Fact] // QA-022
    public async Task An_unset_queue_bound_defaults_to_1024()
    {
        var release = Gate<int>();
        await using var controller = RateController.Create(
            (Request request, CancellationToken _) => request.Value == 0 ? release.Task : Task.FromResult(request.Value),
            concurrency: 1);
        var running = controller.RunAsync(new Request(0), TestToken);
        var queued = Enumerable.Range(1, 1024).Select(i => controller.RunAsync(new Request(i), TestToken)).ToArray();
        try
        {
            Assert.IsType<QueueFullError>((await Within(controller.RunAsync(new Request(1025), TestToken))).Error);
            Assert.All(queued, job => Assert.False(job.IsCompleted));
        }
        finally
        {
            release.TrySetResult(0);
        }

        Assert.Equal(0, (await Within(running)).Value);
        Assert.Equal(Enumerable.Range(1, 1024), (await Within(Task.WhenAll(queued))).Select(result => result.Value));
    }

    [Fact] // QA-023
    public async Task Running_work_is_never_timed_out_without_an_execution_timeout()
    {
        var time = new FakeTimeProvider();
        var executing = Gate<bool>();
        var release = Gate<int>();
        await using var controller = RateController.Create(async (Request _, CancellationToken executionToken) =>
        {
            executing.TrySetResult(true);
            var value = await release.Task;
            return executionToken.IsCancellationRequested ? -1 : value;
        }, new RateControllerOptions(1) { Time = time });
        var running = controller.RunAsync(new Request(0), TestToken);
        await Within(executing.Task);

        time.Advance(TimeSpan.FromDays(365));
        Assert.False(running.IsCompleted);
        release.TrySetResult(7);

        Assert.Equal(7, (await Within(running)).Value);
    }

    [Theory] // D-227, LC-008
    [InlineData(true)]
    [InlineData(false)]
    public async Task Escalation_finishes_shutdown_while_uncooperative_work_still_holds_its_slot(bool dispose)
    {
        var time = new FakeTimeProvider();
        var executing = Gate<bool>();
        var cancelled = Gate<bool>();
        var release = Gate<bool>();
        var completed = Gate<JobCompletedEvent>();
        var controller = RateController.Create(async (Request _, CancellationToken executionToken) =>
        {
            using var registration = executionToken.Register(() => cancelled.TrySetResult(true));
            executing.TrySetResult(true);
            await release.Task;
            return 42;
        }, new RateControllerOptions(1) { Time = time, ShutdownTimeout = TimeSpan.FromSeconds(1) });
        controller.JobCompleted += (_, item) => completed.TrySetResult(item);
        var running = controller.RunAsync(new Request(0), TestToken);
        await Within(executing.Task);
        using var stop = new CancellationTokenSource();
        var stopping = dispose
            ? controller.DisposeAsync().AsTask()
            : controller.StopAsync(ShutdownMode.Drain, stop.Token);
        try
        {
            Assert.False(stopping.IsCompleted);
            if (dispose)
                time.Advance(TimeSpan.FromSeconds(1));
            else
                stop.Cancel();
            await stopping.WaitAsync(TimeSpan.FromSeconds(5), TestToken);
            Assert.Equal(CancellationStage.Shutdown, Assert.IsType<CancelledError>((await Within(running)).Error).Stage);
            await Within(cancelled.Task);
            Assert.Equal(1, controller.Snapshot().InFlight);
        }
        finally
        {
            release.TrySetResult(true);
        }

        Assert.True((await Within(completed.Task)).Discarded);
        await controller.DisposeAsync();
        Assert.Equal(0, controller.Snapshot().InFlight);
    }

    [Fact] // JO-008, JO-009, JO-010, JO-011, JO-029, JO-030
    public async Task Queued_deduplication_and_priority_are_independent_of_correlation_ids()
    {
        var release = Gate<bool>();
        var started = new List<int>();
        await using var limiter = RateLimiter.Create(new RateControllerOptions(1)
        {
            Deduplication = Deduplication.By<Request>(request => request.Value.ToString())
        });
        var operation = limiter.Wrap(async (Request request, CancellationToken _) =>
        {
            started.Add(request.Value);
            if (request.Value == 0)
                await release.Task;
            return request.Value;
        });
        var running = operation.RunAsync(new Request(0), TestToken);
        var oldest = operation.RunAsync(new Request(1), new JobOptions { Id = "correlation" }, TestToken);
        var highPriority = new JobOptions { Id = "correlation", Priority = 5 };
        var others = Enumerable.Range(2, 9).Select(value => operation.RunAsync(new Request(value), highPriority, TestToken)).ToArray();

        try
        {
            var duplicate = await Within(operation.RunAsync(new Request(1), new JobOptions { Id = "different" }, TestToken));
            Assert.IsType<AlreadyQueuedError>(duplicate.Error);
            var explicitCost = await Within(operation.RunAsync(new Request(50), new JobOptions { Cost = 1 }, TestToken));
            Assert.IsType<InvalidJobOptionsError>(explicitCost.Error);
        }
        finally
        {
            release.TrySetResult(true);
        }

        await Within(Task.WhenAll(others.Append(oldest).Append(running)));
        Assert.Equal(0, started[0]);
        Assert.Equal(2, started[1]);
        Assert.InRange(started.IndexOf(1), 2, 8);
        Assert.Equal(Enumerable.Range(2, 9), started.Where(value => value >= 2));
    }

    [Fact] // RC-008, JO-004, ER-005
    public async Task An_observer_failure_does_not_hide_events_from_other_observers()
    {
        var cause = new InvalidOperationException("test failure");
        var observed = Gate<JobFailedEvent>();
        await using var limiter = RateLimiter.Create(1);
        limiter.JobFailed += (_, _) => throw new InvalidOperationException("observer failure");
        limiter.JobFailed += (_, item) => observed.TrySetResult(item);
        var operation = limiter.Wrap<Request, int>((_, _) => throw cause, name: "read");
        Assert.IsType<TaskFailedError>((await Within(operation.RunAsync(new Request(0), TestToken))).Error);
        var failed = await Within(observed.Task);
        Assert.NotEmpty(failed.JobId);
        Assert.Equal("read", failed.Function);
        Assert.Same(cause, failed.Exception);
        Assert.Equal(JobFailureSource.Threw, failed.Source);
    }

    [Fact] // RC-003, RC-004
    public async Task Capacity_samples_can_lower_the_limit_and_cannot_raise_the_ceiling()
    {
        var time = new FakeTimeProvider();
        var interval = TimeSpan.FromSeconds(2);
        var target = 1;
        await using var controller = RateController.Create(
            (Request request, CancellationToken _) => Task.FromResult(request.Value),
            new RateControllerOptions(3)
            {
                Time = time,
                ConcurrencySampler = ConcurrencySampler.Every(interval, _ => Volatile.Read(ref target))
            });

        Assert.Equal(0, (await Within(controller.RunAsync(new Request(0), TestToken))).Value);
        time.Advance(interval);
        await Until(() => controller.Snapshot().EffectiveConcurrency == 1);
        Volatile.Write(ref target, 20);
        time.Advance(interval);
        await Until(() => controller.Snapshot().EffectiveConcurrency == 3);
    }

    [Fact] // RC-015
    public void Invalid_configuration_fails_at_construction()
    {
        Assert.Contains("Concurrency", Assert.Throws<ArgumentOutOfRangeException>(() => RateLimiter.Create(0)).Message);
        Assert.Throws<ArgumentOutOfRangeException>(() => RateLimiter.Create(new RateControllerOptions(1) { MaxQueued = -1 }));
    }

    [Fact] // QA-012, QA-017, QA-021, JO-021
    public async Task Cancellation_and_slot_release_races_resolve_each_submission_once()
    {
        for (var index = 0; index < 50; index++)
        {
            var release = Gate<bool>();
            var invocations = 0;
            await using var controller = RateController.Create(async (Request request, CancellationToken _) =>
            {
                if (request.Value == 0)
                    await release.Task;
                else
                    Interlocked.Increment(ref invocations);
                return request.Value;
            }, concurrency: 1);
            using var wait = new CancellationTokenSource();
            var first = controller.RunAsync(new Request(0), TestToken);
            var contested = controller.RunAsync(new Request(1), wait.Token);
            try
            {
                await Task.WhenAll(Task.Run(wait.Cancel, TestToken),
                    Task.Run(() => release.TrySetResult(true), TestToken));
            }
            finally
            {
                release.TrySetResult(true);
            }

            var outcome = await Within(contested);
            await controller.StopAsync(ShutdownMode.Drain, TestToken).WaitAsync(TimeSpan.FromSeconds(5), TestToken);
            Assert.Equal(0, (await Within(first)).Value);
            if (outcome.IsSuccess)
            {
                Assert.Equal(1, outcome.Value);
                Assert.Equal(1, invocations);
            }
            else if (Assert.IsType<CancelledError>(outcome.Error).Stage == CancellationStage.Queued)
                Assert.Equal(0, invocations);
            else
                Assert.Equal(1, invocations);
        }
    }

    [Fact] // QA-019, QA-020
    public async Task Unbounded_waiters_are_rejected_at_shutdown_before_any_enter_the_queue()
    {
        var release = Gate<int>();
        var invoked = 0;
        await using var controller = RateController.Create(
            (Request _, CancellationToken _) =>
            {
                Interlocked.Increment(ref invoked);
                return release.Task;
            },
            new RateControllerOptions(1) { MaxQueued = 0, Overflow = Overflow.WaitUnbounded() });
        var running = controller.RunAsync(new Request(0), TestToken);
        var waiters = Enumerable.Range(1, 10).Select(index => controller.RunAsync(new Request(index), TestToken)).ToArray();
        try
        {
            Assert.Equal(10, controller.Snapshot().WaitingForAdmission);
            Assert.Equal(0, controller.Snapshot().Queued);
            _ = controller.StopAsync(ShutdownMode.Drain, TestToken);
            foreach (var result in await Within(Task.WhenAll(waiters)))
                Assert.Equal(CancellationStage.Shutdown, Assert.IsType<CancelledError>(result.Error).Stage);
        }
        finally
        {
            release.TrySetResult(0);
        }
        Assert.Equal(0, (await Within(running)).Value);
        Assert.Equal(1, invoked);
    }

    [Fact] // RC-012, ER-001
    public async Task A_composed_unit_result_preserves_the_operation_name_and_typed_failure()
    {
        static Task<UnitResult<Missing>> WriteAsync(Request request, CancellationToken _) =>
            Task.FromResult(UnitResult.Failure(new Missing(request.Value)));

        await using var inner = RateLimiter.Create(1);
        await using var outer = RateLimiter.Create(1);
        var write = inner.WrapFallible<Request, Missing>(WriteAsync, name: "write");
        var composed = outer.Wrap(write);

        Assert.Equal("write", composed.Name);
        var outcome = await Within(composed.RunAsync(new Request(12), TestToken));
        Assert.Equal(new Missing(12), Assert.IsType<ControlledError<Missing>.Expected>(outcome.Error).Failure);
        Assert.Throws<ArgumentException>(() => inner.Wrap(write));
    }

    [Fact] // RC-001, JO-013
    public async Task Separate_limiters_have_independent_budgets()
    {
        var release = Gate<int>();
        await using var first = RateLimiter.Create(1);
        await using var second = RateLimiter.Create(1);
        var slow = first.Wrap<Request, int>((_, _) => release.Task);
        var fast = second.Wrap<Request, int>((request, _) => Task.FromResult(request.Value));
        var running = slow.RunAsync(new Request(0), TestToken);

        try
        {
            Assert.False(first.CanStartNow());
            Assert.True(second.CanStartNow());
            Assert.Equal(42, (await Within(fast.RunAsync(new Request(42), TestToken))).Value);
            Assert.False(running.IsCompleted);
        }
        finally
        {
            release.TrySetResult(0);
        }
    }

    [Fact]
    public async Task Queued_work_keeps_its_own_submitters_async_context()
    {
        var context = new AsyncLocal<string?>();
        var release = Gate<bool>();
        await using var controller = RateController.Create(async (Request request, CancellationToken _) =>
        {
            if (request.Value == 0)
                await release.Task;
            return context.Value;
        }, concurrency: 1);

        context.Value = "first";
        var first = controller.RunAsync(new Request(0), TestToken);
        context.Value = "second";
        var second = controller.RunAsync(new Request(1), TestToken);
        context.Value = "caller";
        release.TrySetResult(true);

        Assert.Equal("first", (await Within(first)).Value);
        Assert.Equal("second", (await Within(second)).Value);
    }

    private static async Task Until(Func<bool> ready)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(TestToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(5));
        while (!ready())
        {
            timeout.Token.ThrowIfCancellationRequested();
            await Task.Yield();
        }
    }

    private static TaskCompletionSource<T> Gate<T>() => new(TaskCreationOptions.RunContinuationsAsynchronously);
    private static Task<T> Within<T>(Task<T> task) => task.WaitAsync(TimeSpan.FromSeconds(5), TestToken);
}
