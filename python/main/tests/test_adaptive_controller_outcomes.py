"""What a job's end tells the policy of a `RateController`."""

import asyncio
from typing import Any

import pytest
from _adaptive_controller_helpers import (
    RefusedError,
    Script,
    backing_off,
    changes,
    classify,
    outcomes_of,
    refuse,
)
from _core_helpers import Bench, clean_loop, spawn  # noqa: F401

from limitful import (
    Err,
    JobCancelledError,
    OutcomeClass,
    QueueFullError,
    RateController,
    TaskFailedError,
    TimedOutError,
    capture,
)
from limitful.testing import EventRecorder, ManualClock, settle


async def _fail(controller: RateController, means: OutcomeClass, times: int = 1) -> None:
    for _ in range(times):
        with pytest.raises(RefusedError):
            await controller.run(refuse, means)


# AC-002: `Throttled` outcomes reduce effective capacity.
# AC-003: `Overloaded` outcomes reduce effective capacity.
@pytest.mark.parametrize("means", ["throttled", "overloaded"])
async def test_pressure_reduces_the_limit_the_controller_enforces(
    clock: ManualClock, means: OutcomeClass
) -> None:
    events = EventRecorder()
    bench = Bench()
    async with RateController(
        8, adaptive=backing_off(), classify=classify, clock=clock
    ) as controller:
        with controller.subscribe(events):
            held = spawn(controller.run(bench.job, "held"))
            await _fail(controller, means)
            assert controller.snapshot().effective_concurrency == 8  # only at an evaluation

            await clock.advance(1.0)
            assert controller.snapshot().effective_concurrency == 4
            more = [spawn(controller.run(bench.job, str(n))) for n in range(6)]
            await settle()
            assert controller.snapshot().in_flight == 4
            assert changes(events) == [(8, 4, "downstream-pressure")]
            bench.release_all()
            await asyncio.gather(held, *more)


# AC-004: `CallerError` outcomes have no capacity effect, however many arrive.
# AC-005: `TransientFailure` is neutral by default.
@pytest.mark.parametrize("means", ["caller-error", "transient-failure"])
async def test_neutral_outcomes_never_reduce_the_limit(
    clock: ManualClock, means: OutcomeClass
) -> None:
    script, bench = Script(), Bench()
    events = EventRecorder()
    async with RateController(8, adaptive=backing_off(), classify=classify, clock=clock) as plain:
        with plain.subscribe(events):
            held = spawn(plain.run(bench.job, "held"))
            await _fail(plain, means, 50)
            await clock.advance(3.0)
            assert plain.snapshot().effective_concurrency == 8
            bench.release("held")
            await held
    assert changes(events) == []

    async with RateController(8, adaptive=script.policy(), classify=classify, clock=clock) as seen:
        held = spawn(seen.run(bench.job, "again"))
        await _fail(seen, means, 50)
        await clock.advance(1.0)
        assert outcomes_of(script) == [{means: 50}]
        bench.release("again")
        await held


# AC-006: `Ignore` outcomes are excluded from every adaptive input.
async def test_ignored_outcomes_reach_no_sample(clock: ManualClock) -> None:
    script, bench = Script(), Bench()
    async with RateController(
        4, adaptive=script.policy(), classify=classify, clock=clock
    ) as controller:
        held = spawn(controller.run(bench.job, "held"))
        await _fail(controller, "ignore", 3)
        await clock.advance(1.0)
        assert outcomes_of(script) == [{}]
        bench.release_all()
        await held


# AC-007: with no classifier supplied, raw failures alone never reduce capacity.
async def test_without_a_classifier_failures_count_as_transient(clock: ManualClock) -> None:
    script, bench = Script(), Bench()
    async with RateController(4, adaptive=script.policy(), clock=clock) as controller:
        held = spawn(controller.run(bench.job, "held"))
        await _fail(controller, "throttled", 20)
        await clock.advance(1.0)
        assert outcomes_of(script) == [{"transient-failure": 20}]
        assert controller.snapshot().effective_concurrency == 4
        bench.release_all()
        await held


async def test_successes_are_counted_once_per_job(clock: ManualClock) -> None:
    script, bench = Script(), Bench()
    async with RateController(2, adaptive=script.policy(), clock=clock) as controller:
        held = spawn(controller.run(bench.job, "held"))
        for name in "abc":
            bench.release(name)
            await controller.run(bench.job, name)
        await clock.advance(1.0)
        await clock.advance(1.0)
        assert outcomes_of(script) == [{"success": 3}, {}]
        bench.release_all()
        await held


# AC-008: cancellation is never treated as a capacity signal.
async def test_cancelled_jobs_and_rejected_submissions_are_not_counted(
    clock: ManualClock,
) -> None:
    script, bench = Script(), Bench()
    asked: list[Exception] = []

    def spy(error: Exception) -> OutcomeClass:
        asked.append(error)
        return "throttled"

    async def gives_up() -> str:
        raise asyncio.CancelledError

    async def relays() -> str:
        raise JobCancelledError("executing")

    async def unwinds_badly() -> str:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            raise RefusedError("throttled") from None
        return "never"

    controller = RateController(
        2, max_queued=1, adaptive=script.policy(), classify=spy, clock=clock
    )
    held = spawn(controller.run(bench.job, "held"))
    for job in (gives_up, relays):
        with pytest.raises((asyncio.CancelledError, JobCancelledError)):
            await controller.run(job)

    running = spawn(controller.run(unwinds_badly))
    await settle()
    queued = spawn(controller.run(bench.job, "queued"))
    await settle()
    with pytest.raises(QueueFullError):
        await controller.run(bench.job, "refused")
    queued.cancel()
    await settle()
    running.cancel()  # its job raises while unwinding: still a cancellation
    await clock.advance(1.0)

    closing = asyncio.create_task(controller.aclose(mode="cancel-pending"))
    with pytest.raises(JobCancelledError):
        await held
    await closing
    assert asked == []
    assert outcomes_of(script) == [{}]
    for task in (queued, running):
        with pytest.raises(asyncio.CancelledError):
            await task


async def test_an_execution_timeout_reaches_the_classifier(clock: ManualClock) -> None:
    seen: list[Exception] = []
    events = EventRecorder()
    bench = Bench()

    def slow_means_overloaded(error: Exception) -> OutcomeClass:
        seen.append(error)
        stage = error.stage if isinstance(error, TimedOutError) else None
        return "overloaded" if stage == "execution" else "ignore"

    async with RateController(
        8,
        execution_timeout=2.5,
        adaptive=backing_off(),
        classify=slow_means_overloaded,
        clock=clock,
        name="slow",
    ) as controller:
        with controller.subscribe(events):
            held = spawn(controller.run(bench.job, "held"))
            await clock.advance(0.5)
            late = spawn(controller.run(bench.job, "late"))
            await clock.advance(2.0)  # only "held" has run out
            with pytest.raises(TimedOutError) as raised:
                await held
            await clock.advance(1.0)
            with pytest.raises(TimedOutError):
                await late

    assert [type(error) for error in seen] == [TimedOutError, TimedOutError]
    assert seen[0] is not raised.value  # the classifier has its own copy
    assert isinstance(seen[0], TimedOutError)
    assert (seen[0].stage, seen[0].source, seen[0].job_id) == (
        "execution",
        "slow",
        raised.value.job_id,
    )
    assert changes(events)[0] == (8, 4, "downstream-pressure")


async def test_a_timeout_before_the_job_ran_reaches_no_classifier(clock: ManualClock) -> None:
    script, bench = Script(), Bench()
    asked: list[Exception] = []

    def spy(error: Exception) -> OutcomeClass:
        asked.append(error)
        return "overloaded"

    async with RateController(
        1, queue_wait_timeout=0.5, adaptive=script.policy(), classify=spy, clock=clock
    ) as controller:
        held = spawn(controller.run(bench.job, "held"))
        await settle()
        queued = spawn(controller.run(bench.job, "queued"))
        await clock.advance(1.0)
        with pytest.raises(TimedOutError):
            await queued
        assert asked == []
        assert outcomes_of(script) == [{}]
        bench.release_all()
        await held


# AC-009: classification never alters the caller's own returned outcome.
@pytest.mark.parametrize("behaviour", ["classifies", "raises", "nonsense", "re-raises"])
async def test_the_caller_keeps_its_own_failure_whatever_classify_does(
    clock: ManualClock, behaviour: str
) -> None:
    def meddle(error: Exception) -> Any:
        if behaviour == "raises":
            raise KeyError("classifier bug")
        if behaviour == "re-raises":
            raise error
        return "throttled" if behaviour == "classifies" else object()

    boom = LookupError("no such order")

    async def fail() -> str:
        raise boom

    async def work() -> str:
        return "fine"

    async with RateController(
        4, adaptive=backing_off(), classify=meddle, clock=clock
    ) as controller:
        with pytest.raises(LookupError) as raised:
            await controller.run(fail)
        outcome = await capture(controller.run(fail))
        assert await controller.run(work) == "fine"
        await clock.advance(1.0)

    assert raised.value is boom
    assert isinstance(outcome, Err)
    assert isinstance(outcome.error, TaskFailedError)
    assert outcome.error.cause is boom
