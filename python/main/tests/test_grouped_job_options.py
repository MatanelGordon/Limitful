"""Job options, advisory queries and errors through a grouped controller."""

import asyncio
import itertools

import pytest
from _core_helpers import clean_loop, spawn  # noqa: F401
from _grouped_helpers import GroupBench, opened, submit

from limitful import (
    DeadlineUnreachableError,
    Err,
    Group,
    GroupedRateController,
    InvalidJobOptionsError,
    JobCancelledError,
    JobQueued,
    JobStarted,
    LimitfulError,
    Ok,
    QueueFullError,
    RateJobOptions,
    TaskFailedError,
    TimedOutError,
    UnmatchedGroupError,
    Wait,
    WaitingRoomFullError,
    capture,
)
from limitful.testing import EventRecorder, ManualClock, settle

TWO = {"a": Group(concurrency=1), "b": Group(concurrency=1)}


# JO-001, JO-002, JO-004: no option is needed, each is independent, and an id is generated.
async def test_every_job_option_is_optional(recorder: EventRecorder) -> None:
    async def work() -> str:
        return "ok"

    async with GroupedRateController(groups=TWO) as limits:
        limits.subscribe(recorder)
        assert await limits.run(work, group="a") == "ok"
        assert await limits.run(work, group="a", priority=1) == "ok"
        assert await limits.run(work, group="a", deadline=1) == "ok"
        assert await limits.run(work, group="b", id="mine") == "ok"
    ids = [event.job_id for event in recorder.of_type(JobStarted)]
    assert len(set(ids)) == 4 and ids[3] == "mine" and all(ids)


# JO-003: a supplied id correlates events and is not a deduplication key.
async def test_one_id_may_name_jobs_in_two_groups(recorder: EventRecorder) -> None:
    async def work() -> None:
        return None

    async with GroupedRateController(groups=TWO) as limits:
        limits.subscribe(recorder)
        await asyncio.gather(
            limits.run(work, group="a", id="same"), limits.run(work, group="b", id="same")
        )
    assert [(e.job_id, e.group) for e in recorder.of_type(JobStarted)] == [
        ("same", "a"),
        ("same", "b"),
    ]


# JO-005: options are read once, at submission.
async def test_options_are_frozen_at_submission() -> None:
    bench = GroupBench()
    options: RateJobOptions = {"priority": 5}
    async with opened(bench, GroupedRateController(groups=TWO)) as limits:
        (holder,) = submit(limits, bench, "a1")
        low = asyncio.create_task(limits.run(bench.job, "a-low", group="a", priority=1))
        high = asyncio.create_task(limits.run(bench.job, "a-high", group="a", **options))
        await settle()
        options["priority"] = 0
        bench.release_all()
        await asyncio.gather(holder, low, high)
    assert bench.started == ["a1", "a-high", "a-low"]


async def test_a_bad_option_is_refused_before_anything_is_queued() -> None:
    async def work() -> None:
        return None

    async with GroupedRateController(groups=TWO) as limits:
        with pytest.raises(InvalidJobOptionsError):
            await limits.run(work, group="a", deadline=-1)
        with pytest.raises(InvalidJobOptionsError):
            limits.can_start_now("a", priority="high")  # type: ignore[arg-type]
        assert limits.snapshot().groups["a"].totals.accepted == 0


# JO-009: priority orders selection; it passes neither the group's limit nor the ceiling.
async def test_priority_never_passes_a_ceiling() -> None:
    bench = GroupBench()
    groups = {"a": Group(concurrency=1), "b": Group(concurrency=2)}
    async with opened(bench, GroupedRateController(groups=groups, global_concurrency=2)) as limits:
        calls = submit(limits, bench, "a1", "b1")
        calls += submit(limits, bench, "a2", "b2", priority=1_000)
        await settle()
        assert bench.started == ["a1", "b1"]
        assert limits.can_start_now("b", priority=1_000_000) is False
        bench.release_all()
        await asyncio.gather(*calls)
    assert bench.peak == 2


# JO-010: equal priorities run first in, first out within their group.
async def test_equal_priorities_run_in_order_within_a_group() -> None:
    bench = GroupBench()
    async with opened(bench, GroupedRateController(groups=TWO, global_concurrency=1)) as limits:
        calls = submit(limits, bench, "a1", "a2", "a3", "a4", priority=3)
        bench.release_all()
        await asyncio.gather(*calls)
    assert bench.started == ["a1", "a2", "a3", "a4"]


# JO-011: a steady stream of urgent work does not starve ordinary work, in its own group or
# in another one.
async def test_urgent_work_in_one_group_starves_nobody() -> None:
    bench = GroupBench()
    groups = {"a": Group(concurrency=1, max_queued=100), "b": Group(concurrency=1)}
    async with opened(bench, GroupedRateController(groups=groups, global_concurrency=1)) as limits:
        calls = submit(limits, bench, "a-hold", "a-ordinary", "b-ordinary")
        await settle()
        for step in range(40):
            calls += submit(limits, bench, f"a-urgent-{step}", priority=9)
            bench.release(bench.started[-1])
            await settle()
            if {"a-ordinary", "b-ordinary"} <= set(bench.started):
                break
        assert bench.started.index("b-ordinary") <= 2
        assert bench.started.index("a-ordinary") <= 10
        bench.release_all()
        await asyncio.gather(*calls)


# JO-012: priority never makes a cancellation less final.
async def test_a_cancelled_urgent_job_never_runs() -> None:
    bench = GroupBench()
    async with opened(bench, GroupedRateController(groups=TWO, global_concurrency=1)) as limits:
        (holder,) = submit(limits, bench, "a1")
        (urgent,) = submit(limits, bench, "b1", priority=99)
        await settle()
        urgent.cancel()
        bench.release_all()
        await holder
        with pytest.raises(asyncio.CancelledError):
            await urgent
    assert bench.started == ["a1"]


# JO-013, JO-014, JO-015, JO-028: the queries are true only with room in the group and under
# the ceiling, and they reserve nothing.
async def test_can_start_now_looks_at_the_group_and_the_ceiling() -> None:
    bench = GroupBench()
    groups = {"a": Group(concurrency=1), "b": Group(concurrency=5)}
    async with opened(bench, GroupedRateController(groups=groups, global_concurrency=2)) as limits:
        assert limits.can_start_now("a") and limits.can_start_now("a")
        assert limits.snapshot().in_flight == 0  # asking changed nothing
        calls = submit(limits, bench, "a1")
        await settle()
        assert limits.can_start_now("a") is False  # the group is full
        assert limits.can_start_now("b") is True
        before = limits.snapshot()
        calls += submit(limits, bench, "b1")
        await settle()
        assert limits.can_start_now("b") is False  # the ceiling is full
        assert before.in_flight == 1
        bench.release_all()
        await asyncio.gather(*calls)


# JO-017: no start time is computable for a concurrency limit.
async def test_estimated_start_at_is_always_absent() -> None:
    async with GroupedRateController(groups=TWO) as limits:
        assert limits.estimated_start_at("a") is None
        assert limits.estimated_start_at("a", priority=2, deadline=0.5) is None


# JO-019, JO-020: a deadline is not refused on a guess; it expires in the queue, and an
# expired job never starts although the ceiling frees later.
async def test_a_deadline_expires_in_the_group_queue(clock: ManualClock) -> None:
    bench = GroupBench()
    async with opened(
        bench, GroupedRateController(groups=TWO, global_concurrency=1, clock=clock)
    ) as limits:
        (holder,) = submit(limits, bench, "a1")
        late = asyncio.create_task(limits.run(bench.job, "b1", group="b", deadline=1))
        await settle()
        assert limits.snapshot().groups["b"].queued == 1
        await clock.advance(1.001)
        with pytest.raises(TimedOutError) as info:
            await late
        assert info.value.stage == "queue-wait"
        bench.release("a1")
        await holder
        await settle()
    assert bench.started == ["a1"]


class CreepingClock:
    """The habit of a real clock that a manual one lacks: no two readings are equal."""

    def __init__(self) -> None:
        self._readings = itertools.count()

    def now(self) -> float:
        return next(self._readings) * 1e-6

    async def sleep_until(self, deadline: float, /) -> None:
        while self.now() < deadline:
            await asyncio.sleep(0)


# JO-019: a deadline of zero starts a job that need not wait, although time has passed
# between the submission and the start, and expires one that would have to queue.
async def test_a_deadline_of_zero_means_now_or_never() -> None:
    bench = GroupBench()
    limits = GroupedRateController(groups=TWO, global_concurrency=1, clock=CreepingClock())
    async with opened(bench, limits):
        holder = spawn(limits.run(bench.job, "a1", group="a", deadline=0))
        await settle()
        assert bench.started == ["a1"]
        with pytest.raises(TimedOutError) as expired:
            await limits.run(bench.job, "b1", group="b", deadline=0)
        assert expired.value.stage == "queue-wait"
        bench.release("a1")
        assert await holder == "a1"
    assert bench.started == ["a1"]


# JO-021: every submission has one terminal outcome, announced refusals included.
# JO-022: fire-and-forget takes the same path as an awaited call.
async def test_fire_and_forget_is_queued_like_any_job(recorder: EventRecorder) -> None:
    bench = GroupBench()
    async with opened(bench, GroupedRateController(groups=TWO)) as limits:
        limits.subscribe(recorder)
        async with asyncio.TaskGroup() as tasks:
            for name in ("a1", "a2"):
                tasks.create_task(limits.run(bench.job, name, group="a"))
            await settle()
            assert [e.job_id for e in recorder.of_type(JobQueued)] != []
            bench.release_all()
    assert limits.snapshot().groups["a"].totals.succeeded == 2


# ER-001 (as amended by D-247), ER-002: a plain await raises; `capture` gives the value form.
# ER-003: refusals, timeouts, cancellation and failures are different types.
# ER-004, ER-005: a job's own failure is task-failed and keeps the original as its cause.
async def test_outcomes_raise_by_default_and_capture_gives_values(clock: ManualClock) -> None:
    bench = GroupBench()
    broken = ValueError("bad row")

    async def fails() -> str:
        raise broken

    async def works() -> str:
        return "ok"

    groups = {"a": Group(concurrency=1, max_queued=1), "b": Group(concurrency=1)}
    async with opened(bench, GroupedRateController(groups=groups, clock=clock)) as limits:
        with pytest.raises(ValueError) as info:
            await limits.run(fails, group="b")
        assert info.value is broken
        assert await capture(limits.run(works, group="b")) == Ok("ok")
        failed = await capture(limits.run(fails, group="b"))
        assert isinstance(failed, Err) and isinstance(failed.error, TaskFailedError)
        assert failed.error.cause is broken
        calls = submit(limits, bench, "a1", "a2")
        await settle()
        full = await capture(limits.run(works, group="a"))
        unmatched = await capture(limits.run(works, group="nobody"))
        late = asyncio.create_task(capture(limits.run(works, group="b", deadline=0)))
        bench.release_all()
        await asyncio.gather(*calls)
        await late
    assert isinstance(full, Err) and type(full.error) is QueueFullError
    assert isinstance(unmatched, Err) and type(unmatched.error) is UnmatchedGroupError
    kinds = {
        QueueFullError,
        WaitingRoomFullError,
        DeadlineUnreachableError,
        TimedOutError,
        JobCancelledError,
        InvalidJobOptionsError,
        UnmatchedGroupError,
        TaskFailedError,
    }
    assert len(kinds) == 8 and all(issubclass(kind, LimitfulError) for kind in kinds)


# ER-003: waiting-room refusal, shutdown cancellation and a stage timeout, as values.
async def test_queue_outcomes_are_captured_as_their_own_types(clock: ManualClock) -> None:
    bench = GroupBench()
    groups = {
        "a": Group(concurrency=1, max_queued=1, overflow=Wait(max_waiting=1)),
        "b": Group(concurrency=1, queue_wait_timeout=1),
    }
    limits = GroupedRateController(groups=groups, global_concurrency=1, clock=clock)
    calls = submit(limits, bench, "a1", "a2", "a3")
    timed = asyncio.create_task(capture(limits.run(bench.job, "b1", group="b")))
    await settle()
    refused = await capture(limits.run(bench.job, "a4", group="a"))
    await clock.advance(1)
    closing = asyncio.create_task(limits.aclose(mode="cancel-pending"))
    results = await asyncio.gather(*calls, return_exceptions=True)
    await closing
    assert isinstance(refused, Err) and type(refused.error) is WaitingRoomFullError
    outcome = await timed
    assert isinstance(outcome, Err) and type(outcome.error) is TimedOutError
    assert [type(result).__name__ for result in results] == [
        "JobCancelledError",
        "JobCancelledError",
        "ControllerClosedError",
    ]
