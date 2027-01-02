"""Each group's bounded queue, overflow policy and stage timeouts."""

import asyncio

import pytest
from _core_helpers import clean_loop, finished  # noqa: F401
from _grouped_helpers import GroupBench, opened, submit

from limitful import (
    Group,
    GroupedRateController,
    QueueFullError,
    TimedOutError,
    UnboundedWait,
    Wait,
    WaitingRoomFullError,
)
from limitful.testing import EventRecorder, ManualClock, settle

ONE_EACH = {"a": Group(concurrency=1, max_queued=1), "b": Group(concurrency=1, max_queued=1)}


def _queued(controller: GroupedRateController) -> tuple[int, int]:
    groups = controller.snapshot().groups
    return groups["a"].queued, groups["b"].queued


# QA-001, QA-002, QA-003, QA-010, QA-011: each group has its own bound; a full one refuses
# its newcomer at once, drops nothing it holds, and takes nothing from another group.
async def test_a_full_group_queue_refuses_only_that_group() -> None:
    bench = GroupBench()
    async with opened(bench, GroupedRateController(groups=ONE_EACH, name="g")) as limits:
        calls = submit(limits, bench, "a1", "a2", "b1")
        await settle()
        with pytest.raises(QueueFullError) as info:
            await limits.run(bench.job, "a3", group="a")
        assert info.value.source == "g"
        assert _queued(limits) == (1, 0)
        calls += submit(limits, bench, "b2")
        await settle()
        assert _queued(limits) == (1, 1)
        bench.release_all()
        await asyncio.gather(*calls)
    assert sorted(bench.started) == ["a1", "a2", "b1", "b2"]
    totals = limits.snapshot().groups["a"].totals
    assert (totals.accepted, totals.rejected, totals.succeeded) == (2, 1, 2)
    assert limits.snapshot().groups["b"].totals.rejected == 0


# QA-010: a job held back only by the global ceiling still counts against its group's bound.
async def test_the_group_bound_holds_for_jobs_waiting_on_the_global_ceiling() -> None:
    bench = GroupBench()
    async with opened(
        bench, GroupedRateController(groups=ONE_EACH, global_concurrency=1)
    ) as limits:
        calls = submit(limits, bench, "a1", "b1")
        await settle()
        with pytest.raises(QueueFullError):
            await limits.run(bench.job, "b2", group="b")
        assert _queued(limits) == (0, 1)
        bench.release_all()
        await asyncio.gather(*calls)


# QA-022: a group that states no bound queues 1024 jobs and refuses the next.
async def test_a_group_queue_defaults_to_1024() -> None:
    bench = GroupBench()
    groups = {"a": Group(concurrency=1), "b": Group(concurrency=1)}
    async with opened(bench, GroupedRateController(groups=groups)) as limits:
        calls = submit(limits, bench, *(f"a{n}" for n in range(1025)))
        await settle()
        assert limits.snapshot().groups["a"].queued == 1024
        with pytest.raises(QueueFullError):
            await limits.run(bench.job, "a-over", group="a")
        bench.release_all()
        await asyncio.gather(*calls)


# QA-004, QA-005, QA-006: each group has its own waiting room; waiters get in as places free.
async def test_wait_overflow_is_per_group_and_bounded() -> None:
    bench = GroupBench()
    waiting = Group(concurrency=1, max_queued=1, overflow=Wait(max_waiting=2))
    groups = {"a": waiting, "b": Group(concurrency=1, max_queued=1)}
    async with opened(bench, GroupedRateController(groups=groups, global_concurrency=1)) as limits:
        calls = submit(limits, bench, "a1", "a2", "a3", "a4", "b1")
        await settle()
        assert limits.snapshot().groups["a"].waiting_for_queue == 2
        with pytest.raises(WaitingRoomFullError):
            await limits.run(bench.job, "a5", group="a")
        with pytest.raises(QueueFullError):
            await limits.run(bench.job, "b2", group="b")
        bench.release_all()
        await asyncio.gather(*calls)
    assert sorted(bench.started) == ["a1", "a2", "a3", "a4", "b1"]  # order not asserted


# QA-020: unbounded waiting admits past any fixed number.
async def test_unbounded_waiting_admits_every_caller() -> None:
    bench = GroupBench()
    groups = {"a": Group(concurrency=1, max_queued=1, overflow=UnboundedWait())}
    async with opened(bench, GroupedRateController(groups=groups)) as limits:
        calls = submit(limits, bench, *(f"a{n}" for n in range(1500)))
        await settle()
        assert limits.snapshot().groups["a"].waiting_for_queue == 1498
        bench.release_all()
        await asyncio.gather(*calls)


# QA-008, QA-015: a queue-wait timeout belongs to the group's jobs, fires at its limit, and
# the job never runs although the global slot frees later.
async def test_queue_wait_timeouts_are_per_group(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = GroupBench()
    groups = {
        "a": Group(concurrency=1, queue_wait_timeout=2),
        "b": Group(concurrency=1, queue_wait_timeout=5),
    }
    async with opened(
        bench, GroupedRateController(groups=groups, global_concurrency=1, clock=clock)
    ) as limits:
        limits.subscribe(recorder)
        holder, short, long = submit(limits, bench, "a1", "a2", "b1")
        await clock.advance(1.999)
        assert not short.done()
        await clock.advance(0.001)
        with pytest.raises(TimedOutError) as info:
            await short
        assert info.value.stage == "queue-wait"
        assert not long.done()
        bench.release("a1")
        await settle()
        assert bench.started == ["a1", "b1"]
        bench.release_all()
        await asyncio.gather(holder, long)
    assert [(event.job_id, event.group, event.outcome) for event in finished(recorder.events)][
        0
    ] == ("a2", "a", "timed-out")
    assert limits.snapshot().groups["a"].totals.timed_out == 1
    assert limits.snapshot().groups["b"].totals.timed_out == 0


# QA-013, QA-015: a pre-admission timeout fails the waiting caller before it enters.
async def test_a_pre_admission_timeout_leaves_the_groups_waiting_room(
    clock: ManualClock,
) -> None:
    bench = GroupBench()
    groups = {
        "a": Group(
            concurrency=1, max_queued=1, overflow=Wait(max_waiting=1), pre_admission_timeout=3
        )
    }
    async with opened(bench, GroupedRateController(groups=groups, clock=clock)) as limits:
        first, second, third = submit(limits, bench, "a1", "a2", "a3")
        await clock.advance(2.999)
        assert not third.done()
        await clock.advance(0.001)
        with pytest.raises(TimedOutError) as info:
            await third
        assert info.value.stage == "pre-admission"
        bench.release_all()
        await asyncio.gather(first, second)
    assert "a3" not in bench.started


# QA-014, QA-015: an execution timeout cancels the job and keeps both slots until it ends.
async def test_an_execution_timeout_holds_both_slots_until_the_work_ends(
    clock: ManualClock,
) -> None:
    bench = GroupBench()
    groups = {"a": Group(concurrency=1, execution_timeout=4), "b": Group(concurrency=1)}
    async with opened(
        bench, GroupedRateController(groups=groups, global_concurrency=1, clock=clock)
    ) as limits:
        slow = asyncio.create_task(limits.run(bench.stubborn, "a1", group="a"))
        await settle()
        (waiting,) = submit(limits, bench, "b1")
        await clock.advance(4)
        with pytest.raises(TimedOutError) as info:
            await slow
        assert info.value.stage == "execution"
        assert bench.cancelled == ["a1"]
        assert bench.started == ["a1"]  # the global slot is still held
        assert limits.snapshot().in_flight == 1
        assert limits.can_start_now("b") is False
        bench.release("a1")
        await settle()
        assert bench.started == ["a1", "b1"]
        bench.release("b1")
        assert await waiting == "b1"


# QA-023: with no execution timeout, running work is never timed out.
async def test_running_work_is_never_timed_out_by_default(clock: ManualClock) -> None:
    bench = GroupBench()
    groups = {"a": Group(concurrency=1)}
    async with opened(bench, GroupedRateController(groups=groups, clock=clock)) as limits:
        (call,) = submit(limits, bench, "a1")
        await clock.advance(1_000_000)
        assert not call.done()
        bench.release("a1")
        assert await call == "a1"


# QA-009, QA-012: a cancelled queued job never runs, and each admitted job ends once.
async def test_every_admitted_job_ends_exactly_once(recorder: EventRecorder) -> None:
    bench = GroupBench()
    groups = {"a": Group(concurrency=1), "b": Group(concurrency=1)}
    async with opened(bench, GroupedRateController(groups=groups, global_concurrency=1)) as limits:
        limits.subscribe(recorder)
        calls = submit(limits, bench, "a1", "a2", "b1", "b2")
        await settle()
        calls[1].cancel()
        bench.release_all()
        results = await asyncio.gather(*calls, return_exceptions=True)
    assert isinstance(results[1], asyncio.CancelledError)
    assert "a2" not in bench.started
    ended = sorted((event.job_id, event.outcome) for event in finished(recorder.events))
    assert ended == [
        ("a1", "succeeded"),
        ("a2", "cancelled"),
        ("b1", "succeeded"),
        ("b2", "succeeded"),
    ]


# QA-007: cancelling a caller waiting for a place removes it; it never enters.
async def test_a_cancelled_waiter_never_enters_its_groups_queue() -> None:
    bench = GroupBench()
    groups = {"a": Group(concurrency=1, max_queued=1, overflow=Wait(max_waiting=2))}
    async with opened(bench, GroupedRateController(groups=groups)) as limits:
        calls = submit(limits, bench, "a1", "a2", "a3")
        await settle()
        calls[2].cancel()
        await settle()
        assert limits.snapshot().groups["a"].waiting_for_queue == 0
        bench.release_all()
        await asyncio.gather(*calls, return_exceptions=True)
    assert bench.started == ["a1", "a2"]
