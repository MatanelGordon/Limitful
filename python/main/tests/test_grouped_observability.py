"""Events and snapshots of a grouped controller."""

import asyncio
import dataclasses
from typing import Any

import pytest
from _core_helpers import clean_loop  # noqa: F401
from _grouped_helpers import GroupBench, opened, submit

from limitful import (
    Group,
    GroupedRateController,
    GroupedSnapshot,
    JobFinished,
    JobQueued,
    JobRejected,
    JobStarted,
    LimitfulEvent,
    QueueFullError,
    RateControllerSnapshot,
    StateChanged,
    TimedOutError,
)
from limitful.testing import EventRecorder, ManualClock, settle

TWO = {"a": Group(concurrency=1, max_queued=1), "b": Group(concurrency=2, max_queued=4)}


def _by_job(events: list[LimitfulEvent], job_id: str) -> list[str]:
    return [type(e).__name__ for e in events if getattr(e, "job_id", None) == job_id]


# GRC-010, OB-001: every job event names the controller and the job's group.
async def test_events_carry_the_group_and_their_documented_payload(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = GroupBench()
    async with opened(
        bench,
        GroupedRateController(groups=TWO, global_concurrency=1, clock=clock, name="plans"),
    ) as limits:
        limits.subscribe(recorder)
        calls = submit(limits, bench, "a1", "b1")
        await clock.advance(3)
        bench.release("a1")
        await clock.advance(2)
        bench.release("b1")
        await asyncio.gather(*calls)
    assert {event.source for event in recorder.events} == {"plans"}
    (queued,) = recorder.of_type(JobQueued)
    assert (queued.job_id, queued.group, queued.queue_depth, queued.task_name) == (
        "b1",
        "b",
        1,
        "job",
    )
    first, second = recorder.of_type(JobStarted)
    assert (first.group, first.queued_for) == ("a", 0.0)
    assert (second.group, second.queued_for, second.occurred_at) == ("b", 3.0, 3.0)
    ended = [(e.group, e.outcome, e.duration, e.error) for e in recorder.of_type(JobFinished)]
    assert ended == [("a", "succeeded", 3.0, None), ("b", "succeeded", 2.0, None)]
    assert [(e.previous, e.current) for e in recorder.of_type(StateChanged)] == [
        ("running", "draining"),
        ("draining", "closed"),
    ]


# OB-002, OB-003: with nobody listening, or a listener that raises, the jobs behave the same.
async def test_listeners_change_nothing(loop_errors: list[dict[str, Any]]) -> None:
    def explodes(event: LimitfulEvent) -> None:
        raise RuntimeError("listener")

    async def run_all(subscribe: bool) -> list[str]:
        bench = GroupBench()
        async with opened(bench, GroupedRateController(groups=TWO)) as limits:
            if subscribe:
                limits.subscribe(explodes)
            calls = submit(limits, bench, "a1", "a2", "b1")
            bench.release_all()
            return await asyncio.gather(*calls)

    assert await run_all(False) == await run_all(True) == ["a1", "a2", "b1"]
    assert loop_errors and all("listener" in str(e["exception"]) for e in loop_errors)
    loop_errors.clear()


# GRC-010, OB-004, JO-027: the snapshot has each group's counts and the total in flight.
async def test_the_snapshot_counts_each_group_and_their_total() -> None:
    bench = GroupBench()
    async with opened(
        bench, GroupedRateController(groups=TWO, global_concurrency=2, name="plans")
    ) as limits:
        calls = submit(limits, bench, "a1", "a2", "b1", "b2", "b3")
        await settle()
        with pytest.raises(QueueFullError):
            await limits.run(bench.job, "a3", group="a")
        snapshot = limits.snapshot()
        assert isinstance(snapshot, GroupedSnapshot)
        assert (snapshot.in_flight, snapshot.global_concurrency) == (2, 2)
        assert list(snapshot.groups) == ["a", "b"]
        a, b = snapshot.groups["a"], snapshot.groups["b"]
        assert isinstance(a, RateControllerSnapshot)
        assert (a.in_flight, a.queued, a.waiting_for_queue, a.max_queued) == (1, 1, 0, 1)
        assert (a.concurrency, a.effective_concurrency, a.name, a.state) == (
            1,
            1,
            "plans",
            "running",
        )
        assert (a.totals.accepted, a.totals.started, a.totals.rejected) == (2, 1, 1)
        assert (b.in_flight, b.queued, b.concurrency, b.max_queued) == (1, 2, 2, 4)
        assert (b.synchronization.mode, b.synchronization.local_share) == ("local", 2)
        bench.release_all()
        await asyncio.gather(*calls)
    closed = limits.snapshot()
    assert closed.in_flight == 0
    assert {g.state for g in closed.groups.values()} == {"closed"}


async def test_without_a_ceiling_the_snapshot_says_so() -> None:
    async with GroupedRateController(groups=TWO) as limits:
        assert limits.snapshot().global_concurrency is None


# OB-005, OB-006: a held snapshot never changes and cannot be changed.
async def test_a_snapshot_is_a_frozen_value() -> None:
    bench = GroupBench()
    async with opened(bench, GroupedRateController(groups=TWO)) as limits:
        empty = limits.snapshot()
        calls = submit(limits, bench, "a1", "a2")
        await settle()
        assert (empty.in_flight, empty.groups["a"].queued) == (0, 0)
        with pytest.raises(TypeError):
            empty.groups["a"] = empty.groups["b"]  # type: ignore[index]
        with pytest.raises(dataclasses.FrozenInstanceError):
            empty.in_flight = 9  # type: ignore[misc]
        bench.release_all()
        await asyncio.gather(*calls)


# OB-008: every job that will never run is announced, whatever stopped it.
async def test_every_non_execution_is_announced(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = GroupBench()
    groups = {
        "a": Group(concurrency=1, max_queued=3),
        "b": Group(concurrency=1, queue_wait_timeout=1),
    }
    limits = GroupedRateController(groups=groups, global_concurrency=1, clock=clock)
    limits.subscribe(recorder)
    calls = submit(limits, bench, "a1", "a2", "a3", "a4", "b1")
    await settle()
    with pytest.raises(QueueFullError):
        await limits.run(bench.job, "a5", group="a", id="a5")
    calls[1].cancel()
    await clock.advance(1)
    with pytest.raises(TimedOutError):
        await calls[4]
    closing = asyncio.create_task(limits.aclose(mode="cancel-pending"))
    await asyncio.gather(*calls, return_exceptions=True)
    await closing

    assert bench.started == ["a1"]
    assert _by_job(recorder.events, "a2") == ["JobQueued", "JobFinished"]
    assert _by_job(recorder.events, "a3") == ["JobQueued", "JobFinished"]
    assert _by_job(recorder.events, "a5") == ["JobRejected"]
    outcomes = {e.job_id: e.outcome for e in recorder.of_type(JobFinished)}
    assert outcomes == {
        "a1": "cancelled",
        "a2": "cancelled",
        "a3": "cancelled",
        "a4": "cancelled",
        "b1": "timed-out",
    }
    assert [(e.job_id, e.reason) for e in recorder.of_type(JobRejected)] == [("a5", "queue-full")]
