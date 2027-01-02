"""The shared queue suite, run through one group of a dynamic controller."""

import asyncio

import pytest
from _core_helpers import Bench, clean_loop, finished, spawn  # noqa: F401
from _dynamic_helpers import build, noop, rate

from limitful import (
    ControllerClosedError,
    DynamicGroupController,
    GroupConfig,
    JobFinished,
    JobRejected,
    QueueFullError,
    TimedOutError,
    UnboundedWait,
    Wait,
    WaitingRoomFullError,
)
from limitful.testing import EventRecorder, ManualClock, settle


def depth(controller: DynamicGroupController) -> tuple[int, int, int]:
    """`(in_flight, queued, waiting)` of the only group."""
    snapshot = controller.group_snapshot("acme")
    assert snapshot is not None
    return snapshot.in_flight, snapshot.queued, snapshot.waiting_for_queue


def submit(controller: DynamicGroupController, bench: Bench, name: str) -> "asyncio.Task[str]":
    return spawn(controller.run(bench.job, name, group="acme", id=name))


# DGC-026: the QA suite below passes unchanged through a dynamic group controller.
# QA-001: enqueue succeeds while the queue is below capacity.
# QA-010: queue depth never exceeds the maximum.
# QA-002, QA-003: a full queue rejects at once, and that is the default.
# QA-011: the queued items are never evicted to make room.
async def test_a_full_queue_rejects_the_newcomer_by_default(recorder: EventRecorder) -> None:
    bench = Bench()
    controller = build(lambda key: GroupConfig.rate(1, max_queued=2))
    controller.subscribe(recorder)
    tasks = [submit(controller, bench, name) for name in ("a", "b", "c")]
    await settle()
    assert depth(controller) == (1, 2, 0)

    refused = submit(controller, bench, "d")
    await settle()

    assert isinstance(refused.exception(), QueueFullError)
    assert depth(controller) == (1, 2, 0)
    assert [(e.job_id, e.reason, e.group) for e in recorder.of_type(JobRejected)] == [
        ("d", "queue-full", "acme")
    ]
    bench.release_all()
    assert await asyncio.gather(*tasks) == ["a", "b", "c"]
    assert bench.started == ["a", "b", "c"]
    await controller.aclose()


# QA-004, QA-006: a waiter inside the waiting room is admitted once space frees.
# QA-005: with the queue and the room full, the newcomer is rejected.
async def test_wait_mode_has_a_bounded_waiting_room() -> None:
    bench = Bench()
    controller = build(lambda key: GroupConfig.rate(1, max_queued=1, overflow=Wait(max_waiting=2)))
    tasks = [submit(controller, bench, name) for name in ("a", "b", "c", "d")]
    await settle()
    assert depth(controller) == (1, 1, 2)

    with pytest.raises(WaitingRoomFullError):
        await controller.run(noop, group="acme")

    bench.release_all()
    assert sorted(await asyncio.gather(*tasks)) == ["a", "b", "c", "d"]
    await controller.aclose()


# QA-020: unbounded waiting admits past any waiting-caller bound.
async def test_unbounded_waiting_holds_every_caller() -> None:
    bench = Bench()
    controller = build(lambda key: GroupConfig.rate(1, max_queued=1, overflow=UnboundedWait()))
    tasks = [submit(controller, bench, str(n)) for n in range(20)]
    await settle()

    assert depth(controller) == (1, 1, 18)
    bench.release_all()
    assert len(await asyncio.gather(*tasks)) == 20
    await controller.aclose()


# QA-007: cancelling while waiting for a place removes the request for good.
# QA-009: a cancelled queued item never runs.
async def test_cancelled_waiting_and_queued_callers_never_run(recorder: EventRecorder) -> None:
    bench = Bench()
    controller = build(lambda key: GroupConfig.rate(1, max_queued=1, overflow=Wait(max_waiting=2)))
    controller.subscribe(recorder)
    tasks = [submit(controller, bench, name) for name in ("a", "b", "c", "d")]
    await settle()

    tasks[2].cancel()  # waiting
    tasks[1].cancel()  # queued
    await settle()
    bench.release_all()

    assert await tasks[0] == "a"
    assert await tasks[3] == "d"
    assert bench.started == ["a", "d"]
    assert tasks[1].cancelled() and tasks[2].cancelled()
    assert sorted((e.job_id, e.outcome) for e in recorder.of_type(JobFinished)) == [
        ("a", "succeeded"),
        ("b", "cancelled"),
        ("c", "cancelled"),
        ("d", "succeeded"),
    ]
    await controller.aclose()


# QA-008: an expired queue-wait timeout removes the item; it never runs.
# QA-013: an expired pre-admission timeout fails the submission before entry.
# QA-014: an expired execution timeout cancels the running function.
# QA-015: each stage fires only in its own window.
async def test_the_three_timeouts_are_independent(clock: ManualClock) -> None:
    bench = Bench()
    controller = build(
        lambda key: GroupConfig.rate(
            1,
            max_queued=1,
            overflow=Wait(max_waiting=1),
            pre_admission_timeout=1.0,
            queue_wait_timeout=2.0,
            execution_timeout=5.0,
        ),
        clock=clock,
    )
    running, queued, waiting = [submit(controller, bench, n) for n in ("a", "b", "c")]
    await settle()

    await clock.advance(0.999)
    assert not waiting.done()
    await clock.advance(0.001)
    error = waiting.exception()
    assert isinstance(error, TimedOutError) and error.stage == "pre-admission"
    assert not queued.done()

    await clock.advance(0.999)
    assert not queued.done()
    await clock.advance(0.001)
    error = queued.exception()
    assert isinstance(error, TimedOutError) and error.stage == "queue-wait"
    assert not running.done()

    await clock.advance(2.999)
    assert not running.done()
    await clock.advance(0.001)
    error = running.exception()
    assert isinstance(error, TimedOutError) and error.stage == "execution"
    assert bench.cancelled == ["a"]
    assert bench.started == ["a"]
    await controller.aclose()


# QA-012: every admitted item reaches exactly one terminal outcome.
async def test_every_admitted_job_ends_exactly_once(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    controller = build(
        lambda key: GroupConfig.rate(1, max_queued=8, queue_wait_timeout=3.0), clock=clock
    )
    controller.subscribe(recorder)
    tasks = [submit(controller, bench, name) for name in ("ok", "cancel", "expire", "late")]
    await settle()
    tasks[1].cancel()
    await clock.advance(3.0)
    bench.release_all()
    await asyncio.gather(*tasks, return_exceptions=True)

    ends = sorted((e.job_id, e.outcome) for e in finished(recorder.events))
    assert ends == [
        ("cancel", "cancelled"),
        ("expire", "timed-out"),
        ("late", "timed-out"),
        ("ok", "succeeded"),
    ]
    await controller.aclose()


# QA-016: a submission after shutdown began is refused.
async def test_a_submission_after_close_is_refused(recorder: EventRecorder) -> None:
    configure_calls: list[str] = []

    def configure(key: str) -> GroupConfig:
        configure_calls.append(key)
        return GroupConfig.rate(1, max_queued=1)

    controller = build(configure)
    controller.subscribe(recorder)
    await controller.aclose()
    selected: list[str] = []

    def select() -> str:
        selected.append("called")
        return "acme"

    handle = controller.wrap(noop, group_by=select)

    with pytest.raises(ControllerClosedError):
        await controller.run(noop, group="acme")
    with pytest.raises(ControllerClosedError):
        await handle()

    assert configure_calls == []
    assert selected == []  # no user code after shutdown began
    assert [(e.reason, e.group) for e in recorder.of_type(JobRejected)] == [
        ("controller-closed", "acme"),
        ("controller-closed", None),
    ]
    assert controller.snapshot().totals.rejected == 2


# QA-017: a timeout and the start becoming ready together resolve the job exactly once.
async def test_a_timeout_racing_the_start_resolves_once(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    controller = build(
        lambda key: GroupConfig.rate(1, max_queued=1, queue_wait_timeout=1.0), clock=clock
    )
    controller.subscribe(recorder)
    running = submit(controller, bench, "a")
    queued = submit(controller, bench, "b")
    await settle()
    clock_task = asyncio.create_task(clock.advance(1.0))
    bench.release_all()
    await clock_task
    await asyncio.gather(running, queued, return_exceptions=True)

    assert [e.job_id for e in finished(recorder.events)].count("b") == 1
    await controller.aclose()


# QA-021 (as amended by D-248): cancelling a caller cancels its running job; the slot
# stays held until the work has really ended.
async def test_cancelling_a_running_caller_cancels_the_job() -> None:
    bench = Bench()
    controller = build(rate(1))
    first = spawn(controller.run(bench.stubborn, "a", group="acme"))
    second = submit(controller, bench, "b")
    await settle()

    first.cancel()
    await settle()

    assert first.cancelled()
    assert bench.cancelled == ["a"]
    assert depth(controller) == (1, 1, 0)
    assert bench.started == ["a"]
    bench.release("a", "b")
    assert await second == "b"
    await controller.aclose()


# QA-023: with no execution timeout, running work is never timed out.
async def test_there_is_no_default_execution_timeout(clock: ManualClock) -> None:
    bench = Bench()
    controller = build(clock=clock)
    task = submit(controller, bench, "a")
    await settle()

    await clock.advance(10_000_000)

    assert not task.done()
    bench.release_all()
    assert await task == "a"
    await controller.aclose()
