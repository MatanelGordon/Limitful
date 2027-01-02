"""Drain, cancel-pending, the grace period and closing from inside."""

import asyncio
import sys
from typing import Any

import pytest
from _core_helpers import Bench, clean_loop, finished, spawn  # noqa: F401
from _dynamic_helpers import TTL, build, noop, rate

from limitful import (
    ControllerClosedError,
    DynamicGroupController,
    GroupConfig,
    GroupCreated,
    GroupEvicted,
    JobCancelledError,
    JobRejected,
    LimitfulEvent,
    StateChanged,
    Wait,
)
from limitful.testing import EventRecorder, ManualClock, settle


def states(recorder: EventRecorder) -> list[str]:
    return [event.current for event in recorder.of_type(StateChanged)]


def run_in(
    controller: DynamicGroupController, bench: Bench, name: str, *, stubborn: bool = False
) -> "asyncio.Task[str]":
    work = bench.stubborn if stubborn else bench.job
    return spawn(controller.run(work, name, group=name[0]))


async def stage_of(task: "asyncio.Task[str]") -> str:
    with pytest.raises(JobCancelledError) as info:
        await task
    return info.value.stage


# LC-001: drain completes every queued job, then returns.
# LC-005, LC-006 (as amended by D-248): aclose returns only after every job has ended,
# and a drain with no period cancels nothing.
# DGC-023: every live child is disposed, and aclose returns only then.
async def test_drain_runs_everything_and_disposes_every_group(clock: ManualClock) -> None:
    bench = Bench()
    controller = build(rate(1), clock=clock)
    tasks = [run_in(controller, bench, n) for n in ("a1", "a2", "b1", "b2")]
    await settle()
    closing = asyncio.create_task(controller.aclose())
    await clock.advance(1000 * TTL)
    assert controller.snapshot().active_groups == 2
    bench.release("a1", "a2", "b1")
    await settle()
    assert not closing.done()
    bench.release("b2")
    await closing

    assert await asyncio.gather(*tasks) == ["a1", "a2", "b1", "b2"]
    assert bench.cancelled == []
    snapshot = controller.snapshot()
    assert (snapshot.active_groups, snapshot.evictions) == (0, 0)
    assert (snapshot.totals.accepted, snapshot.totals.succeeded) == (4, 4)
    assert controller.group_snapshot("a") is None
    assert clock.pending_timers == 0


# LC-002: cancel-pending fails the queued jobs. LC-003 (as amended by D-248): running
# jobs are cancelled, at once with no period.
async def test_cancel_pending_cancels_queued_and_running_in_every_group(
    recorder: EventRecorder,
) -> None:
    bench = Bench()
    controller = build(rate(1))
    controller.subscribe(recorder)
    running = [run_in(controller, bench, n, stubborn=True) for n in ("a1", "b1")]
    queued = [run_in(controller, bench, n) for n in ("a2", "b2")]
    await settle()
    closing = asyncio.create_task(controller.aclose(mode="cancel-pending"))
    await settle()

    assert [await stage_of(t) for t in running] == ["executing", "executing"]
    assert [await stage_of(t) for t in queued] == ["queued", "queued"]
    assert not closing.done()
    bench.release("a1")
    await settle()
    assert not closing.done()  # one group is still unwinding
    bench.release("b1")
    await closing
    assert [e.outcome for e in finished(recorder.events)] == ["cancelled"] * 4
    assert controller.snapshot().totals.cancelled == 4
    assert controller.snapshot().active_groups == 0


# LC-004, DGC-022: both modes refuse new submissions and new groups at once.
@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
async def test_nothing_new_is_accepted_once_shutdown_began(
    mode: str, recorder: EventRecorder
) -> None:
    bench = Bench()
    controller = build(rate(1))
    held = run_in(controller, bench, "a1")
    await settle()
    controller.subscribe(recorder)
    closing = asyncio.create_task(controller.aclose(mode=mode))  # type: ignore[arg-type]  # parametrized
    await settle()

    for key in ("a", "new"):
        with pytest.raises(ControllerClosedError):
            await controller.run(noop, group=key)
        assert not controller.can_start_now(key)
        assert controller.estimated_start_at(key) is None

    assert recorder.of_type(GroupCreated) == []
    assert [e.reason for e in recorder.of_type(JobRejected)] == ["controller-closed"] * 2
    bench.release("a1")
    await closing
    await asyncio.gather(held, return_exceptions=True)


async def test_shutdown_turns_the_waiting_callers_away() -> None:
    bench = Bench()
    controller = build(lambda key: GroupConfig.rate(1, max_queued=1, overflow=Wait(max_waiting=4)))
    held = [run_in(controller, bench, n) for n in ("a1", "a2", "a3")]
    await settle()
    closing = asyncio.create_task(controller.aclose())
    await settle()

    assert isinstance(held[2].exception(), ControllerClosedError)
    bench.release_all()
    await closing
    assert await asyncio.gather(*held[:2]) == ["a1", "a2"]


# LC-010: cancel-pending during a drain fails the queued jobs and lets running ones end.
# LC-011: a later drain restores nothing.
async def test_a_drain_escalates_to_cancel_pending_and_never_back(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    controller = build(rate(1), clock=clock, graceful_shutdown_period=100.0)
    running = run_in(controller, bench, "a1")
    queued = run_in(controller, bench, "a2")
    await settle()
    controller.subscribe(recorder)
    first = asyncio.create_task(controller.aclose())
    await settle()
    second = asyncio.create_task(controller.aclose(mode="cancel-pending"))
    await settle()
    third = asyncio.create_task(controller.aclose())
    await settle()

    assert await stage_of(queued) == "queued"
    assert not running.done()
    bench.release("a1")
    await asyncio.gather(first, second, third)
    assert await running == "a1"
    assert [e.current for e in recorder.of_type(StateChanged)] == [
        "draining",
        "cancelling",
        "closed",
    ]
    assert clock.pending_timers == 0


@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
async def test_the_grace_period_covers_every_group(
    mode: str, clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    controller = build(rate(1), clock=clock, graceful_shutdown_period=5.0)
    controller.subscribe(recorder)
    running = [run_in(controller, bench, n) for n in ("a1", "b1")]
    queued = run_in(controller, bench, "a2")
    await settle()
    closing = asyncio.create_task(controller.aclose(mode=mode))  # type: ignore[arg-type]  # parametrized
    await clock.advance(4.999)
    assert not any(t.done() for t in running)
    await clock.advance(0.001)

    assert [await stage_of(t) for t in running] == ["executing", "executing"]
    assert await stage_of(queued) == "queued"
    await closing
    assert states(recorder)[-1] == "closed"
    assert clock.pending_timers == 0


async def test_closing_cancels_the_expiry_timer(clock: ManualClock) -> None:
    controller = build(clock=clock)
    await controller.run(noop, group="acme")
    assert clock.pending_timers == 1

    await controller.aclose()

    assert clock.pending_timers == 0
    await clock.advance(10 * TTL)
    assert controller.snapshot().evictions == 0


async def test_the_context_manager_drains_on_exit(recorder: EventRecorder) -> None:
    bench = Bench()
    async with build() as controller:
        controller.subscribe(recorder)
        task = run_in(controller, bench, "a1")
        await settle()
        bench.release_all()
    assert await task == "a1"
    assert states(recorder) == ["draining", "closed"]
    with pytest.raises(ControllerClosedError):
        async with controller:
            pass


async def test_closing_a_controller_that_was_never_used(recorder: EventRecorder) -> None:
    controller = build()
    controller.subscribe(recorder)
    await controller.aclose()
    await controller.aclose(mode="cancel-pending")
    assert states(recorder) == ["draining", "closed"]


async def test_configure_group_may_ask_for_a_shutdown(recorder: EventRecorder) -> None:
    closers: list[asyncio.Task[None]] = []

    def configure(key: str) -> GroupConfig:
        closers.append(asyncio.get_running_loop().create_task(controller.aclose()))
        return GroupConfig.rate(1, max_queued=1)

    controller = build(configure)
    controller.subscribe(recorder)

    # The shutdown starts at the next turn of the loop, after this submission.
    assert await controller.run(noop, group="acme") == "done"
    await closers[0]
    assert states(recorder) == ["draining", "closed"]


async def test_a_group_listener_may_ask_for_a_shutdown() -> None:
    closers: list[asyncio.Task[None]] = []
    controller = build()

    def close(event: LimitfulEvent) -> None:
        if isinstance(event, GroupCreated | GroupEvicted) and not closers:
            closers.append(asyncio.get_running_loop().create_task(controller.aclose()))

    controller.subscribe(close)
    assert await controller.run(noop, group="acme") == "done"
    await closers[0]


eager = pytest.mark.skipif(sys.version_info < (3, 12), reason="eager task factory is 3.12+")


@eager
@pytest.mark.parametrize("where", ["configure", "group-created", "job-started", "job-body"])
async def test_a_shutdown_that_runs_in_the_middle_of_a_submission(
    where: str, recorder: EventRecorder
) -> None:
    """An eager task factory runs `aclose` inside the submission itself."""
    loop = asyncio.get_running_loop()
    loop.set_task_factory(asyncio.eager_task_factory)  # type: ignore[attr-defined]  # 3.12+
    closers: list[asyncio.Task[None]] = []

    def close() -> None:
        if not closers:
            closers.append(loop.create_task(controller.aclose()))

    def configure(key: str) -> GroupConfig:
        if where == "configure":
            close()
        return GroupConfig.rate(1, max_queued=1)

    async def work() -> str:
        if where == "job-body":
            close()
        return "done"

    def listen(event: LimitfulEvent) -> None:
        if (where, type(event).__name__) in (
            ("group-created", "GroupCreated"),
            ("job-started", "JobStarted"),
        ):
            close()

    controller = build(configure)
    controller.subscribe(listen)
    controller.subscribe(recorder)
    try:
        if where in ("configure", "group-created"):
            with pytest.raises(ControllerClosedError):
                await controller.run(work, group="acme")
            assert [e.reason for e in recorder.of_type(JobRejected)] == ["controller-closed"]
            assert controller.snapshot().totals.rejected == 1
        else:
            assert await controller.run(work, group="acme") == "done"
        await closers[0]
        assert states(recorder)[-1] == "closed"
        assert controller.snapshot().active_groups == 0
        inner: Any = controller
        assert inner._dispatcher._members == {}  # every child was closed
    finally:
        loop.set_task_factory(None)


@eager
async def test_jobs_that_finish_inside_their_submission_are_still_evicted(
    clock: ManualClock,
) -> None:
    loop = asyncio.get_running_loop()
    loop.set_task_factory(asyncio.eager_task_factory)  # type: ignore[attr-defined]  # 3.12+
    try:
        controller = build(clock=clock)
        assert await controller.run(noop, group="acme") == "done"
        await clock.advance(TTL)
        assert controller.snapshot().active_groups == 0
        assert controller.snapshot().totals.succeeded == 1
        await controller.aclose()
    finally:
        loop.set_task_factory(None)
