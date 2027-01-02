"""Events of a dynamic group controller."""

import asyncio
import dataclasses

import pytest
from _core_helpers import Bench, clean_loop, spawn  # noqa: F401
from _dynamic_helpers import TTL, build, noop, rate

from limitful import (
    GroupCapacityReachedError,
    GroupConfig,
    GroupCreated,
    GroupEvicted,
    JobFinished,
    JobQueued,
    JobRejected,
    JobStarted,
    LimitfulEvent,
    StateChanged,
    TimedOutError,
)
from limitful.testing import EventRecorder, ManualClock, settle


# OB-001: each event fires on its occurrence, with its payload.
async def test_one_job_reports_its_whole_life(clock: ManualClock, recorder: EventRecorder) -> None:
    controller = build(clock=clock)
    controller.subscribe(recorder)

    await controller.run(noop, group="acme", id="j1")
    await clock.advance(TTL)
    await controller.aclose()

    assert [type(e) for e in recorder.events] == [
        GroupCreated,
        JobStarted,
        JobFinished,
        GroupEvicted,
        StateChanged,
        StateChanged,
    ]
    assert all(e.source == "tenants" for e in recorder.events)
    (done,) = recorder.of_type(JobFinished)
    assert (done.job_id, done.group, done.task_name, done.outcome) == (
        "j1",
        "acme",
        "noop",
        "succeeded",
    )


# OB-002: with no listener nothing changes.
# OB-003: a raising listener breaks nothing; it is reported to the loop.
async def test_a_raising_listener_changes_nothing(
    clock: ManualClock, loop_errors: list[dict[str, object]]
) -> None:
    def broken(event: LimitfulEvent) -> None:
        raise RuntimeError("listener bug")

    controller = build(clock=clock, max_active_groups=1)
    controller.subscribe(broken)

    assert await controller.run(noop, group="a") == "done"
    with pytest.raises(GroupCapacityReachedError):
        await controller.run(noop, group="b")
    await clock.advance(TTL)
    assert controller.snapshot().active_groups == 0
    assert await controller.run(noop, group="b") == "done"
    await controller.aclose()

    assert loop_errors
    assert all(isinstance(c.get("exception"), RuntimeError) for c in loop_errors)
    loop_errors.clear()


# OB-006: payloads are frozen values.
async def test_events_are_immutable(recorder: EventRecorder) -> None:
    controller = build()
    controller.subscribe(recorder)
    await controller.run(noop, group="a")
    await controller.aclose()

    for event in recorder.events:
        with pytest.raises(dataclasses.FrozenInstanceError):
            event.source = "other"  # type: ignore[misc]  # frozen


# OB-008: every announced non-execution is observable.
async def test_every_non_execution_is_announced(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    controller = build(
        lambda key: GroupConfig.rate(1, max_queued=3, queue_wait_timeout=1.0),
        clock=clock,
    )
    controller.subscribe(recorder)
    running = spawn(controller.run(bench.job, "r", group="a", id="r", deadline=0))
    cancelled, expired = [
        spawn(controller.run(bench.job, n, group="a", id=n)) for n in ("cancelled", "expired")
    ]
    await settle()
    cancelled.cancel()
    await settle()
    await clock.advance(1.0)
    assert isinstance(expired.exception(), TimedOutError)
    shutdown = spawn(controller.run(bench.job, "shutdown", group="a", id="shutdown"))
    await settle()
    await controller.aclose(mode="cancel-pending")
    await asyncio.gather(running, cancelled, shutdown, return_exceptions=True)

    outcomes = {e.job_id: e.outcome for e in recorder.of_type(JobFinished)}
    assert outcomes == {
        "cancelled": "cancelled",
        "expired": "timed-out",
        "shutdown": "cancelled",
        "r": "cancelled",
    }
    assert [e.job_id for e in recorder.of_type(JobQueued)] == ["cancelled", "expired", "shutdown"]
    assert recorder.of_type(JobRejected) == []


async def test_a_subscription_can_end(recorder: EventRecorder) -> None:
    controller = build(rate(1))
    with controller.subscribe(recorder):
        await controller.run(noop, group="a")
    seen = len(recorder.events)
    await controller.run(noop, group="b")

    assert seen and len(recorder.events) == seen
    await controller.aclose()
