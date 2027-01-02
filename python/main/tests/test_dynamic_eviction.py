"""Idle expiry: what may be evicted, when, and what eviction takes with it."""

import asyncio
import gc
import weakref
from typing import Any

import pytest
from _core_helpers import Bench, clean_loop, spawn  # noqa: F401
from _dynamic_helpers import TTL, Configured, LateClock, build, noop, rate

from limitful import (
    DynamicGroupController,
    GroupCapacityReachedError,
    GroupConfig,
    GroupCreated,
    GroupEvicted,
    JobFinished,
    RateControllerSnapshot,
    TimedOutError,
)
from limitful.testing import EventRecorder, ManualClock, settle


def evicted(recorder: EventRecorder) -> list[str]:
    return [event.group for event in recorder.of_type(GroupEvicted)]


# DGC-009: an idle group is evicted when the time to live has passed, not before.
async def test_an_idle_group_is_evicted_exactly_at_the_ttl(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    controller = build(clock=clock)
    controller.subscribe(recorder)
    await controller.run(noop, group="acme")

    await clock.advance(TTL - 0.001)
    assert controller.snapshot().active_groups == 1
    await clock.advance(0.001)

    assert evicted(recorder) == ["acme"]
    assert recorder.of_type(GroupEvicted)[0].idle_for == TTL
    assert controller.snapshot().active_groups == 0
    assert controller.snapshot().evictions == 1
    assert clock.pending_timers == 0
    await controller.aclose()


async def test_each_group_expires_on_its_own_schedule(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    controller = build(clock=clock)
    controller.subscribe(recorder)
    await controller.run(noop, group="a")
    await clock.advance(3)
    await controller.run(noop, group="b")
    await clock.advance(3)
    await controller.run(noop, group="a")  # use restarts the time

    await clock.advance(TTL - 3)
    assert evicted(recorder) == ["b"]
    await clock.advance(3)
    assert evicted(recorder) == ["b", "a"]
    assert clock.pending_timers == 0
    await controller.aclose()


async def test_there_is_only_one_expiry_timer(clock: ManualClock) -> None:
    controller = build(clock=clock, max_active_groups=100)
    for n in range(50):
        await controller.run(noop, group=f"g{n}")
        await clock.advance(0.01)

    assert clock.pending_timers == 1
    await clock.advance(TTL)
    assert controller.snapshot().active_groups == 0
    assert clock.pending_timers == 0
    await controller.aclose()


# DGC-010: a group with queued work is never evicted, however long it waits.
# DGC-011: a group with work in flight is never evicted.
async def test_a_group_with_queued_or_running_work_is_never_evicted(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    controller = build(rate(1), clock=clock)
    controller.subscribe(recorder)
    first = spawn(controller.run(bench.job, "a", group="acme"))
    second = spawn(controller.run(bench.job, "b", group="acme"))
    await settle()

    await clock.advance(1000 * TTL)
    assert evicted(recorder) == []
    bench.release("a")
    await settle()
    await clock.advance(1000 * TTL)  # "b" was queued, now runs
    assert evicted(recorder) == []

    bench.release("b")
    await asyncio.gather(first, second)
    await clock.advance(TTL - 0.001)
    assert evicted(recorder) == []  # idle only since the last job ended
    await clock.advance(0.001)
    assert evicted(recorder) == ["acme"]
    await controller.aclose()


async def test_a_job_in_the_waiting_room_keeps_its_group(clock: ManualClock) -> None:
    from limitful import Wait

    bench = Bench()
    controller = build(
        lambda key: GroupConfig.rate(1, max_queued=1, overflow=Wait(max_waiting=1)),
        clock=clock,
    )
    tasks = [spawn(controller.run(bench.job, n, group="acme")) for n in ("a", "b", "c")]
    await settle()

    await clock.advance(100 * TTL)
    snapshot = controller.group_snapshot("acme")
    assert snapshot is not None and snapshot.waiting_for_queue == 1

    bench.release_all()
    assert await asyncio.gather(*tasks) == ["a", "b", "c"]
    await controller.aclose()


# D-122 with D-248: the caller is answered at the timeout, but the work still runs.
async def test_work_still_unwinding_keeps_its_group(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    configure = Configured(lambda key: GroupConfig.rate(1, max_queued=1, execution_timeout=1.0))
    controller = build(configure, clock=clock, max_active_groups=1)
    controller.subscribe(recorder)
    task = spawn(controller.run(bench.stubborn, "a", group="acme"))
    await settle()
    await clock.advance(1.0)
    assert isinstance(task.exception(), TimedOutError)

    await clock.advance(100 * TTL)
    assert evicted(recorder) == []
    assert bench.running == 1

    bench.release("a")
    await settle()
    await clock.advance(TTL)
    assert evicted(recorder) == ["acme"]
    assert await controller.run(noop, group="next") == "done"
    await controller.aclose()


async def test_a_timed_out_job_lets_its_group_expire_and_frees_the_place(
    clock: ManualClock,
) -> None:
    bench = Bench()
    controller = build(
        lambda key: GroupConfig.rate(1, max_queued=1, execution_timeout=1.0),
        clock=clock,
        max_active_groups=1,
    )
    task = spawn(controller.run(bench.job, "forever", group="acme"))
    await settle()
    await clock.advance(1.0)
    assert isinstance(task.exception(), TimedOutError)
    assert bench.running == 0  # the work ended with its cancellation, at t = 1

    await clock.advance(TTL - 0.001)
    with pytest.raises(GroupCapacityReachedError):
        await controller.run(noop, group="second")
    await clock.advance(0.001)
    assert controller.snapshot().active_groups == 0
    assert await controller.run(noop, group="second") == "done"
    await controller.aclose()


async def test_a_queue_wait_timeout_lets_its_group_expire(clock: ManualClock) -> None:
    bench = Bench()
    controller = build(
        lambda key: GroupConfig.rate(1, max_queued=1, queue_wait_timeout=1.0), clock=clock
    )
    running = spawn(controller.run(bench.job, "a", group="acme"))
    queued = spawn(controller.run(bench.job, "b", group="acme"))
    await settle()
    await clock.advance(1.0)
    assert isinstance(queued.exception(), TimedOutError)
    bench.release("a")
    await running

    await clock.advance(TTL)
    assert controller.snapshot().active_groups == 0
    await controller.aclose()


# DGC-012: a submission for an evictable group revives it rather than racing its eviction.
async def test_a_submission_before_a_late_expiry_timer_revives_the_group(
    recorder: EventRecorder,
) -> None:
    clock = LateClock()
    configure = Configured()
    controller = DynamicGroupController(
        configure_group=configure, idle_time_to_live=TTL, max_active_groups=2, clock=clock
    )
    controller.subscribe(recorder)
    await controller.run(noop, group="acme")
    clock.time = 5 * TTL  # evictable, and the timer has not fired

    assert await controller.run(noop, group="acme") == "done"

    assert configure.keys == ["acme"]
    assert evicted(recorder) == []
    await controller.aclose()


# DGC-016: expired groups are swept before a newcomer is refused.
async def test_expired_groups_are_swept_before_a_refusal(recorder: EventRecorder) -> None:
    clock = LateClock()
    controller = DynamicGroupController(
        configure_group=rate(), idle_time_to_live=TTL, max_active_groups=1, clock=clock
    )
    controller.subscribe(recorder)
    await controller.run(noop, group="old")
    clock.time = TTL

    assert controller.can_start_now("new")
    assert await controller.run(noop, group="new") == "done"

    assert evicted(recorder) == ["old"]
    await controller.aclose()


# DGC-013: eviction disposes the child: it leaves the dispatcher and is collected.
async def test_eviction_disposes_the_child_and_keeps_its_counts(clock: ManualClock) -> None:
    controller = build(clock=clock)
    await controller.run(noop, group="acme")
    await controller.run(noop, group="acme")
    inner: Any = controller
    (scheduler,) = [child.scheduler for _, child in inner._table.children()]
    dropped = weakref.ref(scheduler)
    del scheduler

    await clock.advance(TTL)
    await settle()
    gc.collect()

    assert dropped() is None
    assert controller.group_snapshot("acme") is None
    totals = controller.snapshot().totals
    assert (totals.accepted, totals.started, totals.succeeded) == (2, 2, 2)
    await controller.aclose()


# DGC-034: configure_group runs once per creation, and an evicted group is configured again.
async def test_a_returning_group_is_configured_again(clock: ManualClock) -> None:
    limits = iter([1, 3])
    configure = Configured(lambda key: GroupConfig.rate(next(limits), max_queued=8))
    controller = build(configure, clock=clock)
    await controller.run(noop, group="acme")
    first = controller.group_snapshot("acme")
    await clock.advance(TTL)

    await controller.run(noop, group="acme")
    second = controller.group_snapshot("acme")

    assert configure.keys == ["acme", "acme"]
    assert isinstance(first, RateControllerSnapshot)
    assert isinstance(second, RateControllerSnapshot)
    assert (first.concurrency, second.concurrency) == (1, 3)
    assert second.totals.succeeded == 1  # a returning group starts afresh
    await controller.aclose()


async def test_an_eviction_listener_may_bring_the_group_back(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    controller = build(clock=clock)
    controller.subscribe(recorder)
    again: list[asyncio.Task[str]] = []

    def revive(event: object) -> None:
        if isinstance(event, GroupEvicted) and not again:
            again.append(spawn(controller.run(noop, group=event.group)))

    controller.subscribe(revive)
    await controller.run(noop, group="acme")
    await clock.advance(TTL)

    assert await again[0] == "done"
    assert len(recorder.of_type(GroupCreated)) == 2
    assert controller.snapshot().active_groups == 1
    await clock.advance(TTL)
    assert controller.snapshot().active_groups == 0
    await controller.aclose()


async def test_a_listener_cannot_have_a_group_evicted_under_its_job(
    clock: ManualClock,
) -> None:
    controller = build(clock=clock, max_active_groups=1)
    refused: list[asyncio.Task[str]] = []

    def crowd(event: object) -> None:
        if isinstance(event, JobFinished) and not refused:
            refused.append(spawn(controller.run(noop, group="crowd")))

    controller.subscribe(crowd)
    await controller.run(noop, group="acme")
    await settle()

    assert controller.group_snapshot("acme") is not None
    assert refused[0].exception() is not None
    await controller.aclose()
