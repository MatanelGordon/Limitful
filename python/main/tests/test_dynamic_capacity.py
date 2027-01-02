"""The group cap, the global ceiling, snapshots and group events."""

import asyncio
import dataclasses

import pytest
from _core_helpers import Bench, clean_loop, spawn  # noqa: F401
from _dynamic_helpers import TTL, Configured, build, noop, rate

from limitful import (
    DynamicSnapshot,
    GroupCapacityReached,
    GroupCapacityReachedError,
    GroupConfig,
    GroupCreated,
    GroupEvicted,
    JobRejected,
    LimitfulEvent,
    QueueFullError,
    RateControllerSnapshot,
)
from limitful.testing import EventRecorder, ManualClock, settle


# DGC-014: at the cap the newcomer is rejected and no live group goes.
async def test_the_newcomer_is_rejected_at_the_cap(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    configure = Configured()
    controller = build(configure, clock=clock, max_active_groups=2)
    controller.subscribe(recorder)
    busy = spawn(controller.run(bench.job, "a", group="busy"))
    await settle()
    await controller.run(noop, group="idle")
    await clock.advance(TTL - 0.001)  # idle, but not for the whole time to live

    with pytest.raises(GroupCapacityReachedError) as info:
        await controller.run(noop, group="sk-newcomer")

    assert info.value.source == "tenants"
    assert "sk-newcomer" not in str(info.value) and "sk-newcomer" not in repr(info.value)
    assert configure.keys == ["busy", "idle"]
    assert controller.group_snapshot("busy") is not None
    assert controller.group_snapshot("idle") is not None
    assert recorder.of_type(GroupEvicted) == []
    refusal = [e for e in recorder.events if isinstance(e, (GroupCapacityReached, JobRejected))]
    assert [type(e) for e in refusal] == [GroupCapacityReached, JobRejected]
    rejected = recorder.of_type(JobRejected)[0]
    assert (rejected.reason, rejected.group) == ("group-capacity-reached", "sk-newcomer")
    assert controller.snapshot().refusals == 1
    assert controller.snapshot().totals.rejected == 1

    await clock.advance(0.001)
    assert await controller.run(noop, group="sk-newcomer") == "done"
    bench.release_all()
    await busy
    await controller.aclose()


# DGC-015: "too many groups" is not "this group's queue is full".
async def test_the_cap_and_a_full_queue_are_different_errors(recorder: EventRecorder) -> None:
    bench = Bench()
    controller = build(rate(1, max_queued=1), max_active_groups=1)
    controller.subscribe(recorder)
    held = [spawn(controller.run(bench.job, n, group="acme")) for n in ("a", "b")]
    await settle()

    with pytest.raises(QueueFullError):
        await controller.run(noop, group="acme")
    with pytest.raises(GroupCapacityReachedError):
        await controller.run(noop, group="other")

    assert [e.reason for e in recorder.of_type(JobRejected)] == [
        "queue-full",
        "group-capacity-reached",
    ]
    assert not issubclass(GroupCapacityReachedError, QueueFullError)
    assert controller.snapshot().totals.rejected == 2
    bench.release_all()
    await asyncio.gather(*held)
    await controller.aclose()


# DGC-017: the count never passes the cap under concurrent new groups.
async def test_concurrent_newcomers_never_pass_the_cap() -> None:
    bench = Bench()
    controller = build(max_active_groups=5)
    counts: list[int] = []
    controller.subscribe(
        lambda event: (
            counts.append(controller.snapshot().active_groups)
            if isinstance(event, GroupCreated)
            else None
        )
    )
    tasks = [spawn(controller.run(bench.job, str(n), group=f"g{n}")) for n in range(50)]
    await settle()

    assert max(counts) == 5
    assert controller.snapshot().active_groups == 5
    assert controller.snapshot().refusals == 45
    assert controller.snapshot().high_water_mark == 5
    bench.release_all()
    results = await asyncio.gather(*tasks, return_exceptions=True)
    assert sum(isinstance(r, GroupCapacityReachedError) for r in results) == 45
    await controller.aclose()


# DGC-018: the global ceiling caps the total, and the longest waiting goes first.
async def test_the_global_ceiling_caps_all_groups_together() -> None:
    bench = Bench()
    controller = build(rate(2), max_active_groups=10, global_concurrency=3)
    order = ["a1", "a2", "b1", "c1", "a3", "b2", "c2"]
    tasks = [spawn(controller.run(bench.job, n, group=n[0])) for n in order]
    await settle()

    assert bench.started == ["a1", "a2", "b1"]
    bench.release("b1")
    await settle()
    assert bench.started[-1] == "c1"
    bench.release("c1")
    await settle()
    # "a3" waited longest, but its own group is full, so the next oldest goes.
    assert bench.started[-1] == "b2"
    bench.release("a1")
    await settle()
    assert bench.started[-1] == "a3"
    bench.release_all()
    await asyncio.gather(*tasks)
    assert bench.peak == 3
    await controller.aclose()


async def test_the_global_ceiling_survives_eviction(clock: ManualClock) -> None:
    bench = Bench()
    controller = build(rate(5), clock=clock, global_concurrency=1)
    for round_ in range(3):
        task = spawn(controller.run(bench.job, f"r{round_}", group="a"))
        await settle()
        bench.release(f"r{round_}")
        await task
        await clock.advance(TTL)
        assert controller.snapshot().active_groups == 0
    assert controller.can_start_now("a")
    await controller.aclose()


# DGC-019 (rate groups only; the throughput half waits for throughput groups).
async def test_the_exposure_is_the_ceiling_or_the_sum_of_the_group_limits(
    clock: ManualClock,
) -> None:
    limits = {"a": 4, "b": 8}
    configure = lambda key: GroupConfig.rate(limits[key], max_queued=1)  # noqa: E731
    open_ended = build(configure, clock=clock)
    capped = build(configure, clock=clock, global_concurrency=200)
    assert (open_ended.snapshot().aggregate_exposure, capped.snapshot().aggregate_exposure) == (
        0,
        200,
    )
    for key in limits:
        await open_ended.run(noop, group=key)
        await capped.run(noop, group=key)

    assert open_ended.snapshot().aggregate_exposure == 12
    assert capped.snapshot().aggregate_exposure == 200
    await clock.advance(TTL)
    assert open_ended.snapshot().aggregate_exposure == 0
    await open_ended.aclose()
    await capped.aclose()


# DGC-020: active groups, group kinds, high-water mark, evictions and refusals.
# OB-004, OB-005: the snapshot matches what happened and does not change later.
async def test_the_snapshot_counts_groups_evictions_and_refusals(clock: ManualClock) -> None:
    controller = build(clock=clock, max_active_groups=2)
    empty = controller.snapshot()
    await controller.run(noop, group="a")
    await controller.run(noop, group="b")
    with pytest.raises(GroupCapacityReachedError):
        await controller.run(noop, group="c")
    held = controller.snapshot()
    await clock.advance(TTL)
    await controller.run(noop, group="c")
    later = controller.snapshot()

    assert isinstance(held, DynamicSnapshot)
    assert (held.active_groups, held.rate_groups, held.throughput_groups) == (2, 2, 0)
    assert (held.high_water_mark, held.evictions, held.refusals) == (2, 0, 1)
    assert (later.active_groups, later.high_water_mark, later.evictions) == (1, 2, 2)
    assert (empty.active_groups, empty.totals.accepted) == (0, 0)
    assert (held.totals.accepted, held.totals.succeeded, held.totals.rejected) == (2, 2, 1)
    assert (later.totals.accepted, later.totals.succeeded, later.totals.rejected) == (3, 3, 1)
    with pytest.raises(dataclasses.FrozenInstanceError):
        held.active_groups = 0  # type: ignore[misc]  # frozen
    await controller.aclose()


async def test_the_totals_include_work_that_is_still_live() -> None:
    bench = Bench()
    controller = build(rate(1))
    await controller.run(noop, group="a")
    tasks = [spawn(controller.run(bench.job, n, group="a")) for n in ("x", "y")]
    await settle()

    totals = controller.snapshot().totals
    assert (totals.accepted, totals.started, totals.succeeded) == (3, 2, 1)
    bench.release_all()
    await asyncio.gather(*tasks)
    totals = controller.snapshot().totals
    assert (totals.accepted, totals.started, totals.succeeded) == (3, 3, 3)
    await controller.aclose()


async def test_the_group_snapshot_describes_one_child() -> None:
    bench = Bench()
    controller = build(rate(1, max_queued=4))
    assert controller.group_snapshot("acme") is None
    tasks = [spawn(controller.run(bench.job, n, group="acme")) for n in ("a", "b", "c")]
    await settle()

    snapshot = controller.group_snapshot("acme")
    assert isinstance(snapshot, RateControllerSnapshot)
    assert (snapshot.name, snapshot.state) == ("tenants", "running")
    assert (snapshot.in_flight, snapshot.queued, snapshot.waiting_for_queue) == (1, 2, 0)
    assert (snapshot.concurrency, snapshot.effective_concurrency, snapshot.max_queued) == (1, 1, 4)
    assert (snapshot.synchronization.mode, snapshot.synchronization.local_share) == ("local", 1)
    assert snapshot.totals.accepted == 3
    bench.release_all()
    await asyncio.gather(*tasks)
    assert snapshot.in_flight == 1  # a held value
    await controller.aclose()


# DGC-021: each group event fires once per occurrence.
async def test_group_events_fire_once_each(clock: ManualClock, recorder: EventRecorder) -> None:
    controller = build(clock=clock, max_active_groups=1)
    controller.subscribe(recorder)
    await controller.run(noop, group="a")
    await controller.run(noop, group="a")
    with pytest.raises(GroupCapacityReachedError):
        await controller.run(noop, group="b")
    await clock.advance(5 * TTL)

    def seen(kind: type[LimitfulEvent]) -> int:
        return len(recorder.of_type(kind))

    assert (seen(GroupCreated), seen(GroupCapacityReached), seen(GroupEvicted)) == (1, 1, 1)
    created = recorder.of_type(GroupCreated)[0]
    assert (created.source, created.group, created.active_groups) == ("tenants", "a", 1)
    refused = recorder.of_type(GroupCapacityReached)[0]
    assert (refused.group, refused.active_groups) == ("b", 1)
    gone = recorder.of_type(GroupEvicted)[0]
    assert (gone.group, gone.active_groups, gone.occurred_at) == ("a", 0, TTL)
    await controller.aclose()
    assert seen(GroupEvicted) == 1  # shutdown disposal is not an eviction
