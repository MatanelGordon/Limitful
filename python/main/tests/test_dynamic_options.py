"""The shared controller and error contracts, through a dynamic group controller."""

import asyncio

import pytest
from _core_helpers import Bench, clean_loop, finished, spawn  # noqa: F401
from _dynamic_helpers import build, noop, rate

from limitful import (
    ControllerClosedError,
    DynamicGroupController,
    Err,
    GroupCapacityReachedError,
    GroupConfig,
    GroupResolutionError,
    InvalidJobOptionsError,
    JobCancelledError,
    JobQueued,
    JobStarted,
    Ok,
    QueueFullError,
    TaskFailedError,
    TimedOutError,
    Wait,
    WaitingRoomFullError,
    capture,
)
from limitful.testing import EventRecorder, ManualClock, settle


def started(recorder: EventRecorder) -> list[str]:
    return [event.job_id for event in recorder.of_type(JobStarted)]


def submit(
    controller: DynamicGroupController, bench: Bench, name: str, *, priority: int = 0
) -> "asyncio.Task[str]":
    return spawn(controller.run(bench.job, name, group="acme", id=name, priority=priority))


# JO-001: submission works with no options. JO-002: each option is independent.
# JO-004: an absent id is generated and correlates the events of one job.
async def test_options_are_optional_and_ids_are_generated(recorder: EventRecorder) -> None:
    controller = build()
    controller.subscribe(recorder)
    assert await controller.run(noop, group="a") == "done"
    assert await controller.run(noop, group="a", id="mine") == "done"
    assert await controller.run(noop, group="a", priority=3) == "done"
    assert await controller.run(noop, group="a", deadline=1.0) == "done"

    ids = started(recorder)
    assert ids[1] == "mine"
    assert len(set(ids)) == 4 and all(ids)
    assert [e.job_id for e in finished(recorder.events)] == ids
    await controller.aclose()


# JO-003: a supplied id appears in events and is not a deduplication key.
async def test_a_repeated_id_is_not_deduplicated(recorder: EventRecorder) -> None:
    bench = Bench()
    controller = build(rate(1))
    controller.subscribe(recorder)
    tasks = [spawn(controller.run(bench.job, str(n), group="a", id="same")) for n in range(3)]
    await settle()
    bench.release_all()

    assert await asyncio.gather(*tasks) == ["0", "1", "2"]
    assert started(recorder) == ["same"] * 3
    await controller.aclose()


# JO-005: options are read once, at submission.
async def test_options_are_read_once_at_submission(recorder: EventRecorder) -> None:
    bench = Bench()
    controller = build(rate(1))
    controller.subscribe(recorder)
    first = submit(controller, bench, "a")
    options = {"priority": 5}
    low = submit(controller, bench, "low")
    high = spawn(controller.run(bench.job, "high", group="acme", id="high", **options))
    await settle()
    options["priority"] = -5
    bench.release_all()

    await asyncio.gather(first, low, high)
    assert started(recorder) == ["a", "high", "low"]
    await controller.aclose()


# JO-008: a rate group rejects a cost instead of ignoring it.
async def test_a_cost_is_refused_by_submission_and_query() -> None:
    controller = build()
    await controller.run(noop, group="a")

    with pytest.raises(InvalidJobOptionsError):
        await controller.run(noop, group="a", cost=2)
    with pytest.raises(InvalidJobOptionsError):
        controller.can_start_now("a", cost=2)
    with pytest.raises(InvalidJobOptionsError):
        controller.estimated_start_at("a", cost=2)
    # An unknown group has no kind yet: a query may not configure it to find out.
    assert controller.can_start_now("unseen", cost=2)
    assert controller.snapshot().active_groups == 1
    await controller.aclose()


# JO-009: priority changes the order only, never the limit. JO-010: FIFO within a band.
# JO-012: priority does not make cancellation non-terminal.
async def test_priority_orders_the_queue_within_the_limit(recorder: EventRecorder) -> None:
    bench = Bench()
    controller = build(rate(1))
    controller.subscribe(recorder)
    running = submit(controller, bench, "a")
    waiting = [submit(controller, bench, n) for n in ("low1", "low2")]
    urgent = [submit(controller, bench, n, priority=9) for n in ("high1", "high2", "gone")]
    await settle()
    assert started(recorder) == ["a"]

    urgent[2].cancel()
    await settle()
    bench.release_all()
    await asyncio.gather(running, *waiting, *urgent, return_exceptions=True)

    assert started(recorder) == ["a", "high1", "high2", "low1", "low2"]
    assert bench.peak == 1
    await controller.aclose()


# JO-011: a steady stream of urgent work does not starve the rest.
async def test_low_priority_work_is_not_starved(recorder: EventRecorder) -> None:
    bench = Bench()
    controller = build(lambda key: GroupConfig.rate(1, max_queued=100))
    controller.subscribe(recorder)
    tasks = [submit(controller, bench, "a"), submit(controller, bench, "patient")]
    tasks += [submit(controller, bench, f"u{n}", priority=9) for n in range(30)]
    await settle()
    bench.release_all()
    await asyncio.gather(*tasks)

    assert started(recorder).index("patient") <= 8
    await controller.aclose()


# JO-013: true when capacity is free, false when saturated.
# JO-014: it reserves nothing. JO-015: it neither blocks nor changes anything.
async def test_can_start_now_asks_without_reserving(recorder: EventRecorder) -> None:
    configured: list[str] = []

    def configure(key: str) -> GroupConfig:
        configured.append(key)
        return GroupConfig.rate(1, max_queued=2)

    bench = Bench()
    controller = build(configure, max_active_groups=2, global_concurrency=2)
    controller.subscribe(recorder)
    assert controller.can_start_now("a") and controller.can_start_now("a")
    assert configured == [] and recorder.events == []

    a = spawn(controller.run(bench.job, "a", group="a"))
    await settle()
    assert not controller.can_start_now("a")  # the group is full
    assert controller.can_start_now("b")
    b = spawn(controller.run(bench.job, "b", group="b"))
    await settle()
    assert not controller.can_start_now("c")  # the cap and the ceiling are full
    bench.release("b")
    await b
    assert controller.can_start_now("b")
    assert not controller.can_start_now("c")  # "b" is idle but not yet evictable
    before = controller.snapshot()
    controller.can_start_now("b")
    assert controller.snapshot() == before
    assert configured == ["a", "b"]
    bench.release_all()
    await a
    await controller.aclose()


async def test_the_global_ceiling_is_part_of_the_answer() -> None:
    bench = Bench()
    controller = build(rate(5), global_concurrency=1)
    held = spawn(controller.run(bench.job, "a", group="a"))
    await settle()

    assert not controller.can_start_now("a")
    assert not controller.can_start_now("unseen")
    bench.release_all()
    await held
    assert controller.can_start_now("unseen")
    await controller.aclose()


async def test_an_unusable_group_name_in_a_query_is_reported() -> None:
    controller = build()

    with pytest.raises(GroupResolutionError):
        controller.can_start_now("")
    with pytest.raises(TypeError):
        controller.group_snapshot(7)  # type: ignore[arg-type]  # untyped callers
    await controller.aclose()


# JO-017: a rate group gives no estimate, never a made-up number.
# JO-019: it does not reject on a guess; the deadline expires in the queue.
# JO-020: an expired job never starts.
async def test_a_rate_group_never_guesses_a_start_time(clock: ManualClock) -> None:
    bench = Bench()
    controller = build(clock=clock)
    assert controller.estimated_start_at("acme") is None
    running = spawn(controller.run(bench.job, "a", group="acme"))
    await settle()
    assert controller.estimated_start_at("acme") is None

    late = spawn(controller.run(bench.job, "b", group="acme", deadline=2.0))
    await clock.advance(1.999)
    assert not late.done()
    await clock.advance(0.002)
    assert isinstance(late.exception(), TimedOutError)
    bench.release_all()
    await running
    assert bench.started == ["a"]
    await controller.aclose()


# JO-021: every submission yields exactly one terminal outcome, refusals included.
# JO-022: fire and forget is the same path as an awaited call.
async def test_fire_and_forget_uses_the_same_path(recorder: EventRecorder) -> None:
    bench = Bench()
    controller = build(rate(1, max_queued=1), max_active_groups=1)
    controller.subscribe(recorder)
    background = [
        spawn(controller.run(bench.job, n, group=g, id=n))
        for n, g in (("a", "x"), ("b", "x"), ("c", "x"), ("d", "y"))
    ]
    await settle()
    bench.release_all()
    await controller.aclose()

    assert [e.job_id for e in finished(recorder.events)] == ["a", "b"]
    assert [type(t.exception()) for t in background] == [
        type(None),
        type(None),
        QueueFullError,
        GroupCapacityReachedError,
    ]


# JO-027: a snapshot shows queue depth, in-flight and waiting counts.
# JO-028: it reserves nothing.
async def test_a_group_snapshot_shows_saturation() -> None:
    bench = Bench()
    controller = build(lambda key: GroupConfig.rate(1, max_queued=1, overflow=Wait(max_waiting=2)))
    tasks = [spawn(controller.run(bench.job, str(n), group="a")) for n in range(3)]
    await settle()

    first = controller.group_snapshot("a")
    assert first is not None
    assert (first.in_flight, first.queued, first.waiting_for_queue) == (1, 1, 1)
    assert controller.group_snapshot("a") == first
    bench.release_all()
    await asyncio.gather(*tasks)
    await controller.aclose()


# ER-001 (as amended by D-247): Python raises by default.
# ER-002 (as amended by D-247): `capture` is the opt-in value form.
# ER-004, ER-005: a job failure is wrapped, with the original as the cause.
async def test_a_job_failure_raises_and_can_be_captured_as_a_value() -> None:
    failure = LookupError("no such order")

    async def broken() -> None:
        raise failure

    controller = build()
    with pytest.raises(LookupError) as info:
        await controller.run(broken, group="a")
    assert info.value is failure

    outcome = await capture(controller.run(broken, group="a"))
    assert isinstance(outcome, Err)
    assert isinstance(outcome.error, TaskFailedError)
    assert outcome.error.cause is failure
    assert outcome.error.source == "tenants"
    assert await capture(controller.run(noop, group="a")) == Ok("done")
    await controller.aclose()


# ER-003: each expected outcome is its own library error.
async def test_every_library_outcome_is_distinct(clock: ManualClock) -> None:
    bench = Bench()
    limits = {"a": Wait(max_waiting=1)}

    def configure(key: str) -> GroupConfig:
        if key == "broken":
            raise RuntimeError("no policy")
        if key in limits:
            return GroupConfig.rate(1, max_queued=1, overflow=limits[key])
        return GroupConfig.rate(1, max_queued=1, execution_timeout=1.0)

    controller = build(configure, clock=clock, max_active_groups=2)
    full = [spawn(controller.run(bench.job, str(n), group="a")) for n in range(3)]
    await settle()
    waiting = await capture(controller.run(noop, group="a"))
    resolution = await capture(controller.run(noop, group="broken"))
    timed = spawn(controller.run(bench.job, "t", group="t"))
    await settle()
    at_cap = await capture(controller.run(noop, group="z"))
    invalid = await capture(controller.run(noop, group="a", cost=0))
    await clock.advance(1.0)
    closing = asyncio.create_task(controller.aclose(mode="cancel-pending"))
    await settle()
    closed = await capture(controller.run(noop, group="a"))
    await closing
    ends = await asyncio.gather(*full, timed, return_exceptions=True)

    errors = [o.error for o in (waiting, resolution, at_cap, invalid, closed) if isinstance(o, Err)]
    assert [type(e) for e in errors] == [
        WaitingRoomFullError,
        GroupResolutionError,
        GroupCapacityReachedError,
        InvalidJobOptionsError,
        ControllerClosedError,
    ]
    assert [type(e) for e in ends] == [
        JobCancelledError,
        JobCancelledError,
        ControllerClosedError,
        TimedOutError,
    ]
    assert all(e.source == "tenants" for e in errors)


async def test_a_queued_job_reports_its_group(recorder: EventRecorder) -> None:
    bench = Bench()
    controller = build(rate(1))
    controller.subscribe(recorder)
    tasks = [submit(controller, bench, n) for n in ("a", "b")]
    await settle()
    bench.release_all()
    await asyncio.gather(*tasks)

    (queued,) = recorder.of_type(JobQueued)
    assert (queued.group, queued.job_id, queued.queue_depth) == ("acme", "b", 1)
    await controller.aclose()
