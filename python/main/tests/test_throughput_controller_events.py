"""Events, snapshots, error values and job identity on a ThroughputController."""

import asyncio
import dataclasses
from typing import Any

import pytest
from _core_helpers import Bench, clean_loop, finished, spawn  # noqa: F401
from _throughput_controller_helpers import Starts, assert_nothing_left

import limitful
from limitful import (
    ControllerClosedError,
    CreditsSpent,
    DeadlineUnreachableError,
    Err,
    InvalidJobOptionsError,
    JobCancelledError,
    JobFinished,
    JobInfo,
    JobQueued,
    JobRejected,
    JobStarted,
    LimitfulEvent,
    ManualQuota,
    Ok,
    QueueFullError,
    SlidingWindow,
    StateChanged,
    TaskFailedError,
    ThroughputController,
    ThroughputControllerSnapshot,
    TimedOutError,
    TokenBucket,
    capture,
    current_job,
)
from limitful.testing import EventRecorder, ManualClock, settle


def _one_per(clock: ManualClock, **options: Any) -> ThroughputController:
    return ThroughputController(1, 10.0, strategy=SlidingWindow(), clock=clock, **options)


# OB-001: each event fires on its occurrence with its payload, the spend right after
# the start.
async def test_events_carry_their_payloads(clock: ManualClock, recorder: EventRecorder) -> None:
    starts = Starts(clock)
    controller = ThroughputController(
        5, 10.0, strategy=SlidingWindow(), max_queued=1, clock=clock, name="vendor"
    )
    controller.subscribe(recorder)
    await controller.run(starts.job, "a", id="a", cost=4)
    queued = spawn(controller.run(starts.job, "b", id="b", cost=2))
    await settle()
    with pytest.raises(QueueFullError):
        await controller.run(starts.job, "c", id="c")
    await clock.advance(10)
    await queued
    await controller.aclose()
    assert recorder.events == [
        JobStarted("vendor", 0.0, "a", "job", None, 0.0),
        CreditsSpent("vendor", 0.0, "a", 4, 1),
        JobFinished("vendor", 0.0, "a", "job", None, "succeeded", 0.0, None),
        JobQueued("vendor", 0.0, "b", "job", None, 1),
        JobRejected("vendor", 0.0, "c", "job", None, "queue-full"),
        JobStarted("vendor", 10.0, "b", "job", None, 10.0),
        CreditsSpent("vendor", 10.0, "b", 2, 3),
        JobFinished("vendor", 10.0, "b", "job", None, "succeeded", 0.0, None),
        StateChanged("vendor", 10.0, "running", "draining"),
        StateChanged("vendor", 10.0, "draining", "closed"),
    ]


# `remaining` is what is left after this start, also when several start in one pass.
async def test_remaining_is_read_after_each_spend(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    starts = Starts(clock)
    async with ThroughputController(3, 1.0, strategy=SlidingWindow(), clock=clock) as controller:
        controller.subscribe(recorder)
        tasks = [spawn(controller.run(starts.job, str(n))) for n in range(6)]
        await clock.advance(1)
        await asyncio.gather(*tasks)
    assert [event.remaining for event in recorder.of_type(CreditsSpent)] == [2, 1, 0, 2, 1, 0]


# OB-002: with nobody listening nothing changes. OB-003: a listener that raises is
# isolated, also one that raises on the spend.
async def test_a_throwing_listener_changes_nothing(
    clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> None:
    def explode(event: LimitfulEvent) -> None:
        raise RuntimeError(type(event).__name__)

    starts = Starts(clock)
    async with _one_per(clock) as controller:
        await controller.run(starts.job, "silent")
        with controller.subscribe(explode):
            loud = spawn(controller.run(starts.job, "loud"))
            await clock.advance(10)
            assert await loud == "loud"
    assert "CreditsSpent" in [str(context["exception"]) for context in loop_errors]
    loop_errors.clear()
    assert starts.times == [0.0, 10.0]


# OB-004: the snapshot agrees with what happened.
# OB-005: a held snapshot does not change.
# JO-027: a saturated controller reports queued, in-flight and waiting work.
async def test_snapshots_are_frozen_and_consistent(clock: ManualClock) -> None:
    bench = Bench()
    async with ThroughputController(
        4,
        10.0,
        strategy=TokenBucket(capacity=4),
        quota=ManualQuota(capacity=10, initial_credits=10),
        clock=clock,
        name="vendor",
    ) as controller:
        empty = controller.snapshot()
        tasks = [spawn(controller.run(bench.job, str(n), cost=2)) for n in range(3)]
        await settle()
        busy = controller.snapshot()
        assert isinstance(busy, ThroughputControllerSnapshot)
        assert (busy.name, busy.state, busy.max_queued) == ("vendor", "running", 1024)
        assert (busy.in_flight, busy.queued, busy.waiting_for_queue) == (2, 1, 0)
        assert (busy.limit, busy.per, busy.effective_limit) == (4, 10.0, 4)
        assert busy.strategy == TokenBucket(capacity=4)
        assert (busy.available_credits, busy.next_eligible_in) == (0, 2.5)
        assert busy.quota is not None and (busy.quota.balance, busy.quota.capacity) == (6, 10)
        assert (busy.quota.next_boundary_in, busy.generation) == (None, 0)
        assert (busy.totals.accepted, busy.totals.started) == (3, 2)
        assert (busy.synchronization.mode, busy.synchronization.local_share) == ("local", 4)
        assert (empty.in_flight, empty.available_credits, empty.next_eligible_in) == (0, 4, 0.0)
        with pytest.raises(dataclasses.FrozenInstanceError):
            busy.limit = 5  # type: ignore[misc]  # the point of the test
        bench.release_all()
        await clock.advance(10)
        await asyncio.gather(*tasks)
        assert (busy.in_flight, busy.totals.started) == (2, 2)


# OB-006: an event hands out no mutable internal state.
async def test_events_are_frozen(clock: ManualClock, recorder: EventRecorder) -> None:
    starts = Starts(clock)
    async with _one_per(clock) as controller:
        controller.subscribe(recorder)
        await controller.run(starts.job, "a")
    for event in recorder.events:
        with pytest.raises(dataclasses.FrozenInstanceError):
            event.source = "other"  # type: ignore[misc]  # the point of the test


# OB-008: every job that will never run is announced.
async def test_every_non_execution_is_announced(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    starts = Starts(clock)
    controller = _one_per(clock, queue_wait_timeout=5)
    controller.subscribe(recorder)
    tasks = [spawn(controller.run(starts.job, str(n), id=str(n))) for n in range(3)]
    await settle()
    tasks[1].cancel()
    await clock.advance(5)
    shut = spawn(controller.run(starts.job, "shut", id="shut"))
    await settle()
    await controller.aclose(mode="cancel-pending")
    await asyncio.gather(*tasks, shut, return_exceptions=True)
    outcomes = {event.job_id: event.outcome for event in finished(recorder.events)}
    assert outcomes == {"0": "succeeded", "1": "cancelled", "2": "timed-out", "shut": "cancelled"}


# TC-020: user functions and listeners run outside the scheduler and may read the
# controller while it is emitting.
async def test_listeners_and_jobs_may_read_the_controller(clock: ManualClock) -> None:
    seen: list[tuple[str, int, bool, float | None]] = []
    async with ThroughputController(2, 1.0, strategy=SlidingWindow(), clock=clock) as controller:

        def look(source: str) -> None:
            estimate = controller.estimated_start_at()
            seen.append(
                (
                    source,
                    controller.snapshot().available_credits,
                    controller.can_start_now(),
                    None if estimate is None else estimate.at,
                )
            )

        async def job() -> None:
            look("job")

        controller.subscribe(lambda event: look(type(event).__name__))
        await controller.run(job)
    assert seen[:3] == [
        ("JobStarted", 1, True, 0.0),
        ("CreditsSpent", 1, True, 0.0),
        ("job", 1, True, 0.0),
    ]


# ER-001: expected outcomes have a value form.
# ER-002: raising is what a plain await does, and unwrapping is explicit.
# ER-003: each outcome is its own class.
# ER-004: a failure of the function is a task-failed error inside capture.
# ER-005: it keeps the original as its cause.
async def test_outcomes_are_values_on_request(clock: ManualClock) -> None:
    starts = Starts(clock)

    async def fail() -> str:
        raise KeyError("downstream")

    async with _one_per(clock, max_queued=1) as controller:
        assert await capture(controller.run(starts.job, "ok")) == Ok("ok")
        queued = spawn(controller.run(starts.job, "queued"))
        await settle()
        results = [
            await capture(controller.run(starts.job, "x")),
            await capture(controller.run(starts.job, "x", cost=0)),
            await capture(controller.run(starts.job, "x", deadline=1)),
        ]
        closing = asyncio.create_task(controller.aclose(mode="cancel-pending"))
        results.append(await capture(queued))
        await closing
        results.append(await capture(controller.run(starts.job, "x")))
    errors = [type(result.error) for result in results if isinstance(result, Err)]
    assert errors == [
        QueueFullError,
        InvalidJobOptionsError,
        DeadlineUnreachableError,
        JobCancelledError,
        ControllerClosedError,
    ]

    async with _one_per(clock, execution_timeout=1) as controller:
        failed = await capture(controller.run(fail))
        assert isinstance(failed, Err) and isinstance(failed.error, TaskFailedError)
        assert isinstance(failed.error.cause, KeyError)
        with pytest.raises(KeyError):
            failed.unwrap()
    async with _one_per(clock, execution_timeout=1) as controller:
        slow = asyncio.create_task(capture(controller.run(asyncio.Event().wait)))
        await clock.advance(1)
        timed_out = await slow
        assert isinstance(timed_out, Err) and isinstance(timed_out.error, TimedOutError)


# JO-001: a submission with no options needs nothing.
# JO-003: a supplied id is carried and may repeat. JO-004: an absent one is generated.
async def test_identity_follows_the_job(clock: ManualClock, recorder: EventRecorder) -> None:
    seen: list[JobInfo | None] = []

    async def note(*args: object) -> tuple[object, ...]:
        seen.append(current_job())
        return args

    async with ThroughputController(9, 1.0, strategy=SlidingWindow(), clock=clock) as controller:
        controller.subscribe(recorder)
        assert await controller.run(note, 1, "two") == (1, "two")
        await controller.run(note, id="order-1")
        await controller.run(note, id="order-1")
    ids = [event.job_id for event in recorder.of_type(CreditsSpent)]
    assert ids[1:] == ["order-1", "order-1"] and ids[0] not in ("", "order-1")
    assert seen[1] == JobInfo("order-1", controller.name, "note", None)


# JO-002: every option may be given alone.
@pytest.mark.parametrize(
    "options", [{}, {"id": "only"}, {"priority": -3}, {"deadline": 2}, {"cost": 2}]
)
async def test_each_option_may_be_given_alone(options: dict[str, Any], clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(2, 1.0, strategy=SlidingWindow(), clock=clock) as controller:
        assert await controller.run(starts.job, "a", **options) == "a"


async def test_wrap_keeps_the_name_and_costs_one(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    async with ThroughputController(2, 1.0, strategy=SlidingWindow(), clock=clock) as controller:
        controller.subscribe(recorder)

        @controller.wrap(name="sum")
        async def add(left: int, right: int) -> int:
            return left + right

        plain = controller.wrap(add)
        assert await add(1, right=2) == 3
        with pytest.raises(TypeError, match="coroutine object"):
            await controller.run(add(1, 2))  # type: ignore[arg-type]  # the mistake under test
        with pytest.raises(TypeError, match="unexpected keyword 'right'"):
            await controller.run(add, 1, right=2)  # type: ignore[call-arg, arg-type]  # likewise
        tasks = asyncio.create_task(plain(2, 2))
        await clock.advance(1)
        assert await tasks == 4
    assert {event.task_name for event in recorder.of_type(JobStarted)} == {"sum", "add"}
    assert {event.cost for event in recorder.of_type(CreditsSpent)} == {1}


# JO-010: equal priority is served in order. JO-011: ordinary work keeps a turn.
async def test_urgent_work_does_not_starve_the_rest(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with ThroughputController(1, 1.0, strategy=SlidingWindow(), clock=clock) as controller:
        await controller.run(starts.job, "first")
        tasks = [spawn(controller.run(starts.job, "old"))]
        tasks += [spawn(controller.run(starts.job, f"u{n}", priority=1)) for n in range(10)]
        await clock.advance(20)
        await asyncio.gather(*tasks)
    assert starts.names[1:8] == ["u0", "u1", "u2", "u3", "u4", "u5", "old"]


# JO-012: priority never makes cancellation less final.
async def test_a_cancelled_urgent_job_stays_cancelled(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with _one_per(clock) as controller:
        await controller.run(starts.job, "first")
        urgent = spawn(controller.run(starts.job, "urgent", priority=1000))
        await settle()
        urgent.cancel()
        await clock.advance(100)
        assert starts.names == ["first"]
        assert_nothing_left(controller, clock)


# JO-021: every submission has one outcome. JO-022: an unawaited one is scheduled alike.
async def test_an_unawaited_submission_is_scheduled_like_any_other(clock: ManualClock) -> None:
    starts = Starts(clock)
    async with _one_per(clock, max_queued=1) as controller:
        forgotten = [spawn(controller.run(starts.job, n)) for n in ("a", "b")]
        await settle()
        with pytest.raises(QueueFullError):
            await controller.run(starts.job, "c")
        await clock.advance(10)
    assert [task.result() for task in forgotten] == ["a", "b"]


def test_the_public_names_are_exported() -> None:
    for name in ("ThroughputController", "ThroughputControllerSnapshot"):
        assert name in limitful.__all__
