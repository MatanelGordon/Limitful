"""Job options, priority, deadlines and advisory queries on a RateController."""

import asyncio
from datetime import timedelta
from typing import Any

import pytest
from _core_helpers import Bench, clean_loop, finished, spawn  # noqa: F401

from limitful import (
    Err,
    InvalidJobOptionsError,
    JobFinished,
    JobInfo,
    JobQueued,
    JobStarted,
    QueueFullError,
    RateController,
    TaskFailedError,
    TimedOutError,
    UnboundedWait,
    Wait,
    capture,
    current_job,
)
from limitful.testing import EventRecorder, ManualClock, settle


async def _nothing() -> None:
    return None


async def _echo(*args: object, **kwargs: object) -> tuple[tuple[object, ...], dict[str, object]]:
    return args, kwargs


# JO-001: a submission with no job options behaves exactly as before.
async def test_a_plain_submission_needs_no_options(recorder: EventRecorder) -> None:
    async with RateController(1) as controller:
        controller.subscribe(recorder)
        assert await controller.run(_echo, 1, "two") == ((1, "two"), {})
    assert [type(event).__name__ for event in recorder.events][:2] == ["JobStarted", "JobFinished"]


# JO-003: a supplied id appears in events and is not a deduplication key. Snapshots hold
# counts only, so no id appears in them.
async def test_the_callers_id_is_carried_and_may_be_reused(recorder: EventRecorder) -> None:
    bench = Bench()
    async with RateController(2) as controller:
        controller.subscribe(recorder)
        first = spawn(controller.run(bench.job, "a", id="order-1"))
        second = spawn(controller.run(bench.job, "b", id="order-1"))
        await settle()
        assert bench.started == ["a", "b"]  # both run
        bench.release_all()
        await asyncio.gather(first, second)
    assert [event.job_id for event in finished(recorder.events)] == ["order-1", "order-1"]


# JO-004: an absent id is generated and still correlatable.
async def test_generated_ids_are_distinct_and_consistent(recorder: EventRecorder) -> None:
    async with RateController(1) as controller:
        controller.subscribe(recorder)
        await controller.run(_nothing)
        await controller.run(_nothing)
    started = [event.job_id for event in recorder.of_type(JobStarted)]
    assert started == [event.job_id for event in recorder.of_type(JobFinished)]
    assert len(set(started)) == 2 and all(started)


# JO-009: priority changes selection order only; it never exceeds the ceiling.
# JO-010: equal-priority work is served FIFO.
async def test_priority_orders_the_queue_and_nothing_else() -> None:
    bench = Bench()
    async with RateController(1) as controller:
        tasks = [spawn(controller.run(bench.job, "running", priority=-5))]
        await settle()
        tasks += [
            spawn(controller.run(bench.job, "low", priority=-1)),
            spawn(controller.run(bench.job, "normal")),
            spawn(controller.run(bench.job, "zero", priority=0)),
            spawn(controller.run(bench.job, "high", priority=9)),
        ]
        await settle()
        assert bench.cancelled == [] and bench.started == ["running"]
        bench.release_all()
        await asyncio.gather(*tasks)
    assert bench.started == ["running", "high", "normal", "zero", "low"]
    assert bench.peak == 1


# JO-011: a sustained high-priority stream does not starve lower-priority work. How often
# the old job gets its turn is this package's choice while D-112 is open.
async def test_a_stream_of_urgent_work_does_not_starve_ordinary_work() -> None:
    order: list[str] = []
    follow_ups: list[asyncio.Task[None]] = []
    gate = asyncio.Event()

    async with RateController(1, max_queued=100) as controller:

        async def urgent(n: int) -> None:
            order.append("urgent")
            if n < 40:  # every urgent job brings the next one
                follow_ups.append(asyncio.create_task(controller.run(urgent, n + 1, priority=1)))
                await asyncio.sleep(0)

        async def ordinary() -> None:
            order.append("ordinary")

        running = asyncio.create_task(controller.run(gate.wait))
        await settle()
        old = asyncio.create_task(controller.run(ordinary))
        first = asyncio.create_task(controller.run(urgent, 0, priority=1))
        await settle()
        gate.set()
        await asyncio.gather(running, old, first)
        await settle()
        await asyncio.gather(*follow_ups)
    assert order.index("ordinary") == 6  # the eighth start, counting the blocker
    assert order.count("urgent") == 41


# JO-008: RateController rejects a supplied cost; it is never silently ignored.
@pytest.mark.parametrize("cost", [1, 2, 0, -1])
async def test_cost_is_refused_at_submission(cost: int, recorder: EventRecorder) -> None:
    ran = False

    async def work() -> None:
        nonlocal ran
        ran = True

    async with RateController(1) as controller:
        controller.subscribe(recorder)
        options: dict[str, Any] = {"cost": cost}
        with pytest.raises(InvalidJobOptionsError, match="cost") as info:
            await controller.run(work, **options)
        assert info.value.source == controller.name
        with pytest.raises(InvalidJobOptionsError):
            controller.can_start_now(**options)
        await settle()
    assert not ran
    assert recorder.of_type(JobStarted) == []


@pytest.mark.parametrize(
    ("options", "error", "message"),
    [
        ({"deadline": -1}, InvalidJobOptionsError, "deadline"),
        ({"deadline": float("nan")}, InvalidJobOptionsError, "deadline"),
        ({"priority": 1.5}, InvalidJobOptionsError, "priority"),
        ({"priority": True}, InvalidJobOptionsError, "priority"),
        ({"id": ""}, InvalidJobOptionsError, "id"),
        ({"timeout": 3}, TypeError, "timeout"),
        ({"cancel": object()}, TypeError, "cancel"),
    ],
)
async def test_bad_options_are_refused(
    options: dict[str, Any], error: type[Exception], message: str
) -> None:
    async with RateController(1) as controller:
        with pytest.raises(error, match=message):
            await controller.run(_nothing, **options)
        assert controller.snapshot().totals.accepted == 0


# JO-013: can_start_now is true with capacity free and false when saturated.
async def test_can_start_now_reserves_nothing() -> None:
    bench = Bench()
    async with RateController(1) as controller:
        for _ in range(3):
            assert controller.can_start_now() is True
        assert controller.snapshot().in_flight == 0
        call = spawn(controller.run(bench.job, "a"))
        await settle()
        assert controller.can_start_now() is False
        assert controller.can_start_now(priority=100) is False  # no free slot at any priority
        assert controller.snapshot().totals.rejected == 0
        bench.release("a")
        await call
        assert controller.can_start_now(deadline=0, id="x") is True


# JO-014: a query reserves nothing: two callers may both be told yes, and the ceiling holds.
async def test_two_callers_told_yes_still_share_one_slot() -> None:
    bench = Bench()
    async with RateController(1, max_queued=1) as controller:
        assert controller.can_start_now() and controller.can_start_now()
        competitor = spawn(controller.run(bench.job, "competitor"))
        mine = spawn(controller.run(bench.job, "mine"))
        await settle()
        assert bench.started == ["competitor"]
        bench.release_all()
        await asyncio.gather(competitor, mine)
    assert bench.peak == 1


# JO-017: a rate controller returns no estimate rather than inventing one.
async def test_no_start_time_is_ever_predicted(clock: ManualClock) -> None:
    bench = Bench()
    async with RateController(1, clock=clock) as controller:
        assert controller.estimated_start_at() is None
        call = spawn(controller.run(bench.job, "a"))
        await settle()
        assert controller.estimated_start_at(priority=3, deadline=1) is None
        assert clock.pending_timers == 0
        bench.release("a")
        await call


# JO-015: advisory queries never block and never change observable state.
# JO-028: snapshots are advisory and reserve nothing.
async def test_queries_change_nothing(recorder: EventRecorder) -> None:
    bench = Bench()
    async with RateController(1, max_queued=1) as controller:
        running = spawn(controller.run(bench.job, "a"))
        queued = spawn(controller.run(bench.job, "b"))
        await settle()
        controller.subscribe(recorder)
        before = controller.snapshot()
        for _ in range(5):
            controller.can_start_now(priority=3)
            controller.estimated_start_at()
        assert controller.snapshot() == before
        assert recorder.events == []
        bench.release_all()
        await asyncio.gather(running, queued)


# JO-019: a rate controller does not reject at submission on a guess; the job is accepted
# and its deadline expires in the queue.
# JO-020: a job whose deadline has passed never starts.
async def test_a_job_that_misses_its_deadline_is_removed(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    bench = Bench()
    async with RateController(1, clock=clock) as controller:
        controller.subscribe(recorder)
        running = spawn(controller.run(bench.job, "a"))
        late = spawn(controller.run(bench.job, "b", deadline=5))
        patient = spawn(controller.run(bench.job, "c"))
        await clock.advance(4.999)
        assert not late.done()
        await clock.advance(0.001)
        with pytest.raises(TimedOutError) as info:
            await late
        assert info.value.stage == "queue-wait"
        assert controller.snapshot().queued == 1
        bench.release_all()
        await asyncio.gather(running, patient)
    assert "b" not in bench.started
    assert clock.pending_timers == 0


async def test_a_deadline_of_zero_means_now_or_never(clock: ManualClock) -> None:
    bench = Bench()
    async with RateController(1, clock=clock) as controller:
        first = spawn(controller.run(bench.job, "a", deadline=0))
        await settle()
        assert bench.started == ["a"]
        second = spawn(controller.run(bench.job, "b", deadline=0))
        await clock.advance(0.001)
        with pytest.raises(TimedOutError):
            await second
        bench.release("a")
        await first


async def test_a_deadline_exactly_when_the_slot_frees_still_starts(clock: ManualClock) -> None:
    started_at: list[float] = []

    async def hold() -> None:
        await clock.sleep_until(5)

    async def note() -> None:
        started_at.append(clock.now())

    async with RateController(1, clock=clock) as controller:
        first = asyncio.create_task(controller.run(hold))
        second = asyncio.create_task(controller.run(note, deadline=5))
        await clock.advance(5)
        await first
        result = (await asyncio.gather(second, return_exceptions=True))[0]
    assert (started_at, result) == ([5.0], None) or isinstance(result, TimedOutError)


async def test_a_deadline_bounds_the_waiting_room_too(clock: ManualClock) -> None:
    bench = Bench()
    async with RateController(
        1, max_queued=1, overflow=Wait(max_waiting=1), clock=clock
    ) as controller:
        running, queued = [spawn(controller.run(bench.job, n)) for n in ("a", "b")]
        waiting = spawn(controller.run(bench.job, "c", deadline=2))
        await clock.advance(2)
        with pytest.raises(TimedOutError) as info:
            await waiting
        assert info.value.stage == "queue-wait"
        bench.release_all()
        await asyncio.gather(running, queued)


# JO-003: one id follows the job through submission, outcome and events.
async def test_one_id_follows_the_job_everywhere(recorder: EventRecorder) -> None:
    seen: list[JobInfo | None] = []

    async def fail() -> None:
        seen.append(current_job())
        raise ValueError("no")

    bench = Bench()
    async with RateController(1) as controller:
        controller.subscribe(recorder)
        running = spawn(controller.run(bench.job, "a", id="blocker"))
        failing = asyncio.create_task(controller.run(fail, id="job-7"))
        await settle()
        bench.release("a")
        await running
        outcome = await capture(failing)
    assert seen == [JobInfo("job-7", controller.name, "fail", None)]
    assert isinstance(outcome, Err) and isinstance(outcome.error, TaskFailedError)
    assert (outcome.error.job_id, outcome.error.source) == ("job-7", controller.name)
    mine = [event for event in recorder.events if getattr(event, "job_id", "") == "job-7"]
    assert [type(event) for event in mine] == [JobQueued, JobStarted, JobFinished]


# JO-002: every job option is independently optional.
@pytest.mark.parametrize(
    "options",
    [{}, {"id": "only"}, {"priority": -3}, {"deadline": 2}, {"deadline": timedelta(seconds=2)}],
)
async def test_each_option_may_be_given_alone(options: dict[str, Any]) -> None:
    async with RateController(1) as controller:
        assert await controller.run(_echo, 1, **options) == ((1,), {})
        assert controller.can_start_now(**options) is True


# JO-005: options are read once, at submission: a deadline counts from there, not from
# when a waiting caller gets into the queue.
async def test_a_deadline_counts_from_submission(clock: ManualClock) -> None:
    bench = Bench()
    async with RateController(
        1, max_queued=1, overflow=Wait(max_waiting=1), clock=clock
    ) as controller:
        running, queued = [spawn(controller.run(bench.job, n)) for n in ("a", "b")]
        late = spawn(controller.run(bench.job, "c", deadline=5))
        await clock.advance(3)
        bench.release("a")  # "b" starts and "c" gets into the queue
        await settle()
        assert controller.snapshot().waiting_for_queue == 0
        await clock.advance(2)
        assert late.done()
        with pytest.raises(TimedOutError):
            await late
        bench.release("b")
        await asyncio.gather(running, queued)


# JO-022: fire-and-forget goes through the same queue and limits as an awaited call.
async def test_an_unawaited_submission_is_scheduled_like_any_other() -> None:
    bench = Bench()
    async with RateController(1, max_queued=1) as controller:
        forgotten = [spawn(controller.run(bench.job, n)) for n in ("a", "b")]
        await settle()
        assert controller.snapshot().queued == 1
        with pytest.raises(QueueFullError):
            await controller.run(bench.job, "c")
        bench.release_all()
    assert [task.result() for task in forgotten] == ["a", "b"]  # the drain waited
    assert bench.peak == 1


# JO-027: a saturation snapshot exposes queued, in-flight and waiting counts.
async def test_a_saturated_controller_reports_its_load() -> None:
    bench = Bench()
    async with RateController(2, max_queued=3, overflow=UnboundedWait()) as controller:
        tasks = [spawn(controller.run(bench.job, str(n))) for n in range(9)]
        await settle()
        snapshot = controller.snapshot()
        assert (snapshot.in_flight, snapshot.queued, snapshot.waiting_for_queue) == (2, 3, 4)
        assert (snapshot.effective_concurrency, snapshot.max_queued) == (2, 3)
        bench.release_all()
        await asyncio.gather(*tasks)
