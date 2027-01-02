"""The engine itself: gates, shared gates, reserve-then-launch, timers and states.

These drive `limitful._scheduler` with made-up gates, so they carry no case ids;
the rows are proved against the real utilities when those exist.
"""

import asyncio
import contextvars
from functools import partial

import pytest
from _core_helpers import (  # noqa: F401
    NO_OPTIONS,
    Bench,
    OnePerPeriod,
    Rig,
    clean_loop,
    finished,
)

from limitful import (
    DeadlineUnreachableError,
    JobCancelledError,
    JobRejected,
    TimedOutError,
)
from limitful._options import ParsedJobOptions, UnboundedWait
from limitful._scheduler import (
    CancelReason,
    ConcurrencyGate,
    Job,
    JobState,
    QueueController,
    QueueSettings,
    TaskExecution,
)
from limitful.testing import ManualClock, settle


async def test_a_time_gate_is_served_by_one_wake_timer(clock: ManualClock) -> None:
    rig = Rig(clock)
    scheduler = rig.scheduler("paced", OnePerPeriod(10))
    starts: list[float] = []

    async def stamp() -> None:
        starts.append(clock.now())

    for _ in range(4):
        rig.submit(scheduler, stamp)
    await settle()
    assert starts == [0.0]
    assert clock.pending_timers == 1  # one, however many jobs wait
    await clock.advance(9.999)
    assert starts == [0.0]
    await clock.advance(20.001)
    assert starts == [0.0, 10.0, 20.0, 30.0]
    await rig.close()
    assert clock.pending_timers == 0


async def test_no_wake_timer_outlives_the_job_it_was_for(clock: ManualClock) -> None:
    rig = Rig(clock)
    scheduler = rig.scheduler("paced", OnePerPeriod(10))
    bench = Bench()
    bench.release_all()
    rig.submit(scheduler, partial(bench.job, "a"))
    rig.submit(scheduler, partial(bench.job, "b"))
    await settle()
    assert clock.pending_timers == 1
    rig.calls[1].cancel()
    await settle()
    assert clock.pending_timers == 0
    await rig.close()


async def test_a_provably_unreachable_deadline_is_refused(clock: ManualClock) -> None:
    rig = Rig(clock)
    scheduler = rig.scheduler("paced", OnePerPeriod(10))
    bench = Bench()
    bench.release_all()
    rig.submit(scheduler, partial(bench.job, "a"))
    rig.submit(scheduler, partial(bench.job, "b"), ParsedJobOptions(deadline=10))
    with pytest.raises(DeadlineUnreachableError) as info:
        rig.submit(scheduler, partial(bench.job, "c"), ParsedJobOptions(id="c", deadline=15))
    assert (info.value.source, info.value.job_id) == ("paced", None)
    (rejected,) = rig.events.of_type(JobRejected)
    assert (rejected.job_id, rejected.reason) == ("c", "deadline-unreachable")
    assert scheduler.queued == 1
    # A higher priority is not behind "b", so the same deadline is reachable for it.
    rig.submit(scheduler, partial(bench.job, "d"), ParsedJobOptions(priority=1, deadline=15))
    await clock.advance(30)
    await rig.close()
    assert "c" not in bench.started
    assert bench.started[:2] == ["a", "d"]
    with pytest.raises(TimedOutError):  # "b" lost its place and then its deadline
        await rig.calls[1]


async def test_a_shared_gate_serves_the_longest_queued_head_across_schedulers(
    clock: ManualClock,
) -> None:
    shared = ConcurrencyGate(1)
    rig = Rig(clock, shared)
    left = rig.scheduler("left", ConcurrencyGate(5))
    right = rig.scheduler("right", ConcurrencyGate(5))
    bench = Bench()
    for scheduler, name in [(left, "l1"), (left, "l2"), (left, "l3"), (right, "r1")]:
        rig.submit(scheduler, partial(bench.job, name))
    await settle()
    assert bench.started == ["l1"]
    for name in ("l1", "l2", "l3", "r1"):
        bench.release(name)
        await settle()
    assert bench.started == ["l1", "l2", "l3", "r1"]  # submission order
    assert bench.peak == 1
    assert shared.in_use == 0
    await rig.close()


async def test_a_full_group_does_not_block_another_behind_a_shared_gate(
    clock: ManualClock,
) -> None:
    rig = Rig(clock, ConcurrencyGate(2))
    left = rig.scheduler("left", ConcurrencyGate(1))
    right = rig.scheduler("right", ConcurrencyGate(2))
    bench = Bench()
    for scheduler, name in [(left, "l1"), (left, "l2"), (right, "r1"), (right, "r2")]:
        rig.submit(scheduler, partial(bench.job, name))
    await settle()
    assert bench.started == ["l1", "r1"]
    bench.release_all()
    await rig.close()
    assert bench.peak == 2
    assert [event.group for event in finished(rig.events.events)].count("left") == 2


async def test_raising_a_limit_pumps_and_lowering_it_interrupts_nothing(
    clock: ManualClock,
) -> None:
    gate = ConcurrencyGate(1)
    rig = Rig(clock)
    scheduler = rig.scheduler("q", gate)
    bench = Bench()
    for name in ("a", "b", "c", "d"):
        rig.submit(scheduler, partial(bench.job, name))
    await settle()
    gate.limit = 3
    rig.dispatcher.pump()
    await settle()
    assert bench.started == ["a", "b", "c"]
    gate.limit = 1
    rig.dispatcher.pump()
    bench.release("a", "b")
    await settle()
    assert bench.cancelled == [] and bench.started == ["a", "b", "c"]
    bench.release("c")
    await settle()
    assert bench.started == ["a", "b", "c", "d"]
    bench.release("d")
    await rig.close()


async def test_releasing_a_slot_twice_is_an_error() -> None:
    with pytest.raises(RuntimeError, match="released twice"):
        ConcurrencyGate(1).release(Rig(ManualClock()).events)  # type: ignore[arg-type]  # the request is ignored


# -- reserve, then launch ------------------------------------------------------------


async def test_a_starter_launches_later(clock: ManualClock) -> None:
    claimed: list[Job] = []
    rig = Rig(clock)
    gate = ConcurrencyGate(1)
    scheduler = rig.scheduler("q", gate, starter=claimed.append)
    bench = Bench()
    job = rig.submit(scheduler, partial(bench.job, "a"))
    await settle()
    assert claimed == [job] and job.state.name == "RESERVED"
    assert (scheduler.queued, scheduler.in_flight, gate.in_use) == (1, 0, 1)
    assert scheduler.launch(job) is True
    assert scheduler.launch(job) is False  # only once
    assert scheduler.unreserve(job) is False
    bench.release_all()
    await rig.close()
    assert bench.started == ["a"]


async def test_unreserve_returns_the_capacity_and_the_place(clock: ManualClock) -> None:
    claimed: list[Job] = []
    rig = Rig(clock)
    gate = ConcurrencyGate(1)
    scheduler = rig.scheduler("q", gate, starter=claimed.append)
    bench = Bench()
    first = rig.submit(scheduler, partial(bench.job, "a"))
    rig.submit(scheduler, partial(bench.job, "b"))
    gate.limit = 0  # the claimer closes its gate before giving the job back
    assert scheduler.unreserve(first) is True
    assert (first.state, gate.in_use, scheduler.queued) == (JobState.QUEUED, 0, 2)
    gate.limit = 1
    rig.dispatcher.pump()
    assert claimed == [first, first]  # it kept its place ahead of "b"
    bench.release_all()
    scheduler.launch(first)
    await settle()
    scheduler.launch(claimed[-1])
    await rig.close()
    assert bench.started == ["a", "b"]


@pytest.mark.parametrize("how", ["caller", "queue-wait", "deadline", "cancel-queued"])
async def test_a_reserved_job_can_still_be_ended(how: str, clock: ManualClock) -> None:
    claimed: list[Job] = []
    left_queue: list[str] = []
    rig = Rig(clock)
    gate = OnePerPeriod(1)
    slot = ConcurrencyGate(1)
    scheduler = rig.scheduler(
        "q",
        gate,
        slot,
        settings=QueueSettings(queue_wait_timeout=5 if how == "queue-wait" else None),
        starter=claimed.append,
    )
    bench = Bench()
    deadline = 5 if how == "deadline" else None
    job = rig.submit(
        scheduler,
        partial(bench.job, "a"),
        ParsedJobOptions(deadline=deadline),
        on_dequeue=lambda: left_queue.append("a"),
    )
    await settle()
    assert job.state.name == "RESERVED"
    if how == "caller":
        rig.calls[0].cancel()
        await settle()
    elif how == "cancel-queued":
        scheduler.cancel_queued()
    else:
        await clock.advance(6)
    assert job.state is JobState.FINISHED
    assert scheduler.launch(job) is False
    assert (gate.cancelled, gate.released, slot.in_use) == (1, 0, 0)  # undone, not released
    assert left_queue == ["a"]
    expected = {
        "caller": asyncio.CancelledError,
        "queue-wait": TimedOutError,
        "deadline": TimedOutError,
        "cancel-queued": JobCancelledError,
    }[how]
    (result,) = await asyncio.gather(*rig.calls, return_exceptions=True)
    assert isinstance(result, expected)
    await rig.close()
    assert bench.started == []
    assert clock.pending_timers == 0


async def test_launch_checks_the_time_again(clock: ManualClock) -> None:
    class NeverWakes(ManualClock):
        """Time passes but no timer fires, as under a stalled event loop."""

        def __init__(self) -> None:
            super().__init__()
            self.time = 0.0

        def now(self) -> float:
            return self.time

        async def sleep_until(self, deadline: float) -> None:
            await asyncio.Event().wait()

    stalled = NeverWakes()
    claimed: list[Job] = []
    rig = Rig(stalled)
    scheduler = rig.scheduler(
        "q", settings=QueueSettings(queue_wait_timeout=5), starter=claimed.append
    )
    bench = Bench()
    job = rig.submit(scheduler, partial(bench.job, "a"))
    stalled.time = 5
    assert scheduler.launch(job) is False
    assert bench.started == []
    await rig.close()
    with pytest.raises(TimedOutError) as info:
        await rig.calls[0]
    assert info.value.stage == "queue-wait"


async def test_a_stalled_timer_cannot_let_an_expired_job_start(clock: ManualClock) -> None:
    class Stalled(ManualClock):
        time = 0.0

        def now(self) -> float:
            return self.time

        async def sleep_until(self, deadline: float) -> None:
            await asyncio.Event().wait()

    stalled = Stalled()
    rig = Rig(stalled)
    settings = QueueSettings(
        max_queued=1,
        overflow=UnboundedWait(),
        pre_admission_timeout=3,
        queue_wait_timeout=5,
    )
    scheduler = rig.scheduler("q", ConcurrencyGate(1), settings=settings)
    bench = Bench()
    for name in ("running", "queued", "waiting"):
        rig.submit(scheduler, partial(bench.job, name))
    await settle()
    stalled.time = 100
    bench.release_all()
    await rig.close()
    assert bench.started == ["running"]
    results = await asyncio.gather(*rig.calls, return_exceptions=True)
    stages = [error.stage for error in results if isinstance(error, TimedOutError)]
    assert stages == ["queue-wait", "pre-admission"]


async def test_a_job_cancelled_before_its_first_step_never_runs(clock: ManualClock) -> None:
    claimed: list[Job] = []
    rig = Rig(clock)
    gate = ConcurrencyGate(1)
    scheduler = rig.scheduler("q", gate, starter=claimed.append)
    bench = Bench()
    job = rig.submit(scheduler, partial(bench.job, "a"))
    scheduler.launch(job)
    scheduler.cancel_running(job, CancelReason.SHUTDOWN)  # before the loop turns
    await rig.close()
    assert bench.started == []
    assert gate.in_use == 0
    assert [event.outcome for event in finished(rig.events.events)] == ["cancelled"]
    with pytest.raises(JobCancelledError):
        await rig.calls[0]


async def test_an_eager_task_factory_changes_no_outcome(clock: ManualClock) -> None:
    factory = getattr(asyncio, "eager_task_factory", None)
    if factory is None:
        pytest.skip("eager tasks arrived in Python 3.12")
    loop = asyncio.get_running_loop()
    loop.set_task_factory(factory)
    try:
        rig = Rig(clock)
        gate = ConcurrencyGate(1)
        scheduler = rig.scheduler("q", gate)

        async def work() -> str:
            return "x"

        for _ in range(3):
            rig.submit(scheduler, work)
        await rig.close()
        assert [event.outcome for event in finished(rig.events.events)] == ["succeeded"] * 3
        assert gate.in_use == 0
    finally:
        loop.set_task_factory(None)


async def test_a_detached_scheduler_is_no_longer_served(clock: ManualClock) -> None:
    rig = Rig(clock)
    scheduler = rig.scheduler("gone", ConcurrencyGate(1))
    bench = Bench()
    rig.submit(scheduler, partial(bench.job, "a"))
    with pytest.raises(RuntimeError, match="live work"):
        rig.dispatcher.detach(scheduler)
    bench.release_all()
    await rig.dispatcher.wait_idle()
    rig.dispatcher.detach(scheduler)
    assert rig.dispatcher.idle
    await rig.close()


def test_an_impossible_transition_raises() -> None:
    loop = asyncio.new_event_loop()
    try:
        job = Job(
            id="j",
            task_name="t",
            group=None,
            priority=0,
            cost=1,
            deadline_at=None,
            execution=TaskExecution(asyncio.Event().wait, controller="c"),
            context=contextvars.copy_context(),
            done=loop.create_future(),
        )
        with pytest.raises(RuntimeError, match="SUBMITTED to RUNNING"):
            job.move(JobState.RUNNING)
        job.move(JobState.FINISHED)
        for state in JobState:
            with pytest.raises(RuntimeError):
                job.move(state)
    finally:
        loop.close()


class Paced(QueueController):
    """A one-queue controller over a time-based gate, as a throughput one would be."""

    def __init__(self, clock: ManualClock) -> None:
        super().__init__(
            kind="paced",
            name=None,
            clock=clock,
            graceful_shutdown_period=None,
            settings=QueueSettings(),
            gates=(OnePerPeriod(10),),
        )

    async def run(self) -> None:
        await self._submit(self._work, NO_OPTIONS, "work")

    async def _work(self) -> None:
        return None

    def probe(self) -> tuple[bool, float | None]:
        estimate = self._estimated_start_at(NO_OPTIONS)
        return self._can_start_now(NO_OPTIONS), None if estimate is None else estimate.starts_in


async def test_a_computable_gate_gives_a_computed_estimate(clock: ManualClock) -> None:
    controller = Paced(clock)
    assert controller.probe() == (True, 0.0)
    await controller.run()
    assert controller.probe() == (False, 10.0)
    await clock.advance(4)
    assert controller.probe() == (False, 6.0)
    await controller.aclose()
    assert controller.probe() == (False, None)
