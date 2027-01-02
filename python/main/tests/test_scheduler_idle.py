"""Telling an owner that a scheduler is idle, and what a pump costs with many idle ones.

Made-up users of the engine, so no case ids.
"""

import asyncio
from functools import partial
from typing import Any

import pytest
from _core_helpers import DEFAULT_SETTINGS, NO_OPTIONS, Bench, Rig, clean_loop  # noqa: F401

from limitful import JobFinished, LimitfulEvent, QueueFullError
from limitful._options import ParsedJobOptions
from limitful._scheduler import ConcurrencyGate, Job, QueueSettings, Scheduler, TaskExecution
from limitful.testing import ManualClock, settle


class Watch:
    """Records each `on_idle` call with the state seen from inside it."""

    def __init__(self, scheduler: Scheduler, gate: ConcurrencyGate) -> None:
        self.seen: list[tuple[bool, int, int, int]] = []
        self._scheduler = scheduler
        self._gate = gate
        scheduler.on_idle = self

    def __call__(self) -> None:
        scheduler = self._scheduler
        self.seen.append((scheduler.idle, scheduler.queued, scheduler.in_flight, self._gate.in_use))


IDLE = (True, 0, 0, 0)


def _rig(
    clock: ManualClock, settings: QueueSettings = DEFAULT_SETTINGS, limit: int = 1
) -> tuple[Rig, Scheduler, Watch]:
    rig = Rig(clock)
    gate = ConcurrencyGate(limit)
    scheduler = rig.scheduler("group", gate, settings=settings)
    return rig, scheduler, Watch(scheduler, gate)


async def test_idle_is_reported_once_after_the_last_job(clock: ManualClock) -> None:
    rig, scheduler, watch = _rig(clock)
    bench = Bench()
    assert rig.dispatcher.idle
    rig.submit(scheduler, partial(bench.job, "a"))
    rig.submit(scheduler, partial(bench.job, "b"))
    await settle()
    bench.release("a")
    await settle()
    assert watch.seen == [] and not scheduler.idle  # "b" is still there
    bench.release("b")
    await settle()
    assert watch.seen == [IDLE]
    rig.submit(scheduler, partial(bench.job, "c"))
    bench.release("c")
    await settle()
    assert watch.seen == [IDLE, IDLE]  # once for each time it empties
    await rig.close()


async def test_a_failure_leaves_it_idle(clock: ManualClock) -> None:
    rig, scheduler, watch = _rig(clock)

    async def fail() -> None:
        raise ValueError

    rig.submit(scheduler, fail)
    await settle()
    assert watch.seen == [IDLE]
    await rig.close()


@pytest.mark.parametrize("state", ["running", "queued"])
async def test_caller_cancellation_leaves_it_idle(state: str, clock: ManualClock) -> None:
    rig, scheduler, watch = _rig(clock, limit=1 if state == "running" else 0)
    bench = Bench()
    rig.submit(scheduler, partial(bench.job, "a"))
    await settle()
    rig.calls[0].cancel()
    await settle()
    assert watch.seen == [IDLE]
    await rig.close()


async def test_the_last_queued_job_timing_out_leaves_it_idle(clock: ManualClock) -> None:
    rig, scheduler, watch = _rig(clock, QueueSettings(queue_wait_timeout=1), limit=0)
    bench = Bench()
    rig.submit(scheduler, partial(bench.job, "a"))
    await clock.advance(1)
    assert watch.seen == [IDLE]
    await rig.close()


async def test_a_timed_out_job_is_busy_until_its_work_really_ends(clock: ManualClock) -> None:
    rig, scheduler, watch = _rig(clock, QueueSettings(execution_timeout=1))
    bench = Bench()
    job = rig.submit(scheduler, partial(bench.stubborn, "a"))
    await clock.advance(1)
    assert job.done.done()  # the caller has its answer
    assert watch.seen == [] and not scheduler.idle  # the capacity is still held
    bench.release("a")
    await settle()
    assert watch.seen == [IDLE]
    await rig.close()


async def test_a_refusal_alone_never_reports_idle(clock: ManualClock) -> None:
    rig, scheduler, watch = _rig(clock)
    scheduler.close()
    with pytest.raises(Exception, match="closed"):
        scheduler.submit(
            TaskExecution(Bench().gate("x").wait, controller="group"), NO_OPTIONS, task_name="x"
        )
    assert watch.seen == []
    await rig.close()


async def test_a_full_queue_refusal_does_not_report_idle(clock: ManualClock) -> None:
    rig, scheduler, watch = _rig(clock, QueueSettings(max_queued=1), limit=0)
    bench = Bench()
    rig.submit(scheduler, partial(bench.job, "a"))
    with pytest.raises(QueueFullError):
        rig.submit(scheduler, partial(bench.job, "b"))
    assert watch.seen == []
    rig.calls[0].cancel()
    scheduler.cancel_queued()
    await rig.close()
    assert watch.seen == [IDLE]


async def test_shutdown_of_queued_work_reports_idle_once(clock: ManualClock) -> None:
    rig, scheduler, watch = _rig(clock, limit=0)
    bench = Bench()
    for name in "abc":
        rig.submit(scheduler, partial(bench.job, name))
    scheduler.close()
    scheduler.cancel_queued()
    assert watch.seen == [IDLE]
    await rig.close()


async def test_a_listener_that_submits_again_keeps_it_busy(clock: ManualClock) -> None:
    rig, scheduler, watch = _rig(clock)
    bench = Bench()
    follow_ups: list[Job] = []

    def again(event: LimitfulEvent) -> None:
        if isinstance(event, JobFinished) and not follow_ups:
            follow_ups.append(rig.submit(scheduler, partial(bench.job, "next")))

    rig.hub.subscribe(again)
    rig.submit(scheduler, partial(bench.job, "first"))
    await settle()
    bench.release("first")
    await settle()
    assert watch.seen == []  # it was never idle when it could have been told
    bench.release("next")
    await settle()
    assert watch.seen == [IDLE]
    await rig.close()


async def test_a_raising_hook_is_reported_and_harms_nothing(
    clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> None:
    rig = Rig(clock)
    gate = ConcurrencyGate(1)

    def broken() -> None:
        raise ArithmeticError("owner bug")

    scheduler = Scheduler(
        rig.dispatcher, rig.hub, QueueSettings(), source="q", gates=(gate,), on_idle=broken
    )
    bench = Bench()
    bench.release_all()
    for name in "ab":
        rig.submit(scheduler, partial(bench.job, name))
        await settle()
    assert bench.ended == ["a", "b"]
    assert [str(context["exception"]) for context in loop_errors] == ["owner bug"] * 2
    assert (gate.in_use, scheduler.idle) == (0, True)
    loop_errors.clear()
    await rig.close()


async def test_the_hook_may_detach_the_scheduler(clock: ManualClock) -> None:
    rig = Rig(clock)
    scheduler = rig.scheduler("gone", ConcurrencyGate(1), settings=QueueSettings())
    scheduler.on_idle = partial(rig.dispatcher.detach, scheduler)
    bench = Bench()
    bench.release_all()
    rig.submit(scheduler, partial(bench.job, "a"), ParsedJobOptions())
    await settle()
    assert rig.dispatcher.idle
    with pytest.raises(KeyError):
        rig.dispatcher.detach(scheduler)  # already gone
    await rig.close()


class Counted(Scheduler):
    """Counts every time the dispatcher looks at a scheduler."""

    visits = 0

    def candidate(self, now: float) -> Job | None:
        Counted.visits += 1
        return super().candidate(now)

    def admit_waiting(self) -> list[Job]:
        Counted.visits += 1
        return super().admit_waiting()

    @property
    def idle(self) -> bool:
        Counted.visits += 1
        return super().idle


async def _visits_with(attached: int, clock: ManualClock) -> int:
    rig = Rig(clock)
    schedulers = [
        Counted(rig.dispatcher, rig.hub, QueueSettings(), source=f"s{n}") for n in range(attached)
    ]
    bench = Bench()
    Counted.visits = 0
    for name in "abc":
        rig.submit(schedulers[-1], partial(bench.job, name))
    await settle()
    bench.release_all()
    await rig.close()
    return Counted.visits


async def test_a_pump_does_not_visit_idle_schedulers(clock: ManualClock) -> None:
    few = await _visits_with(2, clock)
    assert await _visits_with(1_000, clock) == few
    assert few < 50


async def test_queued_work_in_many_schedulers_is_still_served_oldest_first(
    clock: ManualClock,
) -> None:
    rig = Rig(clock, ConcurrencyGate(1))
    schedulers = [rig.scheduler(f"s{n}") for n in range(20)]
    bench = Bench()
    order = [7, 3, 19, 0, 7, 3]
    for turn, which in enumerate(order):
        rig.submit(schedulers[which], partial(bench.job, f"{turn}-{which}"))
    await settle()
    bench.release_all()
    await rig.close()
    assert bench.started == [f"{turn}-{which}" for turn, which in enumerate(order)]
    assert rig.dispatcher.idle
    assert not [task for task in asyncio.all_tasks() if task is not asyncio.current_task()]
