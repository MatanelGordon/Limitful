"""The seams the next controllers build on: other executions, several callers, hooks.

Made-up users of the engine, so no case ids.
"""

import asyncio
from functools import partial

import pytest
from _core_helpers import NO_OPTIONS, Bench, Rig, clean_loop, finished  # noqa: F401

from limitful import (
    AlreadyQueuedError,
    ControllerClosedError,
    JobCancelledError,
    JobRejected,
    TimedOutError,
)
from limitful._scheduler import (
    CancelReason,
    ConcurrencyGate,
    Finished,
    Job,
    QueueSettings,
    TaskExecution,
)
from limitful.testing import ManualClock, settle


class InCaller:
    """Work that runs in the caller's own task, as a `slot()` block would."""

    cancellable_by_shutdown = False

    def __init__(self) -> None:
        self.granted = asyncio.Event()
        self.done = False
        self.cancels = 0
        self._end: tuple[Job, Finished] | None = None

    def start(self, job: Job, finished: Finished) -> None:
        self._end = (job, finished)
        self.granted.set()

    def cancel(self) -> None:
        self.cancels += 1

    def leave(self) -> None:
        assert self._end is not None
        job, finished = self._end
        self.done = True
        finished(job, None, None, False)


async def test_work_outside_a_task_holds_capacity_until_it_says_so(
    clock: ManualClock,
) -> None:
    rig = Rig(clock)
    gate = ConcurrencyGate(1)
    scheduler = rig.scheduler("q", gate)
    block = InCaller()
    job = scheduler.submit(block, NO_OPTIONS, task_name="block")
    await block.granted.wait()
    assert (scheduler.in_flight, gate.in_use) == (1, 1)
    scheduler.close()
    scheduler.cancel_all_running()  # shutdown only waits for it
    assert block.cancels == 0 and not job.done.done()
    closing = asyncio.create_task(rig.close())
    await settle()
    assert not closing.done()
    block.leave()
    await closing
    assert gate.in_use == 0
    assert [event.outcome for event in finished(rig.events.events)] == ["succeeded"]


async def test_an_execution_timeout_asks_in_caller_work_to_stop(clock: ManualClock) -> None:
    rig = Rig(clock)
    scheduler = rig.scheduler("q", settings=QueueSettings(execution_timeout=2))
    block = InCaller()
    job = scheduler.submit(block, NO_OPTIONS, task_name="block")
    await clock.advance(2)
    assert block.cancels == 1
    assert isinstance(job.error, TimedOutError)
    scheduler.cancel_running(job, CancelReason.CALLER)  # never asked twice
    assert block.cancels == 1
    block.leave()
    await rig.close()
    assert [event.outcome for event in finished(rig.events.events)] == ["timed-out"]


async def test_a_job_is_cancelled_only_when_its_last_caller_leaves(
    clock: ManualClock,
) -> None:
    rig = Rig(clock)
    scheduler = rig.scheduler("q")
    bench = Bench()
    job = rig.submit(scheduler, partial(bench.job, "shared"))
    second = asyncio.create_task(scheduler.join(job))
    third = asyncio.create_task(scheduler.join(job))
    await settle()
    rig.calls[0].cancel()
    second.cancel()
    await settle()
    assert bench.cancelled == []
    bench.release("shared")
    assert await third == "shared"
    await asyncio.gather(second, return_exceptions=True)
    await rig.close()


async def test_the_last_caller_leaving_cancels_the_job(clock: ManualClock) -> None:
    rig = Rig(clock)
    scheduler = rig.scheduler("q")
    bench = Bench()
    job = rig.submit(scheduler, partial(bench.job, "shared"))
    second = asyncio.create_task(scheduler.join(job))
    await settle()
    rig.calls[0].cancel()
    second.cancel()
    await settle()
    assert bench.cancelled == ["shared"]
    await asyncio.gather(second, return_exceptions=True)
    await rig.close()


@pytest.mark.parametrize("ending", ["timeout", "shutdown", "queue-wait"])
async def test_each_caller_gets_its_own_copy_of_a_library_outcome(
    ending: str, clock: ManualClock
) -> None:
    rig = Rig(clock)
    settings = QueueSettings(
        execution_timeout=1 if ending == "timeout" else None,
        queue_wait_timeout=1 if ending == "queue-wait" else None,
    )
    gate = ConcurrencyGate(0 if ending == "queue-wait" else 1)
    scheduler = rig.scheduler("q", gate, settings=settings)
    bench = Bench()
    job = rig.submit(scheduler, partial(bench.job, "shared"))
    other = asyncio.create_task(scheduler.join(job))
    await settle()
    if ending == "shutdown":
        scheduler.cancel_all_running()
    else:
        await clock.advance(1)
    first, second = await asyncio.gather(rig.calls[0], other, return_exceptions=True)
    expected = JobCancelledError if ending == "shutdown" else TimedOutError
    assert isinstance(first, expected) and isinstance(second, expected)
    assert first is not second
    assert str(first) == str(second) and first.job_id == second.job_id == job.id
    await rig.close()


async def test_a_job_failure_is_the_same_instance_for_every_caller(
    clock: ManualClock,
) -> None:
    boom = ValueError("shared")

    async def fail() -> None:
        raise boom

    rig = Rig(clock)
    scheduler = rig.scheduler("q")
    job = rig.submit(scheduler, fail)
    other = asyncio.create_task(scheduler.join(job))
    results = await asyncio.gather(rig.calls[0], other, return_exceptions=True)
    assert results[0] is boom and results[1] is boom
    (late,) = await asyncio.gather(scheduler.join(job), return_exceptions=True)
    assert late is boom
    await rig.close()


async def test_the_dequeue_hook_runs_once_however_a_job_leaves(clock: ManualClock) -> None:
    left: list[str] = []
    rig = Rig(clock)
    settings = QueueSettings(max_queued=1)
    scheduler = rig.scheduler("q", ConcurrencyGate(1), settings=settings)
    bench = Bench()
    rig.submit(scheduler, partial(bench.job, "a"), on_dequeue=lambda: left.append("a"))
    rig.submit(scheduler, partial(bench.job, "b"), on_dequeue=lambda: left.append("b"))
    assert left == ["a"]  # it launched; "b" is still queued
    await settle()  # its caller is now waiting in `join`
    rig.calls[1].cancel()
    await settle()
    assert left == ["a", "b"]
    bench.release_all()
    await rig.close()
    assert left == ["a", "b"]


async def test_an_owner_can_refuse_a_submission(clock: ManualClock) -> None:
    rig = Rig(clock)
    scheduler = rig.scheduler("q")
    with pytest.raises(AlreadyQueuedError):
        scheduler.refuse("load", "j-1", "already-queued", AlreadyQueuedError("k", source="q"))
    (event,) = rig.events.of_type(JobRejected)
    assert (event.job_id, event.task_name, event.group, event.reason) == (
        "j-1",
        "load",
        "q",
        "already-queued",
    )
    assert scheduler.totals().rejected == 1
    scheduler.close()
    with pytest.raises(ControllerClosedError):
        scheduler.submit(
            TaskExecution(Bench().gate("x").wait, controller="q"), NO_OPTIONS, task_name="x"
        )
    await rig.close()


async def test_in_caller_work_can_be_withdrawn_before_it_is_granted(
    clock: ManualClock,
) -> None:
    rig = Rig(clock)
    gate = ConcurrencyGate(0)
    scheduler = rig.scheduler("q", gate)
    block = InCaller()
    job = scheduler.submit(block, NO_OPTIONS, task_name="block")
    scheduler.abandon(job)  # its caller was cancelled while waiting for the grant
    assert (scheduler.queued, job.done.done()) == (0, True)
    assert not block.granted.is_set()
    scheduler.abandon(job)  # harmless once it has ended
    assert [event.outcome for event in finished(rig.events.events)] == ["cancelled"]
    await rig.close()
