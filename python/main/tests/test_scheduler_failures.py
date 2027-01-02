"""Foreign code that raises inside the pump: hooks, task factories and starters.

Technical rows, so no case ids.
"""

import asyncio
from collections.abc import Coroutine
from functools import partial
from typing import Any, cast

import pytest
from _core_helpers import Bench, Rig, clean_loop, finished  # noqa: F401

from limitful import QueueFullError, RateController, TimedOutError
from limitful._scheduler import ConcurrencyGate, Job, Query, QueueSettings
from limitful.testing import ManualClock, settle


def boom() -> None:
    raise RuntimeError("hook")


def reported(loop_errors: list[dict[str, Any]]) -> list[str]:
    """What reached the loop's exception handler, which the leak check wants empty."""
    errors = [str(context["exception"]) for context in loop_errors]
    loop_errors.clear()
    return errors


async def test_a_task_factory_that_raises_fails_only_that_job() -> None:
    loop = asyncio.get_running_loop()
    controller = RateController(1, max_queued=5)
    failing = [True]

    def factory(
        loop: asyncio.AbstractEventLoop, coro: Coroutine[Any, Any, Any], **kwargs: Any
    ) -> "asyncio.Task[Any]":
        if failing[0] and "TaskExecution" in getattr(coro, "__qualname__", ""):
            failing[0] = False
            raise RuntimeError("no task for you")  # the coroutine is the library's to close
        return asyncio.Task(coro, loop=loop, **kwargs)

    async def work() -> str:
        return "ok"

    loop.set_task_factory(cast(Any, factory))
    try:
        with pytest.raises(RuntimeError, match="no task for you"):
            await controller.run(work)
    finally:
        loop.set_task_factory(None)
    snapshot = controller.snapshot()
    assert (snapshot.in_flight, snapshot.totals.failed) == (0, 1)
    assert await controller.run(work) == "ok"  # the slot came back
    closing = asyncio.create_task(controller.aclose())
    await settle()
    assert closing.done()


async def test_a_raising_dequeue_hook_at_launch_does_not_hit_an_unrelated_submitter(
    clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> None:
    rig = Rig(clock)
    gate = ConcurrencyGate(0)
    scheduler = rig.scheduler("q", gate)
    bench = Bench()
    bench.release_all()
    rig.submit(scheduler, partial(bench.job, "b"), on_dequeue=boom)
    gate.limit = 1
    rig.submit(scheduler, partial(bench.job, "c"))  # its pump launches b
    assert await asyncio.gather(*rig.calls) == ["b", "c"]
    assert reported(loop_errors) == ["hook"]
    assert (scheduler.queued, scheduler.in_flight, gate.in_use) == (0, 0, 0)
    await rig.close()


async def test_a_raising_dequeue_hook_on_a_timeout_still_answers_the_caller(
    clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> None:
    rig = Rig(clock)
    gate = ConcurrencyGate(0)
    scheduler = rig.scheduler("q", gate, settings=QueueSettings(queue_wait_timeout=1))
    rig.submit(scheduler, partial(Bench().job, "a"), on_dequeue=boom)
    await clock.advance(2)
    assert rig.calls[0].done()
    assert isinstance(rig.calls[0].exception(), TimedOutError)
    assert reported(loop_errors) == ["hook"]
    assert scheduler.totals().timed_out == 1
    await rig.close()


async def test_a_raising_starter_fails_its_job_and_frees_the_gates(clock: ManualClock) -> None:
    def starter(job: Job) -> None:
        raise RuntimeError("no claim")

    rig = Rig(clock)
    gate = ConcurrencyGate(1)
    scheduler = rig.scheduler("q", gate, starter=starter)
    rig.submit(scheduler, partial(Bench().job, "a"))
    with pytest.raises(RuntimeError, match="no claim"):
        await rig.calls[0]
    assert (scheduler.queued, gate.in_use, scheduler.idle) == (0, 0, True)
    assert [event.outcome for event in finished(rig.events.events)] == ["failed"]
    await rig.close()


async def test_reserved_jobs_do_not_fill_the_queue_while_slots_are_free(
    clock: ManualClock,
) -> None:
    claimed: list[Job] = []
    rig = Rig(clock)
    gate = ConcurrencyGate(5)
    scheduler = rig.scheduler(
        "q", gate, settings=QueueSettings(max_queued=2), starter=claimed.append
    )
    bench = Bench()
    for n in range(5):
        assert scheduler.can_start_now(Query())
        rig.submit(scheduler, partial(bench.job, str(n)))
    assert scheduler.queued == 5
    for n in range(2):
        rig.submit(scheduler, partial(bench.job, f"ready{n}"))
    assert not scheduler.can_start_now(Query())  # and the next one is refused
    with pytest.raises(QueueFullError):
        rig.submit(scheduler, partial(bench.job, "over"))
    bench.release_all()
    for _ in range(8):  # each round launches what the freed slots reserved
        for job in list(claimed):
            scheduler.launch(job)
        await settle()
    assert (scheduler.queued, scheduler.in_flight) == (0, 0)
    await rig.close()
