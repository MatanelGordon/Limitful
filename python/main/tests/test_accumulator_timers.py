"""A timer task cancelled from outside is replaced, so what waits on it still ends.

A "cancel every other task" sweep that the submitters survive reaches the
accumulator's own sleeping timers too.
"""

import asyncio

import pytest
from _accumulator_helpers import KINDS, Batch, Kind, failure_of, make, start

from limitful import TimedOutError, Wait
from limitful.testing import ManualClock, settle


@pytest.fixture(params=KINDS)
def kind(request: pytest.FixtureRequest) -> Kind:
    return request.param  # type: ignore[no-any-return]


async def cancel_timers() -> None:
    timers = [
        task
        for task in asyncio.all_tasks()
        if getattr(task.get_coro(), "__qualname__", "") == "Timer._run"
    ]
    assert timers, "no timer is sleeping"
    for task in timers:
        task.cancel()
    await settle()


# AA-004: the head item's window still fires
async def test_the_window_fires_after_its_timer_was_cancelled(
    kind: Kind, clock: ManualClock
) -> None:
    batch = Batch()
    async with make(kind, batch, clock=clock, size=10, interval=1.0) as acc:
        await start(acc, "a")
        await cancel_timers()
        await start(acc, "b")

        await clock.advance(1.0)

        assert batch.calls == [["a", "b"]]
    assert clock.pending_timers == 0


# AA-012
async def test_a_queue_wait_expires_after_its_timer_was_cancelled(
    kind: Kind, clock: ManualClock
) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=1, queue_wait_timeout=2.0) as acc:
        tasks = await start(acc, "a", "b")
        await cancel_timers()

        await clock.advance(2.0)

        error = await failure_of(tasks[1])
        assert isinstance(error, TimedOutError) and error.stage == "queue-wait"
        await batch.open()
    assert clock.pending_timers == 0


# AA-015
async def test_a_pre_admission_wait_expires_after_its_timer_was_cancelled(
    kind: Kind, clock: ManualClock
) -> None:
    batch = Batch(gated=True)
    async with make(
        kind,
        batch,
        clock=clock,
        size=1,
        max_queued=1,
        overflow=Wait(max_waiting=5),
        pre_admission_timeout=3.0,
    ) as acc:
        tasks = await start(acc, "a", "b", "c")
        await cancel_timers()

        await clock.advance(3.0)

        error = await failure_of(tasks[2])
        assert isinstance(error, TimedOutError) and error.stage == "pre-admission"
        await batch.open()
    assert clock.pending_timers == 0


# AA-014
async def test_a_batch_timeout_expires_after_its_timer_was_cancelled(
    kind: Kind, clock: ManualClock
) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=1, batch_execution_timeout=2.0) as acc:
        tasks = await start(acc, "a")
        await cancel_timers()

        await clock.advance(2.0)

        assert isinstance(await failure_of(tasks[0]), TimedOutError)
        await batch.open()  # a timeout leaves the function running
    assert clock.pending_timers == 0
