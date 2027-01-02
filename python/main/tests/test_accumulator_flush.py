"""Manual flush."""

import asyncio
from collections.abc import AsyncIterator
from typing import Any

import pytest
from _accumulator_helpers import KINDS, Batch, Kind, make, start

from limitful import BatchStarted, Wait
from limitful.testing import EventRecorder, ManualClock, settle

pytestmark = pytest.mark.parametrize("kind", KINDS)


@pytest.fixture(autouse=True)
async def nothing_left_behind(
    clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> AsyncIterator[None]:
    """Every lifecycle test ends with no armed timer, no error and no task left."""
    yield
    await settle()
    assert clock.pending_timers == 0
    assert loop_errors == []
    assert asyncio.all_tasks() == {asyncio.current_task()}


# AA-027: manual flush closes the current batch immediately, without waiting out the window
async def test_flush_starts_the_partial_batch_now(
    kind: Kind, clock: ManualClock, recorder: EventRecorder
) -> None:
    batch = Batch()
    async with make(kind, batch, clock=clock, size=10) as acc:
        acc.subscribe(recorder)
        tasks = await start(acc, "a", "b")

        await acc.flush()

        assert batch.calls == [["a", "b"]]
        assert clock.now() == 0.0
        assert [await task for task in tasks] == ["A", "B"]
    assert [event.reason for event in recorder.of_type(BatchStarted)] == ["flush"]
    assert clock.pending_timers == 0


# AA-028: awaiting a manual flush awaits the batch outcomes, so it works as a barrier
async def test_flush_returns_only_when_the_batches_finished(kind: Kind, clock: ManualClock) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=10) as acc:
        tasks = await start(acc, "a")
        flush = asyncio.create_task(acc.flush())
        await settle()
        assert batch.calls == [["a"]]
        assert not flush.done()

        await batch.release()
        assert flush.done()
        assert tasks[0].result() == "A"


# AA-028: a batch already running when flush is called is part of the barrier
async def test_flush_waits_for_batches_already_running(kind: Kind, clock: ManualClock) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=1, max_concurrent_batches=2) as acc:
        await start(acc, "a")
        flush = asyncio.create_task(acc.flush())
        await settle()
        assert not flush.done()
        await batch.release()
        assert flush.done()


# AA-028: items submitted after flush are not waited for
async def test_flush_does_not_wait_for_later_items(kind: Kind, clock: ManualClock) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=1, max_concurrent_batches=1) as acc:
        await start(acc, "a")
        flush = asyncio.create_task(acc.flush())
        await settle()
        later = await start(acc, "b")

        await batch.release()
        assert flush.done()
        assert not later[0].done()
        await batch.open()


# AA-029: more than max_batch_size queued produces full batches plus one partial
async def test_flush_never_builds_an_oversized_batch(kind: Kind, clock: ManualClock) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=3) as acc:
        tasks = await start(acc, *"abcdefgh")
        flush = asyncio.create_task(acc.flush())
        await settle()

        await batch.open()

        assert batch.calls == [["a", "b", "c"], ["d", "e", "f"], ["g", "h"]]
        assert flush.done()
        assert all(task.done() for task in tasks)


# AA-030: flushing an empty accumulator succeeds and invokes no batch function
async def test_flushing_nothing_does_nothing(kind: Kind, clock: ManualClock) -> None:
    batch = Batch()
    async with make(kind, batch, clock=clock) as acc:
        await acc.flush()
        await acc.flush()
    assert batch.calls == []
    assert clock.pending_timers == 0


# AA-031: two concurrent flush requests coalesce to one batch boundary
async def test_concurrent_flushes_make_one_batch(kind: Kind, clock: ManualClock) -> None:
    batch = Batch()
    async with make(kind, batch, clock=clock, size=10) as acc:
        await start(acc, "a", "b")
        await asyncio.gather(acc.flush(), acc.flush())
    assert batch.calls == [["a", "b"]]


# AA-031: flushes that overlap while the slot is busy still share one batch
async def test_flushes_during_a_busy_slot_share_the_next_batch(
    kind: Kind, clock: ManualClock
) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=10) as acc:
        await start(acc, "a")
        first = asyncio.create_task(acc.flush())
        await settle()
        await start(acc, "b")
        second = asyncio.create_task(acc.flush())
        await settle()
        await start(acc, "c")
        third = asyncio.create_task(acc.flush())
        await settle()

        await batch.open()

        assert batch.calls == [["a"], ["b", "c"]]
        assert first.done() and second.done() and third.done()


# AA-033: after a manual flush the window does not restart until the next item arrives
async def test_the_window_restarts_with_the_next_item(kind: Kind, clock: ManualClock) -> None:
    batch = Batch()
    async with make(kind, batch, clock=clock, size=10) as acc:
        await start(acc, "a")
        await clock.advance(0.5)
        await acc.flush()
        assert clock.pending_timers == 0

        await clock.advance(3.0)
        await start(acc, "b")
        await clock.advance(0.999)
        assert batch.calls == [["a"]]
        await clock.advance(0.001)
        assert batch.calls == [["a"], ["b"]]


async def test_cancelling_flush_leaves_the_batches_alone(
    kind: Kind, clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=10) as acc:
        tasks = await start(acc, "a")
        flush = asyncio.create_task(acc.flush())
        await settle()

        flush.cancel()
        await settle()

        assert flush.cancelled()
        assert batch.running == 1
        await batch.release()
        assert tasks[0].result() == "A"
    assert batch.cancelled == 0
    assert loop_errors == []


async def test_flush_after_close_is_a_no_op(kind: Kind, clock: ManualClock) -> None:
    acc = make(kind, Batch(), clock=clock)
    await acc.aclose()
    await acc.flush()


# AA-028: a flush waiting on a batch is released when the queued items it waits for go away
async def test_flush_returns_when_the_awaited_items_are_cancelled(
    kind: Kind, clock: ManualClock
) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=1) as acc:
        await start(acc, "a")
        queued = await start(acc, "b")
        flush = asyncio.create_task(acc.flush())
        await settle()

        await batch.release()
        assert not flush.done()  # b's batch is running now
        queued[0].cancel()
        await settle()
        assert not flush.done()  # a caller leaving does not end the batch
        await batch.release()
        assert flush.done()


# AA-028: the barrier covers callers that were waiting for room when flush was called
async def test_flush_covers_a_caller_in_the_waiting_room(kind: Kind, clock: ManualClock) -> None:
    batch = Batch(gated=True)
    async with make(
        kind, batch, clock=clock, size=2, max_queued=2, overflow=Wait(max_waiting=5)
    ) as acc:
        await start(acc, *"abcde")  # running a b, queued c d, waiting e
        flush = asyncio.create_task(acc.flush())
        await settle()
        await batch.release()
        await batch.release()
        assert batch.calls == [["a", "b"], ["c", "d"], ["e"]]  # e leaves without a window
        assert not flush.done()
        await batch.release()
        assert flush.done()


async def test_flush_does_not_wait_for_a_later_caller_in_the_waiting_room(
    kind: Kind, clock: ManualClock
) -> None:
    batch = Batch(gated=True)
    async with make(
        kind, batch, clock=clock, size=1, max_queued=1, overflow=Wait(max_waiting=5)
    ) as acc:
        await start(acc, *"abc")
        flush = asyncio.create_task(acc.flush())
        await settle()
        (later,) = await start(acc, "d")
        await batch.release()
        await batch.release()
        await batch.release()
        assert flush.done()
        assert not later.done()
        await batch.open()


@pytest.mark.parametrize("how", ["cancelled", "pre-admission-timeout"])
async def test_a_waiting_caller_that_gives_up_leaves_the_flush(
    kind: Kind, how: str, clock: ManualClock
) -> None:
    batch = Batch(gated=True)
    options: dict[str, Any] = {}
    if how == "pre-admission-timeout":
        options["pre_admission_timeout"] = 1.0
    async with make(
        kind,
        batch,
        clock=clock,
        size=1,
        max_queued=1,
        overflow=Wait(max_waiting=5),
        **options,
    ) as acc:
        tasks = await start(acc, *"abc")
        flush = asyncio.create_task(acc.flush())
        await settle()
        if how == "cancelled":
            tasks[2].cancel()
        await clock.advance(1.0)
        await batch.release()
        assert not flush.done()
        await batch.release()
        assert flush.done()
        assert batch.calls == [["a"], ["b"]]


async def test_flush_before_close_serves_the_waiting_room(kind: Kind, clock: ManualClock) -> None:
    batch = Batch(gated=True)
    async with make(
        kind, batch, clock=clock, size=1, max_queued=1, overflow=Wait(max_waiting=5)
    ) as acc:
        tasks = await start(acc, *"abc")

        async def flush_and_close() -> None:
            await acc.flush()
            await acc.aclose()

        closing = asyncio.create_task(flush_and_close())
        await settle()
        await batch.open()
        await closing
        assert [task.result() for task in tasks] == ["A", "B", "C"]
