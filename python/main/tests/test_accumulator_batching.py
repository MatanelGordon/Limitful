"""When a batch forms and when it starts."""

import asyncio
from datetime import timedelta
from typing import Any

import pytest
from _accumulator_helpers import KINDS, Batch, Kind, make, start

from limitful import BatchStarted
from limitful.testing import EventRecorder, ManualClock, settle

# WAA-008, WAA-016: with a constant weight of 1 every test here also holds for the
# weighted class, so each module runs against both.
pytestmark = pytest.mark.parametrize("kind", KINDS)


def reasons(recorder: EventRecorder) -> list[str]:
    return [event.reason for event in recorder.of_type(BatchStarted)]


# AA-001: a batch of k items produces exactly one call receiving all k inputs
async def test_one_call_receives_the_whole_batch(kind: Kind, clock: ManualClock) -> None:
    batch = Batch()
    async with make(kind, batch, clock=clock, size=5) as acc:
        tasks = await start(acc, "a", "b", "c")
        await clock.advance(1.0)

        assert batch.calls == [["a", "b", "c"]]
        assert [task.result() for task in tasks] == ["A", "B", "C"]
    assert clock.pending_timers == 0


# AA-003: a batch closes as soon as the size is reached, without waiting for the window
async def test_a_full_batch_starts_at_once(
    kind: Kind, clock: ManualClock, recorder: EventRecorder, loop_errors: list[dict[str, Any]]
) -> None:
    batch = Batch()
    async with make(kind, batch, clock=clock, size=3) as acc:
        acc.subscribe(recorder)
        tasks = await start(acc, "a", "b", "c")

        assert batch.calls == [["a", "b", "c"]]
        assert clock.now() == 0.0
        assert clock.pending_timers == 0
        assert all(task.done() for task in tasks)
    assert reasons(recorder) == ["size" if kind == "plain" else "weight"]
    assert loop_errors == []


# AA-004: a partial batch flushes when the accumulation window elapses
async def test_a_partial_batch_starts_exactly_when_the_window_ends(
    kind: Kind, clock: ManualClock, recorder: EventRecorder
) -> None:
    batch = Batch()
    async with make(kind, batch, clock=clock, size=10, interval=0.5) as acc:
        acc.subscribe(recorder)
        tasks = await start(acc, "a", "b")

        await clock.advance(0.499)
        assert batch.calls == []

        await clock.advance(0.001)
        assert batch.calls == [["a", "b"]]
        assert all(task.done() for task in tasks)
    assert reasons(recorder) == ["interval"]
    assert clock.pending_timers == 0


# AA-004: a timedelta interval means the same window
async def test_the_interval_may_be_a_timedelta(kind: Kind, clock: ManualClock) -> None:
    batch = Batch()
    async with make(
        kind,
        batch,
        clock=clock,
        size=10,
        interval=timedelta(milliseconds=250),  # type: ignore[arg-type]  # the helper types seconds only
    ) as acc:
        await start(acc, "a")
        await clock.advance(0.249)
        assert batch.calls == []
        await clock.advance(0.001)
        assert batch.calls == [["a"]]


# AA-005: when idle, no countdown runs; the first arriving item starts the full window
async def test_the_first_item_after_idle_gets_the_whole_window(
    kind: Kind, clock: ManualClock
) -> None:
    batch = Batch()
    async with make(kind, batch, clock=clock, size=10) as acc:
        await clock.advance(10.0)
        assert clock.pending_timers == 0

        await start(acc, "a")
        await clock.advance(0.999)
        assert batch.calls == []
        await clock.advance(0.001)
        assert batch.calls == [["a"]]
        assert clock.pending_timers == 0

        await clock.advance(0.7)
        await start(acc, "b")
        await clock.advance(0.999)
        assert batch.calls == [["a"]]
        await clock.advance(0.001)
        assert batch.calls == [["a"], ["b"]]


# AA-005: later items join the window the first one opened; they do not restart it
async def test_a_later_item_does_not_restart_the_window(kind: Kind, clock: ManualClock) -> None:
    batch = Batch()
    async with make(kind, batch, clock=clock, size=10) as acc:
        await start(acc, "a")
        await clock.advance(0.6)
        await start(acc, "b")

        await clock.advance(0.4)
        assert batch.calls == [["a", "b"]]


# AA-006: what is left behind a full batch leaves as soon as the slot frees
async def test_an_item_left_behind_a_full_batch_needs_no_window(
    kind: Kind, clock: ManualClock
) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=3) as acc:
        await start(acc, *"abcd")
        await batch.release()
        assert batch.calls == [["a", "b", "c"], ["d"]]
        assert clock.now() == 0.0
        await batch.open()


# AA-006 (D-046, "queued work remains, fire the next batch immediately"): an item that
# arrived while no slot was free opens no window
async def test_an_item_that_arrived_during_a_batch_leaves_when_it_ends(
    kind: Kind, clock: ManualClock
) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=2) as acc:
        await start(acc, "a", "b")
        await start(acc, "c")
        assert clock.pending_timers == 0
        await clock.advance(0.1)
        await batch.release()
        assert batch.calls == [["a", "b"], ["c"]]
        await batch.open()


# AA-007: another batch ending does not cut short a window that opened with a slot free
async def test_a_window_opened_with_a_free_slot_runs_its_full_length(
    kind: Kind, clock: ManualClock
) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=3, max_concurrent_batches=2) as acc:
        await start(acc, "a")
        await clock.advance(1.0)
        await start(acc, "b")
        await batch.release()
        await clock.advance(0.999)
        assert batch.calls == [["a"]]
        await clock.advance(0.001)
        assert batch.calls == [["a"], ["b"]]
        await batch.open()


# AA-006: while backlog remains, consecutive batches fire immediately with no cadence wait
async def test_a_backlog_drains_without_waiting_for_the_window(
    kind: Kind, clock: ManualClock
) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=3) as acc:
        tasks = await start(acc, *"abcdefghij")
        assert batch.calls == [["a", "b", "c"]]

        await batch.release()
        assert batch.calls[1:] == [["d", "e", "f"]]
        await batch.release()
        assert batch.calls[2:] == [["g", "h", "i"]]
        await batch.release()
        assert batch.calls[3:] == [["j"]]
        assert clock.now() == 0.0

        await batch.release()
        assert await asyncio.gather(*tasks) == list("ABCDEFGHIJ")
        assert batch.peak == 1
    assert clock.pending_timers == 0


# AA-007: the next batch's timing does not depend on the previous batch function's duration
async def test_the_window_is_not_restarted_when_a_slow_batch_ends(
    kind: Kind, clock: ManualClock
) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=3) as acc:
        await start(acc, "a")
        await clock.advance(1.0)
        await start(acc, "b")

        await clock.advance(5.0)  # b's window ended while a's batch held the slot
        assert batch.calls == [["a"]]

        await batch.release()
        assert batch.calls == [["a"], ["b"]]
        await batch.open()


# AA-007: with a second slot, a slow batch delays nobody
async def test_a_second_slot_runs_the_next_batch_on_time(kind: Kind, clock: ManualClock) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=3, max_concurrent_batches=2) as acc:
        await start(acc, "a")
        await clock.advance(1.0)
        await start(acc, "b")

        await clock.advance(0.999)
        assert batch.calls == [["a"]]
        await clock.advance(0.001)
        assert batch.calls == [["a"], ["b"]]
        assert batch.running == 2
        await batch.open()


# AA-017: a batch never exceeds max_batch_size, and slots bound the concurrent calls
@pytest.mark.parametrize("slots", [1, 2, 3])
async def test_batch_size_and_concurrency_are_hard_bounds(
    kind: Kind, clock: ManualClock, slots: int
) -> None:
    batch = Batch(gated=True)
    items = [f"i{n}" for n in range(23)]
    async with make(kind, batch, clock=clock, size=4, max_concurrent_batches=slots) as acc:
        tasks = await start(acc, *items)
        while not all(task.done() for task in tasks):
            if batch.running:
                await batch.release()
            else:
                await clock.advance(1.0)

        assert batch.peak == slots
        assert max(len(call) for call in batch.calls) == 4
        assert sorted(item for call in batch.calls for item in call) == sorted(items)
    assert clock.pending_timers == 0


async def test_one_batch_at_a_time_by_default(kind: Kind, clock: ManualClock) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=1, max_concurrent_batches=None) as acc:
        await start(acc, "a", "b", "c")
        assert batch.calls == [["a"]]
        await batch.open()


# AA-016: once execution begins, the queue-wait timeout no longer fires for that item
async def test_queue_wait_timeout_stops_at_batch_start(
    kind: Kind, clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=1, queue_wait_timeout=2.0) as acc:
        tasks = await start(acc, "a")
        await clock.advance(10.0)
        assert not tasks[0].done()
        assert clock.pending_timers == 0
        await batch.release()
        assert tasks[0].result() == "A"
    assert loop_errors == []


# QA-023: with no execution timeout configured, running work is never timed out
async def test_running_work_is_never_timed_out_by_default(kind: Kind, clock: ManualClock) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=1) as acc:
        tasks = await start(acc, "a")
        await clock.advance(1_000_000.0)
        assert not tasks[0].done()
        await batch.release()
        assert tasks[0].result() == "A"


async def test_no_work_happens_before_the_first_submission(kind: Kind, clock: ManualClock) -> None:
    before = len(asyncio.all_tasks())
    acc = make(kind, Batch(), clock=clock)
    await settle()
    assert len(asyncio.all_tasks()) == before
    assert clock.pending_timers == 0
    await acc.aclose()
    assert len(asyncio.all_tasks()) == before
