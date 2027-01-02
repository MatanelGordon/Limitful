"""The bounded queue in front of the batches: overflow, waiting, and stage timeouts."""

import asyncio
from contextlib import nullcontext
from typing import Any

import pytest
from _accumulator_helpers import KINDS, Batch, Kind, failure_of, make, start

from limitful import (
    ControllerClosedError,
    JobFinished,
    JobQueued,
    JobRejected,
    LimitfulWarning,
    QueueFullError,
    TimedOutError,
    UnboundedWait,
    Wait,
    WaitingRoomFullError,
    capture,
)
from limitful.testing import EventRecorder, ManualClock, settle

pytestmark = pytest.mark.parametrize("kind", KINDS)


# QA-001, QA-002, QA-003, QA-010: reject is the default and a full queue fails at once
async def test_a_full_queue_rejects_at_once(
    kind: Kind, clock: ManualClock, recorder: EventRecorder
) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=1, max_queued=2, name="b") as acc:
        acc.subscribe(recorder)
        tasks = await start(acc, "a", "b", "c", "d")

        error = await failure_of(tasks[3])
        assert isinstance(error, QueueFullError)
        assert (error.source, error.job_id) == ("b", None)
        assert acc.snapshot().queued == 2
        assert [event.reason for event in recorder.of_type(JobRejected)] == ["queue-full"]
        # QA-011: the queued items are untouched
        await batch.open()
        assert [task.result() for task in tasks[:3]] == ["A", "B", "C"]
    assert acc.snapshot().totals.rejected == 1


# QA-022: with no configured bound, 1024 items queue and the next is rejected
async def test_the_default_queue_bound_is_1024(kind: Kind, clock: ManualClock) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=1) as acc:
        running = await start(acc, "running")
        tasks = await start(acc, *[str(n) for n in range(1025)])

        assert acc.snapshot().queued == 1024
        assert isinstance(await failure_of(tasks[-1]), QueueFullError)
        assert not tasks[-2].done()
        await batch.open()
    assert running[0].done()


# QA-004: in wait mode a caller inside the waiting capacity is admitted once space frees
async def test_a_waiting_caller_is_admitted_when_space_frees(
    kind: Kind, clock: ManualClock, recorder: EventRecorder
) -> None:
    batch = Batch(gated=True)
    async with make(
        kind, batch, clock=clock, size=1, max_queued=1, overflow=Wait(max_waiting=1)
    ) as acc:
        acc.subscribe(recorder)
        tasks = await start(acc, "a", "b", "c")
        assert len(recorder.of_type(JobQueued)) == 2
        assert acc.snapshot().queued == 1

        await batch.release()

        assert len(recorder.of_type(JobQueued)) == 3
        await batch.open()
        assert [task.result() for task in tasks] == ["A", "B", "C"]


# QA-005: with the queue and the waiting room full, the newcomer is rejected
async def test_a_full_waiting_room_rejects(
    kind: Kind, clock: ManualClock, recorder: EventRecorder
) -> None:
    batch = Batch(gated=True)
    async with make(
        kind, batch, clock=clock, size=1, max_queued=1, overflow=Wait(max_waiting=1)
    ) as acc:
        acc.subscribe(recorder)
        tasks = await start(acc, "a", "b", "c", "d")

        assert isinstance(await failure_of(tasks[3]), WaitingRoomFullError)
        assert [event.reason for event in recorder.of_type(JobRejected)] == ["waiting-room-full"]
        await batch.open()


# QA-020 (admission half; an accumulator has no surface that reports the lost memory guarantee)
async def test_unbounded_waiting_admits_any_number(kind: Kind, clock: ManualClock) -> None:
    batch = Batch(gated=True)
    async with make(
        kind, batch, clock=clock, size=1, max_queued=1, overflow=UnboundedWait()
    ) as acc:
        tasks = await start(acc, *[str(n) for n in range(50)])
        assert not any(task.done() for task in tasks)
        await batch.open()
        assert [task.result() for task in tasks] == [str(n) for n in range(50)]


# QA-004: callers who waited are backlog, so their batch does not wait for the window
async def test_admitted_waiters_start_without_a_new_window(kind: Kind, clock: ManualClock) -> None:
    batch = Batch(gated=True)
    async with make(
        kind, batch, clock=clock, size=3, max_queued=3, overflow=Wait(max_waiting=9)
    ) as acc:
        tasks = await start(acc, *"abcdefgh")  # abc run, def queue, gh wait outside
        await batch.release()
        assert batch.calls[-1] == ["d", "e", "f"]
        await batch.release()
        # QA-006: which waiter was admitted first is not asserted
        assert sorted(batch.calls[-1]) == ["g", "h"]
        assert clock.now() == 0.0
        await batch.open()
        assert all(task.done() for task in tasks)


# QA-007: cancelling while awaiting insertion removes the request for good
async def test_cancelling_a_waiting_caller_removes_it(
    kind: Kind, clock: ManualClock, recorder: EventRecorder, loop_errors: list[dict[str, Any]]
) -> None:
    batch = Batch(gated=True)
    async with make(
        kind, batch, clock=clock, size=1, max_queued=1, overflow=Wait(max_waiting=1)
    ) as acc:
        acc.subscribe(recorder)
        tasks = await start(acc, "a", "b", "c")

        tasks[2].cancel()
        await settle()
        assert tasks[2].cancelled()
        # The freed place in the waiting room can be taken again.
        later = await start(acc, "d")
        assert not later[0].done()

        await batch.open()

    assert batch.calls == [["a"], ["b"], ["d"]]
    assert [event.outcome for event in recorder.of_type(JobFinished)].count("cancelled") == 1
    assert loop_errors == []


# AA-013, AA-034, QA-009: a cancelled queued item appears in no batch
async def test_a_cancelled_queued_item_never_runs(
    kind: Kind, clock: ManualClock, recorder: EventRecorder
) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=3) as acc:
        acc.subscribe(recorder)
        running = await start(acc, "a", "b", "c")
        queued = await start(acc, "d", "e", "f")

        queued[1].cancel()
        await settle()

        assert queued[1].cancelled()
        assert acc.snapshot().queued == 2
        await batch.release()
        await clock.advance(1.0)
        await batch.open()
        assert batch.calls == [["a", "b", "c"], ["d", "f"]]
        assert all(task.done() for task in running + queued)
    assert acc.snapshot().totals.cancelled == 1
    assert clock.pending_timers == 0


# AA-013: cancelling the only queued item stops the window
async def test_cancelling_the_last_item_disarms_the_window(kind: Kind, clock: ManualClock) -> None:
    batch = Batch()
    async with make(kind, batch, clock=clock, size=3) as acc:
        tasks = await start(acc, "a")
        tasks[0].cancel()
        await settle()

        assert clock.pending_timers == 0
        await clock.advance(5.0)
        assert batch.calls == []


# AA-005: when the first item leaves, the next one still waits no longer than the window
async def test_the_window_follows_the_oldest_remaining_item(kind: Kind, clock: ManualClock) -> None:
    batch = Batch()
    async with make(kind, batch, clock=clock, size=10) as acc:
        first = await start(acc, "a")
        await clock.advance(0.4)
        await start(acc, "b")
        first[0].cancel()
        await settle()

        await clock.advance(0.999)
        assert batch.calls == []
        await clock.advance(0.001)
        assert batch.calls == [["b"]]


# AA-012, AA-034, QA-008: an expired queue-wait timeout removes the item for good
async def test_queue_wait_timeout_removes_the_item(
    kind: Kind, clock: ManualClock, recorder: EventRecorder, loop_errors: list[dict[str, Any]]
) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=1, queue_wait_timeout=2.0, name="b") as acc:
        acc.subscribe(recorder)
        tasks = await start(acc, "a", "b")

        await clock.advance(1.999)
        assert not tasks[1].done()
        await clock.advance(0.001)

        error = await failure_of(tasks[1])
        assert isinstance(error, TimedOutError)
        assert (error.stage, error.source) == ("queue-wait", "b")
        assert acc.snapshot().queued == 0
        await batch.open()
        later = await start(acc, "c")
        assert later[0].result() == "C"

    assert batch.calls == [["a"], ["c"]]
    finished = recorder.of_type(JobFinished)
    assert [event.outcome for event in finished] == ["timed-out", "succeeded", "succeeded"]
    assert acc.snapshot().totals.timed_out == 1
    assert loop_errors == []


# AA-012: each item's queue-wait runs from its own arrival
async def test_each_item_has_its_own_queue_wait_deadline(kind: Kind, clock: ManualClock) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=1, queue_wait_timeout=2.0) as acc:
        await start(acc, "a")
        first = await start(acc, "b")
        await clock.advance(1.0)
        second = await start(acc, "c")

        await clock.advance(1.0)
        assert first[0].done()
        assert not second[0].done()
        await clock.advance(1.0)
        assert second[0].done()
        await batch.open()
        await failure_of(first[0])
        await failure_of(second[0])
    assert clock.pending_timers == 0


# AA-015, QA-013: an expired pre-admission timeout fails the submission before entry
async def test_pre_admission_timeout_fails_a_waiting_caller(
    kind: Kind, clock: ManualClock, recorder: EventRecorder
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
        acc.subscribe(recorder)
        tasks = await start(acc, "a", "b", "c")

        await clock.advance(2.999)
        assert not tasks[2].done()
        await clock.advance(0.001)

        error = await failure_of(tasks[2])
        assert isinstance(error, TimedOutError)
        assert error.stage == "pre-admission"
        assert not tasks[1].done()  # queued already, so the stage no longer applies
        assert len(recorder.of_type(JobQueued)) == 2
        await batch.open()
    assert batch.calls == [["a"], ["b"]]
    assert clock.pending_timers == 0


# QA-015: the pre-admission stage ends at admission
async def test_an_admitted_waiter_leaves_the_pre_admission_stage(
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
        pre_admission_timeout=1.0,
    ) as acc:
        tasks = await start(acc, "a", "b", "c")
        await batch.release()  # b runs, c is admitted
        await clock.advance(5.0)
        assert not tasks[2].done()
        await batch.open()
        assert tasks[2].result() == "C"


# QA-015: the queue-wait clock starts at admission, not while the caller waits outside
async def test_the_stages_do_not_overlap(kind: Kind, clock: ManualClock) -> None:
    batch = Batch(gated=True)
    async with make(
        kind,
        batch,
        clock=clock,
        size=1,
        max_queued=1,
        overflow=Wait(max_waiting=5),
        pre_admission_timeout=10.0,
        queue_wait_timeout=4.0,
    ) as acc:
        await start(acc, "a")
        tasks = await start(acc, "b", "c")

        await clock.advance(4.0)  # b expires in the queue; c is admitted now
        assert isinstance(await failure_of(tasks[0]), TimedOutError)
        await clock.advance(3.999)
        assert not tasks[1].done()
        await clock.advance(0.001)
        error = await failure_of(tasks[1])
        assert isinstance(error, TimedOutError)
        assert error.stage == "queue-wait"
        await batch.open()
    assert clock.pending_timers == 0


# QA-017: a timeout and the execution claim at one instant resolve the item exactly once
async def test_expiry_and_claim_together_resolve_once(
    kind: Kind, clock: ManualClock, recorder: EventRecorder
) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=1, interval=0.5, queue_wait_timeout=1.0) as acc:
        acc.subscribe(recorder)
        tasks = await start(acc, "a", "b")

        async def release_at_the_deadline() -> None:
            await clock.sleep_until(1.0)
            batch._gates.pop(0).set()

        releaser = asyncio.create_task(release_at_the_deadline())
        await settle()
        await clock.advance(1.0)
        await batch.open()
        await releaser

    ran = ["b"] in batch.calls
    timed_out = isinstance(tasks[1].exception(), TimedOutError)
    assert ran != timed_out
    assert len(recorder.of_type(JobFinished)) == 2


# QA-016, LC-004: a submission after shutdown began is refused
async def test_submitting_to_a_closed_accumulator_is_refused(
    kind: Kind, clock: ManualClock, recorder: EventRecorder
) -> None:
    acc = make(kind, Batch(), clock=clock, name="b")
    acc.subscribe(recorder)
    await acc.aclose()

    with pytest.raises(ControllerClosedError) as raised:
        await acc.submit("a")

    assert raised.value.source == "b"
    assert [event.reason for event in recorder.of_type(JobRejected)] == ["controller-closed"]
    outcome = await capture(acc.submit("a"))
    assert type(outcome.error) is ControllerClosedError  # type: ignore[union-attr]  # it failed


async def test_ids_label_events_and_errors(
    kind: Kind, clock: ManualClock, recorder: EventRecorder
) -> None:
    async with make(kind, Batch(), clock=clock, size=2, name="b") as acc:
        acc.subscribe(recorder)
        await asyncio.gather(acc.submit("a", id="mine"), acc.submit("b"))

    queued = recorder.of_type(JobQueued)
    assert queued[0].job_id == "mine"
    assert queued[1].job_id and queued[1].job_id != "mine"
    assert [event.queue_depth for event in queued] == [1, 2]
    assert {event.task_name for event in queued} == {"Batch"}


@pytest.mark.parametrize("bad", ["", 3])
async def test_an_invalid_id_is_refused(kind: Kind, clock: ManualClock, bad: Any) -> None:
    from limitful import InvalidJobOptionsError

    async with make(kind, Batch(), clock=clock) as acc:
        with pytest.raises(InvalidJobOptionsError):
            await acc.submit("a", id=bad)
        assert acc.snapshot().queued == 0


# A waiter admitted into the room a cancelled item left joins the forming batch;
# it does not cut the window short for the items already there.
async def test_admission_after_a_cancellation_keeps_the_window(
    kind: Kind, clock: ManualClock
) -> None:
    batch = Batch()
    # Only a queue smaller than the batch can be full while its batch still has room. That
    # warns where the size bound counts items, which the weighted double does not set.
    warned = pytest.warns(LimitfulWarning) if kind == "plain" else nullcontext()
    with warned:
        acc = make(kind, batch, clock=clock, size=3, max_queued=2, overflow=Wait(max_waiting=5))
    async with acc:
        tasks = await start(acc, "a", "b", "c")
        await clock.advance(0.5)
        tasks[0].cancel()
        await settle()
        assert batch.calls == []

        await clock.advance(0.5)
        assert batch.calls == [["b", "c"]]
