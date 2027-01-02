"""Compensation for callers who did not receive their entry."""

import asyncio
from collections.abc import AsyncIterator, Sequence
from typing import Any

import pytest
from _accumulator_helpers import KINDS, Batch, Kind, failure_of, make, start

from limitful import (
    AffectedItem,
    BatchStarted,
    Compensation,
    CompensationFailed,
    ContractViolationError,
    JobCancelledError,
    JobFinished,
    LimitfulEvent,
    TimedOutError,
)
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


class Undo:
    """A recording compensation function, optionally held open."""

    def __init__(self, *, gated: bool = False, error: Exception | None = None) -> None:
        self.calls: list[Compensation[str, str]] = []
        self.gate = asyncio.Event()
        if not gated:
            self.gate.set()
        self.error = error
        self.done = 0

    async def __call__(self, context: Compensation[str, str]) -> None:
        self.calls.append(context)
        await self.gate.wait()
        self.done += 1
        if self.error is not None:
            raise self.error


def summary(context: Compensation[str, str]) -> list[tuple[str, str, object]]:
    return [(entry.item, entry.reason, entry.result) for entry in context.affected]


# AA-037: once per affected batch, after success, with only the affected items and results
async def test_compensation_after_success(
    kind: Kind, clock: ManualClock, recorder: EventRecorder
) -> None:
    batch, undo = Batch(gated=True), Undo()
    async with make(
        kind, batch, clock=clock, size=4, compensate=undo, item_execution_timeout=2.0
    ) as acc:
        acc.subscribe(recorder)
        tasks = [asyncio.create_task(acc.submit(item, id=f"id-{item}")) for item in "abcd"]
        await settle()
        tasks[0].cancel()
        tasks[2].cancel()
        await settle()
        assert undo.calls == []  # the batch has not really ended

        await batch.release()

    assert len(undo.calls) == 1
    context = undo.calls[0]
    assert summary(context) == [("a", "caller-cancelled", "A"), ("c", "caller-cancelled", "C")]
    assert [entry.job_id for entry in context.affected] == ["id-a", "id-c"]
    assert context.batch_id == recorder.of_type(BatchStarted)[0].batch_id
    assert context.batch_size == 4
    assert context.batch_error is None
    assert context.batch_timed_out is False
    assert isinstance(context.affected, tuple)
    assert isinstance(context.affected[0], AffectedItem)


# AA-037: a batch whose callers all received their entry is not compensated
async def test_no_compensation_without_affected_items(kind: Kind, clock: ManualClock) -> None:
    undo = Undo()
    async with make(kind, Batch(), clock=clock, size=2, compensate=undo) as acc:
        await asyncio.gather(acc.submit("a"), acc.submit("b"))
    assert undo.calls == []


# AA-037: an item that left while queued never reached the batch, so there is nothing to undo
async def test_no_compensation_for_an_item_that_never_ran(kind: Kind, clock: ManualClock) -> None:
    batch, undo = Batch(), Undo()
    async with make(kind, batch, clock=clock, size=5, compensate=undo) as acc:
        tasks = await start(acc, "a", "b")
        tasks[0].cancel()
        await clock.advance(1.0)
    assert batch.calls == [["b"]]
    assert undo.calls == []


# AA-037: a caller cancelled in the same instant its result arrives never received it
async def test_a_result_the_caller_never_received_is_compensated(
    kind: Kind, clock: ManualClock
) -> None:
    undo = Undo()
    tasks: list[asyncio.Task[str]] = []

    def cancel_on_delivery(event: LimitfulEvent) -> None:
        if isinstance(event, JobFinished):
            tasks[0].cancel()

    async with make(kind, Batch(), clock=clock, size=1, compensate=undo) as acc:
        acc.subscribe(cancel_on_delivery)
        tasks.append(asyncio.create_task(acc.submit("a")))
        await settle()

    assert tasks[0].cancelled()
    assert [summary(context) for context in undo.calls] == [[("a", "caller-cancelled", "A")]]


# AA-038: after a batch error, with the affected items and the error
async def test_compensation_after_a_batch_error(kind: Kind, clock: ManualClock) -> None:
    boom = RuntimeError("down")

    def raise_boom(_items: Sequence[str]) -> list[str]:
        raise boom

    batch, undo = Batch(raise_boom, gated=True), Undo()
    async with make(kind, batch, clock=clock, size=2, compensate=undo) as acc:
        tasks = await start(acc, "a", "b")
        tasks[0].cancel()
        await settle()
        await batch.release()
        assert await failure_of(tasks[1]) is boom

    assert [summary(context) for context in undo.calls] == [[("a", "caller-cancelled", boom)]]
    assert undo.calls[0].batch_error is boom


# AA-038: a batch that broke its contract gives an abandoned item no trustworthy entry
async def test_compensation_after_a_contract_violation(kind: Kind, clock: ManualClock) -> None:
    batch, undo = Batch(lambda _: [], gated=True), Undo()
    async with make(kind, batch, clock=clock, size=2, compensate=undo) as acc:
        tasks = await start(acc, "a", "b")
        tasks[0].cancel()
        await settle()
        await batch.release()

    entry = undo.calls[0].affected[0]
    assert isinstance(entry.result, ContractViolationError)
    assert undo.calls[0].batch_error is None


# AA-039: after a batch timeout, with every affected item and the marker
async def test_compensation_after_a_batch_timeout(kind: Kind, clock: ManualClock) -> None:
    batch, undo = Batch(gated=True), Undo()
    async with make(
        kind, batch, clock=clock, size=2, compensate=undo, batch_execution_timeout=1.0
    ) as acc:
        tasks = await start(acc, "a", "b")
        await clock.advance(1.0)
        assert undo.calls == []  # still running
        await batch.release()
        for task in tasks:
            assert isinstance(await failure_of(task), TimedOutError)

    context = undo.calls[0]
    assert summary(context) == [("a", "batch-timed-out", "A"), ("b", "batch-timed-out", "B")]
    assert context.batch_timed_out is True
    assert context.batch_error is None


# AA-039: item timeouts are compensated as the caller's own
async def test_compensation_after_an_item_timeout(kind: Kind, clock: ManualClock) -> None:
    batch, undo = Batch(gated=True), Undo()
    async with make(
        kind, batch, clock=clock, size=1, compensate=undo, item_execution_timeout=1.0
    ) as acc:
        tasks = await start(acc, "a")
        await clock.advance(1.0)
        await failure_of(tasks[0])
        await batch.release()

    assert summary(undo.calls[0]) == [("a", "caller-timed-out", "A")]
    assert undo.calls[0].batch_timed_out is False


# AA-039: after instance cancellation, with every affected item and the marker
async def test_compensation_after_cancel_pending(kind: Kind, clock: ManualClock) -> None:
    batch, undo = Batch(gated=True), Undo()
    acc = make(kind, batch, clock=clock, size=2, compensate=undo)
    tasks = await start(acc, "a", "b", "c")

    await acc.aclose(mode="cancel-pending")

    assert len(undo.calls) == 1
    context = undo.calls[0]
    assert [(entry.item, entry.reason) for entry in context.affected] == [
        ("a", "instance-cancelled"),
        ("b", "instance-cancelled"),
    ]
    assert isinstance(context.batch_error, JobCancelledError)
    assert all(entry.result is context.batch_error for entry in context.affected)
    for task in tasks:
        await failure_of(task)


# AA-040, OB-011: a failure emits one event, is not retried, and changes no outcome
async def test_a_compensation_failure_is_an_event_only(
    kind: Kind, clock: ManualClock, recorder: EventRecorder, loop_errors: list[dict[str, Any]]
) -> None:
    boom = OSError("cannot release")
    batch, undo = Batch(gated=True), Undo(error=boom)
    async with make(
        kind, batch, clock=clock, size=2, compensate=undo, item_execution_timeout=1.0, name="b"
    ) as acc:
        acc.subscribe(recorder)
        tasks = await start(acc, "a", "b")
        await clock.advance(1.0)
        await batch.release()
        await clock.advance(100.0)

        for task in tasks:
            assert isinstance(await failure_of(task), TimedOutError)

    assert len(undo.calls) == 1
    (event,) = recorder.of_type(CompensationFailed)
    assert event.source == "b"
    assert event.error is boom
    assert event.batch_id == undo.calls[0].batch_id
    assert event.affected == tuple(undo.calls[0].affected)
    assert loop_errors == []


# AA-040: a compensation function that is not even async fails the same way
async def test_a_synchronous_compensation_function_is_reported(
    kind: Kind, clock: ManualClock, recorder: EventRecorder
) -> None:
    def not_async(context: object) -> None:
        return None

    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=1, compensate=not_async) as acc:
        acc.subscribe(recorder)
        tasks = await start(acc, "a")
        tasks[0].cancel()
        await settle()
        await batch.release()

    assert isinstance(recorder.of_type(CompensationFailed)[0].error, TypeError)


# AA-040: a compensation that raises CancelledError of its own is still reported
async def test_a_compensation_that_cancels_itself_is_reported(
    kind: Kind, clock: ManualClock, recorder: EventRecorder
) -> None:
    async def cancel_self(context: object) -> None:
        raise asyncio.CancelledError

    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=1, compensate=cancel_self) as acc:
        acc.subscribe(recorder)
        tasks = await start(acc, "a")
        tasks[0].cancel()
        await settle()
        await batch.release()

    assert isinstance(recorder.of_type(CompensationFailed)[0].error, JobCancelledError)


# AA-041: dispose waits for every pending compensation, in both modes
@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
async def test_aclose_waits_for_compensation(kind: Kind, clock: ManualClock, mode: Any) -> None:
    batch, undo = Batch(gated=True), Undo(gated=True)
    acc = make(kind, batch, clock=clock, size=1, compensate=undo)
    tasks = await start(acc, "a")
    tasks[0].cancel()
    await settle()

    close = asyncio.create_task(acc.aclose(mode=mode))
    await settle()
    if mode == "drain":
        await batch.release()
    assert len(undo.calls) == 1
    assert not close.done()

    # Compensation survives an escalation too.
    escalate = asyncio.create_task(acc.aclose(mode="cancel-pending"))
    await settle()
    assert not close.done() and not escalate.done()
    assert undo.done == 0

    undo.gate.set()
    await settle()
    assert close.done() and escalate.done()
    assert undo.done == 1
    assert len(asyncio.all_tasks()) == 1


# D-188: compensation does not hold the batch slot
async def test_a_slow_compensation_does_not_block_the_next_batch(
    kind: Kind, clock: ManualClock
) -> None:
    batch, undo = Batch(gated=True), Undo(gated=True)
    async with make(kind, batch, clock=clock, size=1, compensate=undo) as acc:
        tasks = await start(acc, "a", "b")
        tasks[0].cancel()
        await settle()
        await batch.release()
        assert batch.calls == [["a"], ["b"]]
        await batch.release()
        assert tasks[1].result() == "B"
        undo.gate.set()
