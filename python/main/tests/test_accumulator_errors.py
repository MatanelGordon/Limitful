"""No failure of a batch or of its compensation goes unheard, and it reads correctly."""

import asyncio
from collections.abc import Sequence
from typing import Any

import pytest
from _accumulator_helpers import KINDS, Batch, Kind, failure_of, make, start

from limitful import BatchFinished, Compensation, ContractViolationError
from limitful.testing import EventRecorder, ManualClock, settle

pytestmark = pytest.mark.parametrize("kind", KINDS)

LEAVING: dict[str, dict[str, Any]] = {
    "item-timeout": {"item_execution_timeout": 0.5},
    "batch-timeout": {"batch_execution_timeout": 0.5},
    "cancelled": {},
    "cancel-pending": {},
}


async def fail_after_the_callers_left(
    kind: Kind,
    how: str,
    clock: ManualClock,
    boom: Exception,
    recorder: EventRecorder | None,
    **options: Any,
) -> None:
    gate = asyncio.Event()

    async def batch(items: Sequence[str]) -> list[str | Exception]:
        try:
            await gate.wait()
        except asyncio.CancelledError:
            raise boom from None
        raise boom

    acc = make(kind, batch, clock=clock, size=1, **LEAVING[how], **options)
    if recorder is not None:
        acc.subscribe(recorder)
    (task,) = await start(acc, "a")
    if how == "cancelled":
        task.cancel()
    if how == "cancel-pending":
        await acc.aclose(mode="cancel-pending")
    await clock.advance(0.5)
    gate.set()
    await settle()
    await acc.aclose()


# OB-006: a batch's failure reaches an event even when every caller had left
@pytest.mark.parametrize("how", list(LEAVING))
async def test_a_failure_after_the_callers_left_is_on_batch_finished(
    kind: Kind,
    how: str,
    clock: ManualClock,
    recorder: EventRecorder,
    loop_errors: list[dict[str, Any]],
) -> None:
    boom = KeyError("the insert failed")
    await fail_after_the_callers_left(kind, how, clock, boom, recorder)
    assert [event.error for event in recorder.of_type(BatchFinished)] == [boom]
    assert loop_errors == []  # somebody is listening


@pytest.mark.parametrize("how", list(LEAVING))
async def test_a_failure_nobody_can_hear_goes_to_the_loop(
    kind: Kind, how: str, clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> None:
    boom = KeyError("the insert failed")
    await fail_after_the_callers_left(kind, how, clock, boom, None)
    assert [context["exception"] for context in loop_errors] == [boom]


async def test_a_failure_a_caller_received_stays_off_the_loop(
    kind: Kind, clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> None:
    def fail(items: Sequence[str]) -> Any:
        raise KeyError("boom")

    async with make(kind, Batch(fail), clock=clock, size=2) as acc:
        (task, other) = await start(acc, "a", "b")
        assert isinstance(await failure_of(task), KeyError)
        await failure_of(other)
    assert loop_errors == []


async def test_a_caller_cancelled_as_the_batch_fails_did_not_receive_the_error(
    kind: Kind, clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> None:
    boom = KeyError("boom")
    tasks: list[asyncio.Task[str]] = []

    async def batch(items: Sequence[str]) -> list[str | Exception]:
        await asyncio.sleep(0)
        # Runs after the callers were answered and before they resume.
        asyncio.get_running_loop().call_soon(tasks[0].cancel)
        raise boom

    async with make(kind, batch, clock=clock, size=1) as acc:
        tasks.append(asyncio.create_task(acc.submit("a")))
        await settle()
    assert tasks[0].cancelled()
    assert [context["exception"] for context in loop_errors] == [boom]


async def test_a_contract_violation_is_on_batch_finished(
    kind: Kind, clock: ManualClock, recorder: EventRecorder
) -> None:
    async with make(kind, Batch(lambda items: []), clock=clock, size=1) as acc:
        acc.subscribe(recorder)
        (task,) = await start(acc, "a")
        await failure_of(task)
    (event,) = recorder.of_type(BatchFinished)
    assert isinstance(event.error, ContractViolationError)
    assert event.error.source == acc.name


async def test_a_successful_or_cancelled_batch_has_no_error(
    kind: Kind,
    clock: ManualClock,
    recorder: EventRecorder,
    loop_errors: list[dict[str, Any]],
) -> None:
    batch = Batch(gated=True)
    acc = make(kind, batch, clock=clock, size=1)
    acc.subscribe(recorder)
    await start(acc, "a")
    await batch.release()
    await start(acc, "b")
    await acc.aclose(mode="cancel-pending")
    assert [event.error for event in recorder.of_type(BatchFinished)] == [None, None]
    assert loop_errors == []


# AA-040: with nobody subscribed, the loop hears that the undo failed
async def test_a_compensation_failure_without_a_subscriber_goes_to_the_loop(
    kind: Kind, clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> None:
    boom = RuntimeError("could not release the hold")
    batch = Batch(gated=True)

    async def compensate(context: Compensation[str, str]) -> None:
        raise boom

    async with make(kind, batch, clock=clock, size=1, compensate=compensate) as acc:
        (task,) = await start(acc, "a")
        task.cancel()
        await settle()
        await batch.release()
    assert [context["exception"] for context in loop_errors] == [boom]


def release_holds(context: object) -> None:
    return None


def test_a_plain_compensation_function_is_refused_by_name(kind: Kind) -> None:
    with pytest.raises(TypeError, match="release_holds"):
        make(kind, Batch(), clock=ManualClock(), compensate=release_holds)


async def test_a_callable_object_with_an_async_call_may_compensate(
    kind: Kind, clock: ManualClock
) -> None:
    class Undo:
        async def __call__(self, context: object) -> None:
            return None

    async with make(kind, Batch(), clock=clock, size=1, compensate=Undo()) as acc:
        assert await acc.submit("a") == "A"


async def test_a_plain_batch_function_is_named_in_the_error(kind: Kind, clock: ManualClock) -> None:
    def lookup(items: Sequence[str]) -> Any:
        return list(items)

    async with make(kind, lookup, clock=clock, size=1) as acc:
        (task,) = await start(acc, "a")
        error = await failure_of(task)
    assert isinstance(error, TypeError)
    assert "lookup() returned list, not an awaitable" in str(error)
    assert "asyncio.to_thread" in str(error)


async def test_one_callers_context_does_not_reach_another(kind: Kind, clock: ManualClock) -> None:
    def fail(items: Sequence[str]) -> Any:
        raise ValueError("batch")

    async with make(kind, Batch(fail), clock=clock, size=2) as acc:

        async def handling_something_private() -> None:
            try:
                raise PermissionError("tenant A's private detail")
            except PermissionError:
                await acc.submit("a")

        first = asyncio.create_task(handling_something_private())
        await settle()
        (second,) = await start(acc, "b")
        error = await failure_of(second)
        await failure_of(first)
    assert error.__context__ is None
