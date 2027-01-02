"""How a batch's result is matched back to its callers."""

import asyncio
from collections.abc import Mapping, Sequence
from typing import Any

import pytest
from _accumulator_helpers import KINDS, Batch, Kind, failure_of, make, start

from limitful import (
    AsyncAccumulator,
    ContractViolationError,
    Err,
    JobCancelledError,
    JobFinished,
    Ok,
    QueueFullError,
    TaskFailedError,
    capture,
)
from limitful.testing import EventRecorder, ManualClock, settle

pytestmark = pytest.mark.parametrize("kind", KINDS)


async def run_batch(
    kind: Kind, clock: ManualClock, batch: Batch, *items: str, **options: Any
) -> list["asyncio.Task[str]"]:
    async with make(kind, batch, clock=clock, size=len(items), **options) as acc:
        tasks = await start(acc, *items)
    return tasks


# AA-002: each caller receives only its own outcome, in positional correspondence
async def test_results_follow_input_order(kind: Kind, clock: ManualClock) -> None:
    tasks = await run_batch(kind, clock, Batch(), "x", "y", "z")
    assert [task.result() for task in tasks] == ["X", "Y", "Z"]


# AA-002: an Exception instance in a slot fails only that item
async def test_an_exception_entry_fails_only_its_item(
    kind: Kind, clock: ManualClock, recorder: EventRecorder
) -> None:
    bad = ValueError("bad item")
    batch = Batch(lambda items: ["A", bad, "C"])
    async with make(kind, batch, clock=clock, size=3) as acc:
        acc.subscribe(recorder)
        tasks = await start(acc, "a", "b", "c")

    assert tasks[0].result() == "A"
    assert await failure_of(tasks[1]) is bad
    assert tasks[2].result() == "C"
    assert [event.outcome for event in recorder.of_type(JobFinished)] == [
        "succeeded",
        "failed",
        "succeeded",
    ]


# ER-004, ER-005: a failure from the batch function is TaskFailedError under capture
async def test_capture_wraps_an_item_failure(kind: Kind, clock: ManualClock) -> None:
    bad = ValueError("bad item")
    async with make(kind, Batch(lambda items: ["A", bad]), clock=clock, size=2, name="b") as acc:
        first = asyncio.create_task(capture(acc.submit("a", id="first")))
        second = asyncio.create_task(capture(acc.submit("b", id="second")))
        good, failed = await asyncio.gather(first, second)

    assert good == Ok("A")
    assert isinstance(failed, Err)
    assert isinstance(failed.error, TaskFailedError)
    assert failed.error.cause is bad
    assert (failed.error.source, failed.error.job_id) == ("b", "second")


# AA-010, ER-004: a raising batch fails every item with the same exception
async def test_a_raising_batch_fails_every_item(
    kind: Kind, clock: ManualClock, recorder: EventRecorder
) -> None:
    boom = RuntimeError("down")

    def raise_boom(_items: Sequence[str]) -> list[str]:
        raise boom

    async with make(kind, Batch(raise_boom), clock=clock, size=3, name="b") as acc:
        acc.subscribe(recorder)
        outcomes = await asyncio.gather(*(capture(acc.submit(item, id=item)) for item in "abc"))

    for item, outcome in zip("abc", outcomes, strict=True):
        assert isinstance(outcome, Err)
        assert isinstance(outcome.error, TaskFailedError)
        assert outcome.error.cause is boom
        # One instance reaches three callers; each stamps its own job.
        assert outcome.error.job_id == item
    assert [event.error for event in recorder.of_type(JobFinished)] == [boom, boom, boom]


# AA-010: a plain await sees the batch's own exception, unchanged
async def test_a_plain_await_raises_the_batch_exception(kind: Kind, clock: ManualClock) -> None:
    boom = RuntimeError("down")

    def raise_boom(_items: Sequence[str]) -> list[str]:
        raise boom

    tasks = await run_batch(kind, clock, Batch(raise_boom), "a", "b")
    assert await failure_of(tasks[0]) is boom
    assert await failure_of(tasks[1]) is boom


# AA-010: a failure is isolated to its batch
async def test_the_next_batch_is_unaffected(kind: Kind, clock: ManualClock) -> None:
    def flaky(items: Sequence[str]) -> list[str]:
        if "a" in items:
            raise RuntimeError("down")
        return [item.upper() for item in items]

    async with make(kind, Batch(flaky), clock=clock, size=1) as acc:
        tasks = await start(acc, "a", "b")
    assert isinstance(await failure_of(tasks[0]), RuntimeError)
    assert tasks[1].result() == "B"


# AA-010: a batch function that raises a Limitful error of its own still failed the job
async def test_a_nested_library_error_is_the_jobs_failure(kind: Kind, clock: ManualClock) -> None:
    inner = QueueFullError(source="gate")

    def raise_inner(_items: Sequence[str]) -> list[str]:
        raise inner

    async with make(kind, Batch(raise_inner), clock=clock, size=1, name="b") as acc:
        outcome = await capture(acc.submit("a"))

    assert isinstance(outcome, Err)
    assert isinstance(outcome.error, TaskFailedError)
    assert outcome.error.cause is inner


# AA-010: a batch that raises CancelledError of its own is not the caller's cancellation
async def test_a_batch_that_cancels_itself_reports_a_library_cancellation(
    kind: Kind, clock: ManualClock
) -> None:
    def cancel_self(_items: Sequence[str]) -> list[str]:
        raise asyncio.CancelledError

    tasks = await run_batch(kind, clock, Batch(cancel_self), "a")
    error = await failure_of(tasks[0])
    assert isinstance(error, JobCancelledError)
    assert error.stage == "executing"
    assert isinstance(error.__cause__, asyncio.CancelledError)


# AA-010: a BaseException reaches the callers rather than vanishing
async def test_a_base_exception_reaches_every_caller(kind: Kind, clock: ManualClock) -> None:
    class Stop(BaseException):
        pass

    stop = Stop()

    def raise_stop(_items: Sequence[str]) -> list[str]:
        raise stop

    tasks = await run_batch(kind, clock, Batch(raise_stop), "a", "b")
    assert await failure_of(tasks[0]) is stop
    assert await failure_of(tasks[1]) is stop


# AA-002: a CancelledError instance in a slot is never handed out as a value
async def test_a_cancelled_entry_is_a_library_cancellation(kind: Kind, clock: ManualClock) -> None:
    batch = Batch(lambda items: [asyncio.CancelledError(), "B"])
    tasks = await run_batch(kind, clock, batch, "a", "b")
    assert isinstance(await failure_of(tasks[0]), JobCancelledError)
    assert tasks[1].result() == "B"


# AA-008, AA-009: fewer or more outcomes than inputs fails the whole batch by default
@pytest.mark.parametrize("returned", [[], ["A"], ["A", "B", "C", "D"]])
async def test_a_wrong_count_fails_every_item(
    kind: Kind, clock: ManualClock, returned: list[str]
) -> None:
    async with make(kind, Batch(lambda _: returned), clock=clock, size=3, name="b") as acc:
        outcomes = await asyncio.gather(*(capture(acc.submit(item, id=item)) for item in "abc"))

    for item, outcome in zip("abc", outcomes, strict=True):
        assert isinstance(outcome, Err)
        assert type(outcome.error) is ContractViolationError
        assert (outcome.error.source, outcome.error.job_id) == ("b", item)


# AA-008: a result that is not a sequence is a contract violation, not a guess
@pytest.mark.parametrize("returned", [None, "AB", b"AB", {"A": 1, "B": 2}, 7])
async def test_a_non_sequence_result_fails_every_item(
    kind: Kind, clock: ManualClock, returned: object
) -> None:
    tasks = await run_batch(kind, clock, Batch(lambda _: returned), "a", "b")
    for task in tasks:
        assert isinstance(await failure_of(task), ContractViolationError)


# AA-023: lenient mode maps the returned prefix in order and fails the rest
async def test_fail_missing_maps_the_prefix(kind: Kind, clock: ManualClock) -> None:
    tasks = await run_batch(
        kind, clock, Batch(lambda _: ["A"]), "a", "b", "c", mismatch="fail-missing"
    )
    assert tasks[0].result() == "A"
    assert isinstance(await failure_of(tasks[1]), ContractViolationError)
    assert isinstance(await failure_of(tasks[2]), ContractViolationError)


# AA-023: surplus outcomes in lenient mode are beyond the prefix and ignored
async def test_fail_missing_ignores_the_surplus(kind: Kind, clock: ManualClock) -> None:
    tasks = await run_batch(
        kind, clock, Batch(lambda _: ["A", "B", "C"]), "a", "b", mismatch="fail-missing"
    )
    assert [task.result() for task in tasks] == ["A", "B"]


async def run_keyed(
    kind: Kind,
    clock: ManualClock,
    batch: Batch,
    *items: str,
    **options: Any,
) -> list["asyncio.Task[str]"]:
    async with make(
        kind, batch, clock=clock, size=len(items), key=lambda item: item[0], **options
    ) as acc:
        tasks = await start(acc, *items)
    return tasks


# AA-011: keyed correlation returns each caller's outcome whatever the order
async def test_keyed_results_follow_the_key(kind: Kind, clock: ManualClock) -> None:
    def reversed_map(items: Sequence[str]) -> Mapping[str, str | Exception]:
        return {item[0]: item.upper() for item in reversed(items)}

    tasks = await run_keyed(kind, clock, Batch(reversed_map), "ax", "by", "cz")
    assert [task.result() for task in tasks] == ["AX", "BY", "CZ"]


# AA-011: a keyed entry that is an exception fails only its item, and unknown keys are ignored
async def test_keyed_entries_fail_separately(kind: Kind, clock: ManualClock) -> None:
    bad = LookupError("gone")
    batch = Batch(lambda _: {"a": "A", "b": bad, "zz": "nobody asked"})
    tasks = await run_keyed(kind, clock, batch, "ax", "by")
    assert tasks[0].result() == "A"
    assert await failure_of(tasks[1]) is bad


# AA-011: two items with one key share that key's entry
async def test_items_with_the_same_key_get_the_same_entry(kind: Kind, clock: ManualClock) -> None:
    batch = Batch(lambda _: {"a": "A"})
    tasks = await run_keyed(kind, clock, batch, "a1", "a2")
    assert [task.result() for task in tasks] == ["A", "A"]
    assert batch.calls == [["a1", "a2"]]


# AA-022: a missing keyed result fails the whole batch by default
async def test_a_missing_key_fails_the_whole_batch(kind: Kind, clock: ManualClock) -> None:
    tasks = await run_keyed(kind, clock, Batch(lambda _: {"a": "A"}), "ax", "by")
    for task in tasks:
        assert isinstance(await failure_of(task), ContractViolationError)


# AA-022: a keyed batch must return a mapping
async def test_a_keyed_batch_that_returns_a_list_fails(kind: Kind, clock: ManualClock) -> None:
    tasks = await run_keyed(kind, clock, Batch(lambda _: ["A"]), "ax")
    assert isinstance(await failure_of(tasks[0]), ContractViolationError)


class Lazy(Mapping[str, str]):
    """A mapping whose lookups fail, as a lazy database row would."""

    def __init__(self, error: Exception) -> None:
        self.error = error

    def __getitem__(self, key: str) -> str:
        raise self.error

    def __contains__(self, key: object) -> bool:
        return True

    def __iter__(self) -> Any:
        return iter(())

    def __len__(self) -> int:
        return 0


# AA-010: an error while reading the result is the batch's failure
async def test_a_result_that_raises_when_read_fails_the_batch(
    kind: Kind, clock: ManualClock
) -> None:
    error = OSError("cursor closed")
    tasks = await run_keyed(kind, clock, Batch(lambda _: Lazy(error)), "ax", "by")
    assert await failure_of(tasks[0]) is error
    assert await failure_of(tasks[1]) is error


# The key identifies the whole request, so it is computed once at submit.
async def test_the_key_is_computed_once_at_submit(kind: Kind, clock: ManualClock) -> None:
    keyed: list[str] = []

    def key(item: str) -> str:
        keyed.append(item)
        return item

    batch = Batch(lambda items: {item: item for item in items})
    async with make(kind, batch, clock=clock, size=2, key=key) as acc:
        tasks = await start(acc, "a")
        assert keyed == ["a"]
        tasks += await start(acc, "b")
    assert keyed == ["a", "b"]
    assert [task.result() for task in tasks] == ["a", "b"]


async def test_a_key_that_raises_fails_only_its_submission(kind: Kind, clock: ManualClock) -> None:
    def key(item: str) -> str:
        if item == "bad":
            raise KeyError(item)
        return item

    batch = Batch(lambda items: {item: item for item in items})
    async with make(kind, batch, clock=clock, size=2, key=key) as acc:
        bad, good = await start(acc, "bad", "good")
        assert isinstance(await failure_of(bad), KeyError)
        assert acc.snapshot().queued == 1
    assert good.result() == "good"
    assert batch.calls == [["good"]]


async def test_an_unhashable_key_is_refused_at_submit(kind: Kind, clock: ManualClock) -> None:
    async with make(kind, Batch(), clock=clock, key=lambda item: [item]) as acc:
        with pytest.raises(TypeError):
            await acc.submit("a")
        assert acc.snapshot().queued == 0


# The error each caller raises does not grow a traceback from the callers before it.
async def test_a_shared_exception_does_not_accumulate_frames(
    kind: Kind, clock: ManualClock
) -> None:
    def raise_boom(_items: Sequence[str]) -> list[str]:
        raise RuntimeError("down")

    async def depth(acc: AsyncAccumulator[str, str], item: str) -> int:
        try:
            await acc.submit(item)
        except RuntimeError as error:
            frames, trace = 0, error.__traceback__
            while trace is not None:
                frames, trace = frames + 1, trace.tb_next
            return frames
        raise AssertionError("expected the batch to fail")

    async with make(kind, Batch(raise_boom), clock=clock, size=4) as acc:
        depths = await asyncio.gather(*(depth(acc, item) for item in "abcd"))
    await settle()

    assert len(set(depths)) == 1
