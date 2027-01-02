"""Cancelling a caller of `submit`, `flush` or `aclose` at each stage it can be in."""

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from typing import Any

import pytest
from _accumulator_helpers import KINDS, Batch, Kind, make, start

from limitful import AsyncAccumulator, JobFinished, TimedOutError, Wait
from limitful.testing import EventRecorder, ManualClock, settle

pytestmark = pytest.mark.parametrize("kind", KINDS)

STAGES = [
    "before-first-step",
    "same-tick",
    "waiting-room",
    "queued",
    "closed",
    "running",
    "timed-out",
]


async def reach(
    stage: str,
    acc: AsyncAccumulator[str, str],
    clock: ManualClock,
    others: list["asyncio.Task[str]"],
) -> "asyncio.Task[str]":
    """Bring the item `x` to `stage` and return its caller's task."""
    if stage == "before-first-step":
        return asyncio.create_task(acc.submit("x"))
    if stage == "same-tick":
        # The batch is closed and its task created, but the function has not started.
        others += await start(acc, "a")
        target = asyncio.create_task(acc.submit("x"))
        await asyncio.sleep(0)
        return target
    if stage == "waiting-room":
        others += await start(acc, *"abcdef")  # ab run, cd queue, ef wait
        return (await start(acc, "x"))[0]
    if stage == "queued":
        others += await start(acc, "a", "b")
        return (await start(acc, "x"))[0]
    if stage in ("closed", "running", "timed-out"):
        target = (await start(acc, "x"))[0]
        others += await start(acc, "a")
        if stage == "timed-out":
            await clock.advance(50.0)
        return target
    raise AssertionError(stage)


# QA-007, AA-013, AA-025: a cancelled caller leaves no entry, slot, timer or task behind
@pytest.mark.parametrize("stage", STAGES)
async def test_cancelling_a_submitter(
    kind: Kind,
    clock: ManualClock,
    recorder: EventRecorder,
    loop_errors: list[dict[str, Any]],
    stage: str,
) -> None:
    batch = Batch(gated=stage != "closed")
    gate: list[Any] = []

    class Held:
        name = "held"

        async def run(self, fn: Callable[..., Awaitable[Any]], /, *args: Any) -> Any:
            hold = asyncio.Event()
            gate.append(hold)
            await hold.wait()
            return await fn(*args)

    options: dict[str, Any] = {"controller": Held()} if stage == "closed" else {}
    undone: list[str] = []

    async def compensate(context: Any) -> None:
        undone.extend(entry.item for entry in context.affected)

    async with make(
        kind,
        batch,
        clock=clock,
        size=2,
        max_queued=2,
        overflow=Wait(max_waiting=3),
        item_execution_timeout=40.0,
        pre_admission_timeout=100.0,
        queue_wait_timeout=100.0,
        compensate=compensate,
        **options,
    ) as acc:
        acc.subscribe(recorder)
        others: list[asyncio.Task[str]] = []
        target = await reach(stage, acc, clock, others)
        ran_before = any("x" in call for call in batch.calls)
        swallowed = target.done()

        target.cancel()
        await settle()

        assert target.done()
        assert target.cancelled() != swallowed
        for hold in gate:
            hold.set()
        await batch.open()
        await clock.advance(1.0)
        for hold in gate:
            hold.set()
        await settle()

    # Nobody else was cancelled: each got a result or, past the timeout, its own error.
    assert all(task.done() and not task.cancelled() for task in others)
    expected = {TimedOutError} if stage == "timed-out" else {type(None)}
    assert {type(task.exception()) for task in others} <= expected
    if swallowed:
        assert isinstance(target.exception(), TimedOutError)
    # An item that had not started executing never does; one that had is offered for undoing.
    ran = any("x" in call for call in batch.calls)
    assert ran == ran_before
    assert undone.count("x") == (1 if ran else 0)
    finished = [event.job_id for event in recorder.of_type(JobFinished)]
    assert len(finished) == len(set(finished))
    snapshot = acc.snapshot()
    assert (snapshot.queued, snapshot.in_flight_batches) == (0, 0)
    assert clock.pending_timers == 0
    assert loop_errors == []
    await settle()
    assert len(asyncio.all_tasks()) == 1


# The caller's CancelledError is never swallowed, also under asyncio.timeout.
async def test_the_callers_own_timeout_is_a_plain_timeout_error(
    kind: Kind, clock: ManualClock
) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=1) as acc:

        async def impatient() -> str:
            async with asyncio.timeout(None) as scope:
                asyncio.get_running_loop().call_soon(scope.reschedule, 0.0)
                return await acc.submit("a")

        with pytest.raises(TimeoutError) as raised:
            await impatient()
        assert type(raised.value) is TimeoutError
        await batch.open()


async def test_task_group_cancellation_passes_through(kind: Kind, clock: ManualClock) -> None:
    batch = Batch(gated=True)
    async with make(kind, batch, clock=clock, size=2) as acc:
        with pytest.raises(KeyError):
            async with asyncio.timeout(None):
                try:
                    async with asyncio.TaskGroup() as group:
                        group.create_task(acc.submit("a"))

                        async def fail() -> None:
                            raise KeyError("sibling")

                        group.create_task(fail())
                except* KeyError as errors:
                    raise errors.exceptions[0] from None
        await clock.advance(1.0)
        assert batch.calls == []


# Cancelling a flush or an aclose at each point leaves the shutdown and batches running.
@pytest.mark.parametrize("call", ["flush", "drain", "cancel-pending"])
@pytest.mark.parametrize("steps", [0, 1, 2, 3])
async def test_cancelling_a_waiter_on_the_accumulator(
    kind: Kind, clock: ManualClock, call: str, steps: int, loop_errors: list[dict[str, Any]]
) -> None:
    release = asyncio.Event()
    seen: list[list[str]] = []

    async def slow(items: Sequence[str]) -> list[str | Exception]:
        seen.append(list(items))
        while not release.is_set():
            try:
                await release.wait()
            except asyncio.CancelledError:
                continue
        return list(items)

    acc = make(kind, slow, clock=clock, size=1)
    tasks = await start(acc, "a", "b")
    waiter = asyncio.create_task(
        acc.flush() if call == "flush" else acc.aclose(mode=call)  # type: ignore[arg-type]  # parametrized mode
    )
    for _ in range(steps):
        await asyncio.sleep(0)
    waiter.cancel()
    await settle()

    assert waiter.cancelled()
    release.set()
    await settle()
    await acc.aclose()
    assert all(task.done() for task in tasks)
    await asyncio.gather(*tasks, return_exceptions=True)
    assert seen[0] == ["a"]
    assert clock.pending_timers == 0
    assert loop_errors == []
    await settle()
    assert len(asyncio.all_tasks()) == 1


# Cancelling the caller of a submission whose batch is being compensated changes nothing.
async def test_cancelling_during_compensation(
    kind: Kind, clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> None:
    batch = Batch(gated=True)
    gate = asyncio.Event()
    contexts: list[Any] = []

    async def compensate(context: Any) -> None:
        contexts.append(context)
        await gate.wait()

    async with make(kind, batch, clock=clock, size=2, compensate=compensate) as acc:
        tasks = await start(acc, "a", "b")
        tasks[0].cancel()
        await settle()
        await batch.release()
        assert len(contexts) == 1

        tasks[1].cancel()  # already answered: nothing to cancel
        await settle()
        assert tasks[1].result() == "B"
        gate.set()

    assert [entry.item for entry in contexts[0].affected] == ["a"]
    assert loop_errors == []
