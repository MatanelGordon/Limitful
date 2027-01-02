"""Leaving nested `async with` blocks, and closing either layer in either mode.

`inner` is entered first and called from inside `outer`'s jobs, so it closes last.
"""

import asyncio
from typing import Any

import pytest
from _core_helpers import Bench, clean_loop  # noqa: F401

import limitful
from limitful import (
    ControllerClosedError,
    JobCancelledError,
    RateController,
    SlidingWindow,
    StateChanged,
    ThroughputController,
)
from limitful.testing import EventRecorder, ManualClock, settle


def _layers(
    clock: ManualClock, **options: Any
) -> tuple[RateController, ThroughputController, Bench]:
    inner = RateController(1, clock=clock, name="inner", **options)
    outer = ThroughputController(
        2, 10, strategy=SlidingWindow(), clock=clock, name="outer", **options
    )
    return inner, outer, Bench()


async def _submit(
    outer: ThroughputController, inner: RateController, bench: Bench, names: str
) -> list["asyncio.Task[str]"]:
    tasks = [asyncio.create_task(outer.run(inner.run, bench.job, name)) for name in names]
    await settle()
    return tasks


async def _stage(task: "asyncio.Task[str]") -> str:
    with pytest.raises(JobCancelledError) as gone:
        await task
    return f"{gone.value.source}:{gone.value.stage}"


# LC-001: the nested exit drains the outer queue through the still open inner one.
@pytest.mark.parametrize("body_fails", [False, True])
async def test_leaving_nested_blocks_drains_outer_then_inner(
    body_fails: bool, clock: ManualClock, recorder: EventRecorder
) -> None:
    inner, outer, bench = _layers(clock)
    inner.subscribe(recorder)
    outer.subscribe(recorder)
    tasks: list[asyncio.Task[str]] = []

    async def use() -> None:
        async with inner, outer:
            tasks.extend(await _submit(outer, inner, bench, "abc"))
            if body_fails:
                raise KeyError("body")

    using = asyncio.create_task(use())
    await settle()
    assert (outer.snapshot().state, inner.snapshot().state) == ("draining", "running")
    bench.release_all()
    await settle()
    assert not using.done()  # c still waits for its start
    await clock.advance(10)
    if body_fails:
        with pytest.raises(KeyError):
            await using
    else:
        await using
    assert await asyncio.gather(*tasks) == ["a", "b", "c"]
    closed = [e.source for e in recorder.of_type(StateChanged) if e.current == "closed"]
    assert closed == ["outer", "inner"]
    assert clock.pending_timers == 0


# LC-002: cancel-pending outside ends queued jobs and cancels running ones in both layers.
async def test_cancel_pending_outside_empties_both_layers(clock: ManualClock) -> None:
    inner, outer, bench = _layers(clock)
    async with inner, outer:
        a, b, c = await _submit(outer, inner, bench, "abc")
        await outer.aclose(mode="cancel-pending")
        assert await _stage(a) == "outer:executing"
        assert await _stage(b) == "outer:executing"
        assert await _stage(c) == "outer:queued"
        await settle()
        assert (inner.snapshot().in_flight, inner.snapshot().queued) == (0, 0)
    assert (bench.started, bench.cancelled) == (["a"], ["a"])
    assert clock.pending_timers == 0


# LC-002, LC-004: cancel-pending inside, the wrong order, still answers every outer job.
async def test_cancel_pending_inside_answers_every_outer_job(clock: ManualClock) -> None:
    inner, outer, bench = _layers(clock)
    async with inner, outer:
        a, b, c = await _submit(outer, inner, bench, "abc")
        await inner.aclose(mode="cancel-pending")
        assert await _stage(a) == "inner:executing"
        assert await _stage(b) == "inner:queued"
        await clock.advance(10)
        with pytest.raises(ControllerClosedError) as refused:
            await c
        assert refused.value.source == "inner"
    assert bench.started == ["a"]


# LC-010: escalating an outer drain cancels what it queued and what it runs.
async def test_escalating_an_outer_drain(clock: ManualClock) -> None:
    inner, outer, bench = _layers(clock)
    async with inner:
        a, b, c = await _submit(outer, inner, bench, "abc")
        draining = asyncio.create_task(outer.aclose())
        await settle()
        assert not draining.done()
        await outer.aclose(mode="cancel-pending")
        await draining
        assert [await _stage(task) for task in (a, b, c)] == [
            "outer:executing",
            "outer:executing",
            "outer:queued",
        ]
    assert bench.started == ["a"]


# D-248: a grace period on the outer layer ends a nested drain that would not end.
async def test_a_grace_period_ends_a_nested_drain(clock: ManualClock) -> None:
    inner, outer, bench = _layers(clock, graceful_shutdown_period=3)
    tasks: list[asyncio.Task[str]] = []

    async def use() -> None:
        async with inner, outer:
            tasks.extend(await _submit(outer, inner, bench, "abc"))

    using = asyncio.create_task(use())
    await settle()
    await clock.advance(2)
    assert not using.done()
    await clock.advance(1)
    await using
    assert [await _stage(task) for task in tasks] == [
        "outer:executing",
        "outer:executing",
        "outer:queued",
    ]
    assert clock.pending_timers == 0


# The documented rule that cancelling `aclose` stops the waiting, not the shutdown, in a
# nest: the exit moves on to the inner block, which then refuses what outer still holds.
async def test_cancelling_a_nested_exit_closes_the_inner_layer_early(clock: ManualClock) -> None:
    inner, outer, bench = _layers(clock)
    tasks: list[asyncio.Task[str]] = []

    async def use() -> None:
        async with inner, outer:
            tasks.extend(await _submit(outer, inner, bench, "abc"))

    using = asyncio.create_task(use())
    await settle()
    using.cancel()
    await settle()
    assert (outer.snapshot().state, inner.snapshot().state) == ("draining", "draining")
    bench.release_all()
    await clock.advance(10)
    with pytest.raises(asyncio.CancelledError):
        await using
    assert await asyncio.gather(*tasks[:2]) == ["a", "b"]
    with pytest.raises(ControllerClosedError):
        await tasks[2]


# LC-001, D-261: drain waits through the backoff of a retry inside a nested pair.
@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
async def test_closing_during_an_inner_backoff(mode: str, clock: ManualClock) -> None:
    attempts: list[int] = []

    async def flaky() -> str:
        attempts.append(1)
        if len(attempts) == 1:
            raise ConnectionError("first")
        return "done"

    retrying = limitful.retry(attempts=2, delay=10, clock=clock)(flaky)
    inner, outer, _ = _layers(clock)
    async with inner, outer:
        job = asyncio.create_task(outer.run(inner.run, retrying))
        await settle()
        closing = asyncio.create_task(
            outer.aclose(mode="drain" if mode == "drain" else "cancel-pending")
        )
        await settle()
        if mode == "drain":
            assert not closing.done()
            await clock.advance(10)
            assert await job == "done"
        else:
            with pytest.raises(JobCancelledError):
                await job
        await closing
    assert len(attempts) == (2 if mode == "drain" else 1)
    assert clock.pending_timers == 0
