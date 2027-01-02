"""Cancellation is terminal at every await (INV-5), and the caller always sees it."""

import asyncio
from typing import Any

import pytest

import limitful
from limitful import OutcomeClass, RetryContext, RetryEvent
from limitful.testing import ManualClock, settle


def transient(error: Exception, context: RetryContext) -> OutcomeClass:
    return "transient-failure"


# RD-006: cancellation during an attempt is terminal.
# RD-008: `on` and `classify` cannot turn it into a retry.
async def test_cancelling_during_an_attempt_cancels_it(clock: ManualClock) -> None:
    calls = 0
    cancelled_inside = False
    events: list[RetryEvent] = []

    async def fn() -> None:
        nonlocal calls, cancelled_inside
        calls += 1
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            cancelled_inside = True
            raise

    policy = limitful.retry(classify=transient, on_event=events.append, clock=clock)
    task = asyncio.create_task(policy.run(fn))
    await settle()

    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task
    await clock.advance(10.0)
    assert (calls, cancelled_inside, events) == (1, True, [])
    assert clock.pending_timers == 0


# RD-007: cancellation during backoff abandons the remaining delay at once.
async def test_cancelling_during_backoff_ends_the_wait(clock: ManualClock) -> None:
    calls = 0

    async def fn() -> None:
        nonlocal calls
        calls += 1
        raise ConnectionError("down")

    task = asyncio.create_task(limitful.retry(delay=5.0, clock=clock).run(fn))
    await clock.advance(1.0)
    assert clock.pending_timers == 1

    task.cancel()
    await settle()

    assert task.cancelled()
    assert clock.pending_timers == 0
    await clock.advance(60.0)
    assert calls == 1


# RD-007: the delay has just ended, and whichever tick the cancellation then lands on,
# no attempt starts after it.
@pytest.mark.parametrize("ticks", range(30))
async def test_cancelling_at_the_instant_the_delay_ends(ticks: int, clock: ManualClock) -> None:
    calls = 0
    asked = False
    late = 0
    task: asyncio.Task[None]

    async def fn() -> None:
        nonlocal calls, late
        calls += 1
        late += asked
        raise ConnectionError("down")

    async def cancel_after_ten() -> None:
        nonlocal asked
        await clock.sleep_until(10.0)
        for _ in range(ticks):
            await asyncio.sleep(0)
        asked = task.cancel()

    canceller = asyncio.create_task(cancel_after_ten())
    await settle()  # armed first, so it wakes first at the shared deadline
    task = asyncio.create_task(limitful.retry(delay=10.0, clock=clock).run(fn))
    await clock.advance(10.0)
    await canceller
    await settle()

    assert task.cancelled()
    assert late == 0 and clock.pending_timers == 0
    if ticks == 0:
        assert calls == 1


# RD-006, RD-007: an attempt's task starts a tick after it is made; a cancellation
# that lands in between must still stop it.
@pytest.mark.parametrize("ticks", range(30))
async def test_no_attempt_starts_after_the_caller_was_cancelled(
    ticks: int, clock: ManualClock
) -> None:
    asked = False
    late = 0

    async def fn() -> None:
        nonlocal late
        late += asked
        raise ConnectionError("down")

    task = asyncio.create_task(limitful.retry(attempts=100, delay=0, clock=clock).run(fn))
    for _ in range(ticks):
        await asyncio.sleep(0)
    asked = task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task
    assert late == 0


async def test_a_zero_delay_still_lets_cancellation_in() -> None:
    calls = 0

    async def fn() -> None:
        nonlocal calls
        calls += 1
        raise ConnectionError("down")

    task = asyncio.create_task(limitful.retry(attempts=1_000_000, delay=0).run(fn))
    for _ in range(5):
        await asyncio.sleep(0)
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task
    assert calls < 10


# RD-006: a function that turns the cancellation into its own error is not retried,
# and the caller's cancellation is not lost.
async def test_a_function_cannot_swallow_the_cancellation(clock: ManualClock) -> None:
    calls = 0

    async def fn() -> None:
        nonlocal calls
        calls += 1
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            raise ConnectionError("the library turned it into this") from None

    task = asyncio.create_task(limitful.retry(classify=transient, clock=clock).run(fn))
    await settle()
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task
    assert task.cancelled()
    assert calls == 1 and clock.pending_timers == 0


async def test_a_clock_that_swallows_the_cancellation_cannot_start_an_attempt() -> None:
    calls = 0

    class Stubborn:
        def now(self) -> float:
            return 0.0

        async def sleep_until(self, deadline: float, /) -> None:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                return

    async def fn() -> None:
        nonlocal calls
        calls += 1
        raise ConnectionError("down")

    task = asyncio.create_task(limitful.retry(clock=Stubborn()).run(fn))
    await settle()
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task
    assert calls == 1


async def test_a_cancellation_raised_by_a_hook_is_not_lost(clock: ManualClock) -> None:
    task: asyncio.Task[Any]

    def cancel_the_caller(_: RetryEvent) -> None:
        task.cancel()

    async def fn() -> None:
        raise ConnectionError("down")

    policy = limitful.retry(attempts=1, on_event=cancel_the_caller, clock=clock)
    task = asyncio.create_task(policy.run(fn))

    with pytest.raises(asyncio.CancelledError):
        await task


# The caller's own budget across attempts and backoff (PY-012).
async def test_a_callers_timeout_ends_retrying(clock: ManualClock) -> None:
    async def fn() -> None:
        raise ConnectionError("down")

    async def call() -> None:
        async with asyncio.timeout(0):
            await limitful.retry(attempts=10, delay=5.0, clock=clock).run(fn)

    with pytest.raises(TimeoutError):
        await call()
    assert clock.pending_timers == 0


async def test_an_earlier_swallowed_cancellation_does_not_stop_a_later_retry() -> None:
    calls = 0

    async def fn() -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise ConnectionError("down")
        return "sent"

    async def cleanup_after_cancel() -> str:
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            # Code that keeps going without `uncancel()`, as cleanup often does.
            return await limitful.retry(delay=0).run(fn)
        return "not cancelled"

    task = asyncio.create_task(cleanup_after_cancel())
    await settle()
    task.cancel()

    assert await task == "sent"
    assert calls == 2


async def test_an_inner_timeout_is_an_ordinary_failure(clock: ManualClock) -> None:
    calls = 0

    async def fn() -> str:
        nonlocal calls
        calls += 1
        if calls == 1:
            async with asyncio.timeout(0):
                await asyncio.Event().wait()
        return "done"

    assert await limitful.retry(delay=0, clock=clock).run(fn) == "done"
    assert calls == 2


# A TaskGroup cancels its parent task and takes the request back: not the caller's.
async def test_a_task_group_failure_inside_is_an_ordinary_failure() -> None:
    calls = 0

    async def fail() -> None:
        raise ConnectionError("child")

    async def fn() -> None:
        nonlocal calls
        calls += 1
        async with asyncio.TaskGroup() as group:
            group.create_task(fail())
            await asyncio.Event().wait()

    with pytest.raises(limitful.RetryExhaustedError):
        await limitful.retry(delay=0).run(fn)

    assert calls == 3


# RD-006: a hook that cancels the caller delivers that cancellation once, so the
# caller's own cleanup is not cancelled a second time.
@pytest.mark.parametrize(
    ("failure", "attempts"),
    [(ConnectionError, 1), (ValueError, 3), (ConnectionError, 3)],
    ids=["exhausted", "not-retried", "before-backoff"],
)
async def test_a_cancellation_from_a_hook_is_delivered_once(
    failure: type[Exception], attempts: int, clock: ManualClock
) -> None:
    cleaned = False
    task: asyncio.Task[None]

    def cancel_the_caller(_: RetryEvent) -> None:
        task.cancel()

    async def fn() -> None:
        raise failure("down")

    policy = limitful.retry(
        attempts=attempts, on=ConnectionError, on_event=cancel_the_caller, clock=clock
    )

    async def caller() -> None:
        nonlocal cleaned
        try:
            await policy.run(fn)
        finally:
            await asyncio.sleep(0)
            cleaned = True

    task = asyncio.create_task(caller())

    with pytest.raises(asyncio.CancelledError):
        await task
    assert cleaned and task.cancelling() == 1
    assert clock.pending_timers == 0
