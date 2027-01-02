"""The attempt hook, and what a retry stacked above a limiter holds."""

import asyncio
from collections.abc import Awaitable, Callable
from typing import Any, ParamSpec, TypeVar

import pytest

import limitful
from limitful import AttemptFailed, RetryEvent, RetryExhaustedError
from limitful.testing import ManualClock, settle

P = ParamSpec("P")
T = TypeVar("T")


class FakeGate:
    """One slot, standing in for a controller's `wrap` (the real one is not built yet)."""

    def __init__(self) -> None:
        self._slot = asyncio.Lock()
        self.in_flight = 0
        self.peak = 0
        self.admissions = 0

    def wrap(self, fn: Callable[P, Awaitable[T]]) -> Callable[P, Awaitable[T]]:
        async def limited(*args: P.args, **kwargs: P.kwargs) -> T:
            async with self._slot:
                self.admissions += 1
                self.in_flight += 1
                self.peak = max(self.peak, self.in_flight)
                try:
                    return await fn(*args, **kwargs)
                finally:
                    self.in_flight -= 1

        return limited


# RD-012: the hook fires once per failed attempt with the attempt number and error.
async def test_one_event_per_failed_attempt(clock: ManualClock) -> None:
    errors = [ConnectionError("1"), ConnectionError("2"), ConnectionError("3")]
    failures = list(errors)
    events: list[RetryEvent] = []

    async def fn() -> None:
        raise failures.pop(0)

    policy = limitful.retry(delay=2.0, on_event=events.append, clock=clock)
    task = asyncio.create_task(policy.run(fn))
    await clock.advance(4.0)
    with pytest.raises(RetryExhaustedError):
        await task

    assert events == [
        AttemptFailed("retry", 0.0, 1, errors[0], "transient-failure", 2.0),
        AttemptFailed("retry", 2.0, 2, errors[1], "transient-failure", 2.0),
        AttemptFailed("retry", 4.0, 3, errors[2], "transient-failure", None),
    ]


# RD-012: a declined failure is a failed attempt too; nothing follows it.
@pytest.mark.parametrize(
    ("options", "verdict"),
    [
        ({"on": ConnectionError}, "ignore"),
        ({"classify": lambda *_: "caller-error"}, "caller-error"),
    ],
)
async def test_a_declined_failure_is_announced_without_a_next_delay(
    options: dict[str, Any], verdict: str
) -> None:
    events: list[RetryEvent] = []
    original = ValueError("v")

    async def fn() -> None:
        raise original

    policy = limitful.retry(on_event=events.append, **options)
    with pytest.raises(ValueError):
        await policy.run(fn)

    [event] = events
    assert isinstance(event, AttemptFailed)
    assert (event.attempt, event.error) == (1, original)
    assert (event.classified_as, event.next_delay) == (verdict, None)


async def test_the_event_carries_the_classified_class_and_the_computed_delay(
    clock: ManualClock,
) -> None:
    events: list[RetryEvent] = []

    async def fn() -> None:
        raise ConnectionError("busy")

    policy = limitful.retry(
        attempts=2,
        backoff=lambda context: 7.0,
        classify=lambda *_: "overloaded",
        on_event=events.append,
        clock=clock,
    )
    task = asyncio.create_task(policy.run(fn))
    await clock.advance(7.0)
    with pytest.raises(RetryExhaustedError):
        await task

    assert [(e.classified_as, e.next_delay) for e in events if isinstance(e, AttemptFailed)] == [
        ("overloaded", 7.0),
        ("overloaded", None),
    ]


@pytest.mark.parametrize("raised", [LookupError("telemetry"), asyncio.CancelledError()])
async def test_a_raising_hook_is_reported_and_changes_nothing(
    raised: BaseException, loop_errors: list[dict[str, Any]]
) -> None:
    calls = 0

    def hook(_: RetryEvent) -> None:
        raise raised

    async def fn() -> str:
        nonlocal calls
        calls += 1
        if calls < 3:
            raise ConnectionError("down")
        return "done"

    assert await limitful.retry(delay=0, on_event=hook).run(fn) == "done"
    assert [context["exception"] for context in loop_errors] == [raised, raised]
    assert [context["listener"] for context in loop_errors] == [hook, hook]


# RD-013 (helper only): with a fake gate, no slot is held during backoff.
# RD-014 (helper only): every attempt is admitted again.
async def test_retry_above_a_limiter_holds_no_slot_during_backoff(clock: ManualClock) -> None:
    gate = FakeGate()
    calls = 0

    async def call_api() -> str:
        nonlocal calls
        calls += 1
        if calls < 3:
            raise ConnectionError("down")
        return "done"

    policy = limitful.retry(delay=5.0, clock=clock)
    task = asyncio.create_task(policy(gate.wrap(call_api))())
    for attempt in (1, 2):
        await settle()
        assert (gate.in_flight, gate.admissions) == (0, attempt)
        await clock.advance(5.0)

    assert await task == "done"
    assert (gate.admissions, gate.peak, gate.in_flight) == (3, 1, 0)


# RD-013 (helper only): another caller uses the slot while this one backs off.
async def test_the_slot_serves_others_during_backoff(clock: ManualClock) -> None:
    gate = FakeGate()
    order: list[str] = []

    async def call_api(name: str) -> None:
        order.append(name)
        if name == "flaky" and order.count("flaky") == 1:
            raise ConnectionError("down")

    resilient = limitful.retry(delay=5.0, clock=clock)(gate.wrap(call_api))
    flaky = asyncio.create_task(resilient("flaky"))
    await settle()
    await resilient("other")
    await clock.advance(5.0)
    await flaky

    assert order == ["flaky", "other", "flaky"]
