"""Delays on the injected clock, the backoff context, and `exponential_backoff`."""

import asyncio
import random
from collections.abc import Callable
from datetime import timedelta
from typing import Any

import pytest

import limitful
from limitful import RetryContext, RetryExhaustedError, RetryPolicy, exponential_backoff
from limitful.testing import ManualClock, settle


def context(attempt: int, rng: random.Random | None = None) -> RetryContext:
    return RetryContext(attempt, ValueError("v"), 0.0, rng or random.Random(0))


async def attempt_times(
    policy: RetryPolicy, clock: ManualClock, expected: list[float]
) -> list[float]:
    """Run an always-failing call, checking each attempt starts exactly on time."""
    started: list[float] = []

    async def fn() -> None:
        started.append(clock.now())
        raise ConnectionError("down")

    task = asyncio.create_task(policy.run(fn))
    await settle()
    for count, at in enumerate(expected[1:], start=1):
        await clock.advance(at - clock.now() - 0.001)
        assert len(started) == count, "an attempt started early"
        await clock.advance(0.001)
        assert len(started) == count + 1, "an attempt is late"
    with pytest.raises(RetryExhaustedError):
        await task
    assert clock.pending_timers == 0
    return started


# D-249: 100 ms, fixed, no jitter.
async def test_the_default_delay_is_a_tenth_of_a_second(clock: ManualClock) -> None:
    times = await attempt_times(limitful.retry(clock=clock), clock, [0.0, 0.1, 0.2])

    assert times == pytest.approx([0.0, 0.1, 0.2])


# RD-005: a fixed delay without a predicate.
@pytest.mark.parametrize("delay", [10.0, 10, timedelta(seconds=10)])
async def test_a_fixed_delay(delay: float | timedelta, clock: ManualClock) -> None:
    policy = limitful.retry(delay=delay, clock=clock)

    assert await attempt_times(policy, clock, [0.0, 10.0, 20.0]) == [0.0, 10.0, 20.0]


async def test_a_backoff_sets_each_delay(clock: ManualClock) -> None:
    def backoff(context: RetryContext) -> float | timedelta:
        return context.attempt if context.attempt == 1 else timedelta(seconds=5)

    policy = limitful.retry(backoff=backoff, clock=clock)

    assert await attempt_times(policy, clock, [0.0, 1.0, 6.0]) == [0.0, 1.0, 6.0]


# RD-011: the backoff receives the attempt, the error, the elapsed time and the random
# source, and only when another attempt follows.
async def test_the_backoff_context(clock: ManualClock) -> None:
    rng = random.Random(3)
    seen: list[RetryContext] = []
    errors = [ValueError("1"), ValueError("2"), ValueError("3")]
    failures = list(errors)

    def backoff(context: RetryContext) -> float:
        seen.append(context)
        return 4.0

    async def fn() -> None:
        await clock.sleep_until(clock.now() + 1.0)
        raise failures.pop(0)

    task = asyncio.create_task(limitful.retry(backoff=backoff, random=rng, clock=clock).run(fn))
    await clock.advance(11.0)

    with pytest.raises(RetryExhaustedError):
        await task
    assert [(c.attempt, c.error, c.elapsed) for c in seen] == [
        (1, errors[0], 1.0),
        (2, errors[1], 6.0),
    ]
    assert all(c.random is rng for c in seen)


async def test_classify_gets_the_same_context_on_every_failed_attempt(clock: ManualClock) -> None:
    seen: list[tuple[int, float]] = []

    def classify(error: Exception, context: RetryContext) -> limitful.OutcomeClass:
        seen.append((context.attempt, context.elapsed))
        return "transient-failure"

    policy = limitful.retry(delay=2.0, classify=classify, clock=clock)
    await attempt_times(policy, clock, [0.0, 2.0, 4.0])

    assert seen == [(1, 0.0), (2, 2.0), (3, 4.0)]


def test_the_context_is_frozen() -> None:
    frozen: Any = context(1)

    with pytest.raises(AttributeError):
        frozen.attempt = 2


async def test_a_raising_backoff_reaches_the_caller(clock: ManualClock) -> None:
    original = ValueError("v")
    calls: list[int] = []

    async def fn() -> None:
        calls.append(1)
        raise original

    def broken(context: RetryContext) -> float:
        raise LookupError("backoff is broken")

    with pytest.raises(LookupError, match="backoff is broken") as info:
        await limitful.retry(backoff=broken, clock=clock).run(fn)

    assert info.value.__context__ is original
    assert len(calls) == 1 and clock.pending_timers == 0


@pytest.mark.parametrize(
    ("value", "kind"),
    [(-1.0, ValueError), (float("nan"), ValueError), (float("inf"), ValueError), (None, TypeError)],
)
async def test_a_backoff_must_return_a_duration(value: Any, kind: type[Exception]) -> None:
    async def fn() -> None:
        raise ValueError("v")

    with pytest.raises(kind, match="backoff"):
        await limitful.retry(backoff=lambda _: value).run(fn)


async def test_a_zero_backoff_retries_without_a_timer(clock: ManualClock) -> None:
    async def fn() -> None:
        raise ValueError("v")

    with pytest.raises(RetryExhaustedError):
        await limitful.retry(backoff=lambda _: 0.0, clock=clock).run(fn)

    assert (clock.now(), clock.pending_timers) == (0.0, 0)


@pytest.mark.parametrize(
    ("attempt", "expected"), [(1, 0.1), (2, 0.2), (3, 0.4), (6, 3.2), (7, 5.0), (100_000, 5.0)]
)
def test_exponential_growth_is_capped(attempt: int, expected: float) -> None:
    backoff = exponential_backoff(base=0.1, maximum=5.0, jitter=False)

    assert backoff(context(attempt)) == pytest.approx(expected)


def test_a_huge_integer_multiplier_cannot_overflow() -> None:
    backoff = exponential_backoff(base=1, maximum=9, multiplier=10, jitter=False)

    assert backoff(context(10_000)) == 9.0


def test_durations_may_be_timedeltas_and_the_multiplier_may_be_one() -> None:
    backoff = exponential_backoff(
        base=timedelta(seconds=2), maximum=timedelta(seconds=2), multiplier=1.0, jitter=False
    )

    assert backoff(context(5)) == 2.0


def test_jitter_is_full_and_comes_from_the_context_random() -> None:
    backoff = exponential_backoff(base=1.0, maximum=3.0)
    rng, twin = random.Random(11), random.Random(11)
    state = random.getstate()

    delays = [backoff(context(attempt, rng)) for attempt in (1, 2, 3)]

    assert delays == [twin.uniform(0.0, cap) for cap in (1.0, 2.0, 3.0)]
    assert random.getstate() == state


# The policy's seeded source reaches the jitter, and the global one is untouched.
async def test_jittered_delays_follow_the_policy_seed(clock: ManualClock) -> None:
    twin = random.Random(5)
    first, second = twin.uniform(0.0, 10.0), twin.uniform(0.0, 20.0)
    policy = limitful.retry(
        backoff=exponential_backoff(base=10.0, maximum=60.0),
        random=random.Random(5),
        clock=clock,
    )
    state = random.getstate()

    times = await attempt_times(policy, clock, [0.0, first, first + second])

    assert times == pytest.approx([0.0, first, first + second])
    assert random.getstate() == state


@pytest.mark.parametrize(
    ("options", "kind", "named"),
    [
        ({"base": 0}, ValueError, "base"),
        ({"base": "1"}, TypeError, "base"),
        ({"maximum": 0}, ValueError, "maximum"),
        ({"maximum": 0.5}, ValueError, "maximum"),
        ({"multiplier": 0.5}, ValueError, "multiplier"),
        ({"multiplier": float("inf")}, ValueError, "multiplier"),
        ({"multiplier": float("nan")}, ValueError, "multiplier"),
        ({"multiplier": 10**400}, ValueError, "multiplier"),
        ({"multiplier": "2"}, TypeError, "multiplier"),
        ({"multiplier": True}, TypeError, "multiplier"),
        ({"jitter": 1}, TypeError, "jitter"),
    ],
)
def test_exponential_backoff_validates_at_construction(
    options: dict[str, Any], kind: type[Exception], named: str
) -> None:
    build: Callable[..., object] = exponential_backoff

    with pytest.raises(kind, match=named):
        build(**{"base": 1.0, "maximum": 2.0, **options})
