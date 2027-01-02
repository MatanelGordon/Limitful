"""The default clock and the duration helpers."""

import asyncio
import math
from datetime import timedelta

import pytest

from limitful import Clock
from limitful._time import LoopClock, duration_seconds, optional_seconds, resolve_clock
from limitful.testing import ManualClock


def test_resolve_clock_keeps_an_injected_clock() -> None:
    clock = ManualClock()

    assert resolve_clock(clock) is clock


def test_resolve_clock_defaults_to_the_loop_clock() -> None:
    assert isinstance(resolve_clock(None), LoopClock)


async def test_loop_clock_follows_the_running_loop(monkeypatch: pytest.MonkeyPatch) -> None:
    loop = asyncio.get_running_loop()
    monkeypatch.setattr(loop, "time", lambda: 1234.5)

    assert LoopClock().now() == 1234.5


def test_loop_clock_outside_a_loop_reads_the_monotonic_clock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("time.monotonic", lambda: 77.0)

    assert LoopClock().now() == 77.0


class FakeLoopTime:
    """Replaces `loop.time` and `asyncio.sleep`, so no test waits in real time."""

    def __init__(self, monkeypatch: pytest.MonkeyPatch, *, early_by: float = 0.0) -> None:
        self.now = 100.0
        self.delays: list[float] = []
        self._early_by = early_by
        monkeypatch.setattr(asyncio.get_running_loop(), "time", lambda: self.now)
        monkeypatch.setattr(asyncio, "sleep", self._sleep)

    async def _sleep(self, delay: float) -> None:
        self.delays.append(delay)
        # Only the first wake is early, as with a coarse timer.
        early = self._early_by if len(self.delays) == 1 else 0.0
        self.now += max(0.0, delay - early)


async def test_loop_clock_sleeps_until_the_deadline(monkeypatch: pytest.MonkeyPatch) -> None:
    time = FakeLoopTime(monkeypatch)

    await LoopClock().sleep_until(102.5)

    assert time.delays == [2.5]
    assert time.now == 102.5


async def test_loop_clock_sleeps_again_when_woken_early(monkeypatch: pytest.MonkeyPatch) -> None:
    time = FakeLoopTime(monkeypatch, early_by=0.01)

    await LoopClock().sleep_until(101.0)

    assert len(time.delays) == 2
    assert time.now >= 101.0


async def test_loop_clock_yields_once_for_a_past_deadline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    time = FakeLoopTime(monkeypatch)

    await LoopClock().sleep_until(1.0)

    assert time.delays == [0.0]


async def test_loop_clock_sleep_is_cancellable() -> None:
    clock: Clock = LoopClock()
    sleeper = asyncio.create_task(clock.sleep_until(clock.now() + 3600))
    await asyncio.sleep(0)

    sleeper.cancel()

    with pytest.raises(asyncio.CancelledError):
        await sleeper


@pytest.mark.parametrize(
    ("value", "expected"),
    [(1, 1.0), (0.25, 0.25), (timedelta(milliseconds=1500), 1.5)],
)
def test_duration_accepts_numbers_and_timedelta(value: float | timedelta, expected: float) -> None:
    seconds = duration_seconds(value, "execution_timeout")

    assert seconds == expected
    assert type(seconds) is float


@pytest.mark.parametrize("value", [0, -1, -0.5, timedelta(0), math.inf, math.nan, 10**400])
def test_duration_rejects_values_that_are_not_positive_and_finite(value: object) -> None:
    with pytest.raises(ValueError, match="execution_timeout"):
        duration_seconds(value, "execution_timeout")


@pytest.mark.parametrize("value", ["1", None, True, object()])
def test_duration_rejects_other_types(value: object) -> None:
    with pytest.raises(TypeError, match="queue_wait_timeout"):
        duration_seconds(value, "queue_wait_timeout")


def test_duration_can_allow_zero() -> None:
    assert duration_seconds(0, "deadline", allow_zero=True) == 0.0
    with pytest.raises(ValueError, match="deadline"):
        duration_seconds(-1, "deadline", allow_zero=True)


def test_optional_seconds_passes_none_through() -> None:
    assert optional_seconds(None, "every") is None
    assert optional_seconds(timedelta(seconds=2), "every") == 2.0
    assert optional_seconds(0, "every", allow_zero=True) == 0.0


async def test_an_early_wake_never_sleeps_less_than_the_clock_resolution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # A shorter sleep would fire at once on a coarse clock, and spin until it ticks.
    monkeypatch.setattr("limitful._time._RESOLUTION", 0.015)
    time = FakeLoopTime(monkeypatch, early_by=0.0001)

    await LoopClock().sleep_until(101.0)

    assert time.delays == [1.0, 0.015]
