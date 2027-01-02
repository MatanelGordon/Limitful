"""Time: the injectable clock, the loop clock, and duration validation.

Everything in Limitful that waits goes through a `Clock`, so a test can move
time by hand.
"""

import asyncio
import math
import time
from datetime import timedelta
from typing import Protocol

from ._errors import describe

# Below this a remaining delay is floating-point noise, not a timer woken early.
_NOISE = 1e-9
_RESOLUTION = time.get_clock_info("monotonic").resolution


class Clock(Protocol):
    """A monotonic source of seconds, and the one way Limitful waits."""

    def now(self) -> float:
        """The current time in seconds. It never goes backwards."""
        ...

    async def sleep_until(self, deadline: float, /) -> None:
        """Return once `now()` has reached `deadline`."""
        ...


class LoopClock:
    """The default clock: the running event loop's own time."""

    def now(self) -> float:
        try:
            return asyncio.get_running_loop().time()
        except RuntimeError:
            # A snapshot read after the loop ended; loops use the monotonic clock.
            return time.monotonic()

    async def sleep_until(self, deadline: float, /) -> None:
        loop = asyncio.get_running_loop()
        await asyncio.sleep(max(0.0, deadline - loop.time()))
        # A loop may fire a timer up to one clock tick early (about 16 ms on
        # Windows). Sleeping at least one tick again avoids a busy loop.
        while (remaining := deadline - loop.time()) > _NOISE:
            await asyncio.sleep(max(remaining, _RESOLUTION))


def resolve_clock(clock: Clock | None) -> Clock:
    """The injected clock, or a loop clock when none was given."""
    return LoopClock() if clock is None else clock


def duration_seconds(value: object, name: str, *, allow_zero: bool = False) -> float:
    """Validate a `float | timedelta` duration and return it in seconds.

    `name` is the argument being validated and appears in the error message.
    """
    if isinstance(value, timedelta):
        seconds = value.total_seconds()
    elif isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"{name} must be seconds or a timedelta, got {type(value).__name__}")
    else:
        try:
            seconds = float(value)
        except OverflowError:
            seconds = math.inf
    if not math.isfinite(seconds) or seconds < 0 or (seconds == 0 and not allow_zero):
        bound = "zero or more" if allow_zero else "positive"
        raise ValueError(f"{name} must be {bound} and finite, got {describe(value):.40}")
    return seconds


def optional_seconds(value: object, name: str, *, allow_zero: bool = False) -> float | None:
    """`duration_seconds` for an argument whose `None` means "not set"."""
    return None if value is None else duration_seconds(value, name, allow_zero=allow_zero)
