"""The shipped backoff curve."""

import math
from datetime import timedelta

from .._time import duration_seconds
from ._context import Backoff, RetryContext


def _multiplier(value: object) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise TypeError(f"multiplier must be a number, got {type(value).__name__}")
    try:
        number = float(value)
    except OverflowError:
        number = math.inf
    if not math.isfinite(number) or number < 1:
        raise ValueError(f"multiplier must be at least 1 and finite, got {value!r:.40}")
    return number


def exponential_backoff(
    *,
    base: float | timedelta,
    maximum: float | timedelta,
    multiplier: float = 2.0,
    jitter: bool = True,
) -> Backoff:
    """A backoff of `base * multiplier ** (attempt - 1)`, capped at `maximum`.

    With `jitter`, each delay is drawn uniformly between zero and that value from
    the context's random source.
    """
    first = duration_seconds(base, "base")
    cap = duration_seconds(maximum, "maximum")
    if cap < first:
        raise ValueError(f"maximum must be at least base, got {maximum!r} below {base!r}")
    factor = _multiplier(multiplier)
    if not isinstance(jitter, bool):  # pyright: ignore[reportUnnecessaryIsInstance]  # untyped callers
        raise TypeError(f"jitter must be a bool, got {type(jitter).__name__}")

    def backoff(context: RetryContext) -> float:
        try:
            grown = first * factor ** (context.attempt - 1)
        except OverflowError:
            grown = math.inf
        delay = min(cap, grown)
        return context.random.uniform(0.0, delay) if jitter else delay

    return backoff
