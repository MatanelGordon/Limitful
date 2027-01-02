"""`retry` and the frozen `RetryPolicy` it builds."""

import functools
import inspect
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass
from datetime import timedelta
from random import Random
from typing import Any, ParamSpec, TypeVar, cast, overload

from .._events import RetryEvent
from .._options import require_int
from .._time import Clock, optional_seconds, resolve_clock
from ._attempt_task import awaitable
from ._attempts import run_attempts
from ._context import Backoff, Classifier

P = ParamSpec("P")
T = TypeVar("T")

Eligible = type[Exception] | tuple[type[Exception], ...]


class _DefaultDelay(float):
    """The delay nobody chose, which a backoff may replace without a conflict."""


_DEFAULT_ATTEMPTS = 3
_DEFAULT_DELAY = _DefaultDelay(0.1)  # D-249


def _is_async(hook: object) -> bool:
    while isinstance(hook, functools.partial):
        hook = cast("functools.partial[object]", hook).func
    # An object is as async as its class's `__call__`.
    call = getattr(type(hook), "__call__", None)  # noqa: B004  # not a test of callability
    return inspect.iscoroutinefunction(hook) or inspect.iscoroutinefunction(call)


def _require_hook(value: object, name: str) -> None:
    if value is None:
        return
    if not callable(value) or _is_async(value):
        raise TypeError(f"{name} must be a plain (not async) function, got {value!r:.60}")


def _require_eligible(on: object) -> None:
    kinds = cast("tuple[object, ...]", on) if isinstance(on, tuple) else (on,)
    if not kinds:
        raise ValueError("on must name at least one exception type")
    for kind in kinds:
        if not (isinstance(kind, type) and issubclass(kind, Exception)):
            raise TypeError(
                f"on must be a subclass of Exception or a tuple of them, got {kind!r:.60}"
            )


@dataclass(frozen=True, slots=True, init=False)
class RetryPolicy:
    """How to retry an async function; build one with `retry(...)`.

    Calling it decorates a function; `run` calls a function once under the policy.
    Every attempt runs in its own task with a copy of the caller's context:
    `asyncio.current_task()` inside the function is that task, and context
    variables it sets do not reach the caller.
    """

    attempts: int
    delay: float | timedelta | None
    backoff: Backoff | None
    on: Eligible
    classify: Classifier | None
    on_event: Callable[[RetryEvent], object] | None
    random: Random | None
    clock: Clock | None

    # Written out because `dataclasses.replace` builds variants through it.
    def __init__(
        self,
        *,
        attempts: int = _DEFAULT_ATTEMPTS,
        delay: float | timedelta | None = None,
        backoff: Backoff | None = None,
        on: Eligible = Exception,
        classify: Classifier | None = None,
        on_event: Callable[[RetryEvent], object] | None = None,
        random: Random | None = None,
        clock: Clock | None = None,
    ) -> None:
        require_int(attempts, "attempts", minimum=1)
        # `dataclasses.replace(policy, backoff=f)` passes the old delay back in.
        if backoff is not None and isinstance(delay, _DefaultDelay):
            delay = None
        if delay is not None and backoff is not None:
            raise ValueError(
                "retry takes delay= or backoff=, not both; to switch a policy with "
                "dataclasses.replace, pass the other one as None"
            )
        optional_seconds(delay, "delay", allow_zero=True)
        _require_hook(backoff, "backoff")
        _require_eligible(on)
        _require_hook(classify, "classify")
        _require_hook(on_event, "on_event")
        if random is not None and not isinstance(cast("object", random), Random):
            raise TypeError(f"random must be a random.Random, got {type(random).__name__}")
        if delay is None and backoff is None:
            delay = _DEFAULT_DELAY
        for name, value in (
            ("attempts", attempts),
            ("delay", delay),
            ("backoff", backoff),
            ("on", on),
            ("classify", classify),
            ("on_event", on_event),
            ("random", random),
            ("clock", clock),
        ):
            object.__setattr__(self, name, value)

    def __call__(self, fn: Callable[P, Awaitable[T]], /) -> Callable[P, Coroutine[Any, Any, T]]:
        """Return `fn` retried under this policy, with the same signature."""
        if not callable(fn):
            raise TypeError(f"retry decorates a function, got {type(fn).__name__}")

        @functools.wraps(fn)
        async def retrying(*args: P.args, **kwargs: P.kwargs) -> T:
            return await self.run(fn, *args, **kwargs)

        return retrying

    async def run(self, fn: Callable[P, Awaitable[T]], /, *args: P.args, **kwargs: P.kwargs) -> T:
        """Call `fn(*args, **kwargs)` under this policy and return its value.

        Raises `RetryExhaustedError` when the attempts run out, and a failure that
        is not retried unchanged.
        """
        clock = resolve_clock(self.clock)
        return await run_attempts(
            self,
            lambda: awaitable(fn(*args, **kwargs)),
            clock=clock,
            source="retry",
            name=f"limitful retry of {getattr(fn, '__qualname__', type(fn).__name__)}",
            wait=clock.sleep_until,
        )


@overload
def retry(
    *,
    attempts: int = 3,
    delay: float | timedelta | None = None,
    backoff: None = None,
    on: Eligible = Exception,
    classify: Classifier | None = None,
    on_event: Callable[[RetryEvent], object] | None = None,
    random: Random | None = None,
    clock: Clock | None = None,
) -> RetryPolicy: ...


@overload
def retry(
    *,
    attempts: int = 3,
    backoff: Backoff,
    delay: None = None,
    on: Eligible = Exception,
    classify: Classifier | None = None,
    on_event: Callable[[RetryEvent], object] | None = None,
    random: Random | None = None,
    clock: Clock | None = None,
) -> RetryPolicy: ...


def retry(
    *,
    attempts: int = _DEFAULT_ATTEMPTS,
    delay: float | timedelta | None = None,
    backoff: Backoff | None = None,
    on: Eligible = Exception,
    classify: Classifier | None = None,
    on_event: Callable[[RetryEvent], object] | None = None,
    random: Random | None = None,
    clock: Clock | None = None,
) -> RetryPolicy:
    """Build a retry policy: by default 3 attempts in total, 0.1 s apart.

    `attempts` includes the first call. Give `delay` or `backoff`, not both.
    Cancellation is never retried.
    """
    return RetryPolicy(
        attempts=attempts,
        delay=delay,
        backoff=backoff,
        on=on,
        classify=classify,
        on_event=on_event,
        random=random,
        clock=clock,
    )
