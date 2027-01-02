"""The public methods of a controller that has one queue.

`RateController` adds its gate, its typed `run` and its snapshot; a
`ThroughputController` does the same with its own job options.
"""

import functools
import inspect
from collections.abc import Awaitable, Callable, Coroutine, Sequence
from typing import Any, ParamSpec, Protocol, TypeVar, cast, overload

from .._errors import describe
from .._options import ParsedJobOptions, StartEstimate
from .._time import Clock
from ._execution import TaskExecution
from ._gates import Gate
from ._lifecycle import ControllerResource
from ._scheduler import Query, Scheduler
from ._settings import QueueSettings

T = TypeVar("T")
P = ParamSpec("P")


class Decorator(Protocol):
    """What `wrap(name=...)` returns."""

    def __call__(self, fn: Callable[P, Awaitable[T]], /) -> Callable[P, Coroutine[Any, Any, T]]:
        """Wrap `fn`, keeping its signature."""
        ...


def require_function(fn: object, method: str) -> None:
    """Refuse a coroutine object or anything else that cannot be called."""
    if inspect.iscoroutine(fn):
        fn.close()  # it will never run, so do not leave a "never awaited" warning
        raise TypeError(
            f"{method}() takes a function, not a coroutine object: pass {method}(fn, arg), "
            f"not {method}(fn(arg))"
        )
    if not callable(fn):
        raise TypeError(f"{method}() takes a function, got {type(fn).__name__}")


def _require_name(name: object) -> None:
    if name is not None and not (isinstance(name, str) and name):
        raise ValueError(f"wrap() name must be a non-empty string, got {describe(name)}")


def task_name_of(fn: object) -> str:
    """The function's name, looking through `functools.partial`."""
    while isinstance(fn, functools.partial):
        fn = cast("functools.partial[object]", fn).func
    name = getattr(fn, "__name__", None)
    return name if isinstance(name, str) else type(fn).__name__


class QueueController(ControllerResource):
    """A controller with one queue: submission, `wrap` and the advisory queries."""

    def __init__(
        self,
        *,
        kind: str,
        name: str | None,
        clock: Clock | None,
        graceful_shutdown_period: object,
        settings: QueueSettings,
        gates: Sequence[Gate],
    ) -> None:
        super().__init__(
            kind=kind,
            name=name,
            clock=clock,
            graceful_shutdown_period=graceful_shutdown_period,
        )
        self._queue = Scheduler(
            self._dispatcher, self._hub, settings, source=self.name, gates=gates
        )

    def _schedulers(self) -> Sequence[Scheduler]:
        return (self._queue,)

    async def _submit(
        self, call: Callable[[], Awaitable[T]], options: ParsedJobOptions, task_name: str
    ) -> T:
        execution = TaskExecution(call, controller=self.name)
        job = self._queue.submit(execution, options, task_name=task_name)
        return cast("T", await self._queue.join(job))

    @overload
    def wrap(
        self, fn: Callable[P, Awaitable[T]], /, *, name: str | None = None
    ) -> Callable[P, Coroutine[Any, Any, T]]: ...

    @overload
    def wrap(self, /, *, name: str | None = None) -> Decorator: ...

    def wrap(
        self, fn: Callable[..., Awaitable[object]] | None = None, /, *, name: str | None = None
    ) -> object:
        """An async function with `fn`'s signature that runs it under this controller."""
        _require_name(name)
        if fn is None:
            return functools.partial(self._wrapped, name=name)
        return self._wrapped(fn, name=name)

    def _wrapped(
        self, fn: Callable[..., Awaitable[object]], *, name: str | None
    ) -> Callable[..., Coroutine[Any, Any, object]]:
        require_function(fn, "wrap")
        label = name or task_name_of(fn)

        @functools.wraps(fn)
        async def wrapper(*args: object, **kwargs: object) -> object:
            self._bind_loop()
            return await self._submit(
                functools.partial(fn, *args, **kwargs), ParsedJobOptions(), label
            )

        return wrapper

    def _can_start_now(self, options: ParsedJobOptions) -> bool:
        return self._queue.can_start_now(Query(options.cost, options.priority))

    def _estimated_start_at(self, options: ParsedJobOptions) -> StartEstimate | None:
        at = self._queue.earliest_start(Query(options.cost, options.priority))
        if at is None:
            return None
        return StartEstimate(at=at, starts_in=max(0.0, at - self._clock.now()), basis="computed")
