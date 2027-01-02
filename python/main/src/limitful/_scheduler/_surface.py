"""The public methods of a controller that has one queue.

`RateController` adds its gate, its typed `run` and its snapshot; a
`ThroughputController` does the same with its own job options. `slot`, `map` and
the wrapper options live in modules that take a `Scheduler`, so a controller with
several queues uses them too.
"""

import functools
import inspect
from collections.abc import (
    AsyncIterable,
    Awaitable,
    Callable,
    Coroutine,
    Hashable,
    Iterable,
    Sequence,
)
from typing import Any, ParamSpec, Protocol, TypeVar, cast, overload

from .._errors import describe
from .._options import ParsedJobOptions, StartEstimate
from .._time import Clock
from ._execution import TaskExecution
from ._gates import Gate
from ._jobs import Job
from ._lifecycle import ControllerResource
from ._map import MapScope, require_max_pending
from ._scheduler import Query, Scheduler
from ._settings import QueueSettings
from ._sharing import WrappedCalls, wrapped_calls
from ._slot import SLOT_TASK_NAME, CallerExecution, CallerSlot

T = TypeVar("T")
I = TypeVar("I")  # noqa: E741  # the stub's name for the item type of `map`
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

    def _route(self) -> Scheduler:
        self._bind_loop()
        return self._queue

    def _slot(self, options: ParsedJobOptions) -> CallerSlot:
        def submit(execution: CallerExecution) -> tuple[Scheduler, Job]:
            queue = self._route()
            return queue, queue.submit(execution, options, task_name=SLOT_TASK_NAME)

        return CallerSlot(submit, controller=self.name)

    def _map(
        self,
        fn: Callable[[I], Awaitable[T]],
        items: Iterable[I],
        *,
        max_pending: object,
        capture: object,
        ceiling: int,
    ) -> MapScope[I, T]:
        """`ceiling` is the most the controller can hold: the limit on `max_pending`."""
        require_function(fn, "map")
        # Untyped code can pass one; `iter` would only complain on entering the block.
        given = cast("object", items)
        if isinstance(given, AsyncIterable) and not isinstance(given, Iterable):
            raise TypeError("map() takes an iterable, not an async iterable")
        if not isinstance(capture, bool):
            raise TypeError(f"capture must be a bool, got {type(capture).__name__}")
        return MapScope(
            self._route,
            fn,
            items,
            max_pending=require_max_pending(max_pending, ceiling),
            keep_going=capture,
            controller=self.name,
            task_name=task_name_of(fn),
        )

    # deduplicate_by and share_job_by are exclusive: no overload accepts both.
    @overload
    def wrap(
        self,
        fn: Callable[P, Awaitable[T]],
        /,
        *,
        name: str | None = None,
        deduplicate_by: Callable[P, Hashable] | None = None,
        share_job_by: None = None,
    ) -> Callable[P, Coroutine[Any, Any, T]]: ...

    @overload
    def wrap(
        self,
        fn: Callable[P, Awaitable[T]],
        /,
        *,
        name: str | None = None,
        deduplicate_by: None = None,
        share_job_by: Callable[P, Hashable],
    ) -> Callable[P, Coroutine[Any, Any, T]]: ...

    @overload
    def wrap(self, /, *, name: str | None = None) -> Decorator: ...

    def wrap(
        self,
        fn: Callable[..., Awaitable[object]] | None = None,
        /,
        *,
        name: str | None = None,
        deduplicate_by: Callable[..., Hashable] | None = None,
        share_job_by: Callable[..., Hashable] | None = None,
    ) -> object:
        """An async function with `fn`'s signature that runs it under this controller.

        `deduplicate_by` refuses a call whose key is still queued; `share_job_by`
        attaches a call to the queued or running job of its key. Both receive the
        call's own arguments.
        """
        _require_name(name)
        if fn is None:
            if deduplicate_by is not None or share_job_by is not None:
                raise TypeError(
                    "a key function needs the function: call wrap(fn, ...), not the decorator form"
                )
            return functools.partial(self._wrapped, name=name)
        return self._wrapped(
            fn, name=name, deduplicate_by=deduplicate_by, share_job_by=share_job_by
        )

    def _wrapped(
        self,
        fn: Callable[..., Awaitable[object]],
        *,
        name: str | None,
        deduplicate_by: Callable[..., Hashable] | None = None,
        share_job_by: Callable[..., Hashable] | None = None,
    ) -> Callable[..., Coroutine[Any, Any, object]]:
        require_function(fn, "wrap")
        label = name or task_name_of(fn)
        calls: WrappedCalls = wrapped_calls(
            deduplicate_by=deduplicate_by,
            share_job_by=share_job_by,
            hub=self._hub,
            clock=self._clock,
        )

        @functools.wraps(fn)
        async def wrapper(*args: object, **kwargs: object) -> object:
            return await calls.run(
                self._route(),
                functools.partial(fn, *args, **kwargs),
                (args, kwargs),
                controller=self.name,
                task_name=label,
            )

        return wrapper

    def _can_start_now(self, options: ParsedJobOptions) -> bool:
        return self._queue.can_start_now(Query(options.cost, options.priority))

    def _estimated_start_at(self, options: ParsedJobOptions) -> StartEstimate | None:
        at = self._queue.earliest_start(Query(options.cost, options.priority))
        if at is None:
            return None
        return StartEstimate(at=at, starts_in=max(0.0, at - self._clock.now()), basis="computed")
