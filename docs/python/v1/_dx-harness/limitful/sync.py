"""`limitful.sync`: the loop-thread bridge for synchronous callers (sync.md, PY-015)."""

from collections.abc import Awaitable, Callable
from concurrent.futures import Future
from contextlib import AbstractAsyncContextManager
from datetime import timedelta
from types import TracebackType
from typing import Generic, Self, TypeVar, TypeVarTuple

T = TypeVar("T")
R = TypeVar("R")
Ts = TypeVarTuple("Ts")


class LoopThread(Generic[T]):
    """One asyncio loop in a daemon thread per process, started on first use.

    `lifespan` builds the application's async resources on that loop and is
    entered on first use in each process (a forked child starts its own);
    `close()` exits it there, so its own `async with` order decides the drain.
    """

    def __init__(
        self,
        lifespan: Callable[[], AbstractAsyncContextManager[T]],
        /,
        *,
        name: str = "limitful-loop",
    ) -> None:
        raise NotImplementedError

    @property
    def resources(self) -> T:
        raise NotImplementedError

    def call(
        self,
        fn: Callable[[*Ts], Awaitable[R]],
        /,
        *args: *Ts,
        timeout: float | timedelta | None = None,
    ) -> R:
        raise NotImplementedError

    def submit(self, fn: Callable[[*Ts], Awaitable[R]], /, *args: *Ts) -> Future[R]:
        raise NotImplementedError

    def close(self) -> None:
        raise NotImplementedError

    def __enter__(self) -> Self:
        raise NotImplementedError

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        raise NotImplementedError
