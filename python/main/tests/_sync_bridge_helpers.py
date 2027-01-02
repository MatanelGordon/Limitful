"""Helpers for the `limitful.sync` tests, which coordinate real threads.

Nothing here sleeps to let something happen: threads meet at events, and `WAIT`
is only a safety net that turns a hang into a failure.
"""

import asyncio
import threading
from collections.abc import AsyncGenerator, Awaitable, Callable, Iterator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from types import TracebackType
from typing import Self, TypeVar, TypeVarTuple

R = TypeVar("R")
Ts = TypeVarTuple("Ts")

WAIT = 30.0


def wait_for(event: threading.Event) -> None:
    assert event.wait(WAIT), "timed out waiting for another thread"


def join(thread: threading.Thread) -> None:
    thread.join(WAIT)
    assert not thread.is_alive(), f"{thread.name} is still running"


def start(target: Callable[[], object], name: str = "caller") -> threading.Thread:
    # Daemon, so that a failing test cannot hang the run at interpreter exit.
    thread = threading.Thread(target=target, name=name, daemon=True)
    thread.start()
    return thread


def threads_named(name: str) -> list[threading.Thread]:
    return [thread for thread in threading.enumerate() if thread.name == name]


def leaked_threads() -> Iterator[None]:
    """The body of an autouse fixture: every test ends with the threads it began with."""
    before = set(threading.enumerate())
    yield
    leaked = [thread for thread in set(threading.enumerate()) - before if thread.is_alive()]
    assert leaked == []


async def double(number: int) -> int:
    return number * 2


async def current_thread() -> threading.Thread:
    return threading.current_thread()


async def current_loop() -> asyncio.AbstractEventLoop:
    return asyncio.get_running_loop()


async def new_event() -> asyncio.Event:
    return asyncio.Event()


@dataclass
class Forever:
    """A coroutine function that never returns, and says what happened to it."""

    started: threading.Event = field(default_factory=threading.Event)
    cancelled: threading.Event = field(default_factory=threading.Event)

    async def __call__(self) -> None:
        self.started.set()
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.cancelled.set()
            raise


@dataclass
class Tracker:
    """A lifespan that counts its entries and exits, and records where they ran."""

    entered: int = 0
    exited: int = 0
    entered_on: list[threading.Thread] = field(default_factory=list[threading.Thread])
    exited_on: list[threading.Thread] = field(default_factory=list[threading.Thread])

    @asynccontextmanager
    async def lifespan(self) -> AsyncGenerator[object]:
        self.entered += 1
        self.entered_on.append(threading.current_thread())
        try:
            yield object()
        finally:
            self.exited += 1
            self.exited_on.append(threading.current_thread())


class Gate:
    """One slot and a drain on exit: a stand-in for a controller."""

    def __init__(self) -> None:
        self.draining = threading.Event()
        self._slot = asyncio.Lock()
        self._pending = 0
        self._idle = asyncio.Event()
        self._idle.set()

    async def run(self, fn: Callable[[*Ts], Awaitable[R]], /, *args: *Ts) -> R:
        self._pending += 1
        self._idle.clear()
        try:
            async with self._slot:
                return await fn(*args)
        finally:
            self._pending -= 1
            if not self._pending:
                self._idle.set()

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.draining.set()
        await self._idle.wait()


@asynccontextmanager
async def gate_lifespan() -> AsyncGenerator[Gate]:
    async with Gate() as gate:
        yield gate
