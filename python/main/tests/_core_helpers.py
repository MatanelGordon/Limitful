"""Jobs that tests gate by name, the leak check, and a rig that drives the engine."""

import asyncio
import gc
from collections.abc import AsyncIterator, Callable, Coroutine, Sequence
from typing import Any

import pytest_asyncio

from limitful import JobFinished, LimitfulEvent
from limitful._events import EventHub
from limitful._options import ParsedJobOptions
from limitful._scheduler import (
    Blocked,
    Dispatcher,
    Gate,
    Job,
    QueueSettings,
    Request,
    Scheduler,
    TaskExecution,
)
from limitful.testing import EventRecorder, ManualClock, settle


class Bench:
    """User functions that record from inside how many of them run at once."""

    def __init__(self) -> None:
        self.running = 0
        self.peak = 0
        self.started: list[str] = []
        self.ended: list[str] = []
        self.cancelled: list[str] = []
        self._gates: dict[str, asyncio.Event] = {}
        self._open = False

    def gate(self, name: str) -> asyncio.Event:
        gate = self._gates.setdefault(name, asyncio.Event())
        if self._open:
            gate.set()
        return gate

    async def job(self, name: str) -> str:
        """Run until `release(name)`."""
        self.started.append(name)
        self.running += 1
        self.peak = max(self.peak, self.running)
        try:
            await self.gate(name).wait()
        except asyncio.CancelledError:
            self.cancelled.append(name)
            raise
        finally:
            self.running -= 1
            self.ended.append(name)
        return name

    async def stubborn(self, name: str) -> str:
        """Like `job`, but once cancelled it unwinds only after `release(name)`."""
        self.started.append(name)
        self.running += 1
        self.peak = max(self.peak, self.running)
        try:
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            self.cancelled.append(name)
            await self.gate(name).wait()
            raise
        finally:
            self.running -= 1
            self.ended.append(name)
        return name

    def release(self, *names: str) -> None:
        for name in names:
            self.gate(name).set()

    def release_all(self) -> None:
        self._open = True
        for gate in self._gates.values():
            gate.set()


def spawn(coroutine: Coroutine[Any, Any, str]) -> "asyncio.Task[str]":
    return asyncio.create_task(coroutine)


def finished(events: list[LimitfulEvent]) -> list[JobFinished]:
    return [event for event in events if isinstance(event, JobFinished)]


@pytest_asyncio.fixture(autouse=True)
async def clean_loop(loop_errors: list[dict[str, Any]]) -> AsyncIterator[None]:
    """Fail the test that leaves a task pending or an error unreported."""
    yield
    await settle()
    gc.collect()  # an unretrieved exception is only reported once collected
    await settle()
    leftover = [task for task in asyncio.all_tasks() if task is not asyncio.current_task()]
    assert leftover == []
    assert loop_errors == []


DEFAULT_SETTINGS = QueueSettings()
NO_OPTIONS = ParsedJobOptions()


class OnePerPeriod:
    """A fake time-based gate: one start every `period` seconds."""

    def __init__(self, period: float) -> None:
        self.period = period
        self.free_at = 0.0
        self.cancelled = 0
        self.released = 0

    def check(self, request: Request, now: float) -> Blocked | None:
        return Blocked(self.free_at) if now < self.free_at else None

    def commit(self, request: Request, now: float) -> None:
        self.free_at = now + self.period

    def release(self, request: Request) -> None:
        self.released += 1

    def cancel(self, request: Request) -> None:
        self.cancelled += 1
        self.free_at -= self.period

    def earliest_start(
        self, request: Request, ahead: Sequence[Request], now: float
    ) -> float | None:
        return max(now, self.free_at) + len(ahead) * self.period


class Rig:
    """One dispatcher and its schedulers, driven as a controller would."""

    def __init__(self, clock: ManualClock, *shared: Gate) -> None:
        self.clock = clock
        self.dispatcher = Dispatcher(clock, gates=shared)
        self.hub = EventHub()
        self.events = EventRecorder()
        self.hub.subscribe(self.events)
        self.calls: list[asyncio.Task[object]] = []

    def scheduler(
        self,
        name: str,
        *gates: Gate,
        settings: QueueSettings = DEFAULT_SETTINGS,
        starter: Callable[[Job], None] | None = None,
    ) -> Scheduler:
        return Scheduler(
            self.dispatcher,
            self.hub,
            settings,
            source=name,
            gates=gates,
            group=name,
            starter=starter,
        )

    def submit(
        self,
        scheduler: Scheduler,
        work: Callable[[], Any],
        options: ParsedJobOptions = NO_OPTIONS,
        on_dequeue: Callable[[], None] | None = None,
    ) -> Job:
        job = scheduler.submit(
            TaskExecution(work, controller=scheduler.source),
            options,
            task_name="work",
            on_dequeue=on_dequeue,
        )
        self.calls.append(asyncio.create_task(scheduler.join(job)))
        return job

    async def close(self) -> None:
        await self.dispatcher.wait_idle()
        await self.dispatcher.timers.aclose()
        await asyncio.gather(*self.calls, return_exceptions=True)
