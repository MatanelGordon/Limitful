"""The mutable records of one submitted item and of one closed batch.

An item moves `new -> waiting -> queued -> batched -> running -> settled` and
never backwards; it may settle from any state.
"""

import asyncio
from collections.abc import Hashable
from dataclasses import dataclass, field
from types import TracebackType
from typing import Generic, Literal, TypeVar

from .._events import BatchCloseReason
from ._timers import Timer
from ._values import AbandonReason

I = TypeVar("I")  # noqa: E741  # the name the docs and the type stub use for the item type

ItemState = Literal["new", "waiting", "queued", "batched", "running", "settled"]
DueCause = Literal["interval", "flush", "shutdown"]


@dataclass(frozen=True, slots=True)
class Delivery:
    """What one caller receives: a value, or the exception to raise."""

    value: object = None
    error: BaseException | None = None
    # Whether the batch function raised it, so that `capture` reports a task failure.
    from_job: bool = False
    # Taken once, so that callers sharing an exception do not pile frames on it.
    traceback: TracebackType | None = None


def failure(error: BaseException, *, from_job: bool = False) -> Delivery:
    """A delivery that raises `error`."""
    return Delivery(error=error, from_job=from_job, traceback=error.__traceback__)


@dataclass(eq=False, slots=True)
class Item(Generic[I]):
    """One submitted item and where it is."""

    value: I
    job_id: str
    key: Hashable
    weight: int
    future: "asyncio.Future[Delivery]"
    state: ItemState = "new"
    # Admission order, for due marks and the flush barrier.
    seq: int = 0
    queued_at: float = 0.0
    started_at: float | None = None
    batch: "Batch[I] | None" = None


@dataclass(eq=False, slots=True)
class Flush(Generic[I]):
    """One `flush()` call and what it still waits for."""

    # Every item admitted up to this number has to finish.
    barrier: int
    # Callers that were waiting for room at the call and have not been admitted yet.
    joining: dict[Item[I], None]
    done: "asyncio.Future[None]"


@dataclass(eq=False, slots=True)
class Batch(Generic[I]):
    """A closed batch, from taking its slot until its function has really ended."""

    batch_id: str
    reason: BatchCloseReason
    first_seq: int
    # The items still wanted; those that leave before the function starts are removed.
    members: dict[Item[I], None]
    # The items the batch function received, or `None` while it has not started.
    sent: dict[Item[I], None] | None = None
    ended: asyncio.Event = field(default_factory=asyncio.Event)
    returned: object = None
    raised: BaseException | None = None
    task: "asyncio.Task[None] | None" = None
    task_error: BaseException | None = None
    timed_out: bool = False
    cancelled: bool = False
    timers: list[Timer] = field(default_factory=list[Timer])
    abandoned: dict[Item[I], AbandonReason] = field(default_factory=lambda: {})
    # Filled when the function ends, for compensation.
    results: dict[Item[I], object] = field(default_factory=lambda: {})
    error: Exception | None = None

    def cancel_timers(self) -> None:
        """Disarm the execution timeouts."""
        for timer in self.timers:
            timer.cancel()
        self.timers.clear()
