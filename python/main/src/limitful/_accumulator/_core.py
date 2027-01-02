"""What every part of the accumulator shares: state, counts, events, and settling."""

import asyncio
from collections import Counter, deque
from collections.abc import Awaitable, Callable, Coroutine
from dataclasses import dataclass
from typing import Any, Generic, TypeVar

from .._events import JobFinished, JobOutcome, JobRejected, LimitfulEvent, RejectionReason
from .._options import Overflow, context_without_job
from .._protocols import Controller
from .._resource import Resource
from .._time import Clock
from ._correlate import Mismatch
from ._forming import Forming
from ._records import Batch, Delivery, Flush, Item
from ._timers import Deadlines, Timer
from ._values import AbandonReason, Totals

I = TypeVar("I")  # noqa: E741  # the name the docs and the type stub use for the item type


@dataclass(frozen=True, slots=True, kw_only=True)
class Settings:
    """The validated options of one accumulator. Durations are seconds."""

    batch: Callable[[Any], Awaitable[object]]
    task_name: str
    key: Callable[[Any], object] | None
    weigh: Callable[[Any], int] | None
    run_alone: bool
    mismatch: Mismatch
    interval: float
    max_queued: int
    slots: int
    overflow: Overflow
    pre_admission_timeout: float | None
    queue_wait_timeout: float | None
    item_execution_timeout: float | None
    batch_execution_timeout: float | None
    compensate: Callable[[Any], Awaitable[None]] | None
    controller: Controller | None


class Core(Resource, Generic[I]):
    """The base of the accumulator's internal layers."""

    def __init__(
        self,
        *,
        kind: str,
        name: str | None,
        clock: Clock | None,
        settings: Settings,
        forming: Forming[I],
    ) -> None:
        super().__init__(kind=kind, name=name, clock=clock)
        self._settings = settings
        self._forming = forming
        # Batches, timers and compensation run in this context, never in that of
        # whoever happened to submit or to close: a batch serves many callers.
        self._context = context_without_job()
        self._batches: dict[Batch[I], None] = {}
        # Timer and compensation tasks, held until they end.
        self._tasks: set[asyncio.Task[None]] = set()
        self._counts: Counter[str] = Counter()
        self._flushes: list[Flush[I]] = []
        self._drained: asyncio.Event | None = None
        self._records: deque[LimitfulEvent] = deque()
        self._publishing = False
        self._seq: int = 0
        self._job_numbers = 0
        self._batch_numbers = 0
        self._window = Timer(self._clock, self._spawn, self._window_elapsed)
        self._queue_wait: Deadlines[Item[I]] | None = None
        if settings.queue_wait_timeout is not None:
            self._queue_wait = Deadlines(
                self._clock, self._spawn, settings.queue_wait_timeout, self._queue_wait_expired
            )
        self._pre_admission: Deadlines[Item[I]] | None = None
        if settings.pre_admission_timeout is not None:
            self._pre_admission = Deadlines(
                self._clock,
                self._spawn,
                settings.pre_admission_timeout,
                self._pre_admission_expired,
            )

    # Implemented by the layers above.

    def _window_elapsed(self) -> None:
        raise NotImplementedError

    def _queue_wait_expired(self, items: list[Item[I]]) -> None:
        raise NotImplementedError

    def _pre_admission_expired(self, items: list[Item[I]]) -> None:
        raise NotImplementedError

    def _slot_freed(self, *, none_was_free: bool) -> None:
        raise NotImplementedError

    # Tasks.

    def _start_task(self, work: Coroutine[Any, Any, None]) -> "asyncio.Task[None]":
        # `asyncio.Task`, not `loop.create_task`: under an eager task factory the
        # work would run inside whoever is calling, halfway through a state change.
        loop = asyncio.get_running_loop()
        return asyncio.Task(work, loop=loop, context=self._context.copy())

    def _spawn(self, work: Coroutine[Any, Any, None]) -> "asyncio.Task[None]":
        """Start a task the accumulator waits for before it counts as closed."""
        task = self._start_task(work)
        self._tasks.add(task)
        task.add_done_callback(self._task_done)
        return task

    def _task_done(self, task: "asyncio.Task[None]") -> None:
        self._tasks.discard(task)
        if not task.cancelled() and (error := task.exception()) is not None:
            task.get_loop().call_exception_handler(
                {"message": f"a task of {self.name!r} failed", "exception": error}
            )
        self._check_idle()

    # Events: recorded while state changes, delivered once it is consistent.

    def _publish(self) -> None:
        if self._publishing:
            return
        self._publishing = True
        try:
            while self._records:
                self._hub.emit(self._records.popleft())
        finally:
            self._publishing = False

    # Ending items.

    def _settle(
        self,
        item: Item[I],
        delivery: Delivery,
        outcome: JobOutcome,
        reason: AbandonReason | None = None,
    ) -> None:
        """End `item` once. `reason` says why a running item's entry will not reach it."""
        if item.state == "settled":
            return
        if item.state == "running" and reason is not None and item.batch is not None:
            item.batch.abandoned[item] = reason
        item.state = "settled"
        self._counts[outcome] += 1
        self._disarm(item)
        if self._hub.has_listeners:
            now = self._clock.now()
            error = delivery.error
            self._records.append(
                JobFinished(
                    self.name,
                    now,
                    item.job_id,
                    self._settings.task_name,
                    None,
                    outcome,
                    0.0 if item.started_at is None else now - item.started_at,
                    error if isinstance(error, Exception) else None,
                )
            )
        if not item.future.done():
            item.future.set_result(delivery)

    def _disarm(self, item: Item[I]) -> None:
        if self._queue_wait is not None:
            self._queue_wait.discard(item)
        if self._pre_admission is not None:
            self._pre_admission.discard(item)

    def _count_rejection(self, job_id: str, reason: RejectionReason) -> None:
        self._counts["rejected"] += 1
        if self._hub.has_listeners:
            self._records.append(
                JobRejected(
                    self.name,
                    self._clock.now(),
                    job_id,
                    self._settings.task_name,
                    None,
                    reason,
                )
            )

    # Waiting for the work to end.

    def _check_flushes(self) -> None:
        """Release the flushes whose items have all been through a finished batch."""
        if not self._flushes:
            return
        head = self._forming.head()
        oldest = [batch.first_seq for batch in self._batches]
        if head is not None:
            oldest.append(head.seq)
        first_pending = min(oldest, default=None)
        waiting: list[Flush[I]] = []
        for flush in self._flushes:
            if flush.joining or (first_pending is not None and first_pending <= flush.barrier):
                waiting.append(flush)
            elif not flush.done.done():
                flush.done.set_result(None)
        self._flushes = waiting

    def _busy(self) -> bool:
        return bool(self._forming.queue or self._batches or self._tasks)

    def _check_idle(self) -> None:
        if self._drained is not None and not self._busy():
            self._drained.set()

    def _totals(self) -> Totals:
        counts = self._counts
        return Totals(
            accepted=counts["accepted"],
            started=counts["started"],
            succeeded=counts["succeeded"],
            failed=counts["failed"],
            rejected=counts["rejected"],
            cancelled=counts["cancelled"],
            timed_out=counts["timed-out"],
        )
