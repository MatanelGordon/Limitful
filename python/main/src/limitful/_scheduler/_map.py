"""`map`: feed an iterable through a queue, a bounded window at a time.

No feeder task exists. Items are submitted when the block is entered and as
results are taken, so the caller's own pace is the backpressure: at most
`max_pending` submissions are outstanding, counting those that have finished and
not been taken yet. Results come out in input order, so that window is also all
the memory a map needs. A job that `execution_timeout` answered keeps its place
until its work has really ended, because it still holds its slot.
"""

import asyncio
import contextvars
from collections import deque
from collections.abc import AsyncIterator, Awaitable, Callable, Iterable, Iterator
from dataclasses import dataclass
from functools import partial
from types import TracebackType
from typing import Generic, TypeVar, cast

from .._errors import ControllerClosedError, LimitfulError
from .._options import ParsedJobOptions, require_int
from .._outcomes import Err, Ok, capture, mark_job_failure
from ._execution import TaskExecution
from ._jobs import Finished, Job, JobState
from ._scheduler import Scheduler

I = TypeVar("I")  # noqa: E741  # the stub's name for the item type
T = TypeVar("T")


def require_max_pending(value: object, ceiling: int) -> int:
    """Validate `max_pending` against what the queue of `map`'s controller can hold."""
    pending = require_int(value, "max_pending", minimum=1)
    if pending > ceiling:
        raise ValueError(
            f"max_pending must be at most {ceiling}, what the controller can hold, got {pending}"
        )
    return pending


class _MappedExecution(TaskExecution):
    """An owned task that also says when its work has really ended.

    `job.done` answers the caller, which after a timeout is before the slot is free.
    """

    __slots__ = ("ended",)

    def __init__(self, call: Callable[[], Awaitable[object]], *, controller: str) -> None:
        super().__init__(call, controller=controller)
        self.ended: asyncio.Future[None] = asyncio.get_running_loop().create_future()

    def start(self, job: Job, finished: Finished) -> None:
        def ended(job: Job, value: object, raised: BaseException | None, from_job: bool) -> None:
            finished(job, value, raised, from_job)
            self.ended.set_result(None)

        super().start(job, ended)


@dataclass(frozen=True, slots=True)
class _Submitted:
    """One position in the input: the job it became, or why it did not become one."""

    scheduler: Scheduler
    job: Job | None = None
    # Set once a launched job's work has ended; never, for one that did not launch.
    ended: "asyncio.Future[None] | None" = None
    rejection: LimitfulError | None = None

    async def outcome(self) -> object:
        """Return or raise the item's outcome, as a plain await of `run` would."""
        if self.rejection is not None:
            raise self.rejection
        return cast("Job", self.job).deliver(self.scheduler.source)

    @property
    def failed(self) -> bool:
        return self.rejection is not None or (self.job is not None and self.job.error is not None)


class _Results(Generic[I, T]):
    """The iterator of one map: the window of submissions and how to refill it."""

    def __init__(
        self,
        route: Callable[[], Scheduler],
        fn: Callable[[I], Awaitable[T]],
        items: Iterator[I],
        *,
        max_pending: int,
        keep_going: bool,
        controller: str,
        task_name: str,
    ) -> None:
        self._route = route
        self._fn = fn
        self._items = items
        self._max_pending = max_pending
        self._keep_going = keep_going
        self._controller = controller
        self._task_name = task_name
        self._context = contextvars.copy_context()
        self._window: deque[_Submitted] = deque()
        # A submission still outside a full queue, which holds back the feed.
        self._parked: Job | None = None
        # Taken by the caller while their work was still unwinding.
        self._unwinding: list[_Submitted] = []
        self._input_error: Exception | None = None
        self._exhausted = False
        self._failed = False
        self._finished = False
        self._left = False
        self._busy = False

    def __aiter__(self) -> "_Results[I, T]":
        return self

    async def __anext__(self) -> object:
        if self._finished:
            raise StopAsyncIteration
        if self._left:
            raise RuntimeError("the map block has been left; read its results inside it")
        if self._busy:
            raise RuntimeError("another task is already waiting for the next result of this map")
        self._busy = True
        try:
            return await self._next()
        finally:
            self._busy = False

    async def _next(self) -> object:
        self.fill()
        # Every place is held by a job that has been answered and has not ended.
        while not self._window and self._unwinding and not self._exhausted:
            await asyncio.wait(
                [entry.ended for entry in self._unwinding if entry.ended is not None],
                return_when=asyncio.FIRST_COMPLETED,
            )
            self._require_inside()
            self.fill()
        if not self._window:
            self._finished = True
            if isinstance(self._input_error, StopAsyncIteration):
                # Raised as it is, it would end the `async for` as if nothing were wrong.
                raise RuntimeError(
                    "the input of map raised StopAsyncIteration"
                ) from self._input_error
            if self._input_error is not None:
                raise self._input_error
            raise StopAsyncIteration
        head = self._window[0]
        # A cancellation here leaves the item in the window for the next call.
        if head.job is not None and not head.job.done.done():
            await asyncio.wait((head.job.done,))
        else:
            await asyncio.sleep(0)  # a run of ready results must not starve the loop
        self._require_inside()
        self._window.popleft()
        if head.job is not None and head.job.state is not JobState.FINISHED:
            self._unwinding.append(head)
        if self._keep_going:
            self._refill_after(head)
            return await capture(head.outcome())
        if head.failed:
            self.stop()
        else:
            self._refill_after(head)
        try:
            return await head.outcome()
        except StopAsyncIteration as error:
            # The same reason: the items after this one would be dropped in silence.
            failure = RuntimeError("the function of map raised StopAsyncIteration")
            # Only a job can raise it: a rejection is a LimitfulError.
            job = cast("Job", head.job)
            mark_job_failure(failure, source=head.scheduler.source, job_id=job.id)
            raise failure from error

    def _require_inside(self) -> None:
        if self._left:
            raise RuntimeError("the map block was left while its next result was awaited")

    def _occupied(self) -> int:
        """How many of this map's submissions are outstanding."""
        if self._unwinding:
            self._unwinding = [
                entry
                for entry in self._unwinding
                if entry.job is not None and entry.job.state is not JobState.FINISHED
            ]
        return len(self._window) + len(self._unwinding)

    def _refill_after(self, taken: _Submitted) -> None:
        # After a rejection the next item waits for the next call, so a full queue
        # is not hit again before the caller has even seen the first refusal.
        if taken.job is not None:
            self.fill()

    def fill(self) -> None:
        """Submit items until the window is full or something holds the feed back."""
        if self._finished or self._left or self._failed:
            return
        if self._parked is not None:
            if self._parked.state is JobState.WAITING:
                return
            parked, self._parked = self._parked, None
            # Timed out outside the queue: its own callback may not have run yet.
            if not self._keep_going and parked.error is not None:
                self._failed = True
                return
        while not self._exhausted and self._occupied() < self._max_pending:
            # A rejection nobody has taken yet: submitting more would only add to it.
            if self._window and self._window[-1].job is None:
                return
            try:
                item = next(self._items)
            except StopIteration:
                self._exhausted = True
                return
            except Exception as error:  # raised at its position, after the results before it
                self._input_error = error
                self._exhausted = True
                return
            if self._submit(item):
                return

    def _submit(self, item: I) -> bool:
        """Submit one item; True when the feed has to pause after it."""
        scheduler = self._route()
        execution = _MappedExecution(partial(self._fn, item), controller=self._controller)
        try:
            job = scheduler.submit(
                execution, ParsedJobOptions(), task_name=self._task_name, on_dequeue=self._dequeued
            )
        except LimitfulError as rejection:
            self._window.append(_Submitted(scheduler, rejection=rejection))
            self._failed = not self._keep_going
            if isinstance(rejection, ControllerClosedError):
                # Every later item would be refused too, without end on an endless input.
                self._exhausted = True
            return True
        self._window.append(_Submitted(scheduler, job, execution.ended))
        if not self._keep_going:
            job.done.add_done_callback(partial(self._note_failure, job))
        if job.state is JobState.WAITING:
            self._parked = job
            return True
        return False

    def _note_failure(self, job: Job, done: "asyncio.Future[None]") -> None:
        # Later items would be cancelled when this one is raised, so do not start them.
        if job.error is not None:
            self._failed = True

    def _dequeued(self) -> None:
        # Called in the middle of the scheduler's own step, so the feed waits for the next one.
        if self._parked is not None:
            asyncio.get_running_loop().call_soon(self.fill, context=self._context)

    def stop(self) -> None:
        """Feed nothing more, withdraw what is queued and cancel what is running."""
        self._finished = True
        self._parked = None
        self._unwinding = []
        window, self._window = self._window, deque()
        # Newest first, so withdrawing one never lets an older item of this map start.
        for entry in reversed(window):
            if entry.job is not None and not entry.job.done.done():
                entry.scheduler.abandon(entry.job)

    def leave(self) -> None:
        """The block is over."""
        finished = self._finished
        self.stop()
        self._finished = finished
        self._left = True


class MapScope(Generic[I, T]):
    """The value `map()` returns: entering starts the feed, leaving cancels what is left."""

    def __init__(
        self,
        route: Callable[[], Scheduler],
        fn: Callable[[I], Awaitable[T]],
        items: Iterable[I],
        *,
        max_pending: int,
        keep_going: bool,
        controller: str,
        task_name: str,
    ) -> None:
        self._route = route
        self._fn = fn
        self._input = items
        self._max_pending = max_pending
        self._keep_going = keep_going
        self._controller = controller
        self._task_name = task_name
        self._entered = False
        self._results: _Results[I, T] | None = None

    async def __aenter__(self) -> AsyncIterator[T | Ok[T] | Err]:
        if self._entered:
            raise RuntimeError("a map can be entered only once; call map() again")
        self._entered = True
        self._route()  # binds the loop even when the input turns out to be empty
        results = _Results(
            self._route,
            self._fn,
            iter(self._input),
            max_pending=self._max_pending,
            keep_going=self._keep_going,
            controller=self._controller,
            task_name=self._task_name,
        )
        try:
            results.fill()
        except BaseException:
            results.leave()
            raise
        self._results = results
        return results  # type: ignore[return-value]  # the overloads of `map` state the item type

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        # No await: the block never waits for cancelled jobs to unwind (D-248).
        if self._results is not None:
            self._results.leave()
