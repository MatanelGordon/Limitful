"""Running one closed batch: the controller, the call, its timeouts, and its end."""

import asyncio
import inspect
from collections.abc import Awaitable, Callable
from functools import partial
from typing import TypeVar, cast

from .._errors import JobCancelledError, TimedOutError
from .._events import BatchFinished, BatchStarted, JobOutcome
from .._options import JobInfo, reset_current_job, set_current_job
from ._compensation import run_compensation
from ._conclude import Settlement, abandon, conclude, refuse
from ._core import Core
from ._records import Batch, Delivery, failure
from ._timers import Timer
from ._values import AbandonReason

I = TypeVar("I")  # noqa: E741  # the name the docs and the type stub use for the item type


class Running(Core[I]):
    """The layer that owns batches from their slot to their end."""

    def _run(self, batch: Batch[I]) -> None:
        self._batches[batch] = None
        batch.task = self._start_task(self._run_batch(batch))
        # A done callback, not a `finally`: a task cancelled before its first step
        # never runs its body.
        batch.task.add_done_callback(partial(self._finish, batch), context=self._context.copy())

    async def _run_batch(self, batch: Batch[I]) -> None:
        controller = self._settings.controller
        try:
            if controller is None:
                await self._invoke(batch)
            else:
                await controller.run(self._job(batch))
        except BaseException as error:
            batch.task_error = error
            if batch.sent is not None and not batch.ended.is_set():
                batch.cancel_timers()
                self._apply(abandon(batch, source=self.name))
                self._publish()
        # The slot, BatchFinished and compensation wait for the function's real end.
        while batch.sent is not None and not batch.ended.is_set():
            try:
                await batch.ended.wait()
            except asyncio.CancelledError:
                continue
        if isinstance(batch.task_error, (KeyboardInterrupt, SystemExit)):
            raise batch.task_error

    def _job(self, batch: Batch[I]) -> Callable[[], Awaitable[None]]:
        """The call a controller runs, named so that its events name the batch function."""

        async def call() -> None:
            await self._invoke(batch)

        call.__name__ = self._settings.task_name
        return call

    async def _invoke(self, batch: Batch[I]) -> None:
        """Call the batch function. With a controller, this is the job it runs."""
        if batch.sent is None:
            self._begin(batch)
        if not batch.sent:
            return
        batch.ended.clear()
        batch.raised = None
        info = JobInfo(batch.batch_id, self.name, self._settings.task_name, None)
        token = set_current_job(info)
        try:
            returned = self._settings.batch([item.value for item in batch.sent])
            # Typed code cannot return anything else; untyped code can.
            if not inspect.isawaitable(cast("object", returned)):
                raise TypeError(
                    f"{self._settings.task_name}() returned {type(returned).__name__}, "
                    "not an awaitable; pass an async function, or wrap blocking code "
                    "in asyncio.to_thread"
                )
            batch.returned = await returned
        except BaseException as error:
            batch.raised = error
            raise
        finally:
            reset_current_job(token)
            batch.ended.set()

    def _begin(self, batch: Batch[I]) -> None:
        """The moment of execution: fix the items and start their execution timeouts."""
        # `Task.cancel` cancels the awaited future at once, before the caller's
        # handler runs, so such an item must not start.
        gone = [item for item in batch.members if item.future.cancelled()]
        for item in gone:
            del batch.members[item]
            self._settle(item, Delivery(), "cancelled")
        if batch.members:
            self._start(batch)
        self._publish()

    def _start(self, batch: Batch[I]) -> None:
        now = self._clock.now()
        batch.sent = dict(batch.members)
        for item in batch.sent:
            item.state = "running"
            item.started_at = now
            if self._queue_wait is not None:
                self._queue_wait.discard(item)
        self._counts["started"] += len(batch.sent)
        if self._hub.has_listeners:
            weight = None
            if self._settings.weigh is not None:
                weight = sum(item.weight for item in batch.sent)
            self._records.append(
                BatchStarted(self.name, now, batch.batch_id, len(batch.sent), weight, batch.reason)
            )
        batch_timeout = self._settings.batch_execution_timeout
        item_timeout = self._settings.item_execution_timeout
        if batch_timeout is not None:
            self._arm(batch, now + batch_timeout, "batch-timed-out")
        # At or after the batch timeout, every caller is already settled by it.
        if item_timeout is not None and (batch_timeout is None or item_timeout < batch_timeout):
            self._arm(batch, now + item_timeout, "caller-timed-out")

    def _arm(self, batch: Batch[I], deadline: float, reason: AbandonReason) -> None:
        timer = Timer(self._clock, self._spawn, partial(self._time_out, batch, reason))
        batch.timers.append(timer)
        timer.arm(deadline)

    def _over(self, batch: Batch[I]) -> bool:
        """Whether the function has ended for good.

        A controller may call it again after it raised, so the batch still counts
        as running until the controller lets it go.
        """
        return batch.ended.is_set() and (batch.raised is None or self._settings.controller is None)

    def _time_out(self, batch: Batch[I], reason: AbandonReason) -> None:
        """Release the callers. The function keeps running and keeps its slot."""
        if self._over(batch):
            return
        if reason == "batch-timed-out":
            batch.timed_out = True
        for item in batch.sent or ():
            error = TimedOutError("execution", source=self.name, job_id=item.job_id)
            self._settle(item, failure(error), "timed-out", reason)
        self._publish()

    def _cancel_batch(self, batch: Batch[I]) -> None:
        """Instance-wide cancellation of one batch (D-187)."""
        if batch.sent is None:
            for item in batch.members:
                error = JobCancelledError("queued", source=self.name, job_id=item.job_id)
                self._settle(item, failure(error), "cancelled")
            batch.members.clear()
        elif self._over(batch):
            return  # the function has already ended; its results are on the way
        else:
            batch.cancelled = True
            batch.cancel_timers()
            for item in batch.sent:
                stopped = JobCancelledError("executing", source=self.name, job_id=item.job_id)
                self._settle(item, failure(stopped), "cancelled", "instance-cancelled")
        if batch.task is not None:
            batch.task.cancel()

    def _finish(self, batch: Batch[I], task: "asyncio.Task[None]") -> None:
        batch.cancel_timers()
        none_was_free = len(self._batches) >= self._settings.slots
        del self._batches[batch]
        if batch.task_error is None and task.cancelled():
            batch.task_error = asyncio.CancelledError()
        if batch.sent is None:
            self._apply(refuse(batch, source=self.name))
        else:
            self._conclude(batch)
        batch.members.clear()
        self._slot_freed(none_was_free=none_was_free)
        self._check_flushes()
        self._check_idle()
        self._publish()

    def _conclude(self, batch: Batch[I]) -> None:
        settlements, outcome, error = conclude(
            batch,
            source=self.name,
            keyed=self._settings.key is not None,
            mismatch=self._settings.mismatch,
        )
        self._apply(settlements)
        self._record_batch_end(batch, outcome, error)
        if error is not None and not self._hub.has_listeners:
            self._spawn(self._report_unheard(batch, error))
        compensate = self._settings.compensate
        if compensate is not None:
            self._spawn(
                run_compensation(
                    compensate,
                    batch,
                    info=JobInfo(batch.batch_id, self.name, self._settings.task_name, None),
                    clock=self._clock,
                    hub=self._hub,
                )
            )

    async def _report_unheard(self, batch: Batch[I], error: Exception) -> None:
        """With no subscriber, a failure that no caller received goes to the loop."""
        # As for compensation: a caller cancelled in that same instant never got it.
        await asyncio.sleep(0)
        if all(item in batch.abandoned for item in batch.sent or ()):
            message = f"a batch of {self.name!r} failed and no caller received the error"
            asyncio.get_running_loop().call_exception_handler(
                {"message": message, "exception": error}
            )

    def _apply(self, settlements: list[Settlement[I]]) -> None:
        for settled in settlements:
            self._settle(settled.item, settled.delivery, settled.outcome, settled.reason)

    def _record_batch_end(
        self, batch: Batch[I], outcome: JobOutcome, error: Exception | None
    ) -> None:
        if not self._hub.has_listeners:
            return
        now = self._clock.now()
        started = next(iter(batch.sent or {})).started_at
        duration = 0.0 if started is None else now - started
        self._records.append(
            BatchFinished(self.name, now, batch.batch_id, outcome, duration, error)
        )
