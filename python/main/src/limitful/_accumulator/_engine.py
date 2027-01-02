"""Admission, batch forming, flush, and shutdown.

A batch leaves the queue when a slot is free and either nothing more can join it
or its head is due. An item becomes due when its accumulation window ends, on
flush or drain, and when a slot frees after none was free: what queued up behind
running batches has already waited (D-046). A window runs only while a slot is free.
"""

import asyncio
from typing import Literal, NoReturn, TypeVar, cast

from .._errors import (
    ControllerClosedError,
    InvalidJobOptionsError,
    JobCancelledError,
    OverweightItemError,
    QueueFullError,
    RejectedError,
    TimedOutError,
    WaitingRoomFullError,
)
from .._events import ItemCarriedOver, JobQueued, RejectionReason
from .._options import Reject, Wait
from .._outcomes import mark_job_failure
from .._resource import CloseMode
from ._records import Batch, Delivery, DueCause, Flush, Item, failure
from ._running import Running
from ._values import AccumulatorSnapshot

I = TypeVar("I")  # noqa: E741  # the name the docs and the type stub use for the item type
T = TypeVar("T")

# "arrival": a submission (or a removal) changed the queue. Anything else means
# what is left behind has already waited and must not wait for another window.
Trigger = Literal["arrival", "slot", "window", "flush", "shutdown"]


class Engine(Running[I]):
    """The accumulator without its public constructor signature."""

    # Submitting.

    async def _submit(self, value: I, job_id: str | None) -> object:
        self._bind_loop()
        item = self._admit(self._prepare(value, job_id))
        try:
            delivery = await item.future
        except BaseException:
            self._abandon(item)
            raise
        if delivery.error is None:
            return delivery.value
        if delivery.from_job:
            mark_job_failure(delivery.error, source=self.name, job_id=item.job_id)
        error = delivery.error.with_traceback(delivery.traceback)
        # Callers of a batch may share one exception. Raising it chains whatever this
        # caller is handling onto it, which the next caller must not see.
        context = error.__context__
        try:
            raise error
        finally:
            error.__context__ = context
            del error

    def _prepare(self, value: I, job_id: str | None) -> Item[I]:
        """Validate a submission and run the user's key and weight functions once."""
        if job_id is not None and (not isinstance(cast("object", job_id), str) or not job_id):
            raise InvalidJobOptionsError(
                f"id must be a non-empty string, got {job_id!r}", source=self.name
            )
        if job_id is None:
            self._job_numbers += 1
            job_id = f"{self.name}-job-{self._job_numbers}"
        if self._state != "running":
            self._refuse(job_id, "controller-closed", ControllerClosedError(source=self.name))
        key: object = None
        if self._settings.key is not None:
            key = self._settings.key(value)
            hash(key)  # an unhashable key fails this caller, not its whole batch
        weight = 1 if self._settings.weigh is None else self._weigh(value, job_id)
        future: asyncio.Future[Delivery] = asyncio.get_running_loop().create_future()
        return Item(value, job_id, key, weight, future)

    def _weigh(self, value: I, job_id: str) -> int:
        assert self._settings.weigh is not None
        weight = cast("object", self._settings.weigh(value))
        if isinstance(weight, bool) or not isinstance(weight, int) or weight < 1:
            raise InvalidJobOptionsError(
                f"weight() must return a positive int, got {weight!r:.40}", source=self.name
            )
        limit = self._forming.max_weight
        if limit is not None and weight > limit and not self._settings.run_alone:
            self._refuse(job_id, "overweight", OverweightItemError(weight, limit, source=self.name))
        return weight

    def _refuse(self, job_id: str, reason: RejectionReason, error: RejectedError) -> NoReturn:
        self._count_rejection(job_id, reason)
        self._publish()
        raise error

    def _admit(self, item: Item[I]) -> Item[I]:
        forming = self._forming
        overflow = self._settings.overflow
        if not forming.waiting and len(forming.queue) < self._settings.max_queued:
            self._enqueue(item)
            self._pump("arrival")
        elif isinstance(overflow, Reject):
            self._refuse(item.job_id, "queue-full", QueueFullError(source=self.name))
        elif isinstance(overflow, Wait) and len(forming.waiting) >= overflow.max_waiting:
            self._refuse(item.job_id, "waiting-room-full", WaitingRoomFullError(source=self.name))
        else:
            item.state = "waiting"
            forming.waiting[item] = None
            if self._pre_admission is not None:
                self._pre_admission.add(item)
        self._publish()
        return item

    def _enqueue(self, item: Item[I]) -> None:
        self._seq += 1
        item.seq = self._seq
        item.state = "queued"
        item.queued_at = self._clock.now()
        self._forming.push(item)
        self._counts["accepted"] += 1
        self._join_flushes(item)
        if self._queue_wait is not None:
            self._queue_wait.add(item)
        if self._hub.has_listeners:
            self._records.append(
                JobQueued(
                    self.name,
                    item.queued_at,
                    item.job_id,
                    self._settings.task_name,
                    None,
                    len(self._forming.queue),
                )
            )

    def _join_flushes(self, item: Item[I]) -> None:
        """A caller that was waiting for room at a flush is now part of its barrier."""
        for flush in self._flushes:
            if item in flush.joining:
                del flush.joining[item]
                flush.barrier = item.seq
                self._mark_due("flush")

    def _leave_flushes(self, item: Item[I]) -> None:
        """A caller that gives up its wait for room is no longer waited for."""
        for flush in self._flushes:
            flush.joining.pop(item, None)

    def _admit_waiting(self, *, due: DueCause | None) -> None:
        forming = self._forming
        while forming.waiting and len(forming.queue) < self._settings.max_queued:
            item = forming.waiting.popitem(last=False)[0]
            if self._pre_admission is not None:
                self._pre_admission.discard(item)
            self._enqueue(item)
            if due is not None:
                self._mark_due(due)

    # Forming batches.

    def _pump(self, trigger: Trigger) -> None:
        """Launch every batch that is ready while there is a free slot."""
        forming = self._forming
        while len(self._batches) < self._settings.slots:
            head = forming.head()
            if head is None or (forming.due_cause() is None and not forming.is_full()):
                break
            self._launch(head, trigger)
        self._arm_window()

    def _launch(self, head: Item[I], trigger: Trigger) -> None:
        due = self._forming.due_cause()
        items, selection = self._forming.take()
        if selection.carried is not None and self._hub.has_listeners:
            self._records.append(
                ItemCarriedOver(
                    self.name, self._clock.now(), selection.carried.weight, selection.weight
                )
            )
        self._batch_numbers += 1
        batch: Batch[I] = Batch(
            batch_id=f"{self.name}-batch-{self._batch_numbers}",
            # Without a full bound, only a due head launches.
            reason=selection.full or due or "interval",
            first_seq=head.seq,
            members=dict.fromkeys(items),
        )
        for item in items:
            item.state = "batched"
            item.batch = batch
        backlog: DueCause | None = None if trigger == "arrival" else "interval"
        if backlog is not None:
            self._mark_due(backlog)
        self._admit_waiting(due=backlog)
        self._run(batch)

    def _arm_window(self) -> None:
        """The window belongs to the oldest queued item, and runs only with a free slot."""
        head = self._forming.head()
        busy = len(self._batches) >= self._settings.slots
        if head is None or busy or self._forming.due_cause() is not None:
            self._window.cancel()
        else:
            self._window.arm(head.queued_at + self._settings.interval)

    def _mark_due(self, cause: DueCause) -> None:
        """Everything queued now leaves with the next free slot."""
        self._forming.mark_due(self._seq, cause)

    def _window_elapsed(self) -> None:
        self._mark_due("interval")
        self._pump("window")
        self._publish()

    def _slot_freed(self, *, none_was_free: bool) -> None:
        if none_was_free and self._forming.queue:
            self._mark_due("interval")
        self._pump("slot")

    # Items that leave early.

    def _withdraw(self, item: Item[I]) -> None:
        """Take an item that has not started out of wherever it waits."""
        if item.state == "waiting":
            del self._forming.waiting[item]
            self._leave_flushes(item)
        elif item.state == "queued":
            self._forming.remove(item)
        elif item.state == "batched" and item.batch is not None:
            del item.batch.members[item]

    def _after_withdrawals(self, batches: "list[Batch[I] | None]") -> None:
        """Refill the queue and drop batches nobody wants, once all have left."""
        for batch in batches:
            # Do not spend a controller start on an empty batch.
            if batch is not None and not batch.members and batch.sent is None and batch.task:
                batch.task.cancel()
        self._admit_waiting(due=None)
        self._pump("arrival")
        self._check_flushes()
        self._check_idle()

    def _abandon(self, item: Item[I]) -> None:
        """The caller stopped waiting: cancelled, or its coroutine was closed."""
        batch = item.batch
        if item.state == "settled":
            # Answered, but the answer never arrived.
            if batch is not None and batch.sent is not None and item in batch.sent:
                batch.abandoned.setdefault(item, "caller-cancelled")
            return
        self._withdraw(item)
        self._settle(item, Delivery(), "cancelled", "caller-cancelled")
        if item.started_at is None:
            self._after_withdrawals([batch])
        self._publish()

    def _expire(self, items: list[Item[I]], stage: Literal["pre-admission", "queue-wait"]) -> None:
        batches: list[Batch[I] | None] = []
        for item in items:
            self._withdraw(item)
            batches.append(item.batch)
            error = TimedOutError(stage, source=self.name, job_id=item.job_id)
            self._settle(item, failure(error), "timed-out")
        self._after_withdrawals(batches)
        self._publish()

    def _queue_wait_expired(self, items: list[Item[I]]) -> None:
        self._expire(items, "queue-wait")

    def _pre_admission_expired(self, items: list[Item[I]]) -> None:
        self._expire(items, "pre-admission")

    # Flush and shutdown.

    async def flush(self) -> None:
        """Close the current batch now and wait until everything submitted so far has run.

        That includes callers still waiting for room: they are waited for once
        admitted. One that is refused, times out or is cancelled before that is not.
        """
        self._bind_loop()
        if self._announcing:
            # Only an eager task started by a `StateChanged` listener gets here. A batch
            # launched now would admit callers that the shutdown is about to turn away.
            await asyncio.sleep(0)
        forming = self._forming
        if not forming.queue and not forming.waiting and not self._batches:
            return
        done: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        waiter = Flush(self._seq, dict(forming.waiting), done)
        self._flushes.append(waiter)
        self._mark_due("flush")
        self._pump("flush")
        self._check_flushes()
        self._publish()
        try:
            await done
        finally:
            if waiter in self._flushes:
                self._flushes.remove(waiter)

    def _begin_close(self, mode: CloseMode) -> None:
        self._refuse_waiting()
        if mode == "drain":
            self._mark_due("shutdown")
            self._pump("shutdown")
        else:
            self._cancel_everything()
        # Refused waiters may have been the last thing a flush waited for.
        self._check_flushes()
        self._publish()

    def _escalate_close(self) -> None:
        self._cancel_everything()
        self._publish()

    def _refuse_waiting(self) -> None:
        """A caller still outside the queue would be an enqueue after close (INV-10)."""
        while self._forming.waiting:
            item = self._forming.waiting.popitem(last=False)[0]
            item.state = "settled"
            self._leave_flushes(item)
            self._disarm(item)
            self._count_rejection(item.job_id, "controller-closed")
            if not item.future.done():
                item.future.set_result(failure(ControllerClosedError(source=self.name)))

    def _cancel_everything(self) -> None:
        for item in list(self._forming.queue):
            self._forming.remove(item)
            error = JobCancelledError("queued", source=self.name, job_id=item.job_id)
            self._settle(item, failure(error), "cancelled")
        self._window.cancel()
        for batch in list(self._batches):
            self._cancel_batch(batch)
        self._check_flushes()
        self._check_idle()

    async def _wait_closed(self) -> None:
        self._drained = asyncio.Event()
        while self._busy():
            self._drained.clear()
            await self._drained.wait()

    def snapshot(self) -> AccumulatorSnapshot:
        """The queue, the forming batch, the running batches, and the totals so far."""
        forming = self._forming
        return AccumulatorSnapshot(
            queued=len(forming.queue),
            current_batch_size=forming.select().count,
            in_flight_batches=len(self._batches),
            totals=self._totals(),
            queued_weight=None if self._settings.weigh is None else forming.queued_weight,
        )
