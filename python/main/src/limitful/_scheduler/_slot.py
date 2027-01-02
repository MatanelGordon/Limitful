"""`slot()`: a job whose work is a block in the caller's own task.

The block is queued, granted, counted and reported like any other job, but no
task is ever created for it, so the controller has nothing to cancel. Shutdown
waits for it. An `execution_timeout` cannot stop it either: the job is reported
as timed out, keeps its capacity until the block ends, and the caller gets the
`TimedOutError` on the way out.
"""

import asyncio
import contextlib
from collections.abc import Callable
from contextvars import Token
from types import TracebackType

from .._options import JobInfo, reset_current_job, set_current_job
from .._outcomes import mark_job_failure
from ._jobs import CancelReason, Finished, Job
from ._scheduler import Scheduler

SLOT_TASK_NAME = "slot"

# Submits the execution it is given and says which queue took it.
SubmitSlot = Callable[["CallerExecution"], tuple[Scheduler, Job]]


class CallerExecution:
    """Work that the caller runs itself: granted by `start`, ended by `end`."""

    __slots__ = ("_finished", "_job", "done", "granted")

    cancellable_by_shutdown = False

    def __init__(self) -> None:
        self.granted: asyncio.Future[None] = asyncio.get_running_loop().create_future()
        self.done = False
        self._job: Job | None = None
        self._finished: Finished | None = None

    def start(self, job: Job, finished: Finished) -> None:
        self._job = job
        self._finished = finished
        self.granted.set_result(None)

    def cancel(self) -> None:
        """Nothing to do: only the caller can stop the caller's own block."""

    def end(self, raised: BaseException | None) -> None:
        """Give the capacity back. Does nothing if it was never granted or is already back."""
        if self.done or self._job is None or self._finished is None:
            return
        self.done = True
        self._finished(self._job, None, raised, True)


def _caller_left(raised: BaseException | None) -> bool:
    """Whether the block ended because its caller gave up, not because it failed."""
    if isinstance(raised, asyncio.CancelledError):
        task = asyncio.current_task()
        # A CancelledError of the block's own making leaves the task uncancelled.
        return task is not None and task.cancelling() > 0
    return isinstance(raised, GeneratorExit)


class CallerSlot:
    """The value `slot()` returns. Entering it waits for capacity; leaving gives it back.

    `submit` runs on entry. It picks the queue and submits in one synchronous step,
    with `task_name=SLOT_TASK_NAME`, so a controller with several queues chooses one
    when the block is entered, and a queue made on demand cannot be dropped between
    the choice and the submission.
    Do not await the controller's `aclose` inside the block: the drain would wait
    for the block, which is waiting for the drain.
    """

    def __init__(self, submit: SubmitSlot, *, controller: str) -> None:
        self._submit = submit
        self._controller = controller
        self._entered = False
        self._scheduler: Scheduler | None = None
        self._execution: CallerExecution | None = None
        self._job: Job | None = None
        self._token: Token[JobInfo | None] | None = None

    async def __aenter__(self) -> JobInfo:
        if self._entered:
            raise RuntimeError("a slot can be entered only once; call slot() again")
        self._entered = True
        execution = CallerExecution()
        scheduler, job = self._submit(execution)
        if not execution.granted.done():
            try:
                await asyncio.wait(
                    (execution.granted, job.done), return_when=asyncio.FIRST_COMPLETED
                )
            except asyncio.CancelledError as cancelled:
                scheduler.abandon(job)
                execution.end(cancelled)  # granted, but the block will never run
                raise
        if not execution.granted.done():
            job.deliver(scheduler.source)  # raises what ended it in the queue
        self._scheduler, self._execution, self._job = scheduler, execution, job
        info = JobInfo(job.id, self._controller, job.task_name, job.group)
        self._token = set_current_job(info)
        return info

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        # No await in here, so a cancellation cannot arrive and leave the capacity held.
        scheduler, execution, job = self._scheduler, self._execution, self._job
        if scheduler is None or execution is None or job is None:
            return
        self._restore_current_job()
        if _caller_left(exc):
            scheduler.cancel_running(job, CancelReason.CALLER)
        execution.end(exc)
        # The block's own exception wins; only a block that ended normally hears the timeout.
        if isinstance(exc, Exception):
            # It leaves in this frame, so `deliver` never sees it: mark it for `capture` here.
            mark_job_failure(exc, source=scheduler.source, job_id=job.id)
        elif exc is None and job.cancel_reason is CancelReason.EXECUTION_TIMEOUT:
            job.deliver(scheduler.source)

    def _restore_current_job(self) -> None:
        token, self._token = self._token, None
        if token is None:
            return
        # Left from another context (an async generator closed by another task), that
        # context never saw this job, so there is nothing to restore in it.
        with contextlib.suppress(ValueError):
            reset_current_job(token)
