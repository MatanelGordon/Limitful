"""A job that runs in a task the controller owns (D-248)."""

import asyncio
import inspect
from collections.abc import Awaitable, Callable
from typing import cast

from .._options import JobInfo, set_current_job
from ._jobs import Finished, Job


class TaskExecution:
    """Run `call()` in an owned task, in the submitter's context."""

    __slots__ = ("_call", "_cancel_requested", "_controller", "_raised", "_task", "_value")

    cancellable_by_shutdown = True

    def __init__(self, call: Callable[[], Awaitable[object]], *, controller: str) -> None:
        self._call = call
        self._controller = controller
        self._task: asyncio.Task[None] | None = None
        self._value: object = None
        # What was raised, and whether the job's own code raised it.
        self._raised: tuple[BaseException, bool] | None = None
        self._cancel_requested = False

    @property
    def done(self) -> bool:
        return self._task is not None and self._task.done()

    def start(self, job: Job, finished: Finished) -> None:
        coroutine = self._run(job)
        try:
            task = asyncio.get_running_loop().create_task(coroutine, context=job.context)
        except BaseException:
            coroutine.close()  # no task will ever run it
            raise
        self._task = task
        task.add_done_callback(lambda ended: self._ended(job, finished, ended))
        # An eager task factory runs the job inside create_task.
        if self._cancel_requested:
            task.cancel()

    def cancel(self) -> None:
        self._cancel_requested = True
        if self._task is not None:
            self._task.cancel()

    async def _run(self, job: Job) -> None:
        set_current_job(JobInfo(job.id, self._controller, job.task_name, job.group))
        try:
            if self._task is None:
                # An eager task factory runs this inside `create_task`, inside the
                # pump: suspend first, so the job's code never runs there.
                await asyncio.sleep(0)
            # Typed code cannot return anything else; untyped code can.
            result = cast("object", self._call())
            if not inspect.isawaitable(result):
                error = TypeError(
                    f"{str.__str__(job.task_name)}() returned {type(result).__name__}, not an awaitable; "
                    "pass an async function, or wrap blocking code in asyncio.to_thread"
                )
                self._raised = (error, False)
                return
            self._value = await result
        except BaseException as error:
            # Kept, not re-raised: `_ended` needs this same instance, and the task
            # has no other awaiter.
            self._raised = (error, True)
            if isinstance(error, (KeyboardInterrupt, SystemExit)):
                raise

    def _ended(self, job: Job, finished: Finished, task: "asyncio.Task[None]") -> None:
        if not task.cancelled():
            task.exception()  # mark a re-raised KeyboardInterrupt or SystemExit retrieved
        raised = self._raised
        if raised is None and task.cancelled():
            # Cancelled before its first step, so `_run` never ran.
            raised = (asyncio.CancelledError(), True)
        if raised is None:
            finished(job, self._value, None, False)
        else:
            finished(job, None, raised[0], raised[1])
