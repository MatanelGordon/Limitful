"""`DeferredRetryQueue`: accept work now, retry it later, report how it ended."""

import asyncio
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from functools import partial
from typing import Generic, TypeVarTuple

from .._errors import (
    CancelStage,
    ControllerClosedError,
    JobCancelledError,
    LimitfulError,
    QueueFullError,
    TaskFailedError,
    TimedOutError,
)
from .._events import RetryFinished
from .._options import DEFAULT_MAX_QUEUED, context_without_job, require_int
from .._outcomes import Err, Ok, capture, mark_job_failure
from .._resource import CloseMode, Resource
from .._time import Clock
from ._attempt_task import awaitable
from ._attempts import is_marked, run_attempts, tell_hook
from ._policy import RetryPolicy

Ts = TypeVarTuple("Ts")


@dataclass(frozen=True, slots=True)
class DeferredTotals:
    """Running counts since the queue was built; `rejected` counts refused submissions."""

    accepted: int
    started: int
    succeeded: int
    failed: int
    rejected: int
    cancelled: int
    timed_out: int


@dataclass(frozen=True, slots=True)
class DeferredSnapshot:
    """The queue at one moment: `pending` jobs are unfinished, `delayed` wait out a delay."""

    pending: int
    delayed: int
    max_queued: int
    totals: DeferredTotals


@dataclass(eq=False, slots=True)
class _Job:
    id: str
    attempts: int = 0
    attempting: bool = False
    last_error: Exception | None = None
    # Set while the job waits between two attempts; cancelling it abandons the job.
    sleeper: "asyncio.Task[None] | None" = None


@dataclass(slots=True)
class _Counts:
    accepted: int = 0
    started: int = 0
    succeeded: int = 0
    failed: int = 0
    rejected: int = 0
    cancelled: int = 0
    timed_out: int = 0

    def record(self, outcome: Ok[object] | Err) -> None:
        if isinstance(outcome, Ok):
            self.succeeded += 1
        elif isinstance(outcome.error, JobCancelledError):
            self.cancelled += 1
        elif isinstance(outcome.error, TimedOutError):
            self.timed_out += 1
        else:
            self.failed += 1

    def freeze(self) -> DeferredTotals:
        return DeferredTotals(
            self.accepted,
            self.started,
            self.succeeded,
            self.failed,
            self.rejected,
            self.cancelled,
            self.timed_out,
        )


class DeferredRetryQueue(Resource, Generic[*Ts]):
    """Retries submitted work in the background and announces how each job ended.

    Every accepted job gets exactly one `RetryFinished` event. The queue is in
    memory only, and holds at most `max_queued` unfinished jobs. Draining runs
    the pending retries; cancel-pending ends them, letting running attempts finish.
    Each attempt runs in its own task with a copy of the submitter's context, but
    outside any current job. Awaiting `aclose` from inside a job of the same queue
    waits for itself.
    """

    def __init__(
        self,
        fn: Callable[[*Ts], Awaitable[object]],
        /,
        *,
        policy: RetryPolicy,
        max_queued: int = DEFAULT_MAX_QUEUED,
        name: str | None = None,
        clock: Clock | None = None,
    ) -> None:
        if not callable(fn):
            raise TypeError(f"fn must be a function, got {type(fn).__name__}")
        if not isinstance(policy, RetryPolicy):  # pyright: ignore[reportUnnecessaryIsInstance]  # untyped callers
            raise TypeError(f"policy must be a RetryPolicy, got {type(policy).__name__}")
        require_int(max_queued, "max_queued", minimum=1)
        super().__init__(
            kind="deferred-retry-queue",
            name=name,
            clock=policy.clock if clock is None else clock,
        )
        self._fn = fn
        self._policy = policy
        self._max_queued = max_queued
        self._jobs: dict[str, _Job] = {}
        self._tasks: set[asyncio.Task[None]] = set()
        self._counts = _Counts()

    async def submit(self, *args: *Ts) -> str:
        """Accept `fn(*args)` and return its job id, before any attempt runs.

        Raises `QueueFullError` at the bound and `ControllerClosedError` once the
        queue started shutting down. It never waits.
        """
        self._bind_loop()
        if self._state != "running":
            self._counts.rejected += 1
            raise ControllerClosedError(source=self.name)
        if len(self._jobs) >= self._max_queued:
            self._counts.rejected += 1
            raise QueueFullError(source=self.name)
        job = _Job(uuid.uuid4().hex)
        self._jobs[job.id] = job
        self._counts.accepted += 1
        # The job outlives whoever submitted it, so it is not part of their job. That
        # holds for its callback too, which reports a job cancelled before it started.
        context = context_without_job()
        task = asyncio.get_running_loop().create_task(self._run(job, args), context=context)
        self._tasks.add(task)
        task.add_done_callback(partial(self._task_done, job), context=context)
        return job.id

    def snapshot(self) -> DeferredSnapshot:
        """The counts at this moment, as a frozen value."""
        return DeferredSnapshot(
            pending=len(self._jobs),
            delayed=sum(job.sleeper is not None for job in self._jobs.values()),
            max_queued=self._max_queued,
            totals=self._counts.freeze(),
        )

    async def _run(self, job: _Job, args: tuple[*Ts]) -> None:
        # Even an eager task factory must not run an attempt before `submit` returned.
        await asyncio.sleep(0)
        if self._abandoning():
            self._finish(job, Err(self._cancelled(job)))
            return
        try:
            outcome = await capture(
                run_attempts(
                    self._policy,
                    partial(self._attempt, job, args),
                    clock=self._clock,
                    source=self.name,
                    name=f"limitful retry of {self.name} job {job.id}",
                    job_id=job.id,
                    wait=partial(self._wait, job),
                    failed=partial(self._attempt_failed, job),
                    hub=self._hub,
                    stopping=partial(self._stopping, job),
                    mark=partial(self._mark, job),
                )
            )
        except Exception as error:
            # Only the policy's own functions or the clock can get here: a bug,
            # reported to the loop as well because nobody may be subscribed.
            asyncio.get_running_loop().call_exception_handler(
                {"message": f"retrying a job of {self.name!r} failed", "exception": error}
            )
            outcome = Err(TaskFailedError(error, source=self.name, job_id=job.id))
        except BaseException as error:
            cancelled = self._cancelled(job)
            cancelled.__cause__ = error
            self._finish(job, Err(cancelled))
            raise
        self._finish(job, outcome)

    async def _attempt(self, job: _Job, args: tuple[*Ts]) -> object:
        # `cancel-pending` may have begun after this attempt's task was made.
        if self._abandoning():
            raise self._cancelled(job) from job.last_error
        if not job.attempts:
            self._counts.started += 1
        job.attempts += 1
        job.attempting = True
        try:
            return await awaitable(self._fn(*args))
        except Exception as error:
            job.last_error = error
            raise

    def _attempt_failed(self, job: _Job) -> None:
        # Said by the job's own task. One torn down mid-attempt never gets here, even
        # when the function turned that cancellation into an error of its own.
        job.attempting = False

    def _mark(self, job: _Job, error: Exception) -> None:
        # The queue is a submission, so it replaces an earlier mark with its job's id.
        if is_marked(error) or not isinstance(error, LimitfulError):
            mark_job_failure(error, source=self.name, job_id=job.id)

    def _cancelled(self, job: _Job) -> JobCancelledError:
        stage: CancelStage = "executing" if job.attempting else "queued"
        return JobCancelledError(stage, source=self.name, job_id=job.id)

    def _stopping(self, job: _Job) -> LimitfulError | None:
        return self._cancelled(job) if self._abandoning() else None

    def _abandoning(self) -> bool:
        # A method, so that a type checker does not carry the answer across an await.
        return self._state == "cancelling"

    async def _wait(self, job: _Job, deadline: float) -> None:
        if self._abandoning():
            raise self._cancelled(job) from job.last_error
        sleeper = asyncio.get_running_loop().create_task(self._clock.sleep_until(deadline))
        job.sleeper = sleeper
        try:
            await asyncio.wait((sleeper,))
        finally:
            job.sleeper = None
            sleeper.cancel()
        if self._abandoning():
            raise self._cancelled(job) from job.last_error
        sleeper.result()

    def _finish(self, job: _Job, outcome: Ok[object] | Err) -> None:
        if self._jobs.pop(job.id, None) is None:
            return
        self._counts.record(outcome)
        on_event = self._policy.on_event
        if on_event is None and not self._hub.has_listeners:
            return
        event = RetryFinished(self.name, self._clock.now(), job.id, job.attempts, outcome)
        if on_event is not None:
            tell_hook(on_event, event)
        self._hub.emit(event)

    def _task_done(self, job: _Job, task: "asyncio.Task[None]") -> None:
        self._tasks.discard(task)
        # A task cancelled before its first step ran none of `_run`.
        self._finish(job, Err(self._cancelled(job)))
        if not task.cancelled() and (error := task.exception()) is not None:
            task.get_loop().call_exception_handler(
                {"message": f"a job of {self.name!r} died", "exception": error}
            )

    def _begin_close(self, mode: CloseMode) -> None:
        if mode == "cancel-pending":
            self._abandon_delayed()

    def _escalate_close(self) -> None:
        self._abandon_delayed()

    def _abandon_delayed(self) -> None:
        for job in self._jobs.values():
            if job.sleeper is not None:
                job.sleeper.cancel()

    async def _wait_closed(self) -> None:
        while self._tasks:
            await asyncio.wait(set(self._tasks))
