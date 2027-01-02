"""The job record, its named states, and how its work is run."""

import asyncio
import contextvars
from collections.abc import Callable
from enum import Enum, auto
from typing import Protocol

from .._errors import LimitfulError, describe
from .._outcomes import mark_job_failure, outcome_copy
from ._gates import Gate
from ._timers import TimerHandle


class JobState(Enum):
    """Where a job is. Only the transitions in `_TRANSITIONS` exist."""

    SUBMITTED = auto()  # being admitted
    WAITING = auto()  # outside a full queue, in the waiting room
    QUEUED = auto()
    RESERVED = auto()  # every gate granted it; not launched yet
    RUNNING = auto()  # launched, including a cancelled job that has not ended
    FINISHED = auto()


_TRANSITIONS: dict[JobState, tuple[JobState, ...]] = {
    JobState.SUBMITTED: (JobState.WAITING, JobState.QUEUED, JobState.FINISHED),
    JobState.WAITING: (JobState.QUEUED, JobState.FINISHED),
    JobState.QUEUED: (JobState.RESERVED, JobState.FINISHED),
    JobState.RESERVED: (JobState.RUNNING, JobState.QUEUED, JobState.FINISHED),
    JobState.RUNNING: (JobState.FINISHED,),
    JobState.FINISHED: (),
}


class CancelReason(Enum):
    """Why the library asked running work to stop. The first reason wins."""

    CALLER = auto()
    EXECUTION_TIMEOUT = auto()
    SHUTDOWN = auto()


# (job, value, what the work raised, whether the work's own code raised it)
Finished = Callable[["Job", object, BaseException | None, bool], None]


class Execution(Protocol):
    """How one job's work runs: an owned task, or a block in the caller's task."""

    @property
    def cancellable_by_shutdown(self) -> bool:
        """False for work in the caller's own task, which shutdown only waits for."""
        ...

    @property
    def done(self) -> bool:
        """The work has ended, so a late cancel must not rewrite its outcome."""
        ...

    def start(self, job: "Job", finished: Finished) -> None:
        """Start the work; call `finished` exactly once when it has really ended."""
        ...

    def cancel(self) -> None:
        """Ask the work to stop. Called at most once."""
        ...


class Job:
    """One submission, from admission to its single terminal outcome."""

    __slots__ = (
        "admit_by",
        "cancel_reason",
        "context",
        "cost",
        "deadline_at",
        "done",
        "error",
        "execution",
        "expires_at",
        "from_job",
        "grants",
        "group",
        "id",
        "on_dequeue",
        "priority",
        "queued_at",
        "sequence",
        "started_at",
        "state",
        "task_name",
        "timer",
        "turn",
        "value",
        "waiters",
    )

    def __init__(
        self,
        *,
        id: str,
        task_name: str,
        group: str | None,
        priority: int,
        cost: int,
        deadline_at: float | None,
        execution: Execution,
        context: contextvars.Context,
        done: "asyncio.Future[None]",
        on_dequeue: Callable[[], None] | None = None,
    ) -> None:
        self.id = id
        self.task_name = task_name
        self.group = group
        self.priority = priority
        self.cost = cost
        self.deadline_at = deadline_at
        self.execution = execution
        self.context = context
        # Only ever set to None: the outcome lives in the fields below, so a
        # caller that has left never leaves an unretrieved exception behind.
        self.done = done
        self.on_dequeue = on_dequeue
        self.state = JobState.SUBMITTED
        self.sequence = 0
        # The turn its start spent (see `_ready`).
        self.turn = 0
        self.queued_at = 0.0
        self.started_at = 0.0
        self.admit_by: float | None = None
        self.expires_at: float | None = None
        self.timer: TimerHandle | None = None
        # Exactly the gates that committed, so exactly those are released.
        self.grants: tuple[Gate, ...] = ()
        self.cancel_reason: CancelReason | None = None
        self.value: object = None
        self.error: BaseException | None = None
        self.from_job = False
        self.waiters = 0

    @property
    def start_by(self) -> float | None:
        """When a queued job gives up its place: its queue-wait expiry or its deadline."""
        if self.expires_at is None:
            return self.deadline_at
        if self.deadline_at is None:
            return self.expires_at
        return min(self.expires_at, self.deadline_at)

    def move(self, state: JobState) -> None:
        if state not in _TRANSITIONS[self.state]:
            raise RuntimeError(
                f"job {describe(self.id)} cannot go from {self.state.name} to {state.name}"
            )
        self.state = state

    def stop_timer(self) -> None:
        if self.timer is not None:
            self.timer.cancel()
            self.timer = None

    def dequeued(self) -> None:
        """Run the leave-the-queue hook, once."""
        hook, self.on_dequeue = self.on_dequeue, None
        if hook is not None:
            hook()

    def resolve(
        self, value: object = None, error: BaseException | None = None, *, from_job: bool = False
    ) -> None:
        """Give the callers their outcome. Later calls change nothing."""
        if self.done.done():
            return
        self.value = value
        self.error = error
        self.from_job = from_job
        self.done.set_result(None)

    def deliver(self, source: str) -> object:
        """Return or raise the outcome, in the caller's own frame."""
        if self.error is None:
            return self.value
        if self.from_job:
            mark_job_failure(self.error, source=source, job_id=self.id)
        elif isinstance(self.error, LimitfulError):
            raise outcome_copy(self.error)
        raise self.error
