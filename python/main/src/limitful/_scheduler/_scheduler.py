"""One bounded queue with its waiting room, stage timers and job lifecycle.

Every method is synchronous except `join`: state changes happen between awaits,
so no lock is needed, and events are emitted only after a change is complete.
"""

import asyncio
import contextvars
import itertools
import uuid
from collections import OrderedDict
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from functools import partial
from typing import Never

from .._errors import (
    ControllerClosedError,
    DeadlineUnreachableError,
    JobCancelledError,
    QueueFullError,
    RejectedError,
    TimedOutError,
    TimeoutStage,
    WaitingRoomFullError,
    describe,
)
from .._events import EventHub, JobOutcome, RejectionReason
from .._options import ParsedJobOptions, Reject, Wait
from .._snapshots import JobTotals
from ._announce import Announcer
from ._dispatcher import Dispatcher, first_refusal
from ._gates import Gate, Request, with_slack
from ._jobs import CancelReason, Execution, Job, JobState
from ._ready import ReadyQueue
from ._settings import QueueSettings
from ._timers import NOISE

# Orders queued jobs across schedulers that share a dispatcher.
_sequence = itertools.count(1)

_NOT_LAUNCHED = (JobState.WAITING, JobState.QUEUED, JobState.RESERVED)


@dataclass(frozen=True, slots=True)
class Query:
    """The options of an advisory query, as a gate sees them."""

    cost: int = 1
    priority: int = 0
    start_by: float | None = None  # it is not queued, so it never leaves


class Scheduler:
    """Admits, queues, starts and finishes the jobs of one queue.

    `starter`, when given, receives each reserved job instead of it being
    launched at once; it must later call `launch` or `unreserve`.

    `on_idle`, when set, is called each time the last job has gone: nothing is
    waiting, queued, reserved or running, and cancelled work has really ended.
    A job's `done` does not say that. It runs after the job's events, and not at
    all if a listener of those submitted again.

    `on_busy`, when set, is called whenever a job moves and the queue has work.
    `on_ran`, when set, is called once for each launched job that says something
    about what it called: with `None` for a success, else with its failure or
    its execution timeout. Not for a cancelled job. It runs once the capacity
    is released and before that capacity is offered again.
    """

    def __init__(
        self,
        dispatcher: Dispatcher,
        hub: EventHub,
        settings: QueueSettings,
        *,
        source: str,
        gates: Sequence[Gate] = (),
        group: str | None = None,
        starter: Callable[[Job], None] | None = None,
        on_idle: Callable[[], None] | None = None,
    ) -> None:
        self.source = source
        self.settings = settings
        self.gates = tuple(gates)
        self.group = group
        self.on_idle = on_idle
        self.on_busy: Callable[[], None] | None = None
        self.on_ran: Callable[[BaseException | None], None] | None = None
        # Had a job since `on_idle` was last due, so a refusal alone never reports it.
        self._was_busy = False
        self._dispatcher = dispatcher
        self._clock = dispatcher.clock
        self._announce = Announcer(hub, dispatcher.clock, source=source, group=group)
        self.starter = starter
        self._accepting = True
        self._ready = ReadyQueue()
        self._waiting: OrderedDict[Job, None] = OrderedDict()
        self._reserved: dict[Job, None] = {}
        # The job whose submission is pumping: no time has passed for its deadline.
        self._arriving: Job | None = None
        self._running: dict[Job, None] = {}
        self._accepted = 0
        self._started = 0
        self._rejected = 0
        self._ended: dict[JobOutcome, int] = {
            "succeeded": 0,
            "failed": 0,
            "cancelled": 0,
            "timed-out": 0,
        }
        dispatcher.attach(self)

    # -- what can be read ---------------------------------------------------

    @property
    def accepting(self) -> bool:
        """False once `close` has run."""
        return self._accepting

    @property
    def queued(self) -> int:
        """Jobs holding a place in the queue, including reserved ones."""
        return len(self._ready) + len(self._reserved)

    @property
    def in_flight(self) -> int:
        """Launched jobs whose work has not ended."""
        return len(self._running)

    @property
    def waiting_for_queue(self) -> int:
        """Callers held outside a full queue."""
        return len(self._waiting)

    @property
    def idle(self) -> bool:
        """Nothing is waiting, queued, reserved or running."""
        return not (self._waiting or self._ready or self._reserved or self._running)

    def totals(self) -> JobTotals:
        """The counts so far, as a frozen value."""
        return JobTotals(
            accepted=self._accepted,
            started=self._started,
            succeeded=self._ended["succeeded"],
            failed=self._ended["failed"],
            rejected=self._rejected,
            cancelled=self._ended["cancelled"],
            timed_out=self._ended["timed-out"],
        )

    def can_start_now(self, query: Request) -> bool:
        """Whether a submission would start at once. Reserves nothing."""
        if not self._accepting or self._waiting or self._ready.has_ahead(query.priority):
            return False
        if len(self._ready) >= self.settings.max_queued:
            return False  # it would be refused, or held outside the queue
        gates = (*self._dispatcher.gates, *self.gates)
        return first_refusal(gates, query, self._clock.now()) is None

    def earliest_start(self, query: Request) -> float | None:
        """When every gate says a submission could start, or `None` if one cannot say."""
        if not self._accepting:
            return None
        now = self._clock.now()
        latest = now
        for bound in self._bounds(query, now):
            if bound is None:
                return None
            latest = max(latest, bound)
        return latest

    def _bounds(self, query: Request, now: float) -> list[float | None]:
        ahead = self._ready.ahead_of(query.priority)
        return [
            gate.earliest_start(query, ahead, now)
            for gate in (*self._dispatcher.gates, *self.gates)
        ]

    # -- submission ---------------------------------------------------------

    def submit(
        self,
        execution: Execution,
        options: ParsedJobOptions,
        *,
        task_name: str,
        on_dequeue: Callable[[], None] | None = None,
    ) -> Job:
        """Admit one job, or raise its rejection. Await the result with `join`.

        `on_dequeue` runs once when the job stops waiting, for any reason.
        """
        now = self._clock.now()
        job_id = options.id or uuid.uuid4().hex
        if not self._accepting:
            self._refuse_closed(task_name, job_id)
        job = Job(
            id=job_id,
            task_name=task_name,
            group=self.group,
            priority=options.priority,
            cost=options.cost,
            deadline_at=None if options.deadline is None else now + options.deadline,
            execution=execution,
            context=contextvars.copy_context(),
            done=asyncio.get_running_loop().create_future(),
            on_dequeue=on_dequeue,
        )
        latest = None if job.deadline_at is None else with_slack(job.deadline_at)
        if latest is not None and any(
            bound is not None and bound > latest for bound in self._bounds(job, now)
        ):
            self.refuse(
                task_name,
                job_id,
                "deadline-unreachable",
                DeadlineUnreachableError(source=self.source),
            )
        # Only ready jobs fill the queue. A reserved one already holds its capacity,
        # so the total stays within `max_queued` plus what the gates grant.
        if self._waiting or len(self._ready) >= self.settings.max_queued:
            # An expired entry may still hold a place, and waiters go in first.
            self._dispatcher.touch(self)
            self._dispatcher.pump_changed()
            if not self._accepting:
                self._refuse_closed(task_name, job_id)  # a listener of that pump closed us
        direct = not self._waiting and len(self._ready) < self.settings.max_queued
        if direct:
            self._enqueue(job, now)
        else:
            self._park(job, now)
        # Until this pump is over it is still "now" for the newcomer, although a real
        # clock has moved on: without this, `deadline=0` could never start.
        self._arriving = job
        try:
            self._dispatcher.pump_changed()
        finally:
            self._arriving = None
        # A parked job that got in meanwhile has been announced by the pump.
        if direct:
            self.announce_queued(job)
        return job

    def refuse(
        self, task_name: str, job_id: str, reason: RejectionReason, error: RejectedError
    ) -> Never:
        """Announce a submission that will never run, and raise `error`."""
        self._rejected += 1
        self._announce.rejected(task_name, job_id, reason)
        raise error

    def _refuse_closed(self, task_name: str, job_id: str) -> Never:
        error = ControllerClosedError(source=self.source)
        self.refuse(task_name, job_id, "controller-closed", error)

    async def join(self, job: Job) -> object:
        """Wait for the outcome of `job` as one of its callers.

        Cancelling the last caller removes a queued job and cancels a running one.
        Call it in the task that called `submit`, with no `await` in between, or
        that caller's cancellation can leave the job behind.
        """
        if not job.done.done():
            job.waiters += 1
            try:
                await asyncio.wait((job.done,))
            except asyncio.CancelledError:
                job.waiters -= 1
                if not job.waiters:
                    self.abandon(job)
                raise
            job.waiters -= 1
        return job.deliver(self.source)

    def _park(self, job: Job, now: float) -> None:
        overflow = self.settings.overflow
        if isinstance(overflow, Reject):
            self.refuse(job.task_name, job.id, "queue-full", QueueFullError(source=self.source))
        if isinstance(overflow, Wait) and len(self._waiting) >= overflow.max_waiting:
            self.refuse(
                job.task_name,
                job.id,
                "waiting-room-full",
                WaitingRoomFullError(source=self.source),
            )
        job.move(JobState.WAITING)
        self._waiting[job] = None
        self._track()
        limit = self.settings.pre_admission_timeout
        job.admit_by = None if limit is None else now + limit
        self._arm(job, job.admit_by, "pre-admission")

    def _enqueue(self, job: Job, now: float) -> None:
        job.move(JobState.QUEUED)
        job.sequence = next(_sequence)
        job.queued_at = now
        limit = self.settings.queue_wait_timeout
        job.expires_at = None if limit is None else now + limit
        self._ready.add(job)
        self._track()
        self._accepted += 1
        self._arm(job, job.expires_at, "queue-wait")

    def admit_waiting(self) -> list[Job]:
        """Move waiting callers into free places and return those admitted."""
        admitted: list[Job] = []
        while self._waiting and len(self._ready) < self.settings.max_queued:
            job = next(iter(self._waiting))
            now = self._clock.now()
            if (stage := self._overdue(job, now)) is not None:
                self._time_out(job, stage)
                continue
            del self._waiting[job]
            job.stop_timer()
            self._enqueue(job, now)
            admitted.append(job)
        return admitted

    # -- starting -------------------------------------------------------------

    def candidate(self, now: float) -> Job | None:
        """The job to start next, after removing any whose time has run out."""
        while (job := self._ready.peek()) is not None:
            stage = self._overdue(job, now)
            if stage is None:
                return job
            self._time_out(job, stage)
        return None

    def next_turn(self) -> int:
        """Where this queue stands among those that share a gate; lower goes first."""
        return self._ready.next_turn()

    def reserve(self, job: Job, gates: tuple[Gate, ...]) -> None:
        """Take a job whose gates have committed out of the ready queue."""
        self._ready.take(job)
        job.move(JobState.RESERVED)
        job.grants = gates
        self._reserved[job] = None
        self._track()
        if self.starter is None:
            self.launch(job)
            return
        try:
            self.starter(job)
        except Exception as error:
            # Its own job fails; whoever happened to pump never sees it.
            if job.state is JobState.RESERVED:
                self._withdraw(job, "failed", error)

    def fail_reserved(self, job: Job, error: Exception) -> None:
        """End a reserved job that its `starter` cannot launch, with `error`."""
        if job.state is JobState.RESERVED:
            self._withdraw(job, "failed", error)
            self._dispatcher.pump_changed()

    def launch(self, job: Job) -> bool:
        """Start a reserved job. False if it is no longer reserved or ran out of time."""
        if job.state is not JobState.RESERVED:
            return False
        now = self._clock.now()
        if (stage := self._overdue(job, now)) is not None:
            self._time_out(job, stage)
            self._dispatcher.pump_changed()
            return False
        del self._reserved[job]
        job.move(JobState.RUNNING)
        self._running[job] = None
        self._started += 1
        job.started_at = now
        job.stop_timer()
        self._track()  # one place fewer in use: a waiting caller may move in
        if self.settings.execution_timeout is not None:
            job.timer = self._dispatcher.timers.call_at(
                now + self.settings.execution_timeout,
                partial(self.cancel_running, job, CancelReason.EXECUTION_TIMEOUT),
            )
        self._dequeue(job)
        self._announce.started(job)
        try:
            job.execution.start(job, self._finished)
        except (KeyboardInterrupt, SystemExit):
            raise
        except BaseException as error:
            # The work never began: its own job fails and gives its gates back.
            self._finished(job, None, error, False)
        self._dispatcher.pump_changed()  # the queue has a free place
        return True

    def unreserve(self, job: Job) -> bool:
        """Give a reserved job's capacity back and queue it again, in its old place.

        It is offered again at once, so close your gate first to avoid that.
        """
        if job.state is not JobState.RESERVED:
            return False
        del self._reserved[job]
        self._cancel_grants(job)
        job.move(JobState.QUEUED)
        self._ready.restore(job)
        self._track()
        self._dispatcher.pump_changed()
        return True

    # -- ending ---------------------------------------------------------------

    def cancel_running(self, job: Job, reason: CancelReason) -> None:
        """Ask running work to stop, once. It keeps its capacity until it has ended."""
        if job.state is not JobState.RUNNING or job.cancel_reason is not None:
            return
        if job.execution.done:
            return  # it ended first; its own outcome stands
        job.cancel_reason = reason
        job.stop_timer()
        job.execution.cancel()
        # The callers hear now, not when the work has unwound (D-248).
        if reason is CancelReason.EXECUTION_TIMEOUT:
            job.resolve(error=TimedOutError("execution", source=self.source, job_id=job.id))
        elif reason is CancelReason.SHUTDOWN:
            job.resolve(error=JobCancelledError("executing", source=self.source, job_id=job.id))

    def stop_accepting(self) -> None:
        """Refuse every submission from now on; `close` does the rest."""
        self._accepting = False

    def close(self) -> None:
        """Accept no more work and turn away the callers still outside the queue.

        The caller pumps afterwards.
        """
        self._accepting = False
        for job in list(self._waiting):
            del self._waiting[job]
            job.stop_timer()
            job.move(JobState.FINISHED)
            self._dequeue(job)
            self._rejected += 1
            self._track()
            job.resolve(error=ControllerClosedError(source=self.source))
            self._announce.rejected(job.task_name, job.id, "controller-closed")
        self._report_idle()

    def cancel_queued(self) -> None:
        """Cancel every job that has not launched. The caller pumps afterwards."""
        for job in [*self._reserved, *self._ready]:
            error = JobCancelledError("queued", source=self.source, job_id=job.id)
            self._withdraw(job, "cancelled", error)

    def cancel_all_running(self) -> None:
        """Cancel the running work that shutdown owns; other work is only waited for."""
        for job in list(self._running):
            if job.execution.cancellable_by_shutdown:
                self.cancel_running(job, CancelReason.SHUTDOWN)

    def abandon(self, job: Job) -> None:
        """Every caller has gone: withdraw the job, or cancel it if it is running.

        `join` does this itself; call it only for a job that nothing has joined.
        """
        if job.state in _NOT_LAUNCHED:
            self._withdraw(job, "cancelled", None)
            self._dispatcher.pump_changed()
        else:
            self.cancel_running(job, CancelReason.CALLER)

    def _arm(self, job: Job, limit: float | None, stage: TimeoutStage) -> None:
        """One timer for whichever comes first: the stage's limit or the deadline."""
        when = limit
        if job.deadline_at is not None and (when is None or job.deadline_at < when):
            # A slack later, so a gate that wakes at the deadline itself goes first.
            when, stage = with_slack(job.deadline_at), "queue-wait"
        if when is not None:
            job.timer = self._dispatcher.timers.call_at(when, partial(self._expire, job, stage))

    def _overdue(self, job: Job, now: float) -> TimeoutStage | None:
        """The stage that has run out, re-checked before a job is admitted or launched."""
        stage: TimeoutStage
        if job.state is JobState.WAITING:
            limit, stage = job.admit_by, "pre-admission"
        else:
            limit, stage = job.expires_at, "queue-wait"
        if limit is not None and now >= limit:
            return stage
        # A deadline is the latest acceptable start, so exactly then is still fine.
        if (
            job.deadline_at is not None
            and job is not self._arriving
            and now > with_slack(job.deadline_at)
        ):
            return "queue-wait"
        return None

    def _expire(self, job: Job, stage: TimeoutStage) -> None:
        if job.state not in _NOT_LAUNCHED:
            return
        now = self._clock.now()
        if (
            job.deadline_at is not None
            and job.deadline_at <= now + NOISE
            and self._overdue(job, now) is None
        ):
            # Exactly at its deadline a job may still start, and the gate's own
            # wake-up for this instant was armed after this timer.
            self._dispatcher.touch(self)
            self._dispatcher.pump_changed()
        if job.state in _NOT_LAUNCHED:
            self._time_out(job, stage)
            self._dispatcher.pump_changed()

    def _time_out(self, job: Job, stage: TimeoutStage) -> None:
        self._withdraw(job, "timed-out", TimedOutError(stage, source=self.source, job_id=job.id))

    def _withdraw(self, job: Job, outcome: JobOutcome, error: Exception | None) -> None:
        """End a job that never launched. The caller pumps afterwards."""
        job.stop_timer()
        if job.state is JobState.WAITING:
            del self._waiting[job]
        elif job.state is JobState.QUEUED:
            self._ready.remove(job)
        else:
            del self._reserved[job]
            self._cancel_grants(job)
        job.move(JobState.FINISHED)
        self._track()
        self._dequeue(job)
        self._ended[outcome] += 1
        job.resolve(error=error)
        self._announce.finished(job, outcome, 0.0, error)
        self._report_idle()

    def _cancel_grants(self, job: Job) -> None:
        grants, job.grants = job.grants, ()
        for gate in grants:
            gate.cancel(job)
        self._dispatcher.released(grants)

    def _finished(
        self, job: Job, value: object, raised: BaseException | None, from_job: bool
    ) -> None:
        """The work has really ended: free its capacity and report it."""
        del self._running[job]
        job.stop_timer()
        job.move(JobState.FINISHED)
        self._track()
        grants, job.grants = job.grants, ()
        for gate in grants:
            gate.release(job)
        self._dispatcher.released(grants)
        outcome: JobOutcome
        if job.cancel_reason is None:
            outcome = "succeeded" if raised is None else "failed"
            job.resolve(value, raised, from_job=from_job)
        else:
            timed_out = job.cancel_reason is CancelReason.EXECUTION_TIMEOUT
            outcome = "timed-out" if timed_out else "cancelled"
            job.resolve()  # only a cancelled caller is unanswered, and it has left
        self._ended[outcome] += 1
        error = raised if isinstance(raised, Exception) else None
        try:
            self._tell_ran(job, raised)
        finally:
            # A stop signal from the hook's user code must not strand the queue.
            self._announce.finished(job, outcome, self._clock.now() - job.started_at, error)
            self._report_idle()
            self._dispatcher.pump_changed()

    def _tell_ran(self, job: Job, raised: BaseException | None) -> None:
        if self.on_ran is None:
            return
        if job.cancel_reason is None:
            self.on_ran(raised)
        elif job.cancel_reason is CancelReason.EXECUTION_TIMEOUT:
            # Not the callers' instance: what the hook does to it stays with the hook.
            self.on_ran(TimedOutError("execution", source=self.source, job_id=job.id))

    # -- where this scheduler stands ---------------------------------------------

    def _track(self) -> None:
        busy = not self.idle
        self._was_busy = self._was_busy or busy
        self._dispatcher.track(
            self,
            queued=bool(len(self._ready) or self._waiting),
            busy=busy,
            waiting=bool(self._waiting),
        )
        if busy and self.on_busy is not None:
            self.on_busy()

    def _report_idle(self) -> None:
        if not self._was_busy or not self.idle:
            return
        self._was_busy = False
        if self.on_idle is not None:
            self._guard("on_idle", self.on_idle)

    def _dequeue(self, job: Job) -> None:
        self._guard("on_dequeue", job.dequeued)

    def _guard(self, name: str, hook: Callable[[], None]) -> None:
        try:
            hook()
        except Exception as error:  # the owner's bug must not disturb the scheduler
            asyncio.get_running_loop().call_exception_handler(
                {"message": f"{name} of {describe(self.source)} raised", "exception": error}
            )

    def announce_queued(self, job: Job) -> None:
        """Report a job that had to wait; one that started at once is not reported."""
        if job.state in (JobState.QUEUED, JobState.RESERVED):
            self._announce.queued(job, self.queued)
