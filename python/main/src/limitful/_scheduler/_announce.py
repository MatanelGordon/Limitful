"""The job events of one scheduler. Nothing is built when nobody listens."""

from .._events import (
    EventHub,
    JobFinished,
    JobOutcome,
    JobQueued,
    JobRejected,
    JobStarted,
    RejectionReason,
)
from .._time import Clock
from ._jobs import Job


class Announcer:
    """Stamps events with one scheduler's source, group and time.

    Call each method only after the state change it reports is complete.
    """

    __slots__ = ("_clock", "_group", "_hub", "_source")

    def __init__(self, hub: EventHub, clock: Clock, *, source: str, group: str | None) -> None:
        self._hub = hub
        self._clock = clock
        self._source = source
        self._group = group

    def queued(self, job: Job, depth: int) -> None:
        if self._hub.has_listeners:
            self._hub.emit(
                JobQueued(
                    self._source, self._clock.now(), job.id, job.task_name, self._group, depth
                )
            )

    def started(self, job: Job) -> None:
        if self._hub.has_listeners:
            self._hub.emit(
                JobStarted(
                    self._source,
                    job.started_at,
                    job.id,
                    job.task_name,
                    self._group,
                    job.started_at - job.queued_at,
                )
            )

    def rejected(self, task_name: str, job_id: str, reason: RejectionReason) -> None:
        if self._hub.has_listeners:
            self._hub.emit(
                JobRejected(self._source, self._clock.now(), job_id, task_name, self._group, reason)
            )

    def finished(
        self, job: Job, outcome: JobOutcome, duration: float, error: Exception | None
    ) -> None:
        if self._hub.has_listeners:
            self._hub.emit(
                JobFinished(
                    self._source,
                    self._clock.now(),
                    job.id,
                    job.task_name,
                    self._group,
                    outcome,
                    duration,
                    error,
                )
            )
