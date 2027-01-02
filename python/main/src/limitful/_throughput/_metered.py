"""The queue of a throughput controller: every submission passes one place.

Whatever the shape of a submission, it is checked against what the gate can ever
grant, and its spend is reported at the moment it launches.
"""

from collections.abc import Callable, Sequence

from .._errors import InvalidJobOptionsError
from .._events import CreditsSpent, EventHub
from .._options import ParsedJobOptions, TokenBucket
from .._scheduler import Dispatcher, Execution, Finished, Job, QueueSettings, Scheduler
from ._meter import ThroughputGate


def require_possible(gate: ThroughputGate, cost: int, *, source: str) -> None:
    """Refuse a cost that could never start, before it can block the queue."""
    reason = gate.refusal(cost)
    if reason is not None:
        raise InvalidJobOptionsError(reason, source=source)


def utilization(gate: ThroughputGate, *, head_cost: int | None, smooth: bool, now: float) -> float:
    """The share of the enforced rate in use: 1.0 when only the rate holds the head."""
    effective = gate.effective_limit
    available = gate.available_credits(now)
    bucket = gate.strategy if isinstance(gate.strategy, TokenBucket) else None
    if head_cost is not None:
        quota = gate.quota_snapshot(now)
        if quota is None or quota.balance >= head_cost:
            # A window starts a job above the effective rate only when it is empty.
            needed = head_cost if bucket is not None else min(head_cost, effective)
            if smooth or available < needed:
                return 1.0
    # A bucket stores up to its capacity whatever the rate is.
    full = effective if bucket is None else bucket.capacity
    return min(1.0, max(0.0, 1.0 - available / full))


class _Spending:
    """An execution that reports its job's spend, then runs it as `inner` would."""

    __slots__ = ("_inner", "_launched")

    def __init__(self, inner: Execution, launched: Callable[[Job], None]) -> None:
        self._inner = inner
        self._launched = launched

    @property
    def cancellable_by_shutdown(self) -> bool:
        return self._inner.cancellable_by_shutdown

    @property
    def done(self) -> bool:
        return self._inner.done

    def start(self, job: Job, finished: Finished) -> None:
        # Before the work: an eager task factory runs it inside `start`.
        self._launched(job)
        self._inner.start(job, finished)

    def cancel(self) -> None:
        self._inner.cancel()


class MeteredScheduler(Scheduler):
    """A scheduler whose one gate is a throughput gate."""

    def __init__(
        self,
        dispatcher: Dispatcher,
        hub: EventHub,
        settings: QueueSettings,
        *,
        source: str,
        gate: ThroughputGate,
        group: str | None = None,
        on_idle: Callable[[], None] | None = None,
    ) -> None:
        super().__init__(
            dispatcher, hub, settings, source=source, gates=(gate,), group=group, on_idle=on_idle
        )
        self._meter = gate
        self._events = hub

    def submit(
        self,
        execution: Execution,
        options: ParsedJobOptions,
        *,
        task_name: str,
        on_dequeue: Callable[[], None] | None = None,
    ) -> Job:
        require_possible(self._meter, options.cost, source=self.source)
        return super().submit(
            _Spending(execution, self._spent),
            options,
            task_name=task_name,
            on_dequeue=on_dequeue,
        )

    def largest_pending_cost(self) -> int:
        """The highest cost among the jobs that have not started yet; 0 for none."""
        pending: Sequence[Job] = (*self._ready, *self._waiting, *self._reserved)
        return max((job.cost for job in pending), default=0)

    def head_cost(self) -> int | None:
        """The cost of the job to start next, or `None` with nothing queued."""
        head = self._ready.peek()
        return None if head is None else head.cost

    def _spent(self, job: Job) -> None:
        if self._events.has_listeners:
            # Read after the commit: what is left for the next job.
            remaining = self._meter.available_credits(job.started_at)
            self._events.emit(
                CreditsSpent(self.source, job.started_at, job.id, job.cost, remaining)
            )
