"""Every event dataclass, `Subscription`, and the hub resources emit through.

How to use this from a utility
------------------------------
Each resource owns one `EventHub` (a `Resource` has it as `self._hub`). Commit
the state change first, then emit, and build the event only when someone
listens:

    if self._hub.has_listeners:
        self._hub.emit(JobQueued(self.name, self._clock.now(), job_id, task_name, None, depth))

Delivery is synchronous, in subscription order and in emit order. A listener
that emits (directly or through a call it makes) has its event queued behind
the one being delivered, so every listener sees the same order. A listener that
raises is reported to `loop.call_exception_handler` and changes nothing else.
Never emit from the middle of a state change: listeners may call back into the
resource.
"""

import asyncio
import inspect
import sys
from collections import deque
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from types import TracebackType
from typing import Literal, Self

from ._errors import describe
from ._outcomes import Err, Ok

ResourceState = Literal["running", "draining", "cancelling", "closed"]
JobOutcome = Literal["succeeded", "failed", "cancelled", "timed-out"]
RejectionReason = Literal[
    "queue-full",
    "waiting-room-full",
    "deadline-unreachable",
    "already-queued",
    "controller-closed",
    "unmatched-group",
    "group-capacity-reached",
    "group-resolution-failed",
    "overweight",
]
BatchCloseReason = Literal["size", "weight", "interval", "flush", "shutdown"]
OutcomeClass = Literal[
    "success", "caller-error", "transient-failure", "throttled", "overloaded", "ignore"
]


@dataclass(frozen=True, slots=True)
class LimitfulEvent:
    """The base of every event: who emitted it and when, on its clock."""

    source: str
    occurred_at: float


@dataclass(frozen=True, slots=True)
class _JobEvent(LimitfulEvent):
    job_id: str
    task_name: str
    group: str | None


@dataclass(frozen=True, slots=True)
class JobQueued(_JobEvent):
    """A job entered the queue."""

    queue_depth: int


@dataclass(frozen=True, slots=True)
class JobStarted(_JobEvent):
    """A job was launched after waiting `queued_for` seconds."""

    queued_for: float


@dataclass(frozen=True, slots=True)
class JobFinished(_JobEvent):
    """A job reached its end."""

    outcome: JobOutcome
    duration: float
    error: Exception | None


@dataclass(frozen=True, slots=True)
class JobRejected(_JobEvent):
    """A submission was refused and will never run."""

    reason: RejectionReason


@dataclass(frozen=True, slots=True)
class CallCoalesced(_JobEvent):
    """A call attached to the shared job `job_id` instead of submitting one."""


@dataclass(frozen=True, slots=True)
class StateChanged(LimitfulEvent):
    """A resource moved through its lifecycle."""

    previous: ResourceState
    current: ResourceState


@dataclass(frozen=True, slots=True)
class EffectiveLimitChanged(LimitfulEvent):
    """An adaptive controller changed the limit it enforces."""

    nominal: int
    previous: int
    current: int
    reason: str


@dataclass(frozen=True, slots=True)
class AdaptivePolicyFailed(LimitfulEvent):
    """An adaptive policy raised; `effective` is the limit kept."""

    error: Exception
    effective: int


@dataclass(frozen=True, slots=True)
class CreditsSpent(LimitfulEvent):
    """A throughput controller spent a job's cost at launch."""

    job_id: str
    cost: int
    remaining: int


@dataclass(frozen=True, slots=True)
class _GroupEvent(LimitfulEvent):
    group: str
    active_groups: int


@dataclass(frozen=True, slots=True)
class GroupCreated(_GroupEvent):
    """A dynamic group came into being."""


@dataclass(frozen=True, slots=True)
class GroupEvicted(_GroupEvent):
    """An idle dynamic group was removed."""

    idle_for: float


@dataclass(frozen=True, slots=True)
class GroupCapacityReached(_GroupEvent):
    """A new group was refused at the active-group limit."""


@dataclass(frozen=True, slots=True)
class BatchStarted(LimitfulEvent):
    """An accumulator closed a batch and started it."""

    batch_id: str
    size: int
    weight: int | None
    reason: BatchCloseReason


@dataclass(frozen=True, slots=True)
class BatchFinished(LimitfulEvent):
    """A batch call ended.

    `error` is what the batch function raised, or the contract violation of its result.
    """

    batch_id: str
    outcome: JobOutcome
    duration: float
    error: Exception | None = None


@dataclass(frozen=True, slots=True)
class ItemCarriedOver(LimitfulEvent):
    """An item did not fit the batch being formed and waits for the next."""

    weight: int
    batch_weight: int


@dataclass(frozen=True, slots=True)
class CompensationFailed(LimitfulEvent):
    """A compensation function raised. It is not retried."""

    batch_id: str
    error: Exception
    # The accumulator's affected-item records; a tuple so a handler cannot edit it.
    affected: tuple[object, ...]


@dataclass(frozen=True, slots=True)
class RetryEvent(LimitfulEvent):
    """The base of the events a retry policy emits."""


@dataclass(frozen=True, slots=True)
class AttemptFailed(RetryEvent):
    """One attempt failed; `next_delay` seconds pass before the next, or `None` if none follows."""

    attempt: int
    error: Exception
    classified_as: OutcomeClass
    next_delay: float | None


@dataclass(frozen=True, slots=True)
class RetryFinished(RetryEvent):
    """A deferred job reached its final outcome."""

    job_id: str
    attempts: int
    outcome: Ok[object] | Err


@dataclass(frozen=True, slots=True)
class ProbeRefreshed(LimitfulEvent):
    """A probe read a new value."""

    generation: int
    duration: float


@dataclass(frozen=True, slots=True)
class ProbeFailed(LimitfulEvent):
    """A probe read failed."""

    error: Exception
    consecutive_failures: int


@dataclass(frozen=True, slots=True)
class SynchronizationDegraded(LimitfulEvent):
    """Coordination was lost; each instance runs on a local share."""

    scope: str
    reason: str
    live_instances: int


@dataclass(frozen=True, slots=True)
class SynchronizationRecovered(LimitfulEvent):
    """Coordination returned after `degraded_for` seconds."""

    degraded_for: float


@dataclass(frozen=True, slots=True)
class PeerEvicted(LimitfulEvent):
    """A silent instance was removed from the membership."""

    instance_id: str
    live_instances: int


Listener = Callable[[LimitfulEvent], None]


class Subscription:
    """An active subscription: call it, or leave its `with` block, to unsubscribe."""

    __slots__ = ("_unsubscribe",)

    def __init__(self, unsubscribe: Callable[[], None], /) -> None:
        self._unsubscribe: Callable[[], None] | None = unsubscribe

    def __call__(self) -> None:
        unsubscribe, self._unsubscribe = self._unsubscribe, None
        if unsubscribe is not None:
            unsubscribe()

    def __enter__(self) -> Self:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self()


def _report(error: BaseException, listener: Listener, event: LimitfulEvent) -> None:
    try:
        loop = asyncio.get_running_loop()
    except RuntimeError:
        sys.excepthook(type(error), error, error.__traceback__)
        return
    loop.call_exception_handler(
        {
            "message": "a Limitful event listener raised: "
            f"source {describe(event.source)}, listener {describe(listener)}",
            "exception": error,
            "listener": listener,
            # The type only: asyncio logs the whole context, and an event can
            # hold a dynamic group key, which no library message may carry.
            "event": type(event).__name__,
        }
    )


class EventHub:
    """The listeners of one resource, and delivery to them."""

    __slots__ = ("_delivering", "_listeners", "_pending")

    def __init__(self) -> None:
        # Keyed by a private token so one function can subscribe more than once.
        self._listeners: dict[object, Listener] = {}
        self._pending: deque[tuple[LimitfulEvent, tuple[tuple[object, Listener], ...]]] = deque()
        self._delivering = False

    @property
    def has_listeners(self) -> bool:
        """Whether building an event is worth it."""
        return bool(self._listeners)

    def subscribe(self, listener: Listener) -> Subscription:
        """Add a plain (not async) function that receives every later event."""
        if not callable(listener):
            raise TypeError("listener must be callable")
        if inspect.iscoroutinefunction(listener):
            raise TypeError("listener must be a plain function, not an async one")
        token = object()
        self._listeners[token] = listener

        def unsubscribe() -> None:
            self._listeners.pop(token, None)

        return Subscription(unsubscribe)

    def emit(self, event: LimitfulEvent) -> None:
        """Deliver `event` to every listener, after any event already being delivered."""
        # Not through `emit_all`: this runs for every job, and wrapping costs there.
        if not self._listeners:
            return
        # Captured now, so a listener added later never sees an earlier event.
        self._pending.append((event, tuple(self._listeners.items())))
        if not self._delivering:
            self._drain()

    def emit_all(self, events: Sequence[LimitfulEvent]) -> None:
        """Deliver `events` in order: what a listener emits meanwhile comes after the last one."""
        if not self._listeners:
            return
        subscribed = tuple(self._listeners.items())
        # All queued before any is delivered, so a re-entrant emit cannot get in between.
        self._pending.extend((event, subscribed) for event in events)
        if not self._delivering:
            self._drain()

    def _drain(self) -> None:
        self._delivering = True
        try:
            while self._pending:
                self._deliver(*self._pending.popleft())
        finally:
            self._delivering = False

    def _deliver(
        self, event: LimitfulEvent, subscribed: tuple[tuple[object, Listener], ...]
    ) -> None:
        for token, listener in subscribed:
            if token not in self._listeners:
                continue
            try:
                listener(event)
            except (KeyboardInterrupt, SystemExit):
                raise
            except BaseException as error:
                # Includes CancelledError: it is the listener's, not the emitter's.
                _report(error, listener, event)
