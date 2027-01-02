"""Static model of the Python v1 surface, not a Limitful implementation."""

from __future__ import annotations

from collections.abc import (
    AsyncIterator, Awaitable, Callable, Coroutine, Hashable, Iterable, Mapping, Sequence,
)
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass
from datetime import timedelta
from random import Random
from types import TracebackType
from typing import (
    Any, Generic, Literal, Never, ParamSpec, Protocol, Self, TypedDict, TypeVar,
    TypeVarTuple, Unpack, overload,
)

from ._resources import (
    NamedResource as _NamedResource, Provider as _Provider, ProviderSnapshot as ProviderSnapshot,
    Resource as _Resource, ScopeStatus as ScopeStatus, SyncStatus as _SyncStatus,
)

T = TypeVar("T")
I = TypeVar("I")
K = TypeVar("K", bound=Hashable)
S = TypeVar("S")
P = ParamSpec("P")
Ts = TypeVarTuple("Ts")
_Duration = float | timedelta
_Mode = Literal["drain", "cancel-pending"]
_State = Literal["running", "draining", "cancelling", "closed"]
_Outcome = Literal["succeeded", "failed", "cancelled", "timed-out"]
OutcomeClass = Literal["success", "caller-error", "transient-failure", "throttled", "overloaded", "ignore"]


class Clock(Protocol):
    def now(self) -> float:
        raise NotImplementedError

    async def sleep_until(self, deadline: float, /) -> None:
        raise NotImplementedError


class RateJobOptions(TypedDict, total=False):
    id: str
    priority: int
    deadline: _Duration


class JobOptions(RateJobOptions, total=False):
    cost: int


@dataclass(frozen=True, slots=True)
class StartEstimate:
    at: float
    starts_in: float
    basis: Literal["computed", "statistical"]


@dataclass(frozen=True, slots=True)
class JobInfo:
    id: str
    controller: str
    task_name: str
    group: str | None


def current_job() -> JobInfo | None:
    raise NotImplementedError


class Controller(Protocol):
    """What a borrower needs: run one job under the controller's budget (controller.md)."""

    @property
    def name(self) -> str:
        raise NotImplementedError

    async def run(self, fn: Callable[[*Ts], Awaitable[T]], /, *args: *Ts) -> T:
        raise NotImplementedError


class LimitfulWarning(UserWarning):
    """A setup that runs but does not make sense, such as no room to overclock (D-266)."""


# Exceptions and opt-in value outcomes (controller.md, PY-007..009).
class LimitfulError(Exception):
    """Every Limitful outcome error. `source` and `job_id` give provenance (controller.md)."""

    @property
    def source(self) -> str | None:
        raise NotImplementedError

    @property
    def job_id(self) -> str | None:
        raise NotImplementedError


class RejectedError(LimitfulError):
    pass


class QueueFullError(RejectedError):
    pass


class WaitingRoomFullError(RejectedError):
    pass


class DeadlineUnreachableError(RejectedError):
    pass


class ControllerClosedError(RejectedError):
    pass


class GroupCapacityReachedError(RejectedError):
    pass


class ContractViolationError(LimitfulError):
    pass


@dataclass(slots=True)
class AlreadyQueuedError(RejectedError):
    key: Hashable


@dataclass(slots=True)
class UnmatchedGroupError(RejectedError):
    group: str


@dataclass(slots=True)
class GroupResolutionError(LimitfulError):
    group: str


@dataclass(slots=True)
class OverweightItemError(RejectedError):
    weight: int
    max_batch_weight: int


@dataclass(slots=True)
class TimedOutError(TimeoutError, LimitfulError):
    stage: Literal["pre-admission", "queue-wait", "execution"]


@dataclass(slots=True)
class JobCancelledError(LimitfulError):
    stage: Literal["pre-admission", "queued", "executing"]


@dataclass(slots=True)
class InvalidJobOptionsError(ValueError, LimitfulError):
    reason: str


@dataclass(slots=True)
class TaskFailedError(LimitfulError):
    cause: Exception


class RetryExhaustedError(ExceptionGroup[Exception], LimitfulError):
    @property
    def attempts(self) -> int:
        raise NotImplementedError

    @property
    def last(self) -> Exception:
        raise NotImplementedError

    def derive(self, excs: Sequence[BaseException], /) -> RetryExhaustedError:
        raise NotImplementedError


@dataclass(frozen=True, slots=True)
class Ok(Generic[T]):
    value: T

    def unwrap(self) -> T:
        raise NotImplementedError


@dataclass(frozen=True, slots=True)
class Err:
    error: LimitfulError

    def unwrap(self) -> Never:
        raise NotImplementedError


async def capture(awaitable: Awaitable[T]) -> Ok[T] | Err:
    raise NotImplementedError


# Frozen event payloads (observability.md and the utility pages).
@dataclass(frozen=True, slots=True)
class LimitfulEvent:
    source: str
    occurred_at: float


@dataclass(frozen=True, slots=True)
class _JobEvent(LimitfulEvent):
    job_id: str
    task_name: str
    group: str | None


@dataclass(frozen=True, slots=True)
class JobQueued(_JobEvent):
    queue_depth: int


@dataclass(frozen=True, slots=True)
class JobStarted(_JobEvent):
    queued_for: float


@dataclass(frozen=True, slots=True)
class JobFinished(_JobEvent):
    outcome: _Outcome
    duration: float
    error: Exception | None


@dataclass(frozen=True, slots=True)
class JobRejected(_JobEvent):
    reason: Literal[
        "queue-full", "waiting-room-full", "deadline-unreachable", "already-queued",
        "controller-closed", "unmatched-group", "group-capacity-reached",
        "group-resolution-failed", "overweight",
    ]


@dataclass(frozen=True, slots=True)
class CallCoalesced(_JobEvent):
    """A call attached to a shared job; `job_id` is that job's id (D-244)."""


@dataclass(frozen=True, slots=True)
class StateChanged(LimitfulEvent):
    previous: _State
    current: _State


@dataclass(frozen=True, slots=True)
class EffectiveLimitChanged(LimitfulEvent):
    nominal: int
    previous: int
    current: int
    reason: str


@dataclass(frozen=True, slots=True)
class AdaptivePolicyFailed(LimitfulEvent):
    error: Exception
    effective: int


@dataclass(frozen=True, slots=True)
class CreditsSpent(LimitfulEvent):
    job_id: str
    cost: int
    remaining: int


@dataclass(frozen=True, slots=True)
class _GroupEvent(LimitfulEvent):
    group: str
    active_groups: int


@dataclass(frozen=True, slots=True)
class GroupCreated(_GroupEvent):
    pass


@dataclass(frozen=True, slots=True)
class GroupEvicted(_GroupEvent):
    idle_for: float


@dataclass(frozen=True, slots=True)
class GroupCapacityReached(_GroupEvent):
    pass


@dataclass(frozen=True, slots=True)
class BatchStarted(LimitfulEvent):
    batch_id: str
    size: int
    weight: int | None
    reason: Literal["size", "weight", "interval", "flush", "shutdown"]


@dataclass(frozen=True, slots=True)
class BatchFinished(LimitfulEvent):
    batch_id: str
    outcome: _Outcome
    duration: float
    error: Exception | None = None


@dataclass(frozen=True, slots=True)
class ItemCarriedOver(LimitfulEvent):
    weight: int
    batch_weight: int


@dataclass(frozen=True, slots=True)
class CompensationFailed(LimitfulEvent):
    batch_id: str
    error: Exception
    affected: tuple[object, ...]


@dataclass(frozen=True, slots=True)
class RetryEvent(LimitfulEvent):
    pass


@dataclass(frozen=True, slots=True)
class AttemptFailed(RetryEvent):
    attempt: int
    error: Exception
    classified_as: OutcomeClass
    next_delay: float | None


@dataclass(frozen=True, slots=True)
class RetryFinished(RetryEvent):
    job_id: str
    attempts: int
    outcome: Ok[object] | Err


@dataclass(frozen=True, slots=True)
class ProbeRefreshed(LimitfulEvent):
    generation: int
    duration: float


@dataclass(frozen=True, slots=True)
class ProbeFailed(LimitfulEvent):
    error: Exception
    consecutive_failures: int


@dataclass(frozen=True, slots=True)
class SynchronizationDegraded(LimitfulEvent):
    scope: str
    reason: str
    live_instances: int


@dataclass(frozen=True, slots=True)
class SynchronizationRecovered(LimitfulEvent):
    degraded_for: float


@dataclass(frozen=True, slots=True)
class PeerEvicted(LimitfulEvent):
    instance_id: str
    live_instances: int


class Subscription:
    def __init__(self, unsubscribe: Callable[[], None], /) -> None:
        raise NotImplementedError

    def __call__(self) -> None:
        raise NotImplementedError

    def __enter__(self) -> Self:
        raise NotImplementedError

    def __exit__(self, exc_type: type[BaseException] | None, exc: BaseException | None,
                 tb: TracebackType | None) -> None:
        raise NotImplementedError


# Permission-only coordination (synchronization-provider.md).
Capability = Literal[
    "membership", "atomic-concurrency-claim", "atomic-grouped-claim",
    "atomic-throughput-reservation", "leases", "idempotent-identities",
    "authoritative-time", "configuration-epoch", "health-and-degradation",
]


@dataclass(frozen=True, slots=True, kw_only=True)
class ClaimIdentity:
    """Stable, restart-safe identity of one claim; repeating it never counts twice."""

    scope: str
    instance_incarnation: str
    controller: str
    job_id: str
    reservation: int

    @property
    def claim_id(self) -> str:
        raise NotImplementedError


@dataclass(frozen=True, slots=True, kw_only=True)
class ThroughputRule:
    """How a rate limit refills, for a rate claim."""

    period: float
    strategy: FixedWindow | SlidingWindow | TokenBucket
    minimum_start_spacing: float | None = None
    smooth: bool = False
    quota: ManualQuota | RefillQuota | ResetQuota | None = None
    epoch: int = 1


@dataclass(frozen=True, slots=True, kw_only=True)
class SynchronizationClaim:
    """The permission request; never the job's function or arguments."""

    identity: ClaimIdentity
    limit: int
    cost: int = 1
    group: str | None = None
    global_limit: int | None = None
    rate: ThroughputRule | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class GrantedClaim:
    identity: ClaimIdentity


@dataclass(frozen=True, slots=True, kw_only=True)
class DeniedClaim:
    retry: Literal["when-signalled", "at"]
    retry_in: float | None = None


ClaimDecision = GrantedClaim | DeniedClaim


class SynchronizationScope(Protocol):
    @property
    def name(self) -> str:
        raise NotImplementedError

    @property
    def capabilities(self) -> frozenset[Capability]:
        raise NotImplementedError

    async def claim(self, request: SynchronizationClaim, /) -> ClaimDecision:
        raise NotImplementedError

    async def release(self, claim: GrantedClaim, /) -> None:
        raise NotImplementedError

    async def wait_changed(self) -> None:
        raise NotImplementedError

    def status(self) -> ScopeStatus:
        raise NotImplementedError


class SynchronizationProvider(Protocol):
    def scope(self, name: str) -> SynchronizationScope:
        raise NotImplementedError

    def snapshot(self) -> ProviderSnapshot:
        raise NotImplementedError

    def subscribe(self, listener: Callable[[LimitfulEvent], None]) -> Subscription:
        raise NotImplementedError

    async def aclose(self, *, mode: _Mode = "drain") -> None:
        raise NotImplementedError

    async def __aenter__(self) -> Self:
        raise NotImplementedError

    async def __aexit__(self, exc_type: type[BaseException] | None, exc: BaseException | None,
                        tb: TracebackType | None) -> None:
        raise NotImplementedError


class InMemorySynchronization(_Provider):
    def __init__(self, *, clock: Clock | None = None) -> None:
        raise NotImplementedError


# Capacity and scheduling values.
@dataclass(frozen=True, slots=True)
class AdaptiveSample:
    nominal: int
    effective: int
    minimum: int
    maximum: int
    utilization: float
    queued: int
    outcomes: Mapping[OutcomeClass, int]
    at: float


@dataclass(frozen=True, slots=True)
class Keep:
    reason: str


@dataclass(frozen=True, slots=True)
class Nominal:
    reason: str


@dataclass(frozen=True, slots=True)
class SetCapacity:
    capacity: int
    reason: str


CapacityProposal = Keep | Nominal | SetCapacity


class AdaptiveCapacityPolicy(Protocol[S]):
    @property
    def nominal(self) -> int | None:
        """The starting effective limit; `None` means the ceiling (D-266)."""
        raise NotImplementedError

    @property
    def evaluate_every(self) -> _Duration:
        raise NotImplementedError

    def check(self, ceiling: int) -> Sequence[str]:
        """Warnings for a setup that runs but makes no sense under `ceiling`."""
        raise NotImplementedError

    def initial_state(self) -> S:
        raise NotImplementedError

    def __call__(self, state: S, sample: AdaptiveSample, /) -> tuple[S, CapacityProposal]:
        raise NotImplementedError


def adaptive_policy(
    fn: Callable[[S, AdaptiveSample], tuple[S, CapacityProposal]], *,
    initial: S, nominal: int | None = None, evaluate_every: _Duration = 1.0,
) -> AdaptiveCapacityPolicy[S]:
    raise NotImplementedError


@dataclass(frozen=True, slots=True, kw_only=True)
class DefaultOverclockPolicy:
    nominal: int
    enter_after: _Duration
    exit_after: _Duration
    max_duration: _Duration
    cooldown: _Duration
    safety: Callable[[], float | None] | None = None
    evaluate_every: _Duration = 1.0

    def check(self, ceiling: int) -> Sequence[str]:
        raise NotImplementedError

    def initial_state(self) -> object:
        raise NotImplementedError

    def __call__(self, state: object, sample: AdaptiveSample, /) -> tuple[object, CapacityProposal]:
        raise NotImplementedError


@dataclass(frozen=True, slots=True)
class Reject:
    pass


@dataclass(frozen=True, slots=True, kw_only=True)
class Wait:
    max_waiting: int


@dataclass(frozen=True, slots=True)
class UnboundedWait:
    pass


@dataclass(frozen=True, slots=True)
class FixedWindow:
    pass


@dataclass(frozen=True, slots=True)
class SlidingWindow:
    pass


@dataclass(frozen=True, slots=True)
class TokenBucket:
    capacity: int
    initial_tokens: int | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class ManualQuota:
    capacity: int
    initial_credits: int


@dataclass(frozen=True, slots=True, kw_only=True)
class RefillQuota:
    capacity: int
    initial_credits: int
    credits: int
    every: _Duration


@dataclass(frozen=True, slots=True, kw_only=True)
class ResetQuota:
    capacity: int
    credits: int
    every: _Duration


_Strategy = FixedWindow | SlidingWindow | TokenBucket
_Overflow = Reject | Wait | UnboundedWait
_Quota = ManualQuota | RefillQuota | ResetQuota

# D-240: every queue owner that does not set max_queued gets 1024, except a
# dynamic group's child, which has no default (D-246). An unset
# execution_timeout (None) means no execution timeout.
_DEFAULT_MAX_QUEUED = 1024


@dataclass(frozen=True, slots=True, kw_only=True)
class _QueueOptions:
    max_queued: int = _DEFAULT_MAX_QUEUED
    overflow: _Overflow = Reject()
    pre_admission_timeout: _Duration | None = None
    queue_wait_timeout: _Duration | None = None
    execution_timeout: _Duration | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class _CommonOptions(_QueueOptions):
    adaptive: AdaptiveCapacityPolicy[Any] | None = None
    classify: Callable[[Exception], OutcomeClass] | None = None
    synchronization: SynchronizationScope | None = None
    clock: Clock | None = None
    name: str | None = None
    graceful_shutdown_period: _Duration | None = None


@dataclass(frozen=True, slots=True)
class _RateOptions(_CommonOptions):
    concurrency: int


@dataclass(frozen=True, slots=True, kw_only=True)
class _ThroughputOptions(_CommonOptions):
    limit: int
    per: _Duration
    strategy: _Strategy
    minimum_start_spacing: _Duration | None = None
    smooth: bool = False
    quota: _Quota | None = None


@dataclass(frozen=True, slots=True)
class _Totals:
    accepted: int
    started: int
    succeeded: int
    failed: int
    rejected: int
    cancelled: int
    timed_out: int


@dataclass(frozen=True, slots=True)
class _ControllerSnapshot:
    name: str
    state: _State
    in_flight: int
    queued: int
    waiting_for_queue: int
    max_queued: int
    totals: _Totals
    synchronization: _SyncStatus


@dataclass(frozen=True, slots=True)
class RateControllerSnapshot(_ControllerSnapshot):
    concurrency: int
    effective_concurrency: int


@dataclass(frozen=True, slots=True)
class QuotaSnapshot:
    balance: int
    capacity: int
    next_boundary_in: float | None


@dataclass(frozen=True, slots=True)
class ThroughputControllerSnapshot(_ControllerSnapshot):
    limit: int
    per: float
    effective_limit: int
    strategy: _Strategy
    available_credits: int
    next_eligible_in: float | None
    quota: QuotaSnapshot | None
    generation: int


class _Decorator(Protocol):
    def __call__(self, fn: Callable[P, Awaitable[T]], /) -> Callable[P, Coroutine[Any, Any, T]]:
        raise NotImplementedError


class _Ungrouped(_NamedResource):
    # deduplicate_by and share_job_by are exclusive: no overload accepts both.
    @overload
    def wrap(self, fn: Callable[P, Awaitable[T]], /, *, name: str | None = None,
             deduplicate_by: Callable[P, Hashable] | None = None,
             share_job_by: None = None) -> Callable[P, Coroutine[Any, Any, T]]: ...

    @overload
    def wrap(self, fn: Callable[P, Awaitable[T]], /, *, name: str | None = None,
             deduplicate_by: None = None,
             share_job_by: Callable[P, Hashable]) -> Callable[P, Coroutine[Any, Any, T]]: ...

    @overload
    def wrap(self, *, name: str | None = None) -> _Decorator: ...

    def wrap(self, *args: object, **kwargs: object) -> object:
        raise NotImplementedError



class RateController(_Ungrouped):
    def __init__(
        self, concurrency: int, *, max_queued: int = _DEFAULT_MAX_QUEUED, overflow: _Overflow = Reject(),
        pre_admission_timeout: _Duration | None = None, queue_wait_timeout: _Duration | None = None,
        execution_timeout: _Duration | None = None, adaptive: AdaptiveCapacityPolicy[Any] | None = None,
        classify: Callable[[Exception], OutcomeClass] | None = None,
        synchronization: SynchronizationScope | None = None, clock: Clock | None = None,
        name: str | None = None, graceful_shutdown_period: _Duration | None = None,
    ) -> None:
        raise NotImplementedError

    @property
    def options(self) -> _RateOptions:
        raise NotImplementedError

    async def run(self, fn: Callable[[*Ts], Awaitable[T]], /, *args: *Ts,
                  **options: Unpack[RateJobOptions]) -> T:
        raise NotImplementedError

    def slot(self, **options: Unpack[RateJobOptions]) -> AbstractAsyncContextManager[JobInfo]:
        raise NotImplementedError

    def can_start_now(self, **options: Unpack[RateJobOptions]) -> bool:
        raise NotImplementedError

    def estimated_start_at(self, **options: Unpack[RateJobOptions]) -> StartEstimate | None:
        raise NotImplementedError

    def snapshot(self) -> RateControllerSnapshot:
        raise NotImplementedError

    # map: max_pending defaults to the nominal concurrency (controller.md § Fan-out).
    @overload
    def map(self, fn: Callable[[I], Awaitable[T]], items: Iterable[I], *,
            max_pending: int | None = None, capture: Literal[False] = False
            ) -> AbstractAsyncContextManager[AsyncIterator[T]]: ...

    @overload
    def map(self, fn: Callable[[I], Awaitable[T]], items: Iterable[I], *,
            max_pending: int | None = None, capture: Literal[True]
            ) -> AbstractAsyncContextManager[AsyncIterator[Ok[T] | Err]]: ...

    def map(self, fn: Callable[[I], Awaitable[T]], items: Iterable[I], *,
            max_pending: int | None = None, capture: bool = False
            ) -> AbstractAsyncContextManager[AsyncIterator[T | Ok[T] | Err]]:
        raise NotImplementedError


class ThroughputController(_Ungrouped):
    def __init__(
        self, limit: int, per: _Duration, *, strategy: _Strategy, max_queued: int = _DEFAULT_MAX_QUEUED,
        overflow: _Overflow = Reject(), pre_admission_timeout: _Duration | None = None,
        queue_wait_timeout: _Duration | None = None, execution_timeout: _Duration | None = None,
        minimum_start_spacing: _Duration | None = None, smooth: bool = False, quota: _Quota | None = None,
        adaptive: AdaptiveCapacityPolicy[Any] | None = None,
        classify: Callable[[Exception], OutcomeClass] | None = None,
        synchronization: SynchronizationScope | None = None, clock: Clock | None = None,
        name: str | None = None, graceful_shutdown_period: _Duration | None = None,
    ) -> None:
        raise NotImplementedError

    @property
    def options(self) -> _ThroughputOptions:
        raise NotImplementedError

    async def run(self, fn: Callable[[*Ts], Awaitable[T]], /, *args: *Ts,
                  **options: Unpack[JobOptions]) -> T:
        raise NotImplementedError

    def slot(self, **options: Unpack[JobOptions]) -> AbstractAsyncContextManager[JobInfo]:
        raise NotImplementedError

    def can_start_now(self, **options: Unpack[JobOptions]) -> bool:
        raise NotImplementedError

    def estimated_start_at(self, **options: Unpack[JobOptions]) -> StartEstimate | None:
        raise NotImplementedError

    def snapshot(self) -> ThroughputControllerSnapshot:
        raise NotImplementedError

    # map: a throughput controller has no concurrency, so max_pending is required.
    @overload
    def map(self, fn: Callable[[I], Awaitable[T]], items: Iterable[I], *,
            max_pending: int, capture: Literal[False] = False
            ) -> AbstractAsyncContextManager[AsyncIterator[T]]: ...

    @overload
    def map(self, fn: Callable[[I], Awaitable[T]], items: Iterable[I], *,
            max_pending: int, capture: Literal[True]
            ) -> AbstractAsyncContextManager[AsyncIterator[Ok[T] | Err]]: ...

    def map(self, fn: Callable[[I], Awaitable[T]], items: Iterable[I], *,
            max_pending: int, capture: bool = False
            ) -> AbstractAsyncContextManager[AsyncIterator[T | Ok[T] | Err]]:
        raise NotImplementedError

    async def update(
        self, *, limit: int | None = None, per: _Duration | None = None, strategy: _Strategy | None = None,
        max_queued: int | None = None, expected_generation: int | None = None,
    ) -> int:
        raise NotImplementedError

    async def adjust_quota(self, delta: int) -> int:
        raise NotImplementedError


@dataclass(frozen=True, slots=True, kw_only=True)
class Group(_QueueOptions):
    concurrency: int


class _ChildOptions(TypedDict, total=False):
    overflow: _Overflow
    pre_admission_timeout: _Duration | None
    queue_wait_timeout: _Duration | None
    execution_timeout: _Duration | None
    adaptive: AdaptiveCapacityPolicy[Any] | None
    classify: Callable[[Exception], OutcomeClass] | None
    synchronization: SynchronizationScope | None
    clock: Clock | None


class _ConstructedByLimitful:
    """Private token: only GroupConfig.rate and GroupConfig.throughput build a GroupConfig."""


@dataclass(frozen=True, slots=True, init=False)
class GroupConfig(_QueueOptions):
    """One dynamic group's policy: D-230's `limit` plus a nullable `per` (PY-021).

    Build it with `GroupConfig.rate(limit, ...)` (`per` is None: `limit` is the
    in-flight ceiling) or `GroupConfig.throughput(limit, per, ...)` (`limit`
    credits per `per`, with a required strategy). There is no public `__init__`.
    Both constructors require `max_queued`: a child has no default bound (D-246).
    """

    limit: int
    per: _Duration | None
    strategy: _Strategy | None
    minimum_start_spacing: _Duration | None
    smooth: bool
    quota: _Quota | None
    adaptive: AdaptiveCapacityPolicy[Any] | None
    classify: Callable[[Exception], OutcomeClass] | None
    synchronization: SynchronizationScope | None
    clock: Clock | None

    def __init__(self, token: _ConstructedByLimitful, /) -> None:
        raise NotImplementedError

    @classmethod
    def rate(cls, limit: int, *, max_queued: int,
             **options: Unpack[_ChildOptions]) -> Self:
        raise NotImplementedError

    @classmethod
    def throughput(
        cls, limit: int, per: _Duration, *, strategy: _Strategy,
        max_queued: int,
        minimum_start_spacing: _Duration | None = None, smooth: bool = False,
        quota: _Quota | None = None, **options: Unpack[_ChildOptions],
    ) -> Self:
        raise NotImplementedError


@dataclass(frozen=True, slots=True)
class _GroupedSnapshot:
    groups: Mapping[str, RateControllerSnapshot]
    in_flight: int
    global_concurrency: int | None


@dataclass(frozen=True, slots=True)
class _DynamicSnapshot:
    active_groups: int
    rate_groups: int
    throughput_groups: int
    high_water_mark: int
    evictions: int
    refusals: int
    aggregate_exposure: int | Literal["unbounded"]


@dataclass(frozen=True, slots=True)
class _GroupedOptions:
    groups: Mapping[str, Group]
    default_group: str | None
    global_concurrency: int | None
    synchronization: SynchronizationScope | None
    clock: Clock | None
    name: str | None
    graceful_shutdown_period: _Duration | None


@dataclass(frozen=True, slots=True)
class _DynamicOptions:
    configure_group: Callable[[str], GroupConfig]
    idle_time_to_live: _Duration
    max_active_groups: int
    global_concurrency: int | None
    clock: Clock | None
    name: str | None
    graceful_shutdown_period: _Duration | None


class _Grouped(_NamedResource):
    @overload
    def wrap(self, fn: Callable[P, Awaitable[T]], /, *, group_by: Callable[P, str],
             name: str | None = None,
             deduplicate_by: Callable[P, Hashable] | None = None,
             share_job_by: None = None) -> Callable[P, Coroutine[Any, Any, T]]: ...

    @overload
    def wrap(self, fn: Callable[P, Awaitable[T]], /, *, group_by: Callable[P, str],
             name: str | None = None, deduplicate_by: None = None,
             share_job_by: Callable[P, Hashable]) -> Callable[P, Coroutine[Any, Any, T]]: ...

    def wrap(self, *args: object, **kwargs: object) -> object:
        raise NotImplementedError


class GroupedRateController(_Grouped):
    def __init__(self, *, groups: Mapping[str, Group], default_group: str | None = None,
                 global_concurrency: int | None = None, synchronization: SynchronizationScope | None = None,
                 clock: Clock | None = None, name: str | None = None,
                 graceful_shutdown_period: _Duration | None = None) -> None:
        raise NotImplementedError

    @property
    def options(self) -> _GroupedOptions:
        raise NotImplementedError

    async def run(self, fn: Callable[[*Ts], Awaitable[T]], /, *args: *Ts, group: str,
                  **options: Unpack[RateJobOptions]) -> T:
        raise NotImplementedError

    def slot(self, *, group: str, **options: Unpack[RateJobOptions]) -> AbstractAsyncContextManager[JobInfo]:
        raise NotImplementedError

    def can_start_now(self, group: str, **options: Unpack[RateJobOptions]) -> bool:
        raise NotImplementedError

    def estimated_start_at(self, group: str, **options: Unpack[RateJobOptions]) -> StartEstimate | None:
        raise NotImplementedError

    def snapshot(self) -> _GroupedSnapshot:
        raise NotImplementedError


class DynamicGroupController(_Grouped):
    def __init__(self, *, configure_group: Callable[[str], GroupConfig], idle_time_to_live: _Duration,
                 max_active_groups: int, global_concurrency: int | None = None,
                 clock: Clock | None = None, name: str | None = None,
                 graceful_shutdown_period: _Duration | None = None) -> None:
        raise NotImplementedError

    @property
    def options(self) -> _DynamicOptions:
        raise NotImplementedError

    async def run(self, fn: Callable[[*Ts], Awaitable[T]], /, *args: *Ts, group: str,
                  **options: Unpack[JobOptions]) -> T:
        raise NotImplementedError

    def slot(self, *, group: str, **options: Unpack[JobOptions]) -> AbstractAsyncContextManager[JobInfo]:
        raise NotImplementedError

    def can_start_now(self, group: str, **options: Unpack[JobOptions]) -> bool:
        raise NotImplementedError

    def estimated_start_at(self, group: str, **options: Unpack[JobOptions]) -> StartEstimate | None:
        raise NotImplementedError

    def snapshot(self) -> _DynamicSnapshot:
        raise NotImplementedError

    def group_snapshot(self, group: str) -> RateControllerSnapshot | ThroughputControllerSnapshot | None:
        raise NotImplementedError


# Batching. Bind K between the callback and key extractor, not to the accumulator.
@dataclass(frozen=True, slots=True)
class AffectedItem(Generic[I, T]):
    """One item whose caller did not receive the batch's entry for it (D-188)."""

    item: I
    job_id: str
    reason: Literal["caller-cancelled", "caller-timed-out", "batch-timed-out", "instance-cancelled"]
    # The batch's entry for this item; the batch's exception when it raised, was
    # cancelled, or returned no entry for it.
    result: T | Exception


@dataclass(frozen=True, slots=True)
class Compensation(Generic[I, T]):
    batch_id: str
    batch_size: int
    affected: Sequence[AffectedItem[I, T]]  # only affected items, never settled ones
    batch_error: Exception | None  # set when the batch function raised or was cancelled
    batch_timed_out: bool


@dataclass(frozen=True, slots=True)
class AccumulatorSnapshot:
    queued: int
    current_batch_size: int
    in_flight_batches: int
    totals: _Totals
    queued_weight: int | None


class _BatchOptions(TypedDict, Generic[I, T], total=False):
    mismatch: Literal["fail-batch", "fail-missing"]
    max_concurrent_batches: int | None
    overflow: _Overflow
    pre_admission_timeout: _Duration | None
    queue_wait_timeout: _Duration | None
    item_execution_timeout: _Duration | None
    batch_execution_timeout: _Duration | None
    compensate: Callable[[Compensation[I, T]], Awaitable[None]] | None
    controller: Controller | None
    clock: Clock | None
    name: str | None


class AsyncAccumulator(_NamedResource, Generic[I, T]):
    @overload
    def __init__(
        self, batch: Callable[[Sequence[I]], Awaitable[Sequence[T | Exception]]], /, *,
        max_batch_size: int, accumulation_interval: _Duration, max_queued: int = _DEFAULT_MAX_QUEUED,
        key: None = None, **options: Unpack[_BatchOptions[I, T]],
    ) -> None: ...

    @overload
    def __init__(
        self, batch: Callable[[Sequence[I]], Awaitable[Mapping[K, T | Exception]]], /, *,
        max_batch_size: int, accumulation_interval: _Duration, max_queued: int = _DEFAULT_MAX_QUEUED,
        key: Callable[[I], K], **options: Unpack[_BatchOptions[I, T]],
    ) -> None: ...

    def __init__(self, batch: object, /, **options: object) -> None:
        raise NotImplementedError

    async def submit(self, item: I, *, id: str | None = None) -> T:
        raise NotImplementedError

    async def flush(self) -> None:
        raise NotImplementedError

    def snapshot(self) -> AccumulatorSnapshot:
        raise NotImplementedError


class WeightedAsyncAccumulator(AsyncAccumulator[I, T]):
    @overload
    def __init__(
        self, batch: Callable[[Sequence[I]], Awaitable[Sequence[T | Exception]]], /, *,
        weight: Callable[[I], int], max_batch_weight: int, over_max: Literal["reject", "run-alone"],
        accumulation_interval: _Duration, max_queued: int = _DEFAULT_MAX_QUEUED,
        max_batch_size: int | None = None,
        key: None = None, **options: Unpack[_BatchOptions[I, T]],
    ) -> None: ...

    @overload
    def __init__(
        self, batch: Callable[[Sequence[I]], Awaitable[Mapping[K, T | Exception]]], /, *,
        weight: Callable[[I], int], max_batch_weight: int, over_max: Literal["reject", "run-alone"],
        accumulation_interval: _Duration, max_queued: int = _DEFAULT_MAX_QUEUED,
        max_batch_size: int | None = None,
        key: Callable[[I], K], **options: Unpack[_BatchOptions[I, T]],
    ) -> None: ...

    def __init__(self, batch: object, /, **options: object) -> None:
        raise NotImplementedError


@dataclass(frozen=True, slots=True)
class RetryContext:
    attempt: int
    error: Exception
    elapsed: float
    random: Random


_Backoff = Callable[[RetryContext], _Duration]
_Eligible = type[Exception] | tuple[type[Exception], ...]
_Classifier = Callable[[Exception, RetryContext], OutcomeClass]


@dataclass(frozen=True, slots=True, init=False)
class RetryPolicy:
    """Built by `retry(...)`; `delay` is set (0.1 s by default) unless `backoff` is.

    Each attempt runs in its own task with a copy of the caller's context.

    A function it returns is an ordinary async function: controllers accept it
    (`controller.wrap(policy(fn))` is the documented usually-wrong order, PY-027).
    """

    attempts: int
    delay: _Duration | None
    backoff: _Backoff | None
    on: _Eligible
    classify: _Classifier | None
    on_event: Callable[[RetryEvent], object] | None
    random: Random | None
    clock: Clock | None

    def __init__(
        self, *, attempts: int = 3, delay: _Duration | None = None,
        backoff: _Backoff | None = None, on: _Eligible = Exception,
        classify: _Classifier | None = None,
        on_event: Callable[[RetryEvent], object] | None = None, random: Random | None = None,
        clock: Clock | None = None,
    ) -> None:
        raise NotImplementedError

    def __call__(self, fn: Callable[P, Awaitable[T]], /) -> Callable[P, Coroutine[Any, Any, T]]:
        raise NotImplementedError

    async def run(self, fn: Callable[P, Awaitable[T]], /, *args: P.args, **kwargs: P.kwargs) -> T:
        raise NotImplementedError


# D-249: 3 attempts and a fixed 0.1 s delay when neither `delay=` nor `backoff=`
# is given; both together are a ValueError at runtime.
@overload
def retry(
    *, attempts: int = 3, delay: _Duration | None = None, backoff: None = None,
    on: _Eligible = Exception, classify: _Classifier | None = None,
    on_event: Callable[[RetryEvent], object] | None = None, random: Random | None = None,
    clock: Clock | None = None,
) -> RetryPolicy: ...


@overload
def retry(
    *, attempts: int = 3, backoff: _Backoff, delay: None = None,
    on: _Eligible = Exception, classify: _Classifier | None = None,
    on_event: Callable[[RetryEvent], object] | None = None, random: Random | None = None,
    clock: Clock | None = None,
) -> RetryPolicy: ...


def retry(
    *, attempts: int = 3, delay: _Duration | None = None, backoff: _Backoff | None = None,
    on: _Eligible = Exception, classify: _Classifier | None = None,
    on_event: Callable[[RetryEvent], object] | None = None, random: Random | None = None,
    clock: Clock | None = None,
) -> RetryPolicy:
    raise NotImplementedError


def exponential_backoff(*, base: _Duration, maximum: _Duration, multiplier: float = 2.0,
                        jitter: bool = True) -> _Backoff:
    raise NotImplementedError


@dataclass(frozen=True, slots=True)
class _DeferredSnapshot:
    pending: int  # accepted and not yet finished: running or waiting out a delay
    delayed: int  # waiting out a delay
    max_queued: int
    totals: _Totals


class DeferredRetryQueue(_NamedResource, Generic[*Ts]):
    def __init__(self, fn: Callable[[*Ts], Awaitable[object]], /, *, policy: RetryPolicy,
                 max_queued: int = _DEFAULT_MAX_QUEUED, name: str | None = None,
                 clock: Clock | None = None) -> None:
        raise NotImplementedError

    async def submit(self, *args: *Ts) -> str:
        raise NotImplementedError

    def snapshot(self) -> _DeferredSnapshot:
        raise NotImplementedError


@dataclass(frozen=True, slots=True)
class ProbeValue(Generic[T]):
    value: T
    is_fresh: bool
    sampled_at: float
    age: float
    generation: int


@dataclass(frozen=True, slots=True)
class ProbeSnapshot(Generic[T]):
    current: ProbeValue[T] | None
    last_attempt_at: float | None
    last_failure: Exception | None
    consecutive_failures: int
    refreshing: bool


class ProbeScheduler(_Resource):
    def __init__(self, *, max_concurrent_refreshes: int | None = None, clock: Clock | None = None) -> None:
        raise NotImplementedError


class Probe(_NamedResource, Generic[T]):
    def __init__(
        self, read: Callable[[], Awaitable[T]], /, *, every: _Duration,
        fresh_for: _Duration | None = None, refresh_timeout: _Duration | None = None,
        scheduler: ProbeScheduler | None = None, clock: Clock | None = None, name: str | None = None,
    ) -> None:
        raise NotImplementedError

    async def refresh(self) -> None:
        raise NotImplementedError

    def current(self) -> ProbeValue[T] | None:
        raise NotImplementedError

    def snapshot(self) -> ProbeSnapshot[T]:
        raise NotImplementedError
