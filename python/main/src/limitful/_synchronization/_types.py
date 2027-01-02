"""The provider contract: the values that cross it and the two protocols.

Only names, numbers and strategy options cross the boundary. No function,
argument or result of a job does, and no instant: clocks on two machines are not
comparable.
"""

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from types import TracebackType
from typing import Literal, Protocol, Self

from .._errors import describe
from .._events import LimitfulEvent, Subscription
from .._options import (
    FixedWindow,
    ManualQuota,
    RefillQuota,
    ResetQuota,
    SlidingWindow,
    TokenBucket,
    require_int,
)
from .._resource import CloseMode
from .._time import duration_seconds

Capability = Literal[
    "membership",
    "atomic-concurrency-claim",
    "atomic-grouped-claim",
    "atomic-throughput-reservation",
    "leases",
    "idempotent-identities",
    "authoritative-time",
    "configuration-epoch",
    "health-and-degradation",
]


def _escape(part: str) -> str:
    # Without this, ("a:b", "c") and ("a", "b:c") would share one backend key.
    return part.replace("%", "%25").replace(":", "%3A")


@dataclass(frozen=True, slots=True, kw_only=True)
class ClaimIdentity:
    """Stable, restart-safe identity of one claim; repeating it never counts twice."""

    scope: str
    instance_incarnation: str
    controller: str
    job_id: str
    # New for every new request, also after a denial. Reuse it only to retry a
    # claim whose answer never arrived: a provider may repeat its first answer.
    reservation: int

    @property
    def claim_id(self) -> str:
        """The identity as one string, the backend key. Different identities never share it.

        It is not URL-safe: quote it before putting it in a path.
        """
        names = (self.scope, self.instance_incarnation, self.controller, self.job_id)
        return ":".join([*map(_escape, names), str(self.reservation)])


@dataclass(frozen=True, slots=True, kw_only=True)
class ThroughputRule:
    """How a rate limit refills: what a rate claim carries beside `limit` and `cost`.

    The contract for provider authors:

    - A rate claim's `release` is called only when the job never started, and then
      it refunds exactly what the claim spent. A job that ran is never released
      for its rate claim, or every finished job would give its credits back.
    - `epoch` rises with every `update()` of one controller object. Decide a claim
      carrying an older epoch by the newest rule seen for that controller
      identity. A changed rule never makes credit available at once.
    - When two controllers on one scope disagree on the rule, the stricter outcome
      wins: never more credit than either rule alone would grant.

    v1 does not define how epochs order rules across deployments: change a shared
    rule by deploying the same rule everywhere.
    """

    period: float
    strategy: FixedWindow | SlidingWindow | TokenBucket
    minimum_start_spacing: float | None = None
    smooth: bool = False
    quota: ManualQuota | RefillQuota | ResetQuota | None = None
    epoch: int = 1

    def __post_init__(self) -> None:
        object.__setattr__(self, "period", duration_seconds(self.period, "period"))
        if self.minimum_start_spacing is not None:
            spacing = duration_seconds(
                self.minimum_start_spacing, "minimum_start_spacing", allow_zero=True
            )
            object.__setattr__(self, "minimum_start_spacing", spacing)
        require_int(self.epoch, "epoch", minimum=1)


@dataclass(frozen=True, slots=True, kw_only=True)
class SynchronizationClaim:
    """A request for permission; never the job's function or arguments.

    Without `rate` it is a concurrency claim: `limit` is how many may be held at
    once, and a grouped controller adds `group` and `global_limit`. With `rate`,
    `limit` is the credits per `rate.period`, spent by `cost`.
    """

    identity: ClaimIdentity
    limit: int
    cost: int = 1
    group: str | None = None
    global_limit: int | None = None
    rate: ThroughputRule | None = None

    def __post_init__(self) -> None:
        require_int(self.limit, "limit", minimum=1)
        require_int(self.cost, "cost", minimum=1)
        if self.global_limit is not None:
            require_int(self.global_limit, "global_limit", minimum=1)
        if self.rate is not None and (self.group is not None or self.global_limit is not None):
            raise ValueError("a rate claim takes no group and global_limit")
        # A claim that can never fit would otherwise be denied for ever.
        ceiling = self._largest_cost()
        if self.cost > ceiling:
            raise ValueError(
                f"cost {describe(self.cost)} can never fit: "
                f"at most {describe(ceiling)} can be granted"
            )

    def _largest_cost(self) -> int:
        if self.rate is None:
            return self.limit if self.global_limit is None else min(self.limit, self.global_limit)
        # A bucket's burst is its capacity, which may be above the limit per period.
        strategy = self.rate.strategy
        ceiling = strategy.capacity if isinstance(strategy, TokenBucket) else self.limit
        quota = self.rate.quota
        return ceiling if quota is None else min(ceiling, quota.capacity)


@dataclass(frozen=True, slots=True, kw_only=True)
class GrantedClaim:
    """Permission to start, to be released once the work has ended."""

    identity: ClaimIdentity


def _checked_retry_in(retry: object, retry_in: object) -> float | None:
    if retry == "at":
        return duration_seconds(retry_in, "retry_in", allow_zero=True)
    if retry != "when-signalled":
        raise ValueError(f"retry must be 'when-signalled' or 'at', got {describe(retry)}")
    if retry_in is not None:
        raise ValueError("retry_in belongs to retry='at'; 'when-signalled' takes none")
    return None


@dataclass(frozen=True, slots=True, kw_only=True)
class DeniedClaim:
    """No room now: ask again after `wait_changed()`, or after `retry_in` seconds."""

    retry: Literal["when-signalled", "at"]
    retry_in: float | None = None

    def __post_init__(self) -> None:
        object.__setattr__(self, "retry_in", _checked_retry_in(self.retry, self.retry_in))


ClaimDecision = GrantedClaim | DeniedClaim


@dataclass(frozen=True, slots=True)
class ScopeStatus:
    """What a scope reports about its coordination right now."""

    mode: Literal["local", "accurate", "loose"]
    state: Literal["healthy", "degraded", "recovering"]
    live_instances: int


@dataclass(frozen=True, slots=True)
class ProviderSnapshot(ScopeStatus):
    """A provider at one moment: its coordination status and its scope names."""

    scopes: Sequence[str]


class SynchronizationScope(Protocol):
    """One shared limit. Any class with these methods is a scope."""

    @property
    def name(self) -> str:
        """The name that identifies the shared limit."""
        ...

    @property
    def capabilities(self) -> frozenset[Capability]:
        """What this scope always guarantees; nothing conditional belongs here."""
        ...

    async def claim(self, request: SynchronizationClaim, /) -> ClaimDecision:
        """Check the limit and commit in one step; idempotent by claim id.

        A repeated identity gets the first answer back, and its cost is not re-read.
        A provider may remember denials too.
        """
        ...

    async def release(self, claim: GrantedClaim, /) -> None:
        """Give a claim back; releasing an unknown claim does nothing.

        For a rate claim this is called only when the job never started, and it
        refunds what the claim spent.
        """
        ...

    async def wait_changed(self) -> None:
        """Return when a denied claim may now fit.

        It registers its interest before its first suspension, so no change after
        that point is missed.
        """
        ...

    def status(self) -> ScopeStatus:
        """The coordination mode, health and last known membership."""
        ...


class SynchronizationProvider(Protocol):
    """A source of shared scopes, with a lifetime the application owns."""

    def scope(self, name: str) -> SynchronizationScope:
        """The scope of this name; one name is one shared limit."""
        ...

    def snapshot(self) -> ProviderSnapshot:
        """Status and scope names at this moment."""
        ...

    def subscribe(self, listener: Callable[[LimitfulEvent], None]) -> Subscription:
        """Call `listener` with every event from now on."""
        ...

    async def aclose(self, *, mode: CloseMode = "drain") -> None:
        """Remove this instance's membership and claims, then stop."""
        ...

    async def __aenter__(self) -> Self:
        """Start the provider."""
        ...

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        """Close the provider."""
        ...
