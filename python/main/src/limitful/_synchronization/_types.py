"""The provider contract: the values that cross it and the two protocols.

Only names and numbers cross the boundary. No function, argument or result of a
job does, and no instant: clocks on two machines are not comparable.
"""

from collections.abc import Callable, Sequence
from dataclasses import dataclass
from types import TracebackType
from typing import Literal, Protocol, Self

from .._events import LimitfulEvent, Subscription
from .._resource import CloseMode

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
    reservation: int

    @property
    def claim_id(self) -> str:
        """The identity as one string, the backend key. Different identities never share it."""
        names = (self.scope, self.instance_incarnation, self.controller, self.job_id)
        return ":".join([*map(_escape, names), str(self.reservation)])


@dataclass(frozen=True, slots=True, kw_only=True)
class SynchronizationClaim:
    """A request for permission; never the job's function or arguments."""

    identity: ClaimIdentity
    limit: int
    cost: int = 1
    group: str | None = None
    global_limit: int | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class GrantedClaim:
    """Permission to start, to be released once the work has ended."""

    identity: ClaimIdentity


@dataclass(frozen=True, slots=True, kw_only=True)
class DeniedClaim:
    """No room now: ask again after `wait_changed()`, or after `retry_in` seconds."""

    retry: Literal["when-signalled", "at"]
    retry_in: float | None = None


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
        """Check the limit and commit in one step; idempotent by claim id."""
        ...

    async def release(self, claim: GrantedClaim, /) -> None:
        """Give a claim back; releasing an unknown claim does nothing."""
        ...

    async def wait_changed(self) -> None:
        """Return when a denied claim may now fit."""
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
