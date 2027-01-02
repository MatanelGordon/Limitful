"""What the accurate and the loose synchronizer share: scopes, events, lifecycle."""

import asyncio
import weakref
from abc import ABC, abstractmethod
from collections.abc import Callable
from dataclasses import replace
from types import CoroutineType
from typing import Any, Generic, Literal, TypeVar

from .._errors import ControllerClosedError
from .._events import (
    LimitfulEvent,
    PeerEvicted,
    SynchronizationDegraded,
    SynchronizationRecovered,
)
from .._resource import CloseMode, Resource
from .._synchronization import (
    Capability,
    ClaimDecision,
    DeniedClaim,
    GrantedClaim,
    ProviderSnapshot,
    ScopeStatus,
    SynchronizationClaim,
    SynchronizationScope,
)
from .._time import Clock
from ._healthcheck import RedisHealthcheck, bind_loop_of, membership_of
from ._shares import Held, Ledger, Outage

Mode = Literal["accurate", "loose"]

# How many denials a scope remembers, so that repeating an identity repeats the answer.
_REMEMBERED_DENIALS = 1024


def refuse_wrong_claim(request: SynchronizationClaim, scope: str, provider: str) -> None:
    """A claim this scope cannot decide is a wiring mistake: no outage, and no grant."""
    if request.rate is not None:
        raise ValueError(
            f"scope {scope!r} cannot grant a rate claim: {provider} "
            "does not yet declare 'atomic-throughput-reservation'"
        )
    if request.identity.scope != scope:
        raise ValueError(
            f"the claim's identity names scope {request.identity.scope!r}, not {scope!r}"
        )


def _require_outage(outage: object) -> Outage:
    if outage is None:
        return Outage()
    if not isinstance(outage, Outage):
        raise TypeError(f"outage must be an Outage, got {type(outage).__name__}")
    return outage


def _require_scope_name(name: object) -> None:
    if not isinstance(name, str):
        raise TypeError(f"a scope name must be a string, got {type(name).__name__}")
    if not name:
        raise ValueError("a scope name must not be empty")


class RedisScope(ABC):
    """One shared limit: its claims held here and the signal its waiters await."""

    def __init__(self, name: str, provider: "RedisProvider[Any]") -> None:
        self._name = name
        self._source = provider
        self.ledger = Ledger()
        self._denials: dict[str, DeniedClaim] = {}
        # Replaced on every change, so a waiter keeps the one it was created with.
        self._changed = asyncio.Event()

    @property
    def name(self) -> str:
        """The name that identifies the shared limit."""
        return self._name

    @property
    @abstractmethod
    def capabilities(self) -> frozenset[Capability]:
        """What this scope always guarantees."""

    @abstractmethod
    async def claim(self, request: SynchronizationClaim, /) -> ClaimDecision:
        """Check the limit and commit in one step; idempotent by claim id."""

    @abstractmethod
    async def release(self, claim: GrantedClaim, /) -> None:
        """Give a claim back; releasing an unknown claim does nothing."""

    def status(self) -> ScopeStatus:
        """The coordination mode, Redis health and last known membership."""
        return self._source.status()

    def wait_changed(self) -> "CoroutineType[Any, Any, None]":
        """Return after a release, a change of share or of health, or the close."""
        # Not `async def`: the signal must be read at the call, or a release between
        # the call and the first step of the coroutine would be lost.
        self._source.first_use()
        return self._wait(self._changed)  # type: ignore[return-value]  # mypy says Coroutine

    def hold(self, claim_id: str, held: Held) -> None:
        """Count a claim as held here."""
        self.ledger.add(claim_id, held)
        self.retain()

    def drop(self, claim_id: str) -> Held | None:
        """Stop counting a claim, if it was counted."""
        held = self.ledger.pop(claim_id)
        self.retain()
        return held

    def is_busy(self) -> bool:
        """Whether forgetting this scope would lose something."""
        return len(self.ledger) > 0

    def retain(self) -> None:
        self._source.retain(self, self.is_busy())

    def denial(self, claim_id: str) -> DeniedClaim | None:
        """The answer this identity was already given, if it was a denial."""
        return self._denials.get(claim_id)

    def deny(self, claim_id: str, answer: DeniedClaim) -> DeniedClaim:
        self._denials[claim_id] = answer
        if len(self._denials) > _REMEMBERED_DENIALS:
            del self._denials[next(iter(self._denials))]
        return answer

    def forget_denial(self, claim_id: str) -> bool:
        return self._denials.pop(claim_id, None) is not None

    def signal(self) -> None:
        changed, self._changed = self._changed, asyncio.Event()
        changed.set()

    async def _wait(self, changed: asyncio.Event) -> None:
        if self._source.is_closed:
            await asyncio.sleep(0)
            return
        await changed.wait()


S = TypeVar("S", bound=RedisScope)


class RedisProvider(Resource, Generic[S]):
    """A synchronizer over the membership of one `RedisHealthcheck`."""

    _mode: Mode

    def __init__(
        self,
        *,
        kind: str,
        healthcheck: RedisHealthcheck,
        outage: Outage | None,
        clock: Clock | None,
    ) -> None:
        membership = membership_of(healthcheck)
        super().__init__(kind=kind, clock=membership.clock if clock is None else clock)
        self.outage = _require_outage(outage)
        self.membership = membership
        self._healthcheck = healthcheck
        # A scope is kept while somebody holds it or it is busy, and forgotten
        # otherwise, so that per-tenant names do not pile up.
        self._scopes: weakref.WeakValueDictionary[str, S] = weakref.WeakValueDictionary()
        self._busy: set[RedisScope] = set()
        self._forwarding = healthcheck.subscribe(self._forward)
        self._leave = membership.join(self)

    def scope(self, name: str) -> SynchronizationScope:
        """The scope of this name: one name is one shared limit."""
        if self.is_closed:
            raise ControllerClosedError(source=self.name)
        _require_scope_name(name)
        scope = self._scopes.get(name)
        if scope is None:
            scope = self._scopes[name] = self._new_scope(name)
        return scope

    def announce(self, event: Callable[[str, float], LimitfulEvent]) -> None:
        """Emit what `event` builds from this provider's name and the time."""
        if self._hub.has_listeners:
            self._hub.emit(event(self.name, self._clock.now()))

    def now(self) -> float:
        return self._clock.now()

    def snapshot(self) -> ProviderSnapshot:
        """Status and the names of the scopes in use."""
        status = self.status()
        return ProviderSnapshot(
            status.mode, status.state, status.live_instances, tuple(sorted(list(self._scopes)))
        )

    def status(self) -> ScopeStatus:
        return ScopeStatus(self._mode, self.membership.health, self.live_instances())

    @property
    def is_closed(self) -> bool:
        return self._state != "running"

    def scopes_in_use(self) -> list[S]:
        return list(self._scopes.values())

    def retain(self, scope: RedisScope, busy: bool) -> None:
        if busy:
            self._busy.add(scope)
        else:
            self._busy.discard(scope)

    def require_loop(self) -> None:
        """Bind the loop, which must be the healthcheck's too."""
        self._bind_loop()
        bind_loop_of(self._healthcheck)

    def require_open(self) -> None:
        """Bind the loop, and refuse a claim once closed."""
        self.require_loop()
        if self.is_closed:
            raise ControllerClosedError(source=self.name)

    def first_use(self) -> None:
        """Start the background work, once."""
        self.require_loop()
        if not self.is_closed:
            self.membership.start()

    def health_changed(self) -> None:
        self._signal_all()

    async def maintain(self) -> None:
        pass  # only a synchronizer that writes claims has anything to bring in line

    @abstractmethod
    def live_instances(self) -> int:
        """The count the limits are divided by."""

    @abstractmethod
    def _new_scope(self, name: str) -> S:
        """A scope of this provider's kind."""

    def _signal_all(self) -> None:
        for scope in self.scopes_in_use():
            scope.signal()

    def _forward(self, event: LimitfulEvent) -> None:
        coordination = (SynchronizationDegraded, SynchronizationRecovered, PeerEvicted)
        if isinstance(event, coordination) and self._hub.has_listeners:
            self._hub.emit(replace(event, source=self.name))

    def _begin_close(self, mode: CloseMode) -> None:
        self._signal_all()

    def _escalate_close(self) -> None:
        pass  # closing gives claims back at once in both modes

    def _detach(self) -> None:
        self._leave()
        self._forwarding()
