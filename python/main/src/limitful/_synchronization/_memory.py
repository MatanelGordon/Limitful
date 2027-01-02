"""`InMemorySynchronization`: limits shared by the controllers of one process.

Nothing here awaits between a check and its commit, so on one event loop a
claim is atomic and a cancellation cannot leave half of one behind.
"""

import asyncio
import weakref
from collections.abc import Callable
from types import CoroutineType
from typing import Any

from .._errors import ControllerClosedError, describe
from .._resource import CloseMode, Resource
from .._time import Clock
from ._capabilities import GROUPED_CAPABILITIES, RATE_CAPABILITIES
from ._types import (
    Capability,
    ClaimDecision,
    DeniedClaim,
    GrantedClaim,
    ProviderSnapshot,
    ScopeStatus,
    SynchronizationClaim,
    SynchronizationScope,
)

# No throughput capability yet: rate reservations are not built here, and declaring
# them would let two controllers each run the full rate.
_CAPABILITIES: frozenset[Capability] = RATE_CAPABILITIES | GROUPED_CAPABILITIES


def _require_scope_name(name: object) -> str:
    if not isinstance(name, str):
        raise TypeError(f"a scope name must be a string, got {type(name).__name__}")
    if not name:
        raise ValueError("a scope name must not be empty")
    return name


class _MemoryScope:
    """One shared limit: the set of held claim ids, and the totals derived from it."""

    def __init__(
        self, name: str, enter: Callable[[], str | None], busy: "dict[str, _MemoryScope]"
    ) -> None:
        self._name = name
        # Binds the loop; returns the provider's name once it is closed.
        self._enter = enter
        # The provider's strong references: a scope with claims must not be forgotten.
        self._busy = busy
        self._held: dict[str, tuple[str | None, int]] = {}  # claim id -> group, cost
        self._total = 0
        self._groups: dict[str, int] = {}
        # Replaced on every change, so a waiter keeps the one it was created with.
        self._changed = asyncio.Event()

    @property
    def name(self) -> str:
        return self._name

    @property
    def capabilities(self) -> frozenset[Capability]:
        return _CAPABILITIES

    async def claim(self, request: SynchronizationClaim, /) -> ClaimDecision:
        closed_by = self._enter()
        if closed_by is not None:
            raise ControllerClosedError(source=closed_by)
        if request.rate is not None:
            # Neither a grant nor a denial would be true: one ignores the rate, the
            # other would keep the job queued for ever.
            raise ValueError(
                f"scope {describe(self._name)} cannot grant a rate claim: InMemorySynchronization "
                "does not yet declare 'atomic-throughput-reservation'"
            )
        if request.identity.scope != self._name:
            raise ValueError(
                "the claim's identity names scope "
                f"{describe(request.identity.scope)}, not {describe(self._name)}"
            )
        claim_id = request.identity.claim_id
        if claim_id not in self._held:
            if not self._fits(request):
                return DeniedClaim(retry="when-signalled")
            self._held[claim_id] = (request.group, request.cost)
            self._add(request.group, request.cost)
            self._busy[self._name] = self
        return GrantedClaim(identity=request.identity)

    async def release(self, claim: GrantedClaim, /) -> None:
        self._enter()
        held = self._held.pop(claim.identity.claim_id, None)
        if held is None:
            return
        group, cost = held
        self._add(group, -cost)
        if not self._held:
            self._busy.pop(self._name, None)
        self._signal()

    def wait_changed(self) -> "CoroutineType[Any, Any, None]":
        # Not `async def`: the event must be read at the call, or a release between
        # the call and the first step of the coroutine would be lost.
        return self._wait(self._changed)  # type: ignore[return-value]  # mypy says Coroutine

    def status(self) -> ScopeStatus:
        return ScopeStatus("local", "healthy", 1)

    def clear(self) -> None:
        self._held.clear()
        self._groups.clear()
        self._total = 0
        self._busy.pop(self._name, None)
        self._signal()

    async def _wait(self, changed: asyncio.Event) -> None:
        if self._enter() is not None:
            await asyncio.sleep(0)
            return
        await changed.wait()

    def _fits(self, request: SynchronizationClaim) -> bool:
        ceiling = request.global_limit
        if ceiling is not None and self._total + request.cost > ceiling:
            return False
        used = self._total if request.group is None else self._groups.get(request.group, 0)
        return used + request.cost <= request.limit

    def _add(self, group: str | None, cost: int) -> None:
        self._total += cost
        if group is None:
            return
        used = self._groups.get(group, 0) + cost
        if used:
            self._groups[group] = used
        else:
            del self._groups[group]

    def _signal(self) -> None:
        changed, self._changed = self._changed, asyncio.Event()
        changed.set()


class InMemorySynchronization(Resource):
    """Shares limits between the controllers of one process, through named scopes.

    It enforces concurrency and grouped limits. It does not yet grant rate
    claims, so a `ThroughputController` rejects its scopes.

    A scope is kept while somebody holds it or it has claims, and forgotten
    otherwise, so per-tenant names do not pile up. After `aclose`, `status()` and
    `snapshot()` still say healthy: a closed in-memory provider has nothing to be
    unhealthy about.
    """

    def __init__(self, *, clock: Clock | None = None) -> None:
        super().__init__(kind="in-memory-synchronization", clock=clock)
        # Every scope somebody can still reach, and strongly those with claims.
        self._scopes: weakref.WeakValueDictionary[str, _MemoryScope] = weakref.WeakValueDictionary()
        self._busy: dict[str, _MemoryScope] = {}

    def scope(self, name: str) -> SynchronizationScope:
        """The scope of this name: one name is one shared limit."""
        if self._state != "running":
            raise ControllerClosedError(source=self.name)
        checked = _require_scope_name(name)
        scope = self._scopes.get(checked)
        if scope is None:
            scope = _MemoryScope(checked, self._enter_scope, self._busy)
            self._scopes[checked] = scope
        return scope

    def snapshot(self) -> ProviderSnapshot:
        """The status and the names of the scopes in use."""
        return ProviderSnapshot("local", "healthy", 1, tuple(sorted(self._scopes)))

    def _enter_scope(self) -> str | None:
        self._bind_loop()
        return None if self._state == "running" else self.name

    def _begin_close(self, mode: CloseMode) -> None:
        # A clean shutdown removes this instance's claims, in both modes.
        for scope in list(self._scopes.values()):
            scope.clear()

    def _escalate_close(self) -> None:
        pass  # there is nothing left to cancel after `_begin_close`

    async def _wait_closed(self) -> None:
        pass
