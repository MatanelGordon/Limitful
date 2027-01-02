"""A scope a test can script: its answers, failures, membership and change signal."""

import asyncio
from types import CoroutineType
from typing import Any, Literal

from limitful import (
    Capability,
    ClaimDecision,
    DeniedClaim,
    GrantedClaim,
    ScopeStatus,
    SynchronizationClaim,
)
from limitful._synchronization import (
    LOOSE_CAPABILITIES,
    RATE_CAPABILITIES,
    THROUGHPUT_CAPABILITIES,
)


class FakeScope:
    """Grants everything until told otherwise, and records every call."""

    def __init__(
        self,
        *,
        mode: Literal["local", "accurate", "loose"] = "accurate",
        capabilities: frozenset[Capability] | None = None,
        live: int = 1,
    ) -> None:
        self.name = "fake"
        if capabilities is None:
            capabilities = (
                LOOSE_CAPABILITIES
                if mode == "loose"
                else RATE_CAPABILITIES | THROUGHPUT_CAPABILITIES
            )
        self.capabilities = capabilities
        self.mode: Literal["local", "accurate", "loose"] = mode
        self.state: Literal["healthy", "degraded", "recovering"] = "healthy"
        self.live = live
        self.claims: list[SynchronizationClaim] = []
        self.released: list[str] = []
        self.waits = 0
        # Scripted answers, first come first served; then every claim is granted.
        self.answers: list[DeniedClaim | Exception] = []
        self.error: Exception | None = None  # every claim raises it while set
        self.hold: asyncio.Event | None = None  # claims stay in flight until set
        self._changed = asyncio.Event()

    async def claim(self, request: SynchronizationClaim, /) -> ClaimDecision:
        self.claims.append(request)
        if self.hold is not None:
            await self.hold.wait()
        if self.error is not None:
            raise self.error
        if self.answers:
            answer = self.answers.pop(0)
            if isinstance(answer, Exception):
                raise answer
            return answer
        return GrantedClaim(identity=request.identity)

    async def release(self, claim: GrantedClaim, /) -> None:
        self.released.append(claim.identity.claim_id)

    def wait_changed(self) -> "CoroutineType[Any, Any, None]":
        self.waits += 1
        return self._wait(self._changed)  # type: ignore[return-value]  # mypy says Coroutine

    async def _wait(self, changed: asyncio.Event) -> None:
        await changed.wait()

    def signal(self) -> None:
        changed, self._changed = self._changed, asyncio.Event()
        changed.set()

    def status(self) -> ScopeStatus:
        return ScopeStatus(self.mode, self.state, self.live)

    def claimed(self) -> list[str]:
        return [claim.identity.claim_id for claim in self.claims]
