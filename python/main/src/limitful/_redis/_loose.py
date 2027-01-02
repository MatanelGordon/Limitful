"""`LooseRedisSynchronization`: limits divided by a sampled count, no call per item."""

import asyncio
from datetime import timedelta

from .._options import context_without_job
from .._synchronization import (
    LOOSE_CAPABILITIES,
    Capability,
    ClaimDecision,
    DeniedClaim,
    GrantedClaim,
    SynchronizationClaim,
)
from .._time import Clock, duration_seconds
from ._healthcheck import RedisHealthcheck
from ._provider import Mode, RedisProvider, RedisScope, refuse_wrong_claim
from ._shares import Held, Outage, degraded_share, split


class _LooseScope(RedisScope):
    def __init__(self, name: str, provider: "LooseRedisSynchronization") -> None:
        super().__init__(name, provider)
        self._provider = provider

    @property
    def capabilities(self) -> frozenset[Capability]:
        return LOOSE_CAPABILITIES

    def local_share(self, limit: int) -> int:
        """This instance's part of `limit`: the parts add up to it, so some may be zero."""
        return self._provider.share(limit)

    def is_ready(self) -> bool:
        """Whether the first heartbeat has been answered or given up on."""
        return self._provider.membership.is_ready

    async def ready(self) -> None:
        """Wait for the first heartbeat, no longer than `backend_timeout`."""
        await self._provider.first_sample()

    async def claim(self, request: SynchronizationClaim, /) -> ClaimDecision:
        """Answer in memory against this instance's share."""
        provider = self._provider
        provider.require_open()
        refuse_wrong_claim(request, self.name, "LooseRedisSynchronization")
        await provider.first_sample()
        provider.require_open()
        claim_id = request.identity.claim_id
        if claim_id not in self.ledger:
            denied = self.denial(claim_id)
            if denied is not None:
                return denied
            if not self.ledger.fits(request, provider.share):
                return self.deny(claim_id, DeniedClaim(retry="when-signalled"))
            self.hold(claim_id, Held(request.group, request.cost))
        return GrantedClaim(identity=request.identity)

    async def release(self, claim: GrantedClaim, /) -> None:
        """Give a claim back; releasing an unknown claim does nothing."""
        self._provider.require_loop()
        self.forget_denial(claim.identity.claim_id)
        if self.drop(claim.identity.claim_id) is not None:
            self.signal()


class LooseRedisSynchronization(RedisProvider[_LooseScope]):
    """The loose synchronizer: each instance enforces its share of a limit in memory.

    The live count is taken from the borrowed `healthcheck` every `resample_every`,
    so totals may exceed a limit until the next sample after instances join.
    """

    _mode: Mode = "loose"

    def __init__(
        self,
        *,
        healthcheck: RedisHealthcheck,
        resample_every: float | timedelta = 60.0,
        backend_timeout: float | timedelta = 0.5,
        outage: Outage | None = None,
        clock: Clock | None = None,
    ) -> None:
        every = duration_seconds(resample_every, "resample_every")
        # The only wait on the backend here: the first claim, for the first heartbeat.
        timeout = duration_seconds(backend_timeout, "backend_timeout")
        super().__init__(
            kind="loose-redis-synchronization", healthcheck=healthcheck, outage=outage, clock=clock
        )
        self._every = every
        self._timeout = timeout
        # (live instances, own rank) the shares are computed from while healthy.
        self._sample: tuple[int, int] | None = None
        # A claim was answered before any count was known.
        self._answered_blind = False
        self._sampler: asyncio.Task[None] | None = None

    def live_instances(self) -> int:
        instances, _ = self._in_force()
        return instances or 1

    def share(self, limit: int) -> int:
        instances, rank = self._in_force()
        self._answered_blind |= instances is None
        if instances is not None and self.membership.health == "healthy":
            return split(limit, instances, rank)
        return degraded_share(limit, instances, rank, self.outage.startup_local_share)

    def first_use(self) -> None:
        super().first_use()
        if self._sampler is None and not self.is_closed:
            self._sampler = asyncio.get_running_loop().create_task(
                self._keep_sampling(), context=context_without_job()
            )

    async def first_sample(self) -> None:
        """Wait for the first heartbeat, no longer than `backend_timeout`."""
        self.first_use()
        if self.membership.is_ready:
            if self._sample is None:
                self._resample()
            return
        loop = asyncio.get_running_loop()
        ready = loop.create_task(self.membership.ready())
        timer = loop.create_task(self._clock.sleep_until(self._clock.now() + self._timeout))
        try:
            await asyncio.wait((ready, timer), return_when=asyncio.FIRST_COMPLETED)
        finally:
            ready.cancel()
            timer.cancel()

    def health_changed(self) -> None:
        # After an outage the count from before it is not worth keeping until the
        # next resample.
        self._resample()
        self._signal_all()

    def _in_force(self) -> tuple[int | None, int]:
        instances, rank = self.membership.view()
        if self._sample is None:
            return instances, rank
        if self.membership.health == "healthy":
            return self._sample
        # Blind: the larger of the counts known, so that the share cannot grow.
        sampled, sampled_rank = self._sample
        return max(sampled, instances or sampled), sampled_rank

    def _resample(self) -> None:
        """Adopt the healthcheck's count if Redis is healthy; signal if shares changed."""
        instances, rank = self.membership.view()
        if self.membership.health != "healthy" or instances is None:
            return
        previous, self._sample = self._sample, (instances, rank)
        changed = self._answered_blind if previous is None else previous != self._sample
        self._answered_blind = False
        if changed:
            self._signal_all()

    async def _keep_sampling(self) -> None:
        await self.membership.ready()
        while True:
            self._resample()
            await self._clock.sleep_until(self._clock.now() + self._every)

    def _new_scope(self, name: str) -> _LooseScope:
        return _LooseScope(name, self)

    async def _on_enter(self) -> None:
        self.first_use()
        await self.membership.ready()

    async def _wait_closed(self) -> None:
        try:
            if self._sampler is not None:
                self._sampler.cancel()
                await asyncio.wait((self._sampler,))
        finally:
            for scope in self.scopes_in_use():
                scope.ledger.clear()
                scope.retain()
            self._detach()
