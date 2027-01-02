"""Claims that a scope could not answer for are given back, and do not pile up."""

import asyncio

from _coordination_helpers import FakeScope
from _core_helpers import Bench

from limitful import (
    GrantedClaim,
    InMemorySynchronization,
    LimitfulEvent,
    RateController,
    SynchronizationRecovered,
)
from limitful.testing import ManualClock, settle


async def _noop() -> None:
    return None


class FailsOneRelease:
    """A scope whose first release raises and releases nothing."""

    def __init__(self, inner: object) -> None:
        self.inner = inner
        self.failures = 1

    def __getattr__(self, name: str) -> object:
        return getattr(self.inner, name)

    async def release(self, claim: GrantedClaim) -> None:
        if self.failures:
            self.failures -= 1
            raise ConnectionError("blip")
        await self.inner.release(claim)  # type: ignore[attr-defined]


# SP-034: a failed release is sent again while the controller is idle.
async def test_an_idle_controller_sends_a_failed_release_again(clock: ManualClock) -> None:
    async with InMemorySynchronization(clock=clock) as shared:
        scope = shared.scope("gpu")
        flaky = FailsOneRelease(scope)
        async with (
            RateController(1, synchronization=flaky, clock=clock) as first,  # type: ignore[arg-type]
            RateController(1, synchronization=scope, clock=clock) as second,
        ):
            await first.run(_noop)
            await settle()
            waiting = asyncio.create_task(second.run(_noop))
            await clock.advance(1.0)
            served = waiting.done()
            waiting.cancel()  # a failed assertion must not leave a drain that never ends
            await asyncio.gather(waiting, return_exceptions=True)
    assert served
    assert clock.pending_timers == 0


# SP-034: an unanswered claim is reconciled after recovery, with no new job to prompt it.
async def test_an_unanswered_claim_is_released_after_recovery_while_idle(
    clock: ManualClock,
) -> None:
    scope = FakeScope()
    scope.answers = [TimeoutError()]
    bench = Bench()
    async with RateController(2, synchronization=scope, clock=clock) as controller:
        scope.state = "degraded"
        task = asyncio.create_task(controller.run(bench.job, "a"))
        await settle()
        scope.signal()  # the change of health, which uses up the watcher
        await settle()
        bench.gate("a").set()
        await task
        await clock.advance(30.0)
        assert scope.released == []  # never while degraded
        scope.state = "healthy"
        await clock.advance(60.0)
        assert scope.released == scope.claimed()
    assert clock.pending_timers == 0


async def test_unanswered_claims_are_kept_and_resent_within_bounds(clock: ManualClock) -> None:
    scope = FakeScope()
    scope.error = ConnectionError("down")
    scope.state = "degraded"
    out, peak, sent = 0, 0, 0

    async def release(claim: GrantedClaim) -> None:
        nonlocal out, peak, sent
        out += 1
        sent += 1
        peak = max(peak, out)
        await asyncio.sleep(0)
        out -= 1

    scope.release = release  # type: ignore[method-assign]
    async with RateController(4, synchronization=scope, clock=clock) as controller:
        for _ in range(500):
            await controller.run(_noop)
        scope.error, scope.state = None, "healthy"
        await clock.advance(60.0)
        await settle()
    assert sent == 100  # the newest; leases end the rest
    assert peak <= 8
    assert clock.pending_timers == 0


# SP-019: a backend that took the parked claims back is no longer degraded.
async def test_resent_claims_end_the_degradation_of_an_idle_controller(
    clock: ManualClock,
) -> None:
    scope = FakeScope()
    scope.answers = [TimeoutError()]
    events: list[LimitfulEvent] = []
    async with RateController(1, synchronization=scope, clock=clock) as controller:
        controller.subscribe(events.append)
        await controller.run(_noop)
        assert controller.snapshot().synchronization.state == "degraded"
        await clock.advance(1.0)
        assert scope.released == scope.claimed()
        assert controller.snapshot().synchronization.state == "healthy"
    assert [type(e) for e in events if isinstance(e, SynchronizationRecovered)] == [
        SynchronizationRecovered
    ]
