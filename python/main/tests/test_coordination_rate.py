"""`RateController(synchronization=...)`: claim before launch, release once, degraded mode."""

import asyncio
from typing import Any

import pytest

from limitful import (
    ControllerClosedError,
    DeniedClaim,
    InMemorySynchronization,
    JobCancelledError,
    Keep,
    RateController,
    SynchronizationDegraded,
    SynchronizationRecovered,
    TimedOutError,
    adaptive_policy,
)
from limitful.testing import EventRecorder, ManualClock, settle

from _coordination_helpers import FakeScope
from _core_helpers import Bench


async def _spawn(controller: RateController, bench: Bench, *names: str) -> list[asyncio.Task[str]]:
    tasks = [asyncio.create_task(controller.run(bench.job, name)) for name in names]
    await settle()
    return tasks


async def _finish(bench: Bench, *names: str) -> None:
    for name in names:
        bench.gate(name).set()
    await settle()


# -- configuration ------------------------------------------------------------


# SP-003: a missing capability fails construction and names utility and capability.
def test_a_missing_capability_fails_construction() -> None:
    scope = FakeScope()
    scope.capabilities = scope.capabilities - {"leases"}
    with pytest.raises(ValueError, match="RateController requires 'leases'"):
        RateController(1, synchronization=scope)


# SP-020: membership and health are required, of a loose scope too.
def test_membership_and_health_are_required() -> None:
    scope = FakeScope(mode="loose", capabilities=frozenset({"membership"}))
    with pytest.raises(ValueError, match="health-and-degradation"):
        RateController(1, synchronization=scope)


def test_something_that_is_not_a_scope_is_a_type_error() -> None:
    with pytest.raises(TypeError, match="provider.scope"):
        RateController(1, synchronization=object())  # type: ignore[arg-type]  # the point


# SP-001: without a scope the controller is local. SP-028.
# SP-002: only the controller that was given the scope calls it.
async def test_only_the_controller_given_a_scope_calls_it(clock: ManualClock) -> None:
    scope = FakeScope()
    async with (
        RateController(1, synchronization=scope, clock=clock) as shared,
        RateController(1, clock=clock) as local,
    ):
        await local.run(asyncio.sleep, 0)
        assert (scope.claims, scope.waits) == ([], 0)
        assert local.snapshot().synchronization.mode == "local"
        await shared.run(asyncio.sleep, 0)
        await settle()
        assert len(scope.claims) == 1
    assert scope.released == scope.claimed()


# -- claim before launch, release once ------------------------------------------


# SP-027: nothing starts before the scope has granted it.
async def test_a_job_starts_only_after_its_claim_is_granted(clock: ManualClock) -> None:
    scope = FakeScope()
    scope.hold = asyncio.Event()
    bench = Bench()
    async with RateController(3, synchronization=scope, clock=clock) as controller:
        tasks = await _spawn(controller, bench, "a", "b")
        assert bench.started == []
        assert len(scope.claims) == 1  # the head job only
        assert scope.claims[0].limit == 3
        scope.hold.set()
        await settle()
        assert bench.started == ["a", "b"]
        assert scope.released == []
        await _finish(bench, "a", "b")
        await asyncio.gather(*tasks)
    assert sorted(scope.released) == sorted(scope.claimed())


# SP-027: a denied job stays queued and asks again, with a new identity, on the signal.
async def test_a_denied_job_waits_for_the_change_signal(clock: ManualClock) -> None:
    scope = FakeScope()
    scope.answers = [DeniedClaim(retry="when-signalled")]
    bench = Bench()
    async with RateController(1, synchronization=scope, clock=clock) as controller:
        (task,) = await _spawn(controller, bench, "a")
        snapshot = controller.snapshot()
        assert (bench.started, snapshot.queued, snapshot.in_flight) == ([], 1, 0)
        assert len(scope.claims) == 1
        scope.signal()
        await settle()
        assert bench.started == ["a"]
        first, second = scope.claims
        assert first.identity.reservation != second.identity.reservation
        await _finish(bench, "a")
        await task
    assert scope.released == [second.identity.claim_id]


# SP-027: `retry_in` is waited on the controller's clock.
async def test_a_denial_with_a_time_asks_again_at_that_time(clock: ManualClock) -> None:
    scope = FakeScope()
    scope.answers = [DeniedClaim(retry="at", retry_in=5.0)]
    bench = Bench()
    async with RateController(1, synchronization=scope, clock=clock) as controller:
        (task,) = await _spawn(controller, bench, "a")
        await clock.advance(4.999)
        assert bench.started == []
        await clock.advance(0.001)
        await settle()
        assert bench.started == ["a"]
        await _finish(bench, "a")
        await task
    assert clock.pending_timers == 0


# SP-027: the queue bound and the queue-wait timeout still apply to a denied job.
async def test_a_denied_job_still_times_out_in_the_queue(
    clock: ManualClock, loop_errors: list[dict[str, Any]]
) -> None:
    scope = FakeScope()
    scope.answers = [DeniedClaim(retry="when-signalled")]
    bench = Bench()
    async with RateController(
        1, synchronization=scope, queue_wait_timeout=10.0, clock=clock
    ) as controller:
        (task,) = await _spawn(controller, bench, "a")
        await clock.advance(10.0)
        await settle()
        with pytest.raises(TimedOutError) as raised:
            await task
        assert raised.value.stage == "queue-wait"
        assert controller.snapshot().queued == 0
        # The next job is not held up by the one that left.
        scope.signal()
        (second,) = await _spawn(controller, bench, "b")
        assert bench.started == ["b"]
        await _finish(bench, "b")
        await second
    assert scope.released == scope.claimed()[1:]
    assert loop_errors == []


@pytest.mark.parametrize("how", ["cancel", "timeout"])
async def test_a_job_withdrawn_while_its_claim_is_in_flight_releases_the_grant(
    clock: ManualClock, how: str
) -> None:
    scope = FakeScope()
    scope.hold = asyncio.Event()
    bench = Bench()
    async with RateController(
        1, synchronization=scope, queue_wait_timeout=10.0, clock=clock
    ) as controller:
        (task,) = await _spawn(controller, bench, "a")
        if how == "cancel":
            task.cancel()
        else:
            await clock.advance(10.0)
        await asyncio.wait((task,))
        assert scope.released == []  # never before the claim has answered
        scope.hold.set()
        await settle()
        assert bench.started == []
        assert scope.released == scope.claimed()
        assert controller.snapshot().in_flight == 0
    assert task.cancelled() == (how == "cancel")


async def test_cancelling_a_denied_job_leaves_nothing_behind(clock: ManualClock) -> None:
    scope = FakeScope()
    scope.answers = [DeniedClaim(retry="at", retry_in=5.0)]
    bench = Bench()
    async with RateController(1, synchronization=scope, clock=clock) as controller:
        (task,) = await _spawn(controller, bench, "a")
        task.cancel()
        await asyncio.wait((task,))
        assert controller.snapshot().queued == 0
    assert (scope.released, clock.pending_timers) == ([], 0)


@pytest.mark.parametrize("ending", ["failure", "caller", "execution-timeout"])
async def test_a_claim_is_released_once_when_the_work_has_ended(
    clock: ManualClock, ending: str
) -> None:
    scope = FakeScope()
    unwound = asyncio.Event()

    async def work() -> None:
        try:
            if ending == "failure":
                raise KeyError("x")
            await asyncio.Event().wait()
        except asyncio.CancelledError:
            await unwound.wait()
            raise

    async with RateController(
        1, synchronization=scope, execution_timeout=10.0, clock=clock
    ) as controller:
        task = asyncio.create_task(controller.run(work))
        await settle()
        if ending != "failure":
            if ending == "caller":
                task.cancel()
            else:
                await clock.advance(10.0)
            await asyncio.wait((task,))
            await settle()
            assert scope.released == []  # the work is still unwinding
            unwound.set()
        await asyncio.wait((task,))
        await settle()
        assert scope.released == scope.claimed()
        assert len(scope.released) == 1


async def test_slot_claims_and_releases(clock: ManualClock) -> None:
    scope = FakeScope()
    async with RateController(1, synchronization=scope, clock=clock) as controller:
        async with controller.slot():
            assert (len(scope.claims), scope.released) == (1, [])
        await settle()
        assert scope.released == scope.claimed()


# SP-029: two controllers on one scope never have more than N in flight, and both progress.
async def test_two_controllers_share_one_limit_and_both_progress(clock: ManualClock) -> None:
    running, peak, order = 0, 0, list[str]()

    async def work(name: str) -> None:
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        order.append(name)
        await asyncio.sleep(0)
        running -= 1

    async with InMemorySynchronization(clock=clock) as shared:
        scope = shared.scope("gpu")
        async with (
            RateController(1, synchronization=scope, clock=clock) as first,
            RateController(1, synchronization=scope, clock=clock) as second,
        ):
            await asyncio.gather(
                *(first.run(work, "a") for _ in range(6)),
                *(second.run(work, "b") for _ in range(6)),
            )
    assert (peak, len(order)) == (1, 12)
    assert "b" in order[:4] and "a" in order[-4:]


# SP-029: with room for two, the peak across both is two.
async def test_the_shared_peak_is_the_limit(clock: ManualClock) -> None:
    bench = Bench()
    async with InMemorySynchronization(clock=clock) as shared:
        scope = shared.scope("gpu")
        async with (
            RateController(2, synchronization=scope, clock=clock) as first,
            RateController(2, synchronization=scope, clock=clock) as second,
        ):
            tasks = await _spawn(first, bench, "a", "b", "c")
            tasks += await _spawn(second, bench, "d", "e")
            assert bench.peak == 2
            await _finish(bench, "a", "b", "c", "d", "e")
            await asyncio.gather(*tasks)
    assert (bench.peak, len(bench.ended)) == (2, 5)


# -- outage -------------------------------------------------------------------


# SP-018: a raising claim does not stop the application; it runs on its share.
# SP-011: the snapshot says degraded and gives the share.
async def test_a_failing_backend_leaves_a_finite_local_share(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    scope = FakeScope(live=2)
    scope.error = ConnectionError("down")
    bench = Bench()
    async with RateController(4, synchronization=scope, clock=clock) as controller:
        controller.subscribe(recorder)
        tasks = await _spawn(controller, bench, "a", "b", "c")
        assert (bench.started, bench.peak) == (["a", "b"], 2)
        status = controller.snapshot().synchronization
        assert (status.state, status.local_share, status.live_instances) == ("degraded", 2, 2)
        (degraded,) = [e for e in recorder.events if isinstance(e, SynchronizationDegraded)]
        assert (degraded.scope, degraded.live_instances) == ("fake", 2)
        await _finish(bench, "a")
        assert bench.started == ["a", "b", "c"]
        assert bench.peak == 2
        await _finish(bench, "b", "c")
        await asyncio.gather(*tasks)
    assert clock.pending_timers == 0


async def test_more_instances_than_the_limit_still_leaves_one(clock: ManualClock) -> None:
    scope = FakeScope(live=50)
    scope.error = ConnectionError("down")
    async with RateController(4, synchronization=scope, clock=clock) as controller:
        await controller.run(asyncio.sleep, 0)
        assert controller.snapshot().synchronization.local_share == 1


# SP-034: a timed-out claim proceeds locally and is reconciled once, after recovery.
async def test_an_uncertain_claim_is_released_once_after_recovery(
    clock: ManualClock, recorder: EventRecorder
) -> None:
    scope = FakeScope()
    scope.answers = [TimeoutError()]
    scope.state = "degraded"
    bench = Bench()
    async with RateController(2, synchronization=scope, clock=clock) as controller:
        controller.subscribe(recorder)
        (first,) = await _spawn(controller, bench, "a")
        assert bench.started == ["a"]
        uncertain = scope.claimed()[0]
        await _finish(bench, "a")
        await first
        assert scope.released == []  # not while the backend is unwell
        scope.state = "healthy"
        (second,) = await _spawn(controller, bench, "b")
        assert scope.released == [uncertain]
        await _finish(bench, "b")
        await second
        assert any(isinstance(e, SynchronizationRecovered) for e in recorder.events)
    assert scope.released == scope.claimed()


# -- a closed or miswired provider ----------------------------------------------


async def test_a_closed_provider_fails_the_job(clock: ManualClock) -> None:
    shared = InMemorySynchronization(clock=clock)
    async with RateController(1, synchronization=shared.scope("x"), clock=clock) as controller:
        await shared.aclose()
        bench = Bench()
        with pytest.raises(ControllerClosedError):
            await controller.run(bench.job, "a")
        with pytest.raises(ControllerClosedError):
            await controller.run(bench.job, "b")
        assert bench.started == []
        assert controller.snapshot().totals.failed == 2


async def test_a_value_error_from_claim_fails_the_job(clock: ManualClock) -> None:
    scope = FakeScope()
    scope.answers = [ValueError("wiring")]
    async with RateController(1, synchronization=scope, clock=clock) as controller:
        with pytest.raises(ValueError, match="wiring"):
            await controller.run(asyncio.sleep, 0)
        await controller.run(asyncio.sleep, 0)


# -- shutdown -----------------------------------------------------------------


# LC-007: `aclose` releases every claim before it completes, and leaves the provider open.
@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
async def test_aclose_releases_claims_and_keeps_the_provider(clock: ManualClock, mode: str) -> None:
    async with InMemorySynchronization(clock=clock) as shared:
        scope = shared.scope("x")
        bench = Bench()
        controller = RateController(1, synchronization=scope, clock=clock)
        tasks = await _spawn(controller, bench, "a", "b")
        closing = asyncio.create_task(
            controller.aclose(mode="drain" if mode == "drain" else "cancel-pending")
        )
        await settle()
        bench.gate("a").set()
        bench.gate("b").set()
        await closing
        outcomes = await asyncio.gather(*tasks, return_exceptions=True)
        if mode == "cancel-pending":
            assert all(isinstance(one, JobCancelledError) for one in outcomes)
        async with RateController(1, synchronization=scope, clock=clock) as other:
            await other.run(asyncio.sleep, 0)  # the slot is free again
    assert clock.pending_timers == 0


# LC-007: a claim still in flight is waited for and released before `aclose` returns.
async def test_aclose_waits_for_a_claim_in_flight(clock: ManualClock) -> None:
    scope = FakeScope()
    scope.hold = asyncio.Event()
    controller = RateController(1, synchronization=scope, clock=clock)
    task = asyncio.create_task(controller.run(asyncio.sleep, 0))
    await settle()
    closing = asyncio.create_task(controller.aclose(mode="cancel-pending"))
    await settle()
    assert not closing.done()
    scope.hold.set()
    await closing
    assert scope.released == scope.claimed()
    with pytest.raises(JobCancelledError):
        await task


# -- with adaptive ------------------------------------------------------------


async def test_adaptive_moves_the_local_limit_and_claims_keep_the_ceiling(
    clock: ManualClock,
) -> None:
    scope = FakeScope()
    bench = Bench()
    async with RateController(
        8,
        synchronization=scope,
        adaptive=adaptive_policy(
            lambda state, sample: (state, Keep("steady")), initial=None, nominal=2
        ),
        clock=clock,
    ) as controller:
        tasks = await _spawn(controller, bench, "a", "b", "c")
        assert bench.peak == 2
        assert {claim.limit for claim in scope.claims} == {8}
        await _finish(bench, "a", "b", "c")
        await asyncio.gather(*tasks)
