"""The lifetime of `InMemorySynchronization`: no early work, close, events, one loop."""

import asyncio
from typing import Any

import pytest

from limitful import (
    ClaimIdentity,
    ControllerClosedError,
    GrantedClaim,
    InMemorySynchronization,
    ScopeStatus,
    StateChanged,
    SynchronizationClaim,
    SynchronizationScope,
)
from limitful.testing import EventRecorder, ManualClock, settle

IDENTITY = ClaimIdentity(
    scope="s", instance_incarnation="i", controller="c", job_id="j", reservation=0
)
REQUEST = SynchronizationClaim(identity=IDENTITY, limit=1)


def test_creating_it_needs_no_loop_and_starts_nothing() -> None:
    provider = InMemorySynchronization()

    provider.scope("s")

    assert provider.name.startswith("in-memory-synchronization-")


async def test_using_it_starts_no_background_work(clock: ManualClock) -> None:
    before = asyncio.all_tasks()

    async with InMemorySynchronization(clock=clock) as provider:
        scope = provider.scope("s")
        await scope.claim(REQUEST)
        await scope.release(GrantedClaim(identity=IDENTITY))

        assert asyncio.all_tasks() == before
        assert clock.pending_timers == 0


@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
async def test_closing_refuses_new_scopes_and_claims(
    mode: Any, loop_errors: list[dict[str, Any]]
) -> None:
    provider = InMemorySynchronization()
    scope = provider.scope("s")

    await provider.aclose(mode=mode)
    await provider.aclose()

    with pytest.raises(ControllerClosedError) as no_scope:
        provider.scope("s")
    assert no_scope.value.source == provider.name
    with pytest.raises(ControllerClosedError) as first:
        await scope.claim(REQUEST)
    with pytest.raises(ControllerClosedError) as second:
        await scope.claim(REQUEST)
    assert first.value is not second.value
    assert first.value.source == provider.name
    assert loop_errors == []


async def test_cancel_pending_may_escalate_a_drain(recorder: EventRecorder) -> None:
    provider = InMemorySynchronization()
    provider.subscribe(recorder)
    draining = asyncio.create_task(provider.aclose())
    await asyncio.sleep(0)

    await provider.aclose(mode="cancel-pending")
    await draining

    moves = [event.current for event in recorder.of_type(StateChanged)]
    assert moves == ["draining", "cancelling", "closed"]


async def test_releasing_after_close_does_nothing() -> None:
    provider = InMemorySynchronization()
    scope = provider.scope("s")
    await scope.claim(REQUEST)

    await provider.aclose()

    await scope.release(GrantedClaim(identity=IDENTITY))


async def test_closing_wakes_whoever_waits_and_later_waits_return_at_once() -> None:
    provider = InMemorySynchronization()
    scope: SynchronizationScope = provider.scope("s")
    await scope.claim(REQUEST)
    waiter = asyncio.create_task(scope.wait_changed())
    await settle()

    await provider.aclose()
    await settle()

    assert waiter.done()
    later = asyncio.create_task(scope.wait_changed())
    await settle()
    assert later.done()


async def test_waiting_on_a_closed_provider_still_yields_to_the_loop() -> None:
    provider = InMemorySynchronization()
    scope = provider.scope("s")
    await provider.aclose()
    waiting = scope.wait_changed()

    waiting.send(None)  # suspends once: a loop around claim and wait cannot spin
    waiting.close()


async def test_a_closed_provider_still_reports_healthy() -> None:
    provider = InMemorySynchronization()
    scope = provider.scope("s")

    await provider.aclose()

    assert scope.status() == ScopeStatus("local", "healthy", 1)
    assert provider.snapshot().state == "healthy"


async def test_leaving_the_block_closes_it(recorder: EventRecorder, clock: ManualClock) -> None:
    async with InMemorySynchronization(clock=clock) as provider:
        provider.subscribe(recorder)
        await clock.advance(2.0)

    moves = [(event.previous, event.current) for event in recorder.of_type(StateChanged)]
    assert moves == [("running", "draining"), ("draining", "closed")]
    assert {(event.source, event.occurred_at) for event in recorder.events} == {
        (provider.name, 2.0)
    }
    with pytest.raises(ControllerClosedError):
        async with provider:
            pass


def test_it_works_on_one_event_loop_only() -> None:
    provider = InMemorySynchronization()
    scope = provider.scope("s")

    async def use() -> None:
        await scope.claim(REQUEST)

    async def give_back() -> None:
        await scope.release(GrantedClaim(identity=IDENTITY))

    asyncio.run(use())

    for operation in (use, give_back):
        with pytest.raises(RuntimeError, match="another event loop"):
            asyncio.run(operation())
