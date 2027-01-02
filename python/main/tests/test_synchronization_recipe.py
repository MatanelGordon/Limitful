"""A provider written by a user, as the page shows it, against the contract."""

import asyncio

import _synchronization_httpx as httpx
import pytest
from _synchronization_recipe import CoordinationScope, CoordinationService

from limitful import (
    ClaimIdentity,
    DeniedClaim,
    GrantedClaim,
    SynchronizationClaim,
    SynchronizationDegraded,
    SynchronizationProvider,
    SynchronizationRecovered,
    SynchronizationScope,
)
from limitful._synchronization import RATE_CAPABILITIES, require_capabilities
from limitful.testing import EventRecorder, settle

IDENTITY = ClaimIdentity(
    scope="exports", instance_incarnation="i", controller="c", job_id="j", reservation=0
)
REQUEST = SynchronizationClaim(identity=IDENTITY, limit=10)
CLAIM_URL = f"/scopes/exports/claims/{IDENTITY.claim_id}"


def test_the_recipe_has_the_shape_of_a_provider() -> None:
    # The annotations are the assertion: mypy and pyright check them.
    service = CoordinationService(httpx.AsyncClient())
    provider: SynchronizationProvider = service
    scope: SynchronizationScope = provider.scope("exports")

    require_capabilities(scope, RATE_CAPABILITIES, utility="RateController")
    assert provider.scope("exports") is scope
    assert list(provider.snapshot().scopes) == ["exports"]
    assert scope.status().mode == "accurate"


async def test_a_claim_is_a_put_by_claim_id_carrying_the_limit() -> None:
    http = httpx.AsyncClient()
    scope = CoordinationService(http).scope("exports")

    assert await scope.claim(REQUEST) == GrantedClaim(identity=IDENTITY)

    assert http.requests == [("PUT", CLAIM_URL, {"limit": 10})]


@pytest.mark.parametrize(
    ("headers", "denial"),
    [
        ({}, DeniedClaim(retry="when-signalled")),
        ({"Retry-After": "2"}, DeniedClaim(retry="at", retry_in=2.0)),
    ],
)
async def test_a_full_limit_is_a_denial_that_says_when_to_ask_again(
    headers: dict[str, str], denial: DeniedClaim
) -> None:
    http = httpx.AsyncClient(lambda method, url: httpx.Response(409, headers=headers))
    scope = CoordinationService(http).scope("exports")

    assert await scope.claim(REQUEST) == denial


async def test_a_release_deletes_the_claim_and_wakes_the_waiters() -> None:
    http = httpx.AsyncClient(lambda method, url: httpx.Response(404))  # already gone
    scope = CoordinationService(http).scope("exports")
    waiter = asyncio.create_task(scope.wait_changed())
    await settle()

    await scope.release(GrantedClaim(identity=IDENTITY))
    await settle()

    assert waiter.done()
    assert http.requests == [("DELETE", CLAIM_URL, None)]


async def test_a_release_while_the_denied_claim_was_in_flight_is_not_lost() -> None:
    def full_then_released(method: str, url: str) -> httpx.Response:
        scope.signal()  # another claim is released before this answer arrives
        return httpx.Response(409)

    scope: CoordinationScope = CoordinationService(httpx.AsyncClient(full_then_released)).scope("e")
    assert await scope.claim(REQUEST) == DeniedClaim(retry="when-signalled")

    waiter = asyncio.create_task(scope.wait_changed())
    await settle()

    assert waiter.done()


async def test_a_release_between_a_denial_and_the_wait_is_not_lost() -> None:
    http = httpx.AsyncClient(lambda method, url: httpx.Response(409))
    scope: CoordinationScope = CoordinationService(http).scope("e")
    await scope.claim(REQUEST)
    waiter = asyncio.create_task(scope.wait_changed())

    scope.signal()  # before the waiter has run its first step
    await settle()

    assert waiter.done()


# The provider half of the failure rule: it raises, and reports the change once.
async def test_an_unreachable_service_raises_and_reports_degraded_then_recovered(
    recorder: EventRecorder,
) -> None:
    http = httpx.AsyncClient()
    service = CoordinationService(http)
    scope = service.scope("exports")

    with service.subscribe(recorder):
        http.down = True
        for _ in range(2):
            with pytest.raises(httpx.HTTPError):
                await scope.claim(REQUEST)
        assert scope.status().state == "degraded"
        assert service.snapshot().state == "degraded"
        http.down = False
        await scope.claim(REQUEST)

    assert scope.status().state == "healthy"
    assert [type(event) for event in recorder.events] == [
        SynchronizationDegraded,
        SynchronizationRecovered,
    ]


async def test_the_heartbeat_starts_on_enter_and_leaves_on_exit() -> None:
    http = httpx.AsyncClient(lambda method, url: httpx.Response(body={"live": 3}))
    service = CoordinationService(http)
    scope: CoordinationScope = service.scope("exports")
    waiter = asyncio.create_task(scope.wait_changed())
    await settle()
    assert http.requests == []

    async with service:
        await settle()
        assert service.snapshot().live_instances == 3
        assert waiter.done()  # remote releases are learned on the heartbeat
    await settle()

    assert [method for method, _, _ in http.requests] == ["PUT", "DELETE"]
