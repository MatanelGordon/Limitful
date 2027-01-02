"""A provider written by a user, as the page shows it, against the contract."""

import asyncio
from typing import Any
from urllib.parse import quote

import _synchronization_httpx as httpx
import pytest
from _synchronization_recipe import CoordinationScope, CoordinationService

from limitful import (
    ClaimIdentity,
    DeniedClaim,
    GrantedClaim,
    LimitfulEvent,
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
CLAIM_URL = f"/scopes/exports/claims/{quote(IDENTITY.claim_id, safe='')}"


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
    waiter = asyncio.create_task(scope.wait_changed())
    await asyncio.sleep(0)  # the controller's rule: the waiter has its turn first

    assert await scope.claim(REQUEST) == DeniedClaim(retry="when-signalled")
    await settle()

    assert waiter.done()


async def test_a_later_denial_does_not_hide_an_earlier_release() -> None:
    http = httpx.AsyncClient(lambda method, url: httpx.Response(409))
    scope: CoordinationScope = CoordinationService(http).scope("e")
    first = asyncio.create_task(scope.wait_changed())
    await asyncio.sleep(0)
    await scope.claim(REQUEST)

    scope.signal()
    await scope.claim(REQUEST)  # somebody else is denied after the release
    await settle()

    assert first.done()


async def test_url_characters_in_names_cannot_merge_two_claims() -> None:
    http = httpx.AsyncClient()
    service = CoordinationService(http)
    jobs = ["https://x/?id=1", "https://x/?id=2", "a/b", "a%2Fb", "a#b"]

    for name in ("v?1", "v?2"):
        for job_id in jobs:
            identity = ClaimIdentity(
                scope=name, instance_incarnation="i", controller="c", job_id=job_id, reservation=0
            )
            claim = SynchronizationClaim(identity=identity, limit=10)
            await service.scope(name).claim(claim)

    paths = [url for _, url, _ in http.requests]
    assert len(set(paths)) == len(jobs) * 2
    for path in paths:
        assert "?" not in path and "#" not in path
        assert path.count("/") == 4  # /scopes/<name>/claims/<claim id>


async def test_closing_while_the_service_is_down_does_not_raise() -> None:
    http = httpx.AsyncClient(lambda method, url: httpx.Response(body={"live": 1}))
    service = CoordinationService(http)

    async with service:
        await settle()
        http.down = True
    await settle()

    assert service.status().state == "degraded"


async def test_a_listener_that_raises_does_not_change_what_a_claim_does(
    loop_errors: list[dict[str, Any]],
) -> None:
    def broken(event: LimitfulEvent) -> None:
        raise LookupError("listener bug")

    http = httpx.AsyncClient()
    service = CoordinationService(http)
    service.subscribe(broken)
    scope = service.scope("exports")

    http.down = True
    with pytest.raises(httpx.HTTPError):
        await scope.claim(REQUEST)
    http.down = False
    assert await scope.claim(REQUEST) == GrantedClaim(identity=IDENTITY)

    assert [type(context["exception"]) for context in loop_errors] == [LookupError, LookupError]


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
