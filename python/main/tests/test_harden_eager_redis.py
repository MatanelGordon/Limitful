"""A cancelled claim retried before the cancellation has been processed (SP-008).

An eager task factory gets there with `create_task`; without one, awaiting the
retry straight after `cancel()` does. Either way the undoing of the cancelled
claim must not take back what the retry is granted, or Redis forgets a running
job and another instance may start one above the limit.
"""

import asyncio
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from _redis_helpers import PREFIX, Link, entries, healthcheck, request

from limitful import DeniedClaim, GrantedClaim
from limitful.redis import RedisSynchronization
from limitful.testing import FakeRedisAdapter, ManualClock, settle

CLAIMS = f"{PREFIX}:claims:s"


@pytest_asyncio.fixture(params=["lazy", "eager"])
async def factory(request: pytest.FixtureRequest) -> AsyncIterator[str]:
    loop = asyncio.get_running_loop()
    previous = loop.get_task_factory()
    if request.param == "eager":
        eager = getattr(asyncio, "eager_task_factory", None)
        if eager is None:
            pytest.skip("asyncio.eager_task_factory needs Python 3.12")
        loop.set_task_factory(eager)
    yield str(request.param)
    loop.set_task_factory(previous)


async def test_a_retry_made_at_once_keeps_its_claim_in_redis(
    factory: str, clock: ManualClock
) -> None:
    server = FakeRedisAdapter(clock=clock)
    link, other = Link(server, clock=clock), Link(server, clock=clock)
    ours = healthcheck(link, clock, instance_id="one")
    theirs = healthcheck(other, clock, instance_id="two")
    async with (
        ours,
        theirs,
        RedisSynchronization(link, healthcheck=ours) as sync,
        RedisSynchronization(other, healthcheck=theirs) as peer,
    ):
        await settle()
        scope = sync.scope("s")
        gate = link.gates["claim"] = asyncio.Event()
        claiming = asyncio.create_task(scope.claim(request(1, 1)))
        await settle()

        claiming.cancel()
        # The reply comes after the cancellation has been processed.
        asyncio.get_running_loop().call_soon(gate.set)
        if factory == "eager":
            answer = await asyncio.create_task(scope.claim(request(1, 1)))
        else:
            answer = await scope.claim(request(1, 1))
        await settle()

        assert claiming.cancelled()
        assert isinstance(answer, GrantedClaim)
        assert list(entries(server, CLAIMS)) == ["one|s:i1:c:job-1:0"]
        # The limit of one is taken, so no peer may be granted.
        assert isinstance(await peer.scope("s").claim(request(2, 1)), DeniedClaim)
        await scope.release(answer)
        await settle()
        assert list(entries(server, CLAIMS)) == []
