"""The sequence a controller is told to follow, run against awkward but legal scopes."""

import asyncio
from typing import Any

import pytest
from _synchronization_borrower import TURNS_AFTER_RELEASE, Borrower

from limitful import (
    Capability,
    ClaimDecision,
    ClaimIdentity,
    DeniedClaim,
    GrantedClaim,
    InMemorySynchronization,
    ScopeStatus,
    SynchronizationClaim,
    SynchronizationScope,
)
from limitful.testing import settle


class Ordinary:
    """A user's wrapper with plain `async def` methods, as on the page."""

    def __init__(self, inner: SynchronizationScope) -> None:
        self._inner = inner

    @property
    def name(self) -> str:
        return self._inner.name

    @property
    def capabilities(self) -> frozenset[Capability]:
        return self._inner.capabilities

    async def claim(self, request: SynchronizationClaim, /) -> ClaimDecision:
        return await self._inner.claim(request)

    async def release(self, claim: GrantedClaim, /) -> None:
        await self._inner.release(claim)

    async def wait_changed(self) -> None:
        await self._inner.wait_changed()

    def status(self) -> ScopeStatus:
        return self._inner.status()


class Remembering(Ordinary):
    """A provider that answers a repeated identity with its first answer (SP-008)."""

    def __init__(self, inner: SynchronizationScope) -> None:
        super().__init__(inner)
        self._answers: dict[str, ClaimDecision] = {}

    async def claim(self, request: SynchronizationClaim, /) -> ClaimDecision:
        key = request.identity.claim_id
        if key not in self._answers:
            self._answers[key] = await super().claim(request)
        return self._answers[key]


class OnTheWire(Ordinary):
    """Commits the claim at once and delivers the answer when `deliver` is set."""

    def __init__(self, inner: SynchronizationScope) -> None:
        super().__init__(inner)
        self.deliver = asyncio.Event()

    async def claim(self, request: SynchronizationClaim, /) -> ClaimDecision:
        answer = await super().claim(request)
        await self.deliver.wait()
        return answer


def request(job: str) -> SynchronizationClaim:
    identity = ClaimIdentity(
        scope="s", instance_incarnation="holder", controller="h", job_id=job, reservation=0
    )
    return SynchronizationClaim(identity=identity, limit=1)


async def hold(scope: SynchronizationScope, job: str = "held") -> GrantedClaim:
    answer = await scope.claim(request(job))
    assert isinstance(answer, GrantedClaim)
    return answer


async def is_free(scope: SynchronizationScope) -> bool:
    answer = await scope.claim(request("probe"))
    if isinstance(answer, DeniedClaim):
        return False
    await scope.release(answer)
    return True


def a_scope() -> SynchronizationScope:
    return InMemorySynchronization().scope("s")


async def test_a_waiter_given_one_turn_before_the_claim_misses_nothing() -> None:
    inner = a_scope()
    scope = Ordinary(inner)
    held = await hold(inner)
    waiter = asyncio.create_task(scope.wait_changed())
    await asyncio.sleep(0)

    assert isinstance(await scope.claim(request("b")), DeniedClaim)
    await inner.release(held)
    await settle()

    assert waiter.done()


async def test_without_that_turn_an_ordinary_async_def_scope_loses_the_release() -> None:
    inner = a_scope()
    scope = Ordinary(inner)
    held = await hold(inner)
    waiter = asyncio.create_task(scope.wait_changed())  # has not run yet

    assert isinstance(await scope.claim(request("b")), DeniedClaim)
    await inner.release(held)
    await settle()

    assert not waiter.done()
    waiter.cancel()
    await asyncio.wait((waiter,))


async def test_a_borrower_starts_when_the_release_follows_its_denial_at_once() -> None:
    inner = a_scope()
    held = await hold(inner)

    async with Borrower(Ordinary(inner)) as borrower:
        borrower.submit("b")
        await asyncio.sleep(0)
        await inner.release(held)
        await settle()

        assert borrower.ran == ["b"]


async def test_a_borrower_asks_again_with_a_new_reservation_after_a_denial() -> None:
    inner = a_scope()
    held = await hold(inner)

    async with Borrower(Remembering(inner)) as borrower:
        borrower.submit("b")
        await settle()
        assert borrower.ran == []

        await inner.release(held)
        await settle()

        assert borrower.ran == ["b"]


async def test_a_job_withdrawn_while_its_claim_is_in_flight_leaks_nothing() -> None:
    inner = a_scope()
    scope = OnTheWire(inner)

    async with Borrower(scope) as borrower:
        borrower.submit("b")
        await settle()
        assert not await is_free(inner)  # committed, the answer still on its way

        borrower.withdraw("b")
        scope.deliver.set()
        await settle()

        assert borrower.ran == []
        assert await is_free(inner)


async def test_closing_waits_for_a_claim_in_flight_and_releases_it() -> None:
    inner = a_scope()
    scope = OnTheWire(inner)
    borrower = Borrower(scope)
    await borrower.__aenter__()
    borrower.submit("b")
    await settle()

    closing = asyncio.create_task(borrower.__aexit__(None, None, None))
    await settle()
    assert not closing.done()

    scope.deliver.set()
    await closing
    assert borrower.ran == []
    assert await is_free(inner)


async def two_borrowers(turns: int, jobs: int) -> str:
    scope = a_scope()
    order: list[str] = []
    running = peak = 0

    def job(owner: str) -> Any:
        async def run() -> None:
            nonlocal running, peak
            order.append(owner)
            running += 1
            peak = max(peak, running)
            await asyncio.sleep(0)
            running -= 1

        return run

    first = Borrower(scope, name="a", turns=turns)
    second = Borrower(scope, name="b", turns=turns)
    async with first as a, second as b:
        for number in range(jobs):
            a.submit(f"a-{number}", job("a"))
            b.submit(f"b-{number}", job("b"))
        await settle()

    assert peak == 1
    assert len(order) == 2 * jobs
    return "".join(order)


@pytest.mark.parametrize("turns", [0, TURNS_AFTER_RELEASE - 1])
async def test_re_claiming_too_soon_starves_the_other_borrower(turns: int) -> None:
    order = await two_borrowers(turns=turns, jobs=50)

    assert order in ("a" * 50 + "b" * 50, "b" * 50 + "a" * 50)


async def test_yielding_after_a_release_lets_the_other_borrower_in() -> None:
    order = await two_borrowers(turns=TURNS_AFTER_RELEASE, jobs=50)

    assert "aaa" not in order[:90]
    assert "bbb" not in order[:90]


async def test_the_borrower_leaves_no_task_and_no_claim_behind() -> None:
    before = asyncio.all_tasks()

    await two_borrowers(turns=TURNS_AFTER_RELEASE, jobs=3)

    assert asyncio.all_tasks() == before
