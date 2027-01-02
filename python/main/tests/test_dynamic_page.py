"""The examples of `docs/python/v1/dynamic-group-controller.md` that need rate groups only.

Each follows the page's code. A fake stands in for the network and time is manual.
The throughput recipes, the FastAPI recipe and the page's own test wait for
throughput groups or a package the project does not depend on.
"""

import asyncio
from dataclasses import dataclass

import pytest
from _core_helpers import clean_loop  # noqa: F401

import limitful
from limitful import (
    DynamicGroupController,
    GroupCapacityReached,
    GroupCapacityReachedError,
    GroupConfig,
    GroupCreated,
    GroupEvicted,
    GroupResolutionError,
    InvalidJobOptionsError,
    LimitfulEvent,
    QueueFullError,
    TimedOutError,
)
from limitful.testing import ManualClock


@dataclass(frozen=True, slots=True)
class TenantRequest:
    tenant_id: str
    path: str


async def test_the_quick_start() -> None:
    async def process(request: TenantRequest) -> int:
        await asyncio.sleep(0)
        return 200

    async with DynamicGroupController(
        configure_group=lambda tenant_id: GroupConfig.rate(8, max_queued=100),
        idle_time_to_live=600.0,
        max_active_groups=5_000,
        global_concurrency=200,
    ) as tenants:
        handle = tenants.wrap(process, group_by=lambda request: request.tenant_id)

        assert await handle(TenantRequest("tenant-42", "/v1/orders")) == 200
        assert tenants.group_snapshot("tenant-42") is not None


async def test_errors_and_outcomes() -> None:
    limits = {"t-1": 4, "t-2": 8}

    async def work(tenant: str) -> None:
        await asyncio.sleep(0)

    async def submit(tenants: DynamicGroupController, tenant: str) -> str:
        try:
            await tenants.run(work, tenant, group=tenant)
            return "ok"
        except GroupCapacityReachedError:
            return "too many active tenants (distinct from a full queue)"
        except GroupResolutionError as exc:
            return f"configure_group failed for {exc.group!r}: {exc.__cause__!r}"
        except QueueFullError:
            return "this tenant's queue is full"
        except InvalidJobOptionsError as exc:
            return f"bad options: {exc.reason}"

    async with DynamicGroupController(
        configure_group=lambda tenant: GroupConfig.rate(limits[tenant], max_queued=10),
        idle_time_to_live=60.0,
        max_active_groups=2,
    ) as tenants:
        assert await submit(tenants, "t-1") == "ok"
        assert (
            await submit(tenants, "unknown")
            == "configure_group failed for 'unknown': KeyError('unknown')"
        )


async def test_cancellation_and_deadlines(clock: ManualClock) -> None:
    async def generate(tenant: str) -> None:
        await asyncio.sleep(0)

    async with DynamicGroupController(
        configure_group=lambda tenant: GroupConfig.rate(1, max_queued=10, queue_wait_timeout=1.0),
        idle_time_to_live=60.0,
        max_active_groups=100,
        clock=clock,
    ) as tenants:
        try:
            async with asyncio.timeout(5.0):
                await tenants.run(generate, "t-9", group="t-9", deadline=0.5)
        except TimedOutError as exc:
            pytest.fail(f"a free group started late: {exc.stage}")


async def test_composition_with_retry(clock: ManualClock) -> None:
    posts: list[str] = []

    async with DynamicGroupController(
        configure_group=lambda tenant: GroupConfig.rate(4, max_queued=100),
        idle_time_to_live=300.0,
        max_active_groups=5_000,
        global_concurrency=100,
        clock=clock,
    ) as tenants:

        async def sync_contact(tenant: str, contact_id: str) -> None:
            posts.append(f"/{tenant}/contacts/{contact_id}/sync")
            if len(posts) == 1:
                raise ConnectionError("the transport failed")

        limited = tenants.wrap(sync_contact, group_by=lambda tenant, contact_id: tenant)
        resilient = limitful.retry(attempts=3, delay=0.5, on=ConnectionError, clock=clock)(limited)
        call = asyncio.create_task(resilient("acme", "c-1"))
        await clock.advance(0)
        backing_off = tenants.group_snapshot("acme")
        assert backing_off is not None and backing_off.in_flight == 0
        await clock.advance(0.5)
        await call

    assert posts == ["/acme/contacts/c-1/sync"] * 2


async def test_observability(clock: ManualClock) -> None:
    lines: list[str] = []

    def lifecycle(event: LimitfulEvent) -> None:
        match event:
            case GroupCreated(active_groups=active):
                lines.append(f"groups: {active}")
            case GroupEvicted(idle_for=idle):
                lines.append(f"evicted after {idle:.0f}s idle")
            case GroupCapacityReached():
                lines.append("refused a new group at capacity")
            case _:
                pass

    async def noop() -> None:
        await asyncio.sleep(0)

    async with DynamicGroupController(
        configure_group=lambda tenant: GroupConfig.rate(2, max_queued=10),
        idle_time_to_live=60.0,
        max_active_groups=1_000,
        global_concurrency=50,
        clock=clock,
    ) as tenants:
        with tenants.subscribe(lifecycle):
            await tenants.run(noop, group="t-1")
            snapshot = tenants.snapshot()
            await clock.advance(60.0)

    assert lines == ["groups: 1", "evicted after 60s idle"]
    assert (
        snapshot.active_groups,
        snapshot.rate_groups,
        snapshot.throughput_groups,
        snapshot.high_water_mark,
        snapshot.evictions,
        snapshot.refusals,
        snapshot.aggregate_exposure,
    ) == (1, 1, 0, 1, 0, 0, 50)
