"""Day one, async: per-tenant throttling for tenants discovered at runtime.

Written from dynamic-group-controller.md, throughput-controller.md and
observability.md. Each tenant gets its own starts-per-second budget chosen by
plan, idle tenants are evicted, the number of live tenants is capped, and a
global in-flight ceiling protects the backend. Rejections and group lifecycle
go to the standard library's logging through a QueueHandler, so the listener
never does I/O on the event loop.
"""

import asyncio
import logging
import logging.handlers
import queue
from dataclasses import dataclass

import httpx

from limitful import (
    DynamicGroupController,
    GroupCapacityReached,
    GroupCapacityReachedError,
    GroupConfig,
    GroupEvicted,
    JobRejected,
    LimitfulEvent,
    QueueFullError,
    SlidingWindow,
    TimedOutError,
    TokenBucket,
)

log = logging.getLogger("api.tenants")

PLAN_STARTS_PER_SECOND = {"enterprise": 200, "team": 50}
FREE_STARTS_PER_SECOND = 5
BURST_PLANS_FROM = 50  # plans at or above this rate may burst a full second at once


def tenant_plan(tenant_id: str) -> str:
    """A cached policy lookup in real code; configure_group must stay sync and cheap."""
    if tenant_id.startswith("ent-"):
        return "enterprise"
    return "team" if tenant_id.startswith("team-") else "free"


def configure_tenant(tenant_id: str) -> GroupConfig:
    starts = PLAN_STARTS_PER_SECOND.get(tenant_plan(tenant_id), FREE_STARTS_PER_SECOND)
    strategy = TokenBucket(capacity=starts) if starts >= BURST_PLANS_FROM else SlidingWindow()
    return GroupConfig.throughput(
        starts, per=1.0, strategy=strategy, max_queued=starts * 2, queue_wait_timeout=2.0
    )


def observe(event: LimitfulEvent) -> None:
    match event:
        case JobRejected(group=tenant, reason=reason):
            log.warning("tenant request rejected", extra={"tenant": tenant, "reason": reason})
        case GroupEvicted(group=tenant, idle_for=idle):
            log.info("tenant evicted", extra={"tenant": tenant, "idle_for": idle})
        case GroupCapacityReached(active_groups=active):
            log.error("tenant cap reached", extra={"active_groups": active})
        case _:
            pass


@dataclass(frozen=True, slots=True)
class Answer:
    status: int
    body: str


async def handle(
    tenants: DynamicGroupController, http: httpx.AsyncClient, tenant_id: str, path: str
) -> Answer:
    async def backend() -> str:
        response = await http.get(path, headers={"X-Tenant": tenant_id})
        response.raise_for_status()
        return response.text

    try:
        return Answer(200, await tenants.run(backend, group=tenant_id))
    except GroupCapacityReachedError:
        return Answer(503, "too many active tenants; retry later")
    except QueueFullError:
        return Answer(429, "tenant is over its rate")
    except TimedOutError as exc:
        return Answer(429 if exc.stage != "execution" else 504, f"timed out during {exc.stage}")
    except httpx.HTTPStatusError as exc:
        return Answer(502, f"backend answered {exc.response.status_code}")


async def main() -> None:
    records: queue.SimpleQueue[logging.LogRecord] = queue.SimpleQueue()
    writer = logging.handlers.QueueListener(records, logging.StreamHandler())
    log.addHandler(logging.handlers.QueueHandler(records))
    log.setLevel(logging.INFO)
    writer.start()
    try:
        tenants = DynamicGroupController(
            configure_group=configure_tenant,
            idle_time_to_live=300.0,
            max_active_groups=10_000,
            global_concurrency=64,
            name="tenant-api",
        )
        async with (
            httpx.AsyncClient(base_url="https://backend.internal", timeout=5.0) as http,
            tenants,
        ):
            with tenants.subscribe(observe):
                async with asyncio.TaskGroup() as requests:
                    answers = [
                        requests.create_task(handle(tenants, http, tenant, f"/items/{n}"))
                        for tenant in ("ent-acme", "team-globex", "free-solo")
                        for n in range(20)
                    ]
                print(tenants.snapshot().active_groups, "tenants live")
        print(sorted({answer.result().status for answer in answers}))
    finally:
        writer.stop()


if __name__ == "__main__":
    asyncio.run(main())
