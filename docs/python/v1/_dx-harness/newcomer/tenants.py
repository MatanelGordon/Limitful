"""Throttle per authenticated tenant and log completions without leaking tenant keys."""

import asyncio
import logging

import httpx

from limitful import DynamicGroupController, GroupConfig, JobFinished, JobRejected, LimitfulEvent, SlidingWindow

log = logging.getLogger("catalog.limits")


def configure(tenant: str) -> GroupConfig:
    starts = 10 if tenant == "acme" else 2
    return GroupConfig.throughput(starts, per=1.0, strategy=SlidingWindow(), max_queued=16)


def observe(event: LimitfulEvent) -> None:
    match event:
        case JobFinished(source=source, outcome=outcome, duration=seconds):
            log.info("%s %s in %.3fs", source, outcome, seconds)
        case JobRejected(source=source, reason=reason):
            log.warning("%s rejected: %s", source, reason)
        case _:
            pass


async def main() -> None:
    logging.basicConfig(level=logging.INFO)
    tenants = DynamicGroupController(
        configure_group=configure, idle_time_to_live=300.0, max_active_groups=1000,
        global_concurrency=32, name="catalog",
    )
    async with httpx.AsyncClient(base_url="https://catalog.example.com") as http:
        async def price(tenant: str, sku: str) -> int:
            response = await http.get(f"/{tenant}/prices/{sku}")
            response.raise_for_status()
            return int(response.json()["cents"])

        with tenants.subscribe(observe):
            async with tenants, asyncio.TaskGroup() as requests:
                limited = tenants.wrap(price, group_by=lambda tenant, sku: tenant)
                jobs = [
                    requests.create_task(limited(tenant, f"SKU-{n}"))
                    for tenant in ("acme", "green") for n in range(6)
                ]
    print([job.result() for job in jobs])


if __name__ == "__main__":
    asyncio.run(main())
