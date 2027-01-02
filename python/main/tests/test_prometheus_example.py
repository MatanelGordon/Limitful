"""The example of observability.md, section "Prometheus", without a port or a signal.

A private registry stands in for `REGISTRY`, `generate_latest` for the HTTP server,
and a `RateController` for both controllers of the page.
"""

import asyncio

from prometheus_client import CollectorRegistry, generate_latest

from limitful import RateController
from limitful.prometheus import LimitfulCollector
from limitful.testing import ManualClock, settle


async def _charge(amount: int) -> int:
    return amount


async def test_the_page_example(clock: ManualClock) -> None:
    registry = CollectorRegistry(auto_describe=True)  # as the default `REGISTRY` is
    stop = asyncio.Event()
    scrapes: list[str] = []
    payments = RateController(32, max_queued=1_000, name="payments", clock=clock)

    async def main() -> None:
        async with payments, LimitfulCollector([payments], every=5.0, clock=clock) as collector:
            registry.register(collector)
            try:
                await stop.wait()
            finally:
                registry.unregister(collector)

    service = asyncio.create_task(main())
    await settle()
    await payments.run(_charge, 10)
    await clock.advance(5.0)
    scrapes.append((await asyncio.to_thread(generate_latest, registry)).decode())
    stop.set()
    await service

    assert clock.pending_timers == 0
    assert generate_latest(registry) == b""
    lines = scrapes[0].splitlines()
    assert "# TYPE limitful_jobs_total counter" in lines
    assert 'limitful_in_flight{name="payments"} 0.0' in lines
    assert 'limitful_queued{name="payments"} 0.0' in lines
    assert 'limitful_waiting{name="payments"} 0.0' in lines
    assert 'limitful_effective_limit{name="payments"} 32.0' in lines
    assert 'limitful_jobs_total{name="payments",outcome="succeeded"} 1.0' in lines
    assert 'limitful_snapshot_age_seconds{name="payments"} 0.0' in lines
