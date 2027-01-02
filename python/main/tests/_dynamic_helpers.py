"""A recording `configure_group`, a controller builder and a clock whose timers are late."""

import asyncio
from collections.abc import Callable

from limitful import DynamicGroupController, GroupConfig
from limitful.testing import ManualClock, settle

TTL = 10.0


def rate(limit: int = 1, *, max_queued: int = 8) -> Callable[[str], GroupConfig]:
    return lambda key: GroupConfig.rate(limit, max_queued=max_queued)


class Configured:
    """A `configure_group` that records the keys it was asked for."""

    def __init__(self, configure: Callable[[str], GroupConfig] | None = None) -> None:
        self.keys: list[str] = []
        self._configure = configure or rate()

    def __call__(self, key: str) -> GroupConfig:
        self.keys.append(key)
        return self._configure(key)


def build(
    configure: Callable[[str], GroupConfig] | None = None,
    *,
    clock: ManualClock | None = None,
    max_active_groups: int = 3,
    idle_time_to_live: float = TTL,
    global_concurrency: int | None = None,
    graceful_shutdown_period: float | None = None,
    name: str = "tenants",
) -> DynamicGroupController:
    return DynamicGroupController(
        configure_group=configure or rate(),
        idle_time_to_live=idle_time_to_live,
        max_active_groups=max_active_groups,
        global_concurrency=global_concurrency,
        graceful_shutdown_period=graceful_shutdown_period,
        clock=clock,
        name=name,
    )


class LateClock:
    """Time moves by hand and no sleeper ever wakes: every timer is overdue."""

    def __init__(self) -> None:
        self.time = 0.0

    def now(self) -> float:
        return self.time

    async def sleep_until(self, deadline: float, /) -> None:
        await asyncio.Event().wait()


async def ticks(count: int) -> None:
    for _ in range(count):
        await asyncio.sleep(0)


async def drain(*tasks: "asyncio.Task[str]") -> list[object]:
    await settle()
    return list(await asyncio.gather(*tasks, return_exceptions=True))


async def noop() -> str:
    return "done"
