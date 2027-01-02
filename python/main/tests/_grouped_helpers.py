"""Jobs that count themselves per group from inside, for the grouped controller's tests.

A job's name starts with the one-letter name of its group: "a1" runs in group "a".
"""

import asyncio
import contextlib
from collections import Counter
from collections.abc import AsyncIterator

from _core_helpers import Bench, spawn

from limitful import GroupedRateController


class GroupBench(Bench):
    """A `Bench` that also records how many jobs of each group run at once."""

    def __init__(self) -> None:
        super().__init__()
        self.now: Counter[str] = Counter()
        self.group_peak: Counter[str] = Counter()

    async def job(self, name: str) -> str:
        group = name[0]
        self.now[group] += 1
        self.group_peak[group] = max(self.group_peak[group], self.now[group])
        try:
            return await super().job(name)
        finally:
            self.now[group] -= 1


@contextlib.asynccontextmanager
async def opened(
    bench: Bench, controller: GroupedRateController
) -> AsyncIterator[GroupedRateController]:
    """`async with controller`, releasing every gate on the way out.

    Without that a failed assertion would leave the drain waiting on a gated job.
    """
    async with controller:
        try:
            yield controller
        finally:
            bench.release_all()


def submit(
    controller: GroupedRateController, bench: Bench, *names: str, priority: int = 0
) -> "list[asyncio.Task[str]]":
    """One task per name, submitted to the group its first letter names."""
    return [
        spawn(controller.run(bench.job, name, group=name[0], id=name, priority=priority))
        for name in names
    ]
