"""What a type checker sees of the probe's public surface."""

from typing import assert_type

from limitful import Probe, ProbeScheduler, ProbeSnapshot, ProbeValue
from limitful.testing import ManualClock


async def test_the_value_type_follows_the_read() -> None:
    async def read() -> dict[str, bool]:
        return {"beta": True}

    async with ProbeScheduler(clock=ManualClock()) as scheduler:
        assert_type(scheduler, ProbeScheduler)
        async with Probe(read, every=5.0, scheduler=scheduler) as probe:
            assert_type(probe, Probe[dict[str, bool]])
            assert_type(await probe.refresh(), None)
            assert_type(probe.current(), ProbeValue[dict[str, bool]] | None)
            assert_type(probe.snapshot(), ProbeSnapshot[dict[str, bool]])

            current = probe.current()
            assert current is not None
            assert_type(current.value, dict[str, bool])
