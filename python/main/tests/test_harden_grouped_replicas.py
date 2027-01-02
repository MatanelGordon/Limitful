"""Two or three grouped controllers that share one in-memory scope, under random traffic.

The group limits and the global ceiling are counted from inside the jobs of every
replica together, and each replica is closed at a random point.

`LIMITFUL_HARDEN_SEEDS=<count>` widens the sweep; a failure names its seed and step.
"""

import asyncio
import os
import random
from collections import Counter
from typing import Any

import pytest
from _core_helpers import clean_loop  # noqa: F401

from limitful import (
    Group,
    GroupedRateController,
    InMemorySynchronization,
    JobFinished,
    JobRejected,
    UnboundedWait,
    Wait,
)
from limitful.testing import EventRecorder, ManualClock, settle

SEEDS = int(os.environ.get("LIMITFUL_HARDEN_SEEDS", "0")) or 90
NAMES = ("a", "b", "c")


class World:
    def __init__(self, seed: int) -> None:
        self.rng = rng = random.Random(seed)
        self.clock = ManualClock()
        self.limits = {name: rng.randint(1, 3) for name in NAMES}
        self.ceiling = rng.choice([None, 1, 2, 4])
        self.running: Counter[str] = Counter()
        self.problems: list[str] = []
        self.gates: list[asyncio.Event] = []
        self.calls: list[asyncio.Task[object]] = []
        self.closers: list[asyncio.Task[None]] = []
        self.released = False
        self.started = 0
        provider = InMemorySynchronization(clock=self.clock)
        self.provider = provider
        scope = provider.scope("shared")
        overflows: list[UnboundedWait | Wait] = [UnboundedWait(), Wait(max_waiting=3)]
        overflow = rng.choice(overflows)
        queue_wait = rng.choice([None, 6.0])
        self.replicas = [
            GroupedRateController(
                groups={
                    name: Group(
                        concurrency=limit,
                        max_queued=rng.randint(1, 4),
                        overflow=overflow,
                        queue_wait_timeout=queue_wait,
                        execution_timeout=rng.choice([None, 5.0]),
                    )
                    for name, limit in self.limits.items()
                },
                global_concurrency=self.ceiling,
                synchronization=scope,
                clock=self.clock,
            )
            for _ in range(rng.randint(2, 3))
        ]
        self.events = [EventRecorder() for _ in self.replicas]
        for replica, recorder in zip(self.replicas, self.events, strict=True):
            replica.subscribe(recorder)

    async def job(self, group: str, stubborn: bool) -> None:
        self.started += 1
        self.running[group] += 1
        if self.running[group] > self.limits[group]:
            self.problems.append(f"group {group} runs {self.running[group]}")
        if self.ceiling is not None and self.running.total() > self.ceiling:
            self.problems.append(f"{self.running.total()} run under ceiling {self.ceiling}")
        gate = asyncio.Event()
        self.gates.append(gate)
        if self.released or self.rng.random() < 0.2:
            gate.set()
        try:
            try:
                await gate.wait()
            except asyncio.CancelledError:
                if stubborn:
                    await gate.wait()
                raise
        finally:
            self.running[group] -= 1

    async def step(self) -> None:
        rng = self.rng
        roll = rng.random()
        if roll < 0.45:
            replica = rng.choice(self.replicas)
            group = rng.choice(NAMES)
            self.calls.append(
                asyncio.create_task(replica.run(self.job, group, rng.random() < 0.2, group=group))
            )
        elif roll < 0.65 and self.gates:
            rng.choice(self.gates).set()
        elif roll < 0.77 and self.calls:
            rng.choice(self.calls).cancel()
        elif roll < 0.975:
            await self.clock.advance(rng.choice([0, 1, 2, 5]))
        else:
            mode: Any = rng.choice(["drain", "cancel-pending"])
            self.closers.append(asyncio.create_task(rng.choice(self.replicas).aclose(mode=mode)))
        await settle()
        assert self.problems == [], self.problems[:4]

    async def finish(self) -> None:
        self.released = True
        for gate in self.gates:
            gate.set()
        self.closers += [asyncio.create_task(replica.aclose()) for replica in self.replicas]
        await settle()
        for _ in range(100):
            if all(c.done() for c in self.closers) and all(c.done() for c in self.calls):
                break
            await self.clock.advance(5)
        assert all(c.done() for c in self.closers), "a close hangs"
        assert all(c.done() for c in self.calls), "a caller was never answered"
        for call in self.calls:
            if not call.cancelled():
                call.exception()
        await self.provider.aclose()
        await settle()
        assert self.problems == [], self.problems[:4]
        assert self.running.total() == 0
        assert self.clock.pending_timers == 0
        for replica, recorder in zip(self.replicas, self.events, strict=True):
            ends = Counter(
                event.job_id
                for event in recorder.events
                if isinstance(event, (JobFinished, JobRejected))
            )
            assert set(ends.values()) <= {1}, f"ended twice: {+ends}"
            for group in replica.snapshot().groups.values():
                assert (group.in_flight, group.queued, group.waiting_for_queue) == (0, 0, 0)


@pytest.mark.parametrize("batch", range(3))
async def test_replicas_never_pass_the_shared_limits(batch: int) -> None:
    started = 0
    for seed in range(batch * SEEDS // 3, (batch + 1) * SEEDS // 3):
        world = World(seed)
        step = -1
        try:
            for step in range(60):  # noqa: B007  # the failure message names it
                await world.step()
            await world.finish()
        except AssertionError as error:
            raise AssertionError(f"seed {seed}, step {step}: {error}") from error
        finally:
            world.released = True
            for gate in world.gates:
                gate.set()
        started += world.started
    assert started
