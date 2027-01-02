"""Random Redis trouble under running controllers, on the fake server and manual time.

Each instance has its own link, which fails, hangs, loses replies or answers
late, script by script; the server loses its data; callers cancel; instances
close in the middle of it. What must hold:

- no instance ever runs more than the limit, and once everything has been well
  for a while nothing starts above the shared limit;
- every job settles;
- once the links are up again and the jobs are over, the server holds no claim,
  long before any lease could have ended it: no release was lost;
- every close returns, and no task or timer is left.

One controller per instance, so one claim per instance is out at a time. Two that
borrow one scope are not covered here. `LIMITFUL_HARDEN_SEEDS` widens the sweep.
"""

import asyncio
import os
from random import Random
from typing import Any

import pytest
from _harden_faults_helpers import Gauge, StepClock, drive, finish
from _redis_helpers import EVERY_SCRIPT, PREFIX, Link, flush, healthcheck

from limitful import Group, GroupedRateController, JobCancelledError, RateController
from limitful._redis._scripts import claim_keys
from limitful.redis import LooseRedisSynchronization, RedisHealthcheck, RedisSynchronization
from limitful.testing import FakeRedisAdapter, ManualClock, settle

SEEDS = range(int(os.environ.get("LIMITFUL_HARDEN_SEEDS", "15")))
LIMIT = 3
BEAT = 5.0
STALE = 60.0
STEPS = 80
# The turns at which the link breaks in the cancellation sweep: every one when sweeping widely.
STRIDE = 1 if "LIMITFUL_HARDEN_SEEDS" in os.environ else 10


class Node:
    def __init__(
        self, server: FakeRedisAdapter, clock: "ManualClock | StepClock", name: str, kind: str
    ) -> None:
        self.link = Link(server, clock=clock)  # type: ignore[arg-type]  # it only reads the time
        self.health: RedisHealthcheck = healthcheck(
            self.link,
            clock,  # type: ignore[arg-type]  # any `Clock` will do
            instance_id=name,
            every=BEAT,
            stale=STALE,
        )
        self.sync: RedisSynchronization | LooseRedisSynchronization = (
            LooseRedisSynchronization(healthcheck=self.health, resample_every=BEAT)
            if kind == "loose"
            else RedisSynchronization(self.link, healthcheck=self.health)
        )
        self.kind = kind
        self.running = 0
        self.by_group = {"a": 0, "b": 0}
        self.limiter: Any
        self.open = True
        self.tasks: list[asyncio.Task[None]] = []

    async def start(self) -> None:
        await self.health.__aenter__()
        await self.sync.__aenter__()
        scope = self.sync.scope("s")
        if self.kind == "grouped":
            self.limiter = GroupedRateController(
                groups={"a": Group(concurrency=2), "b": Group(concurrency=2)},
                global_concurrency=LIMIT,
                synchronization=scope,
                clock=self.health._clock,
            )
        else:
            self.limiter = RateController(LIMIT, synchronization=scope, clock=self.health._clock)


class World:
    def __init__(self, seed: int, kind: str) -> None:
        self.random = Random(seed)
        self.kind = kind
        self.clock = ManualClock()
        self.server = FakeRedisAdapter(clock=self.clock)
        self.nodes: list[Node] = []
        self.tasks: list[asyncio.Task[None]] = []
        self.closers: list[asyncio.Task[None]] = []
        self.stopped: set[asyncio.Task[None]] = set()  # jobs a close was told to cancel
        self.calm_since: float | None = None
        self.high = 0

    async def job(self, node: Node, group: str) -> None:
        node.running += 1
        node.by_group[group] += 1
        try:
            total = sum(one.running for one in self.nodes)
            assert node.running <= LIMIT, f"one instance runs {node.running} of {LIMIT}"
            if self.kind == "grouped":
                assert node.by_group[group] <= 2
            if self.calm_since is not None and self.clock.now() - self.calm_since > 4 * BEAT:
                self.high = max(self.high, total)
            await self.clock.sleep_until(
                self.clock.now() + self.random.choice((0.05, 0.5, 3.0, 11.0))
            )
        finally:
            node.running -= 1
            node.by_group[group] -= 1

    def submit(self) -> None:
        live = [node for node in self.nodes if node.open]
        if not live:
            return
        node = self.random.choice(live)
        group = self.random.choice("ab")
        work = (
            node.limiter.run(self.job, node, group, group=group)
            if self.kind == "grouped"
            else node.limiter.run(self.job, node, group)
        )
        self.tasks.append(asyncio.ensure_future(work))
        node.tasks.append(self.tasks[-1])

    def some_scripts(self) -> set[str]:
        scripts = sorted(EVERY_SCRIPT)
        if self.random.random() < 0.4:
            return set(scripts)
        return set(self.random.sample(scripts, self.random.randrange(1, 3)))

    def trouble(self) -> None:
        node = self.random.choice(self.nodes)
        pick = self.random.randrange(6)
        if pick == 0:
            node.link.failing = self.some_scripts()
        elif pick == 1:
            node.link.stalled = self.some_scripts()
        elif pick == 2:
            node.link.losing = self.some_scripts()
        elif pick == 3:
            node.link.latency = self.random.choice((0.1, 0.45, 0.55, 2.0))
        elif pick == 4:
            flush(self.server)
        else:
            node.link.up()
            node.link.latency = 0.0

    async def close_node(self, node: Node) -> None:
        node.open = False
        mode = self.random.choice(("drain", "cancel-pending"))
        if mode == "cancel-pending":
            self.stopped.update(node.tasks)
        await node.limiter.aclose(mode=mode)
        await node.sync.aclose()
        await node.health.aclose()

    async def advance_until(self, tasks: list[asyncio.Task[None]], what: str) -> None:
        for _ in range(600):
            if all(task.done() for task in tasks):
                return
            await self.clock.advance(1.0)
        waiting = sum(not task.done() for task in tasks)
        snapshots = [node.sync.snapshot() for node in self.nodes]
        raise AssertionError(f"{waiting} {what} never settle: {snapshots}")

    async def run(self) -> None:
        for name in "abc"[: self.random.randrange(1, 4)]:
            node = Node(self.server, self.clock, name, self.kind)
            await node.start()
            self.nodes.append(node)
        for step in range(STEPS):
            pick = self.random.random()
            if pick < 0.45:
                self.submit()
            elif pick < 0.55 and self.tasks:
                self.random.choice(self.tasks).cancel()
            elif pick < 0.75:
                self.trouble()
            elif pick < 0.76 and step > STEPS // 2:
                live = [node for node in self.nodes if node.open]
                if live:
                    self.closers.append(
                        asyncio.ensure_future(self.close_node(self.random.choice(live)))
                    )
            await settle()
            await self.clock.advance(self.random.choice((0.0, 0.1, 0.3, 1.0, 5.0)))

        # Redis is well again.
        for node in self.nodes:
            node.link.up()
            node.link.latency = 0.0
        self.calm_since = self.clock.now()
        await self.advance_until(self.closers, "closes")
        await self.advance_until(self.tasks, "jobs")
        for task in (*self.tasks, *self.closers):
            if not task.cancelled():
                error = task.exception()
                stopped = task in self.stopped and isinstance(error, JobCancelledError)
                assert error is None or stopped, f"{error!r}"
        # Long enough to recover and reconcile, far shorter than a lease.
        await self.clock.advance(3 * BEAT)
        left = [
            member
            for key in self.server.stored_keys()
            if ":claims:" in key or ":group:" in key
            for member, ends in self.server._entries(key).items()
            if ends > self.server._now_ms()
        ]
        open_names = {node.health._membership.instance_id for node in self.nodes if node.open}
        lost = [member for member in left if member.split("|")[0] in open_names]
        assert lost == [], f"claims nobody runs any more: {lost}"

        # With everything calm, the shared limit is exact again.
        self.calm_since = self.clock.now() - 10 * BEAT
        self.high = 0
        self.tasks = []
        for _ in range(30):
            self.submit()
        await self.advance_until(self.tasks, "later jobs")
        # A loose split follows the membership, which has settled by now.
        assert self.high <= LIMIT, f"{self.high} ran at once after recovery"

        for node in self.nodes:
            if node.open:
                closing = asyncio.ensure_future(self.close_node(node))
                await self.advance_until([closing], "closes")
                closing.result()
        await self.clock.advance(1.0)
        left_over = [t for t in asyncio.all_tasks() if t is not asyncio.current_task()]
        assert left_over == [], left_over
        assert self.clock.pending_timers == 0


async def sweep(kind: str, loop_errors: list[dict[str, Any]]) -> None:
    for seed in SEEDS:
        try:
            await World(seed, kind).run()
            assert loop_errors == [], loop_errors
        except BaseException as error:
            raise AssertionError(f"kind {kind}, seed {seed}: {error!r}") from error


@pytest.mark.parametrize("kind", ["accurate", "loose", "grouped"])
async def test_random_redis_trouble(kind: str, loop_errors: list[dict[str, Any]]) -> None:
    await sweep(kind, loop_errors)


# -- close while Redis does not answer ----------------------------------------------


@pytest.mark.parametrize("fault", ["failing", "stalled", "losing"])
@pytest.mark.parametrize("kind", ["accurate", "loose"])
async def test_close_returns_during_an_outage_at_every_moment(
    fault: str, kind: str, loop_errors: list[dict[str, Any]]
) -> None:
    for before in (0.0, 0.3, 0.6, 5.0, 12.0, 70.0):
        clock = ManualClock()
        server = FakeRedisAdapter(clock=clock)
        node = Node(server, clock, "a", kind)
        await node.start()
        gate = asyncio.Event()
        tasks = [asyncio.ensure_future(node.limiter.run(gate.wait)) for _ in range(LIMIT + 2)]
        await settle()
        setattr(node.link, fault, set(EVERY_SCRIPT))
        tasks += [asyncio.ensure_future(node.limiter.run(gate.wait)) for _ in range(2)]
        await clock.advance(before)
        gate.set()

        async def close(node: Node = node) -> None:
            await node.limiter.aclose()
            await node.sync.aclose()
            await node.health.aclose()

        closing = asyncio.ensure_future(close())
        for _ in range(100):
            if closing.done():
                break
            await clock.advance(0.5)
        assert closing.done(), f"close hangs, outage {before}s old"
        closing.result()
        await asyncio.gather(*tasks)
        # Whatever the server still holds ends with its lease.
        await clock.advance(STALE + 1)
        key = claim_keys(PREFIX, "s")[0]
        assert [m for m, ends in server._entries(key).items() if ends > server._now_ms()] == []
        assert clock.pending_timers == 0
    assert loop_errors == []


# -- a reply that arrives after the close -------------------------------------------


@pytest.mark.parametrize("cancel", [False, True])
async def test_a_claim_answered_after_the_close_is_given_back(
    cancel: bool, loop_errors: list[dict[str, Any]]
) -> None:
    clock = ManualClock()
    server = FakeRedisAdapter(clock=clock)
    node = Node(server, clock, "a", "accurate")
    await node.start()
    node.link.gates["claim"] = asyncio.Event()
    ran = []

    async def job() -> None:
        ran.append(1)

    task = asyncio.ensure_future(node.limiter.run(job))
    await settle()
    if cancel:
        task.cancel()
        await settle()
    closing = asyncio.ensure_future(node.sync.aclose())
    await settle()
    node.link.gates.pop("claim").set()
    await clock.advance(1.0)
    await closing
    await node.limiter.aclose()
    await node.health.aclose()
    results = await asyncio.gather(task, return_exceptions=True)
    assert ran == [], "a job started on a claim of a closed provider"
    assert isinstance(results[0], BaseException)
    assert server.stored_keys() == []
    assert clock.pending_timers == 0
    assert loop_errors == []


# -- cancellation at every turn of a claim and a release ----------------------------


@pytest.mark.parametrize("fault", [None, "failing", "stalled", "losing"])
async def test_cancel_at_every_turn_while_redis_is_called(
    fault: str | None, loop_errors: list[dict[str, Any]]
) -> None:
    async def scenario(victim: int, cancel_at: int, fault_at: int) -> int:
        clock = StepClock()
        server = FakeRedisAdapter(clock=clock)
        node = Node(server, clock, "a", "accurate")
        await node.start()
        gauge = Gauge()
        tasks = [
            asyncio.ensure_future(node.limiter.run(gauge.job, index)) for index in range(LIMIT + 2)
        ]
        cancelled: set[int] = set()

        def cancel() -> None:
            if tasks[victim].cancel():
                cancelled.add(victim)

        actions: dict[int, Any] = {cancel_at: cancel}
        if fault is not None:

            def break_link() -> None:
                assert fault is not None
                setattr(node.link, fault, set(EVERY_SCRIPT))

            def break_and_cancel() -> None:
                break_link()
                cancel()

            if fault_at == cancel_at:
                actions[cancel_at] = break_and_cancel
            else:
                actions[fault_at] = break_link
        turns = await drive(tasks, clock, actions)
        for index, task in enumerate(tasks):
            assert task.cancelled() == (index in cancelled), (index, task)
            if index not in cancelled:
                assert task.result() == index
        assert gauge.peak <= LIMIT and gauge.running == 0

        node.link.up()
        # Long enough to recover and send what was kept back, far shorter than a lease.
        until = clock.now() + 3 * BEAT
        while clock.now() < until:
            await settle()
            assert clock.fire_next()
        await settle()
        left = server._entries(claim_keys(PREFIX, "s")[0])
        assert left == {}, f"claims nobody runs any more: {left}"

        async def close() -> None:
            await node.limiter.aclose()
            await node.sync.aclose()
            await node.health.aclose()

        await finish(asyncio.ensure_future(close()), clock)
        return turns

    last = await scenario(0, 10_000, 10_000)
    for victim in (0, LIMIT):
        for fault_at in [10_000] if fault is None else range(1, last, STRIDE):
            for cancel_at in range(0, last + 2):
                await scenario(victim, cancel_at, fault_at)
    assert loop_errors == []
