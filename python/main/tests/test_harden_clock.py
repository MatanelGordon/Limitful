"""Clocks that jump, crawl and count from very large numbers.

`JumpClock` moves `now` first and wakes the sleepers afterwards, as a blocked
loop or a suspended machine does, so timers fire late. The limits must be the
same as with fine steps, and a late timer must never let a burst through.
"""

import asyncio
import math
import os
from fractions import Fraction
from random import Random
from typing import Any

import pytest
from _harden_faults_helpers import StepClock

from limitful import (
    AsyncAccumulator,
    DynamicGroupController,
    FixedWindow,
    GroupConfig,
    ManualQuota,
    Probe,
    RateController,
    RefillQuota,
    ResetQuota,
    SetCapacity,
    SlidingWindow,
    ThroughputController,
    TimedOutError,
    TokenBucket,
    adaptive_policy,
)
from limitful.redis import LooseRedisSynchronization, RedisHealthcheck, RedisSynchronization
from limitful.testing import FakeRedisAdapter, settle

SEEDS = range(int(os.environ.get("LIMITFUL_HARDEN_SEEDS", "10")))
STARTS = (0.0, 1e6, 1.7e9)


class JumpClock(StepClock):
    """A `StepClock` that can also move any distance before anybody wakes."""

    def __init__(self, start: float = 0.0) -> None:
        super().__init__()
        self._now = start

    async def jump(self, seconds: float) -> None:
        self._now += seconds
        for at, _, future in list(self._sleepers):
            if at <= self._now + 4 * math.ulp(self._now) and not future.done():
                future.set_result(None)
        await settle()


def slack(at: float) -> float:
    """How far a boundary computed from float sums may be off at this size of time."""
    return max(1e-7, 8 * math.ulp(at))


def steps(random: Random, per: float, limit: int) -> float:
    return random.choice(
        (0.0, 1e-9, per / limit / 7, per / limit, per / 2, per, per * 3, per * 1000, 86_400.0 * 30)
    )


async def throughput_run(
    seed: int, strategy: Any, start: float, per: float, **options: Any
) -> tuple[list[tuple[float, int]], int, float]:
    """Random submissions and jumps; return each start time with its cost."""
    random = Random(seed)
    clock = JumpClock(start)
    limit = random.randrange(1, 6)
    if strategy == "bucket":
        strategy = TokenBucket(capacity=random.randrange(1, 8))
    limiter = ThroughputController(
        limit, per, strategy=strategy, max_queued=500, clock=clock, **options
    )
    largest = min(limit, getattr(strategy, "capacity", limit))
    started: list[tuple[float, int]] = []
    tasks: list[asyncio.Task[None]] = []

    async def job(cost: int) -> None:
        started.append((clock.now(), cost))

    for _ in range(60):
        for _ in range(random.randrange(4)):
            cost = random.randrange(1, largest + 1)
            tasks.append(asyncio.create_task(limiter.run(job, cost, cost=cost)))
        await settle()
        await clock.jump(steps(random, per, limit))
    # Everything submitted gets its turn, by fine steps or by large ones.
    for _ in range(3000):
        if all(task.done() for task in tasks):
            break
        await clock.jump(per if random.random() < 0.7 else per * 50)
    assert all(task.done() for task in tasks), (
        f"stalled with {sum(not t.done() for t in tasks)} jobs: {limiter.snapshot()}"
    )
    await asyncio.gather(*tasks)
    await limiter.aclose()
    assert clock.pending == 0
    assert len(started) == len(tasks)
    return started, limit, getattr(strategy, "capacity", 0)


@pytest.mark.parametrize("start", STARTS)
@pytest.mark.parametrize("per", [1.0, 0.1, 1 / 3])
async def test_a_sliding_window_holds_across_jumps(start: float, per: float) -> None:
    for seed in SEEDS:
        started, limit, _ = await throughput_run(seed, SlidingWindow(), start, per)
        for index, (at, _cost) in enumerate(started):
            inside = sum(c for t, c in started[index:] if t < at + per - slack(at))
            assert inside <= limit, f"seed {seed}: {inside} > {limit} from {at - start}"


@pytest.mark.parametrize("start", STARTS)
@pytest.mark.parametrize("per", [1.0, 0.1, 1 / 3])
async def test_a_token_bucket_never_saves_more_than_its_capacity(start: float, per: float) -> None:
    for seed in SEEDS:
        started, limit, capacity = await throughput_run(seed, "bucket", start, per)
        rate = limit / per
        for first in range(len(started)):
            used = 0
            for at, cost in started[first:]:
                used += cost
                allowed = capacity + (at - started[first][0] + slack(at)) * rate
                assert used <= allowed + 1e-6, f"seed {seed}: {used} > {allowed}"


@pytest.mark.parametrize("start", STARTS)
@pytest.mark.parametrize("per", [1.0, 0.1, 1 / 3])
async def test_a_fixed_window_holds_across_jumps(start: float, per: float) -> None:
    for seed in SEEDS:
        started, limit, _ = await throughput_run(seed, FixedWindow(), start, per)
        windows: dict[int, int] = {}
        # Windows count from the construction, in whole nanoseconds. A boundary one
        # float step of the clock ahead (1 ns at least) has arrived.
        length = round(Fraction(per) * 10**9)
        for at, cost in started:
            tolerance = max(1, math.ceil(math.ulp(at) * 10**9))
            index = (round((Fraction(at) - Fraction(start)) * 10**9) + tolerance) // length
            windows[index] = windows.get(index, 0) + cost
        assert max(windows.values(), default=0) <= limit, f"seed {seed}: {windows}"


@pytest.mark.parametrize("start", STARTS)
@pytest.mark.parametrize("spacing", ["smooth", "minimum"])
async def test_spacing_holds_between_late_timers(start: float, spacing: str) -> None:
    for seed in SEEDS:
        per = 1.0
        options: Any = {"smooth": True} if spacing == "smooth" else {"minimum_start_spacing": 0.25}
        started, limit, _ = await throughput_run(seed, SlidingWindow(), start, per, **options)
        times = [at for at, _ in started]
        for (before, cost), after in zip(started, times[1:], strict=False):
            gap = cost * per / limit if spacing == "smooth" else 0.25
            assert after - before >= gap - slack(after), (seed, before - start, after - start)


@pytest.mark.parametrize(
    "quota",
    [
        RefillQuota(capacity=5, initial_credits=2, credits=2, every=1.0),
        ResetQuota(capacity=5, credits=3, every=0.1),
        ManualQuota(capacity=5, initial_credits=5),
    ],
)
@pytest.mark.parametrize("start", STARTS)
async def test_a_quota_never_holds_more_than_its_capacity(quota: Any, start: float) -> None:
    for seed in SEEDS:
        random = Random(seed)
        clock = JumpClock(start)
        limiter = ThroughputController(
            100, 1.0, strategy=SlidingWindow(), quota=quota, max_queued=200, clock=clock
        )
        tasks: list[asyncio.Task[None]] = []

        async def job() -> None:
            return None

        for _ in range(30):
            await clock.jump(random.choice((0.0, 0.05, 1.0, 1e5, 1e7)))
            before = limiter.snapshot().quota
            assert before is not None and 0 <= before.balance <= 5, (seed, before)
            new = [asyncio.create_task(limiter.run(job)) for _ in range(random.randrange(9))]
            tasks += new
            await settle()
            # In one instant no more can start than the quota held.
            assert sum(task.done() for task in new) <= before.balance, (seed, before)
        await limiter.aclose(mode="cancel-pending")
        await asyncio.gather(*tasks, return_exceptions=True)
        assert clock.pending == 0


@pytest.mark.parametrize("start", STARTS)
async def test_a_job_whose_wait_ran_out_during_a_jump_never_starts(start: float) -> None:
    for seed in SEEDS:
        random = Random(seed)
        clock = JumpClock(start)
        limiter = RateController(
            1, max_queued=50, queue_wait_timeout=2.0, execution_timeout=7.0, clock=clock
        )
        submitted: dict[int, float] = {}
        starts: dict[int, float] = {}
        tasks: list[asyncio.Task[None]] = []

        async def job(index: int) -> None:
            starts[index] = clock.now()  # noqa: B023
            length = random.choice((0.5, 1.9999, 2.0, 2.0001, 30))  # noqa: B023
            await clock.sleep_until(clock.now() + length)  # noqa: B023

        for index in range(40):
            submitted[index] = clock.now()
            tasks.append(asyncio.create_task(limiter.run(job, index)))
            await settle()
            await clock.jump(random.choice((0.0, 0.5, 1.9999999, 2.0, 2.5, 100.0, 1e6)))
        for _ in range(200):
            if all(task.done() for task in tasks):
                break
            await clock.jump(10.0)
        results = await asyncio.gather(*tasks, return_exceptions=True)
        for index, result in enumerate(results):
            if index in starts:
                waited = starts[index] - submitted[index]
                assert waited < 2.0 + slack(clock.now()), (seed, index, waited)
            else:
                assert isinstance(result, TimedOutError), (seed, index, result)
        await limiter.aclose()
        assert clock.pending == 0


# -- periodic work does not catch up ------------------------------------------------


@pytest.mark.parametrize("start", STARTS)
async def test_one_long_jump_gives_one_read_not_a_burst(start: float) -> None:
    clock = JumpClock(start)
    reads = 0

    async def read() -> int:
        nonlocal reads
        reads += 1
        return reads

    async with Probe(read, every=1.0, clock=clock):
        await settle()
        before = reads
        await clock.jump(1_000_000.0)
        assert reads - before <= 1
        before = reads
        for _ in range(3):
            await clock.jump(1.0)
        assert 1 <= reads - before <= 3
    assert clock.pending == 0


async def test_one_long_jump_asks_the_adaptive_policy_once() -> None:
    clock = JumpClock()
    asked = 0

    def sample(state: None, reading: Any) -> Any:
        nonlocal asked
        asked += 1
        return None, SetCapacity(1, "slow down")

    limiter = RateController(
        4, adaptive=adaptive_policy(sample, initial=None, evaluate_every=1.0), clock=clock
    )
    gate = asyncio.Event()
    task = asyncio.create_task(limiter.run(gate.wait))
    await settle()
    await clock.jump(1_000_000.0)
    assert asked == 1
    gate.set()
    await task
    await limiter.aclose()
    assert clock.pending == 0


async def test_one_long_jump_evicts_idle_groups_and_keeps_busy_ones() -> None:
    clock = JumpClock()
    limiter = DynamicGroupController(
        configure_group=lambda key: GroupConfig.rate(1, max_queued=4),
        idle_time_to_live=10.0,
        max_active_groups=3,
        clock=clock,
    )
    gate = asyncio.Event()

    async def quick() -> None:
        return None

    busy = asyncio.create_task(limiter.run(gate.wait, group="busy"))
    queued = asyncio.create_task(limiter.run(quick, group="busy"))
    await limiter.run(quick, group="idle")
    await settle()
    await clock.jump(1e9)
    await settle()
    assert limiter.snapshot().active_groups == 1
    assert limiter.group_snapshot("busy") is not None
    assert not queued.done()
    gate.set()
    await asyncio.gather(busy, queued)
    await limiter.aclose()
    assert clock.pending == 0


@pytest.mark.parametrize("start", STARTS)
async def test_accumulator_windows_across_jumps(start: float) -> None:
    for seed in SEEDS:
        random = Random(seed)
        clock = JumpClock(start)
        sizes: list[int] = []

        async def batch(items: Any) -> list[int]:
            sizes.append(len(items))  # noqa: B023
            return list(items)

        box: AsyncAccumulator[int, int] = AsyncAccumulator(
            batch, max_batch_size=4, accumulation_interval=0.1, max_queued=100, clock=clock
        )
        tasks: list[asyncio.Task[int]] = []
        for index in range(60):
            tasks.append(asyncio.create_task(box.submit(index)))
            await settle()
            await clock.jump(random.choice((0.0, 0.0333, 0.1, 0.1000001, 5.0, 1e6)))
        await clock.jump(1.0)
        assert [task.result() for task in tasks] == list(range(60)), f"seed {seed}"
        assert max(sizes) <= 4
        await box.aclose()
        assert clock.pending == 0


# -- coordination -----------------------------------------------------------------


class SkewedClock:
    """A server's time that a test sets by hand, forwards or backwards."""

    def __init__(self) -> None:
        self.at = 1000.0

    def now(self) -> float:
        return self.at

    async def sleep_until(self, deadline: float, /) -> None:
        raise AssertionError("the fake server does not sleep")


@pytest.mark.parametrize("server", ["frozen", "backwards"])
async def test_a_server_clock_that_stops_or_goes_back_never_raises_the_limit(server: str) -> None:
    for seed in SEEDS:
        random = Random(seed)
        clock, server_time = JumpClock(), SkewedClock()
        fake = FakeRedisAdapter(clock=server_time)
        running = peak = 0
        providers = []
        limiters = []
        for name in "ab":
            health = RedisHealthcheck(
                fake,
                key_prefix="p",
                heartbeat_every=5.0,
                stale_after=20.0,
                instance_id=name,
                clock=clock,
            )
            sync = RedisSynchronization(fake, healthcheck=health)
            await health.__aenter__()
            await sync.__aenter__()
            providers.append((sync, health))
            limiters.append(RateController(3, synchronization=sync.scope("s"), clock=clock))

        async def job() -> None:
            nonlocal running, peak
            running += 1
            peak = max(peak, running)
            try:
                await clock.sleep_until(clock.now() + random.choice((0.1, 1.0, 40.0)))  # noqa: B023
            finally:
                running -= 1

        tasks: list[asyncio.Task[None]] = []
        for _ in range(60):
            tasks.append(asyncio.create_task(random.choice(limiters).run(job)))
            await settle()
            if server == "backwards" and random.random() < 0.3:
                server_time.at -= random.choice((0.5, 30.0, 10_000.0))
            await clock.jump(random.choice((0.1, 0.5, 5.0, 25.0)))
        for _ in range(3000):
            if all(task.done() for task in tasks):
                break
            await clock.jump(1.0)
        assert all(task.done() for task in tasks), f"seed {seed}: stalled"
        await asyncio.gather(*tasks)
        assert peak <= 3, f"seed {seed}: {peak} ran under a shared limit of 3"
        for limiter in limiters:
            await limiter.aclose()
        for sync, health in providers:
            await sync.aclose()
            await health.aclose()
        assert fake.stored_keys() == [], f"seed {seed}"


async def test_loose_instances_after_a_long_jump_still_split_the_limit() -> None:
    clock = JumpClock()
    fake = FakeRedisAdapter(clock=clock)
    syncs = []
    limiters = []
    healths = []
    for name in "ab":
        health = RedisHealthcheck(
            fake,
            key_prefix="p",
            heartbeat_every=5.0,
            stale_after=20.0,
            instance_id=name,
            clock=clock,
        )
        sync = LooseRedisSynchronization(healthcheck=health, resample_every=5.0)
        await health.__aenter__()
        await sync.__aenter__()
        healths.append(health)
        syncs.append(sync)
        limiters.append(RateController(4, synchronization=sync.scope("s"), clock=clock))
    for _ in range(3):
        await clock.jump(5.0)
    for seconds in (1e6, 1e9):
        # Longer than `stale_after`: whoever beats first finds the other gone.
        await clock.jump(seconds)
        for _ in range(4):
            await clock.jump(5.0)
        assert [sync.snapshot().live_instances for sync in syncs] == [2, 2]
        assert [limiter.snapshot().synchronization.local_share for limiter in limiters] == [2, 2]
    for limiter in limiters:
        await limiter.aclose()
    for sync in syncs:
        await sync.aclose()
    for health in healths:
        await health.aclose()
    assert clock.pending == 0
