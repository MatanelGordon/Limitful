"""One long-lived object under many jobs: its footprint must not grow per job.

Each test runs equal batches and compares the count of objects the utility keeps
alive, after the first ones have filled whatever is bounded. The batches hold
hundreds of jobs, far more than the tolerance, so one object kept per job fails.
"""

import asyncio
from collections.abc import Awaitable, Callable, Sequence
from typing import Any

import pytest
from _harden_leaks_helpers import TOLERANCE, assert_quiet, footprint

from limitful import (
    AsyncAccumulator,
    DefaultOverclockPolicy,
    DeferredRetryQueue,
    DynamicGroupController,
    EffectiveLimitChanged,
    FixedWindow,
    Group,
    GroupConfig,
    GroupedRateController,
    InMemorySynchronization,
    Probe,
    ProbeScheduler,
    RateController,
    RefillQuota,
    SlidingWindow,
    Strategy,
    ThroughputController,
    TimedOutError,
    TokenBucket,
    UnboundedWait,
    Wait,
    WeightedAsyncAccumulator,
    capture,
    retry,
)
from limitful.testing import ManualClock, settle

BATCH = 200
LONG = 1_000_000.0


async def _stable(batch: Callable[[], Awaitable[None]], *roots: object) -> None:
    """The footprint after five batches is that after two."""
    for _ in range(2):
        await batch()
    await settle()
    before = footprint(*roots)
    for _ in range(3):
        await batch()
    await settle()
    after = footprint(*roots)
    assert after - before <= TOLERANCE, (before, after)


async def _noop(*_: object) -> None:
    return None


async def _fail(*_: object) -> None:
    raise ValueError("no")


async def _cancel_all(tasks: "list[asyncio.Task[Any]]") -> None:
    for task in tasks:
        task.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


Options = Callable[[int], "dict[str, Any]"]


def _mixed(number: int) -> "dict[str, Any]":
    options: dict[str, Any] = {"priority": number % 3}
    if number % 2:
        options["deadline"] = LONG + number
    return options


async def _churn_behind_a_blocker(controller: Any, extra: "dict[str, Any]") -> None:
    """Submit and cancel many jobs behind a running one, then run some."""
    gate = asyncio.Event()
    blocker = asyncio.create_task(controller.run(gate.wait, **extra))
    await settle()
    for start in range(0, BATCH, 20):
        tasks = [
            asyncio.create_task(controller.run(_noop, **extra, **_mixed(number)))
            for number in range(start, start + 20)
        ]
        await settle()
        await _cancel_all(tasks)
    gate.set()
    await blocker
    await asyncio.gather(
        *(controller.run(_noop, **extra) for _ in range(5)),
        capture(controller.run(_fail, **extra)),
    )


async def test_rate_controller_with_long_timers_and_cancelled_jobs() -> None:
    clock = ManualClock()
    controller = RateController(
        1,
        max_queued=50,
        queue_wait_timeout=LONG,
        execution_timeout=LONG,
        clock=clock,
    )

    await _stable(lambda: _churn_behind_a_blocker(controller, {}), controller, clock)

    # Lazy deletion is bounded: at most the slack of cancelled entries.
    assert len(controller._dispatcher.timers._heap) <= 70
    await controller.aclose()
    await assert_quiet(clock)


async def test_cancelled_timers_do_not_pile_up_behind_a_blocked_job() -> None:
    clock = ManualClock()
    controller = RateController(1, max_queued=10, queue_wait_timeout=LONG * 3, clock=clock)
    gate = asyncio.Event()
    blocker = asyncio.create_task(controller.run(gate.wait))
    await settle()
    # A nearer live timer at the head: cancelled ones behind it are not popped.
    anchor = asyncio.create_task(controller.run(_noop, deadline=LONG / 2))
    await settle()
    largest = 0
    for number in range(2000):
        task = asyncio.create_task(controller.run(_noop, deadline=LONG * 2 - number))
        await asyncio.sleep(0)
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        largest = max(largest, len(controller._dispatcher.timers._heap))

    await settle()

    assert largest <= 70
    assert clock.pending_timers <= 1
    gate.set()
    await asyncio.gather(blocker, anchor)
    await controller.aclose()
    await assert_quiet(clock)


def _strategies() -> "dict[str, tuple[Strategy, dict[str, Any]]]":
    return {
        "fixed": (FixedWindow(), {}),
        "sliding": (SlidingWindow(), {}),
        "bucket": (TokenBucket(capacity=5), {}),
        "paced": (SlidingWindow(), {"smooth": True, "minimum_start_spacing": 0.01}),
    }


@pytest.mark.parametrize("name", sorted(_strategies()))
async def test_throughput_controller_over_many_windows(name: str) -> None:
    strategy, more = _strategies()[name]
    clock = ManualClock()
    controller = ThroughputController(
        5, 1, strategy=strategy, max_queued=50, queue_wait_timeout=LONG, clock=clock, **more
    )

    async def batch() -> None:
        # Overlapping jobs: each ends after later ones have started.
        gates = [asyncio.Event() for _ in range(40)]
        running: list[asyncio.Task[Any]] = []
        for number, gate in enumerate(gates):
            running.append(asyncio.create_task(controller.run(gate.wait)))
            await clock.advance(0.5)
            if number >= 7:
                gates[number - 7].set()
            if number % 5 == 0:
                spare = asyncio.create_task(controller.run(_noop, deadline=LONG))
                await settle()
                await _cancel_all([spare])
        for gate in gates:
            gate.set()
        for _ in range(40):
            await clock.advance(1)
        await asyncio.gather(*running, return_exceptions=True)
        await clock.advance(100)

    await _stable(batch, controller, clock)
    await controller.aclose()
    await assert_quiet(clock)


async def test_grouped_controller_with_cancelled_and_timed_out_jobs() -> None:
    clock = ManualClock()
    controller = GroupedRateController(
        groups={
            "a": Group(concurrency=1, max_queued=50, queue_wait_timeout=LONG),
            "b": Group(concurrency=1, max_queued=50, execution_timeout=1),
        },
        global_concurrency=1,
        clock=clock,
    )

    async def batch() -> None:
        await _churn_behind_a_blocker(controller, {"group": "a"})
        for _ in range(10):
            slow = asyncio.create_task(controller.run(asyncio.Event().wait, group="b"))
            await clock.advance(1)
            with pytest.raises(TimedOutError):
                await slow

    await _stable(batch, controller, clock)
    await controller.aclose()
    await assert_quiet(clock)


async def test_deduplicated_and_shared_keys_are_forgotten() -> None:
    clock = ManualClock()
    controller = RateController(2, max_queued=100, clock=clock)
    numbers = iter(range(10**9))

    async def work(key: str) -> str:
        return key

    async def broken(key: str) -> str:
        raise ValueError(key)

    deduplicated = controller.wrap(work, deduplicate_by=lambda key: key)
    shared = controller.wrap(work, share_job_by=lambda key: key)
    failing = controller.wrap(broken, share_job_by=lambda key: key)

    async def batch() -> None:
        for _ in range(20):
            keys = [f"key-{next(numbers)}" for _ in range(4)]
            tasks = [
                asyncio.create_task(wrapper(key))
                for key in keys
                for wrapper in (deduplicated, shared, shared, failing)
            ]
            await asyncio.sleep(0)
            tasks[-1].cancel()
            tasks[-3].cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    # The wrappers hold the key maps, so they are roots too.
    await _stable(batch, controller, deduplicated, shared, failing)
    await controller.aclose()
    await assert_quiet(clock)


async def test_map_left_early_many_times() -> None:
    clock = ManualClock()
    controller = RateController(3, max_queued=10, execution_timeout=LONG, clock=clock)

    async def batch() -> None:
        for round_number in range(20):
            async with controller.map(_noop, range(50), max_pending=8) as results:
                async for _ in results:
                    if round_number % 2:
                        break
                    break
        await settle()

    await _stable(batch, controller, clock)
    await controller.aclose()
    await assert_quiet(clock)


def _dynamic(clock: ManualClock, configure: Callable[[str], GroupConfig]) -> DynamicGroupController:
    return DynamicGroupController(
        configure_group=configure, idle_time_to_live=1, max_active_groups=30, clock=clock
    )


def _every_kind(key: str) -> GroupConfig:
    kind = int(key.rsplit("-", 1)[1]) % 4
    if kind == 0:
        return GroupConfig.rate(1, max_queued=5, queue_wait_timeout=LONG)
    if kind == 1:
        return GroupConfig.throughput(
            1, 2, strategy=SlidingWindow(), max_queued=5, queue_wait_timeout=LONG
        )
    if kind == 2:
        return GroupConfig.throughput(
            1, 2, strategy=TokenBucket(capacity=1), max_queued=5, execution_timeout=LONG
        )
    return GroupConfig.throughput(1, 2, strategy=FixedWindow(), max_queued=5)


async def test_dynamic_key_churn_does_not_grow() -> None:
    clock = ManualClock()
    controller = _dynamic(clock, _every_kind)
    numbers = iter(range(10**9))

    async def batch() -> None:
        for _ in range(12):
            keys = [f"tenant-{next(numbers)}" for _ in range(20)]
            tasks = [
                asyncio.create_task(controller.run(_noop, group=key))
                for key in keys
                for _ in range(3)
            ]
            await settle()
            # Some keys leave a parked job behind, then cancel it.
            await _cancel_all(tasks[1::3])
            await clock.advance(5)
            await asyncio.gather(*tasks, return_exceptions=True)
            await clock.advance(5)
        assert controller.snapshot().active_groups == 0

    await _stable(batch, controller, clock)
    await controller.aclose()
    await assert_quiet(clock)


async def test_dynamic_groups_parked_far_ahead_then_evicted() -> None:
    """A throughput group parked until an hour ahead, emptied and later evicted."""
    clock = ManualClock()
    numbers = iter(range(10**9))

    def configure(key: str) -> GroupConfig:
        if key == "anchor":
            # Parked for ever ahead of every other wake-up.
            return GroupConfig.throughput(1, 10, strategy=SlidingWindow(), max_queued=5)
        return GroupConfig.throughput(
            1, 100, strategy=TokenBucket(capacity=1, initial_tokens=0), max_queued=5
        )

    controller = _dynamic(clock, configure)

    async def batch() -> None:
        for _ in range(12):
            anchor = [asyncio.create_task(controller.run(_noop, group="anchor")) for _ in range(2)]
            tasks = [
                asyncio.create_task(controller.run(_noop, group=f"tenant-{next(numbers)}"))
                for _ in range(20)
            ]
            await settle()
            await _cancel_all(tasks)
            await clock.advance(200)
            await asyncio.gather(*anchor)
            await clock.advance(200)
        assert controller.snapshot().active_groups == 0

    await _stable(batch, controller, clock)
    assert len(controller._dispatcher._sleeping) <= 100
    assert len(controller._dispatcher._turns) <= 100
    await controller.aclose()
    await assert_quiet(clock)


async def test_accumulator_under_cancellations_timeouts_and_flushes() -> None:
    clock = ManualClock()
    limiter = RateController(2, clock=clock)
    undone = 0

    async def handle(items: Sequence[int]) -> list[int | Exception]:
        await clock.sleep_until(clock.now() + 2)
        return [ValueError("one") if item % 7 == 0 else item for item in items]

    async def compensate(_: object) -> None:
        nonlocal undone
        undone += 1

    accumulator: AsyncAccumulator[int, int] = AsyncAccumulator(
        handle,
        max_batch_size=4,
        accumulation_interval=1,
        max_queued=20,
        max_concurrent_batches=2,
        queue_wait_timeout=3,
        item_execution_timeout=1.5,
        batch_execution_timeout=LONG,
        compensate=compensate,
        controller=limiter,
        clock=clock,
    )

    async def batch() -> None:
        for _ in range(10):
            tasks = [asyncio.create_task(accumulator.submit(number)) for number in range(20)]
            flushing = asyncio.create_task(accumulator.flush())
            await settle()
            await _cancel_all([*tasks[::5], flushing])
            for _ in range(20):
                await clock.advance(1)
            await asyncio.gather(*tasks, return_exceptions=True)

    await _stable(batch, accumulator, limiter, clock)
    assert undone
    await accumulator.aclose()
    await limiter.aclose()
    await assert_quiet(clock)


async def test_weighted_accumulator_with_a_waiting_room() -> None:
    clock = ManualClock()

    async def handle(items: Sequence[int]) -> Sequence[int | Exception]:
        return list(items)

    accumulator: WeightedAsyncAccumulator[int, int] = WeightedAsyncAccumulator(
        handle,
        weight=lambda item: item % 3 + 1,
        max_batch_weight=5,
        over_max="reject",
        accumulation_interval=1,
        max_queued=5,
        clock=clock,
    )

    async def batch() -> None:
        for _ in range(10):
            tasks = [asyncio.create_task(accumulator.submit(number)) for number in range(20)]
            await settle()
            await _cancel_all(tasks[1::4])
            await clock.advance(5)
            await asyncio.gather(*tasks, return_exceptions=True)

    await _stable(batch, accumulator, clock)
    await accumulator.aclose()
    await assert_quiet(clock)


async def test_deferred_retry_queue_forgets_finished_jobs() -> None:
    clock = ManualClock()

    async def sometimes(number: int) -> None:
        if number % 2:
            raise ValueError(str(number))

    queue: DeferredRetryQueue[int] = DeferredRetryQueue(
        sometimes, policy=retry(attempts=3, delay=1, clock=clock)
    )

    async def batch() -> None:
        for _ in range(4):
            for number in range(50):
                await queue.submit(number)
            for _ in range(4):
                await clock.advance(1)
        assert queue.snapshot().pending == 0

    await _stable(batch, queue, clock)
    await queue.aclose()
    await assert_quiet(clock)


async def test_one_retry_policy_over_many_calls() -> None:
    clock = ManualClock()
    cached = ValueError("the same instance every time")

    async def fails() -> None:
        raise ValueError("new each time")

    async def fails_the_same() -> None:
        raise cached.with_traceback(None)

    policy = retry(attempts=3, delay=0, clock=clock)

    async def batch() -> None:
        for _ in range(100):
            for fn in (_noop, fails, fails_the_same):
                outcome = asyncio.create_task(capture(policy.run(fn)))
                await settle()
                await outcome
        cached.__traceback__ = None

    await _stable(batch, policy, cached, clock)
    assert len(getattr(cached, "__notes__", [])) <= 3
    await assert_quiet(clock)


async def test_a_probe_read_many_times() -> None:
    clock = ManualClock()
    calls = 0

    async def read() -> int:
        nonlocal calls
        calls += 1
        if calls % 3 == 0:
            raise ValueError(str(calls))
        if calls % 5 == 0:
            await asyncio.Event().wait()  # cancelled at `refresh_timeout`
        return calls

    async with Probe(read, every=1, refresh_timeout=0.5, clock=clock) as probe:

        async def batch() -> None:
            for _ in range(BATCH):
                waiting = asyncio.create_task(probe.refresh())
                gone = asyncio.create_task(probe.refresh())
                await asyncio.sleep(0)
                gone.cancel()
                await clock.advance(1)
                await asyncio.gather(waiting, gone, return_exceptions=True)
            # End every batch just after the same kind of read, so that what is
            # compared is the same state of the probe.
            while calls % 15 != 1:
                await clock.advance(0.25)

        await _stable(batch, probe, clock)
    await assert_quiet(clock)


async def test_a_probe_scheduler_that_outlives_many_probes() -> None:
    clock = ManualClock()
    scheduler = ProbeScheduler(max_concurrent_refreshes=2, clock=clock)

    async def read() -> int:
        return 1

    async def batch() -> None:
        for number in range(100):
            probe = Probe(read, every=5, scheduler=scheduler)
            if number % 2:
                await probe.__aenter__()
                await settle()
            else:
                await probe.refresh()
            await probe.aclose()

    await _stable(batch, scheduler, clock)
    await scheduler.aclose()
    await assert_quiet(clock)


@pytest.mark.parametrize("overflow", [Wait(max_waiting=50), UnboundedWait()])
async def test_callers_waiting_for_room_and_leaving(overflow: "Wait | UnboundedWait") -> None:
    clock = ManualClock()
    controller = RateController(
        1, max_queued=2, overflow=overflow, pre_admission_timeout=LONG, clock=clock
    )

    async def batch() -> None:
        # Two fill the queue; the other eighteen wait for room, then leave.
        await _churn_behind_a_blocker(controller, {})

    await _stable(batch, controller, clock)
    assert controller.snapshot().waiting_for_queue == 0
    await controller.aclose()
    await assert_quiet(clock)


def _overclock() -> DefaultOverclockPolicy:
    return DefaultOverclockPolicy(
        nominal=2, enter_after=1, exit_after=1, max_duration=3, cooldown=1
    )


async def test_an_adaptive_controller_that_keeps_changing_its_limit() -> None:
    clock = ManualClock()
    controller = RateController(4, adaptive=_overclock(), max_queued=50, clock=clock)
    changes = 0

    def count(event: object) -> None:
        nonlocal changes
        changes += isinstance(event, EffectiveLimitChanged)

    controller.subscribe(count)

    async def batch() -> None:
        for _ in range(20):
            gate = asyncio.Event()
            tasks = [asyncio.create_task(controller.run(gate.wait)) for _ in range(12)]
            for _ in range(6):
                await clock.advance(1)
            gate.set()
            await asyncio.gather(*tasks)
            for _ in range(6):
                await clock.advance(1)

    await _stable(batch, controller, clock)
    assert changes > 40
    await controller.aclose()
    await assert_quiet(clock)


async def test_a_throughput_limit_and_quota_changed_while_jobs_run() -> None:
    clock = ManualClock()
    controller = ThroughputController(
        5,
        1,
        strategy=TokenBucket(capacity=5),
        smooth=True,
        quota=RefillQuota(credits=50, every=1, capacity=100, initial_credits=100),
        max_queued=100,
        clock=clock,
    )
    forever = asyncio.Event()
    # One job outlives every batch: nothing started after it may be chained to it.
    long_job = asyncio.create_task(controller.run(forever.wait))
    await settle()

    async def batch() -> None:
        for number in range(BATCH):
            jobs = [asyncio.create_task(controller.run(_noop)) for _ in range(2)]
            await asyncio.sleep(0)
            if number % 3 == 0:
                jobs[1].cancel()
            await controller.update(limit=5 + number % 2, per=1)
            await controller.adjust_quota(1 if number % 2 else -1)
            await clock.advance(1)
            await asyncio.gather(*jobs, return_exceptions=True)

    await _stable(batch, controller, clock)
    forever.set()
    await long_job
    await controller.aclose()
    await assert_quiet(clock)


async def test_two_controllers_sharing_one_in_memory_scope() -> None:
    clock = ManualClock()
    provider = InMemorySynchronization(clock=clock)
    first = RateController(1, synchronization=provider.scope("s"), max_queued=50, clock=clock)
    second = RateController(1, synchronization=provider.scope("s"), max_queued=50, clock=clock)

    async def batch() -> None:
        for _ in range(10):
            gate = asyncio.Event()
            holder = asyncio.create_task(first.run(gate.wait))
            await settle()
            tasks = [asyncio.create_task(second.run(_noop)) for _ in range(20)]
            await settle()
            await _cancel_all(tasks[::2])
            gate.set()
            await holder
            await asyncio.gather(*tasks, return_exceptions=True)

    await _stable(batch, first, second, provider, clock)
    await first.aclose()
    await second.aclose()
    await provider.aclose()
    await assert_quiet(clock)
