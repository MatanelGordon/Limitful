"""Every injected function and listener misbehaves, at random, from a fixed seed.

Functions raise `Exception`, `CancelledError` or another `BaseException`, or
return junk; listeners also re-enter: they submit, cancel, query, update and
close. Whatever they do, every caller is answered, no limit is exceeded, no
slot leaks, close returns, and no task or timer is left.

`LIMITFUL_HARDEN_SEEDS=2000` runs that many seeds per scenario. A failure names
its seed, and the same seed replays it.
"""

import asyncio
import os
import warnings
from collections.abc import Awaitable, Callable, Sequence
from random import Random
from typing import Any

import pytest
from _harden_faults_helpers import StepClock, finish, loop_is_idle

from limitful import (
    AsyncAccumulator,
    Compensation,
    DynamicGroupController,
    FixedWindow,
    Group,
    GroupConfig,
    GroupedRateController,
    Keep,
    LimitfulEvent,
    Nominal,
    Probe,
    RateController,
    SetCapacity,
    SlidingWindow,
    ThroughputController,
    TokenBucket,
    Wait,
    WeightedAsyncAccumulator,
    adaptive_policy,
    exponential_backoff,
    retry,
)

SEEDS = range(int(os.environ.get("LIMITFUL_HARDEN_SEEDS", "30")))


class Odd(BaseException):
    """A `BaseException` that is neither a cancellation nor a stop signal."""


class Chaos:
    """One seeded source of misbehaviour, and the callers it has to account for."""

    def __init__(self, seed: int) -> None:
        self.random = Random(seed)
        self.clock = StepClock()
        self.callers: list[asyncio.Task[object]] = []
        self.left = 40  # callers a listener may still add
        self.calm = False
        self.submit: Callable[[], Awaitable[object]] | None = None
        self.close: Callable[[str], Awaitable[None]] | None = None
        self.poke: list[Callable[[], object]] = []
        self.closers: list[asyncio.Task[None]] = []

    def fail(self, odds: float = 0.1) -> None:
        """Raise something, sometimes."""
        if self.calm or self.random.random() >= odds:
            return
        kind = self.random.choice((ValueError, KeyError, asyncio.CancelledError, Odd))
        raise kind("chaos")

    def add_caller(self) -> None:
        if self.submit is None or self.left <= 0:
            return
        self.left -= 1
        self.callers.append(asyncio.ensure_future(self.submit()))

    def cancel_caller(self) -> None:
        if self.callers:
            self.random.choice(self.callers).cancel()

    def begin_close(self) -> None:
        if self.close is not None and len(self.closers) < 3:
            mode = self.random.choice(("drain", "cancel-pending"))
            self.closers.append(asyncio.ensure_future(self.close(mode)))

    def act(self) -> None:
        """One thing a listener, or the world, does."""
        pick = self.random.random()
        if pick < 0.35:
            self.add_caller()
        elif pick < 0.5:
            self.cancel_caller()
        elif pick < 0.515:
            self.begin_close()
        elif pick < 0.7 and self.poke:
            try:
                self.random.choice(self.poke)()
            except (ValueError, TypeError, RuntimeError) as refused:
                assert str(refused)
            except Exception as refused:
                assert type(refused).__module__.startswith("limitful"), repr(refused)

    def listener(self, event: LimitfulEvent) -> None:
        if self.calm:
            return
        if self.random.random() < 0.2:
            self.act()
        self.fail()

    async def job(self) -> int:
        shape = self.random.randrange(6)
        for _ in range(self.random.randrange(4)):
            await asyncio.sleep(0)
        if shape == 0:
            self.fail(0.7)
        elif shape == 1:
            await self.clock.sleep_until(self.clock.now() + self.random.choice((0.5, 1.0, 3.0)))
        elif shape == 2:
            # Slow to stop: it finishes its own cleanup after a cancellation.
            try:
                await self.clock.sleep_until(self.clock.now() + 2.0)
            except asyncio.CancelledError:
                await asyncio.sleep(0)
                await asyncio.sleep(0)
                raise
        return 1

    async def run(self) -> None:
        """Random turns, then quiet down and require that everything ends."""
        for _ in range(self.random.randrange(4, 12)):
            self.add_caller()
        for _ in range(300):
            if self.random.random() < 0.15:
                self.act()
            await asyncio.sleep(0)
            if loop_is_idle() or self.random.random() < 0.01:
                self.clock.fire_next()
        self.calm = True
        for turn in range(20_000):
            waiting = [t for t in (*self.callers, *self.closers) if not t.done()]
            if not waiting:
                break
            await asyncio.sleep(0)
            if all(t.done() for t in waiting):
                continue
            if loop_is_idle() and not self.clock.fire_next():
                raise AssertionError(f"nothing can run: {waiting[:3]} at turn {turn}")
        else:
            raise AssertionError("still busy")
        for task in (*self.callers, *self.closers):
            if not task.cancelled():
                task.exception()  # retrieved: any outcome is an answer
        for task in self.closers:
            assert not task.cancelled() and task.exception() is None, task


class Count:
    def __init__(self) -> None:
        self.now = 0
        self.peak = 0

    async def around(self, work: Callable[[], Awaitable[int]]) -> int:
        self.now += 1
        self.peak = max(self.peak, self.now)
        try:
            return await work()
        finally:
            self.now -= 1


def require_balanced(totals: Any) -> None:
    # A caller that left the waiting room is counted as ended and never as accepted.
    ended = totals.succeeded + totals.failed + totals.cancelled + totals.timed_out
    assert ended >= totals.accepted, f"accepted jobs without an outcome: {totals}"


@pytest.fixture(autouse=True)
def quiet_loop(loop_errors: list[dict[str, Any]]) -> list[dict[str, Any]]:
    # Reports of what chaos raised are expected; anything about the library is not.
    return loop_errors


def require_only_chaos(loop_errors: list[dict[str, Any]]) -> None:
    for context in loop_errors:
        error = context.get("exception")
        text = f"{context.get('message')} {error!r}"
        assert "chaos" in text, context
    loop_errors.clear()


def seeded(check: Callable[[int], Awaitable[None]]) -> Callable[..., Awaitable[None]]:
    async def test(loop_errors: list[dict[str, Any]]) -> None:
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", category=UserWarning)
            for seed in SEEDS:
                try:
                    await check(seed)
                    require_only_chaos(loop_errors)
                except BaseException as error:
                    raise AssertionError(f"seed {seed}: {error!r}") from error

    return test


def policy_of(chaos: Chaos) -> Any:
    def sample(state: int, reading: Any) -> Any:
        chaos.fail(0.2)
        proposal = chaos.random.choice(
            (
                Keep("k"),
                SetCapacity(chaos.random.randrange(1, 12), "s"),
                Nominal("n"),
                "junk",
            )
        )
        return state + 1, proposal

    return adaptive_policy(sample, initial=0, evaluate_every=1.0)


def classify_of(chaos: Chaos) -> Callable[[Exception], Any]:
    def classify(error: Exception) -> Any:
        chaos.fail(0.2)
        return chaos.random.choice(
            ("ignore", "retry", "overload", "throttle", "transient", "junk", None)
        )

    return classify


def key_of(chaos: Chaos) -> Callable[[], int]:
    def key() -> int:
        chaos.fail(0.15)
        return chaos.random.randrange(3)

    return key


# -- RateController --------------------------------------------------------------


@seeded
async def _rate(seed: int) -> None:
    chaos = Chaos(seed)
    pick = chaos.random
    limit = pick.randrange(1, 4)
    limiter = RateController(
        limit,
        max_queued=pick.randrange(1, 4),
        overflow=pick.choice((Wait(max_waiting=4), Wait(max_waiting=1))),
        pre_admission_timeout=pick.choice((None, 2.0)),
        queue_wait_timeout=pick.choice((None, 2.5)),
        execution_timeout=pick.choice((None, 1.5)),
        graceful_shutdown_period=pick.choice((None, 1.0)),
        adaptive=policy_of(chaos) if pick.random() < 0.5 else None,
        classify=classify_of(chaos),
        clock=chaos.clock,
    )
    limiter.subscribe(chaos.listener)
    count = Count()

    def run(**options: Any) -> Awaitable[object]:
        return limiter.run(count.around, chaos.job, **options)

    shared = limiter.wrap(lambda: count.around(chaos.job), share_job_by=key_of(chaos))
    once = limiter.wrap(lambda: count.around(chaos.job), deduplicate_by=key_of(chaos))

    async def slot() -> None:
        async with limiter.slot():
            await count.around(chaos.job)

    async def mapped() -> None:
        async def one(_: int) -> int:
            return await count.around(chaos.job)

        mapper: Any = limiter.map  # `capture` is picked at run time
        async with mapper(one, range(4), max_pending=1, capture=pick.random() < 0.5) as out:
            async for _ in out:
                pass

    async def submit() -> object:
        kind = pick.randrange(6)
        if kind == 0:
            return await shared()
        if kind == 1:
            return await once()
        if kind == 2:
            await slot()
            return None
        if kind == 3:
            await mapped()
            return None
        if kind == 4:
            return await run(deadline=pick.choice((0.0, 1.0, 5.0)), priority=pick.randrange(3))
        return await run()

    chaos.submit = submit
    chaos.close = lambda mode: limiter.aclose(mode=mode)  # type: ignore[arg-type]
    chaos.poke = [limiter.snapshot, limiter.can_start_now, limiter.estimated_start_at]
    await chaos.run()
    await finish(asyncio.ensure_future(limiter.aclose()), chaos.clock)
    shot = limiter.snapshot()
    assert (shot.in_flight, shot.queued, shot.waiting_for_queue) == (0, 0, 0), shot
    require_balanced(shot.totals)
    assert count.peak <= limit and count.now == 0, (count.peak, limit)


test_rate_controller_survives_misbehaving_callbacks = _rate


# -- ThroughputController ----------------------------------------------------------


@seeded
async def _throughput(seed: int) -> None:
    chaos = Chaos(seed)
    pick = chaos.random
    limiter = ThroughputController(
        pick.randrange(1, 5),
        1.0,
        strategy=pick.choice((FixedWindow(), SlidingWindow(), TokenBucket(capacity=3))),
        max_queued=pick.randrange(1, 5),
        overflow=Wait(max_waiting=4),
        queue_wait_timeout=pick.choice((None, 4.0)),
        execution_timeout=pick.choice((None, 1.5)),
        graceful_shutdown_period=pick.choice((None, 1.0)),
        adaptive=policy_of(chaos) if pick.random() < 0.4 else None,
        classify=classify_of(chaos),
        clock=chaos.clock,
    )
    limiter.subscribe(chaos.listener)
    count = Count()

    async def submit() -> object:
        return await limiter.run(
            count.around, chaos.job, cost=pick.choice((1, 1, 2)), priority=pick.randrange(3)
        )

    def update() -> None:
        asyncio.ensure_future(
            limiter.update(
                limit=pick.choice((None, 1, 3, 6)),
                per=pick.choice((None, 0.5, 2.0)),
                strategy=pick.choice((None, FixedWindow(), SlidingWindow())),
                max_queued=pick.choice((None, 1, 8)),
            )
        ).add_done_callback(lambda done: done.exception())

    chaos.submit = submit
    chaos.close = lambda mode: limiter.aclose(mode=mode)  # type: ignore[arg-type]
    chaos.poke = [limiter.snapshot, limiter.can_start_now, limiter.estimated_start_at, update]
    await chaos.run()
    await finish(asyncio.ensure_future(limiter.aclose()), chaos.clock)
    shot = limiter.snapshot()
    assert (shot.in_flight, shot.queued, shot.waiting_for_queue) == (0, 0, 0), shot
    require_balanced(shot.totals)


test_throughput_controller_survives_misbehaving_callbacks = _throughput


# -- grouped and dynamic ------------------------------------------------------------


@seeded
async def _grouped(seed: int) -> None:
    chaos = Chaos(seed)
    pick = chaos.random
    limiter = GroupedRateController(
        groups={"a": Group(concurrency=1, max_queued=2), "b": Group(concurrency=2, max_queued=3)},
        global_concurrency=pick.choice((None, 1, 2)),
        graceful_shutdown_period=pick.choice((None, 1.0)),
        clock=chaos.clock,
    )
    limiter.subscribe(chaos.listener)
    counts = {"a": Count(), "b": Count()}
    total = Count()

    def group_by(name: str) -> str:
        chaos.fail(0.15)
        return pick.choice((name, name, name, "unknown"))

    async def job(name: str) -> int:
        return await total.around(lambda: counts[name].around(chaos.job))

    async def named(name: str) -> int:
        return await total.around(lambda: counts[name].around(chaos.job))

    wrapped = limiter.wrap(job, group_by=lambda name: name, share_job_by=lambda name: name)
    routed = limiter.wrap(job, group_by=group_by)

    async def submit() -> object:
        name = pick.choice("ab")
        kind = pick.randrange(3)
        if kind == 0:
            return await wrapped(name)
        if kind == 1:
            # `group_by` may send the call to another queue than the job counts itself in.
            return await limiter.run(named, name, group=name)
        async with limiter.slot(group=name):
            return await total.around(lambda: counts[name].around(chaos.job))

    chaos.submit = submit
    chaos.close = lambda mode: limiter.aclose(mode=mode)  # type: ignore[arg-type]
    chaos.poke = [limiter.snapshot, lambda: limiter.can_start_now("a")]
    await chaos.run()
    assert routed is not None
    await finish(asyncio.ensure_future(limiter.aclose()), chaos.clock)
    shot = limiter.snapshot()
    assert shot.in_flight == 0, shot
    for group in shot.groups.values():
        assert (group.queued, group.waiting_for_queue) == (0, 0)
        require_balanced(group.totals)
    assert counts["a"].peak <= 1 and counts["b"].peak <= 2, (counts["a"].peak, counts["b"].peak)
    ceiling = limiter.options.global_concurrency
    assert ceiling is None or total.peak <= ceiling, (total.peak, ceiling)


test_grouped_controller_survives_misbehaving_callbacks = _grouped


@seeded
async def _dynamic(seed: int) -> None:
    chaos = Chaos(seed)
    pick = chaos.random
    ceiling = pick.choice((None, 2))

    def configure(key: str) -> GroupConfig:
        chaos.fail(0.15)
        if pick.random() < 0.05:
            return "junk"  # type: ignore[return-value]
        if key == "c":
            return GroupConfig.throughput(2, 1.0, strategy=SlidingWindow(), max_queued=3)
        return GroupConfig.rate(
            1,
            max_queued=3,
            overflow=Wait(max_waiting=2),
            queue_wait_timeout=pick.choice((None, 2.0)),
            execution_timeout=pick.choice((None, 1.5)),
            adaptive=policy_of(chaos) if pick.random() < 0.3 else None,
            classify=classify_of(chaos),
        )

    limiter = DynamicGroupController(
        configure_group=configure,
        idle_time_to_live=pick.choice((0.5, 2.0)),
        max_active_groups=pick.randrange(1, 4),
        global_concurrency=ceiling,
        graceful_shutdown_period=pick.choice((None, 1.0)),
        clock=chaos.clock,
    )
    limiter.subscribe(chaos.listener)
    counts = {key: Count() for key in "abcd"}
    total = Count()

    async def job(key: str) -> int:
        return await total.around(lambda: counts[key].around(chaos.job))

    async def submit() -> object:
        key = pick.choice("abcd")
        if pick.random() < 0.3:
            async with limiter.slot(group=key):
                return await total.around(lambda: counts[key].around(chaos.job))
        return await limiter.run(job, key, group=key)

    chaos.submit = submit
    chaos.close = lambda mode: limiter.aclose(mode=mode)  # type: ignore[arg-type]
    chaos.poke = [
        limiter.snapshot,
        lambda: limiter.can_start_now(pick.choice("abcd")),
        lambda: limiter.group_snapshot(pick.choice("abcd")),
        lambda: limiter.estimated_start_at(pick.choice("abcd")),
    ]
    await chaos.run()
    await finish(asyncio.ensure_future(limiter.aclose()), chaos.clock)
    require_balanced(limiter.snapshot().totals)
    # A group with live work is never dropped, so no key ever runs above its limit.
    assert all(counts[key].peak <= 1 for key in "abd"), {k: c.peak for k, c in counts.items()}
    assert ceiling is None or total.peak <= ceiling, (total.peak, ceiling)


test_dynamic_controller_survives_misbehaving_callbacks = _dynamic


# -- accumulators -------------------------------------------------------------------


@seeded
async def _accumulator(seed: int) -> None:
    chaos = Chaos(seed)
    pick = chaos.random
    slots = pick.randrange(1, 3)
    limiter = (
        RateController(
            1,
            max_queued=pick.randrange(1, 3),
            execution_timeout=pick.choice((None, 1.5)),
            queue_wait_timeout=pick.choice((None, 2.0)),
            clock=chaos.clock,
        )
        if pick.random() < 0.5
        else None
    )
    count = Count()
    sent: list[int] = []

    async def batch(items: Sequence[int]) -> Any:
        sent.extend(items)
        await count.around(chaos.job)
        chaos.fail(0.2)
        shape = pick.randrange(6)
        if shape == 0:
            return [ValueError("one")] * len(items)
        if shape == 1:
            return "junk"
        if shape == 2:
            return [asyncio.CancelledError()] * (len(items) + 1)
        return list(items)

    async def compensate(context: Compensation[int, int]) -> None:
        await asyncio.sleep(0)
        chaos.fail(0.3)

    def weigh(item: int) -> int:
        chaos.fail(0.1)
        return pick.choice((1, 2, 3, 9, 0))

    common: dict[str, Any] = {
        "accumulation_interval": 1.0,
        "max_queued": pick.randrange(1, 5),
        "overflow": Wait(max_waiting=3),
        "max_concurrent_batches": slots,
        "pre_admission_timeout": pick.choice((None, 2.0)),
        "queue_wait_timeout": pick.choice((None, 3.0)),
        "item_execution_timeout": pick.choice((None, 1.0)),
        "batch_execution_timeout": pick.choice((None, 2.0)),
        "compensate": compensate,
        "controller": limiter,
        "clock": chaos.clock,
    }
    box: AsyncAccumulator[int, int]
    if pick.random() < 0.5:
        box = WeightedAsyncAccumulator(
            batch,
            max_batch_weight=4,
            weight=weigh,
            over_max=pick.choice(("reject", "run-alone")),
            **common,
        )
    else:
        box = AsyncAccumulator(batch, max_batch_size=pick.randrange(1, 4), **common)
    box.subscribe(chaos.listener)
    numbers = iter(range(10_000))

    async def submit() -> object:
        return await box.submit(next(numbers))

    async def flush() -> None:
        await box.flush()

    chaos.submit = submit
    chaos.close = lambda mode: box.aclose(mode=mode)  # type: ignore[arg-type]
    chaos.poke = [box.snapshot, lambda: chaos.callers.append(asyncio.ensure_future(flush()))]
    await chaos.run()
    # The controller's own tasks may still be there until it is closed too.
    await finish(
        asyncio.ensure_future(box.aclose()), chaos.clock, allowed=0 if limiter is None else 9
    )
    if limiter is not None:
        await finish(asyncio.ensure_future(limiter.aclose()), chaos.clock)
    shot = box.snapshot()
    assert (shot.queued, shot.in_flight_batches) == (0, 0), shot
    require_balanced(shot.totals)
    assert count.peak <= slots and count.now == 0
    assert limiter is None or count.peak <= 1
    # A controller may not retry here, so no item reaches the batch function twice.
    assert len(sent) == len(set(sent)), sorted(sent)


test_accumulator_survives_misbehaving_callbacks = _accumulator


# -- retry and probe ------------------------------------------------------------------


@seeded
async def _retry(seed: int) -> None:
    chaos = Chaos(seed)
    pick = chaos.random
    limiter = RateController(2, clock=chaos.clock)
    count = Count()

    def backoff(context: Any) -> Any:
        chaos.fail(0.2)
        return pick.choice((0.0, 0.5, 2.0, -1.0, float("nan"), "junk"))

    def classify(error: Exception, context: Any) -> Any:
        chaos.fail(0.2)
        return pick.choice(("ignore", "retry", "overload", "junk"))

    def on_event(event: Any) -> None:
        chaos.listener(event)

    async def submit() -> object:
        options: dict[str, Any] = {
            "attempts": pick.randrange(1, 4),
            "clock": chaos.clock,
            "on_event": on_event,
        }
        if pick.random() < 0.5:
            options["backoff"] = pick.choice((backoff, exponential_backoff(base=0.5, maximum=4.0)))
        if pick.random() < 0.5:
            options["classify"] = classify
        policy = retry(**options)
        if pick.random() < 0.5:
            return await limiter.run(policy(lambda: count.around(chaos.job)))
        return await policy(limiter.wrap(lambda: count.around(chaos.job)))()

    chaos.submit = submit
    chaos.close = lambda mode: limiter.aclose(mode=mode)  # type: ignore[arg-type]
    await chaos.run()
    await finish(asyncio.ensure_future(limiter.aclose()), chaos.clock)
    shot = limiter.snapshot()
    assert (shot.in_flight, shot.queued) == (0, 0), shot
    require_balanced(shot.totals)
    assert count.peak <= 2 and count.now == 0


test_retry_survives_misbehaving_callbacks = _retry


@seeded
async def _probe(seed: int) -> None:
    chaos = Chaos(seed)
    pick = chaos.random
    count = Count()

    async def read() -> int:
        value = await count.around(chaos.job)
        chaos.fail(0.3)
        return value

    probe = Probe(read, every=1.0, refresh_timeout=pick.choice((None, 1.5)), clock=chaos.clock)
    probe.subscribe(chaos.listener)
    await probe.__aenter__()

    async def submit() -> object:
        await probe.refresh()
        return None

    chaos.submit = submit
    chaos.close = lambda mode: probe.aclose(mode=mode)  # type: ignore[arg-type]
    chaos.poke = [probe.snapshot]
    await chaos.run()
    await finish(asyncio.ensure_future(probe.aclose()), chaos.clock)
    # One read at a time.
    assert count.peak <= 1 and count.now == 0


test_probe_survives_misbehaving_callbacks = _probe
