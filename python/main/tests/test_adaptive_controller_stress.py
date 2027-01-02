"""Randomized and swept runs of an adaptive `RateController`.

Every run checks the same things: no start ever goes above the limit of that
moment, the limit stays between one and the ceiling, every move is announced,
and shutdown leaves no timer, task or caller behind.
"""

import asyncio
import random
import warnings
from typing import Any

import pytest
from _adaptive_controller_helpers import RefusedError, backing_off, classify
from _core_helpers import Bench, clean_loop, spawn  # noqa: F401

from limitful import (
    AdaptiveCapacityPolicy,
    AdaptiveSample,
    ControllerClosedError,
    DefaultOverclockPolicy,
    EffectiveLimitChanged,
    JobCancelledError,
    JobStarted,
    Keep,
    LimitfulEvent,
    LimitfulWarning,
    Nominal,
    OutcomeClass,
    QueueFullError,
    RateController,
    Reject,
    SetCapacity,
    TimedOutError,
    Wait,
    WaitingRoomFullError,
    adaptive_policy,
)
from limitful._options import Overflow
from limitful.testing import ManualClock, settle

_MEANINGS: tuple[OutcomeClass, ...] = (
    "success",
    "caller-error",
    "transient-failure",
    "throttled",
    "overloaded",
    "ignore",
)
_EXPECTED = (
    RefusedError,
    ValueError,
    asyncio.CancelledError,
    ControllerClosedError,
    JobCancelledError,
    QueueFullError,
    TimedOutError,
    WaitingRoomFullError,
)


def _chaos_policy(rng: random.Random) -> AdaptiveCapacityPolicy[None]:
    def answer(state: None, sample: AdaptiveSample) -> Any:
        assert 0.0 <= sample.utilization <= 1.0
        assert 1 <= sample.effective <= sample.maximum
        roll = rng.randrange(12)
        if roll == 0:
            raise RuntimeError("policy bug")
        if roll == 1:
            return object()
        if roll == 2:
            raise asyncio.CancelledError
        if roll == 3:
            return None, Nominal("rest")
        if roll <= 6:
            return None, Keep("stay")
        return None, SetCapacity(rng.randint(-3, 12), "move")

    return adaptive_policy(
        answer,
        initial=None,
        nominal=rng.choice([None, 1, 2, 9]),
        evaluate_every=rng.choice([0.5, 1.0]),
    )


def _preset(rng: random.Random, signal: list[Any]) -> DefaultOverclockPolicy:
    def safety() -> float | None:
        if signal[0] == "raises":
            raise OSError("metrics backend down")
        value: float | None = signal[0]
        return value

    return DefaultOverclockPolicy(
        nominal=rng.randint(1, 4),
        enter_after=1.0,
        exit_after=1.0,
        max_duration=3.0,
        cooldown=2.0,
        safety=safety,
    )


def _chaos_classify(rng: random.Random) -> Any:
    def means(error: Exception) -> Any:
        roll = rng.randrange(10)
        if roll == 0:
            raise RuntimeError("classifier bug")
        if roll == 1:
            return "nonsense"
        if roll == 2:
            return None
        return rng.choice(_MEANINGS)

    return means


class _Run:
    def __init__(self, seed: int) -> None:
        self.rng = random.Random(seed)
        self.clock = ManualClock()
        self.signal: list[Any] = [0.0]
        self.violations: list[str] = []
        self.tasks: list[asyncio.Task[str]] = []
        self.jobs: list[asyncio.Event] = []
        self.open = False
        rng = self.rng
        policies: list[AdaptiveCapacityPolicy[Any]] = [
            _chaos_policy(rng),
            _preset(rng, self.signal),
            backing_off(),
        ]
        policy = rng.choice(policies)
        overflows: list[Overflow] = [Reject(), Wait(max_waiting=3)]
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", LimitfulWarning)
            self.controller = RateController(
                rng.randint(1, 5),
                max_queued=rng.randint(1, 6),
                overflow=rng.choice(overflows),
                execution_timeout=rng.choice([None, None, 2.5]),
                graceful_shutdown_period=rng.choice([None, 1.5]),
                adaptive=policy,
                classify=rng.choice([None, classify, _chaos_classify(rng)]),
                clock=self.clock,
            )
        self.announced = self.controller.snapshot().effective_concurrency
        self.controller.subscribe(self.watch)

    def ceiling(self) -> int:
        assert self.controller._adaptive is not None
        return self.controller._adaptive.engine.ceiling

    def watch(self, event: LimitfulEvent) -> None:
        seen = self.controller.snapshot()
        if isinstance(event, JobStarted) and seen.in_flight > seen.effective_concurrency:
            self.violations.append(f"start at {seen.in_flight}/{seen.effective_concurrency}")
        if isinstance(event, EffectiveLimitChanged):
            if event.previous != self.announced:
                self.violations.append(f"unannounced move before {event}")
            self.announced = event.current

    def check(self) -> None:
        limit = self.controller.snapshot().effective_concurrency
        if not 1 <= limit <= self.ceiling():
            self.violations.append(f"limit {limit} outside 1..{self.ceiling()}")
        if limit != self.announced:
            self.violations.append(f"gate holds {limit}, last announced {self.announced}")

    async def job(self, gate: asyncio.Event, means: str) -> str:
        if not self.open:
            await gate.wait()
        if means == "bad-payload":
            raise ValueError(means)
        if means != "ok":
            raise RefusedError(self.rng.choice(_MEANINGS))
        return means

    def submit(self) -> None:
        gate = asyncio.Event()
        self.jobs.append(gate)
        means = self.rng.choice(["ok", "ok", "ok", "refused", "bad-payload"])
        self.tasks.append(spawn(self.controller.run(self.job, gate, means)))

    async def step(self) -> None:
        rng = self.rng
        choice = rng.randrange(12)
        if choice <= 3:
            self.submit()
        elif choice <= 5 and self.jobs:
            rng.choice(self.jobs[-8:]).set()
        elif choice == 6 and self.tasks:
            rng.choice(self.tasks[-8:]).cancel()
        elif choice <= 9:
            await self.clock.advance(rng.choice([0.25, 0.5, 1.0, 1.0, 3.0]))
        elif choice == 10:
            assert self.controller._adaptive is not None
            self.controller._adaptive.set_ceiling(rng.randint(1, 6))
        else:
            self.signal[0] = rng.choice([0.0, 0.5, 0.9, None, float("nan"), -1.0, "raises"])
        await settle()
        self.check()

    async def close(self) -> None:
        mode = self.rng.choice(["drain", "cancel-pending"])
        self.open = True
        closing = asyncio.create_task(self.controller.aclose(mode=mode))  # type: ignore[arg-type]  # str
        for gate in self.jobs:
            gate.set()
        for _ in range(20):
            await self.clock.advance(1.0)
            self.check()
            if closing.done():
                break
        assert closing.done(), f"{mode} never finished"
        await closing


@pytest.mark.parametrize("batch", range(10))
async def test_random_runs_keep_the_limit_and_leave_nothing_behind(batch: int) -> None:
    for seed in range(batch * 30, batch * 30 + 30):
        run = _Run(seed)
        for _ in range(60):
            await run.step()
        await run.close()
        results = await asyncio.gather(*run.tasks, return_exceptions=True)

        assert run.violations == [], f"seed {seed}"
        assert run.clock.pending_timers == 0, f"seed {seed}"
        unexpected = [
            r for r in results if isinstance(r, BaseException) and not isinstance(r, _EXPECTED)
        ]
        assert unexpected == [], f"seed {seed}"


# The driver runs inside completions and timer callbacks: a cancellation landing at
# any loop step around them must reach its caller, and leave no timer behind.
@pytest.mark.parametrize("ticks", range(12))
@pytest.mark.parametrize("victim", ["running", "queued", "closer"])
async def test_a_cancellation_at_any_step_around_a_tick(
    clock: ManualClock, ticks: int, victim: str
) -> None:
    bench = Bench()

    async def fails() -> str:
        await bench.job("running")
        raise RefusedError("throttled")

    controller = RateController(1, adaptive=backing_off(), classify=classify, clock=clock)
    tasks = {
        "running": spawn(controller.run(fails)),
        "queued": spawn(controller.run(bench.job, "queued")),
    }
    await settle()
    closing = asyncio.create_task(controller.aclose()) if victim == "closer" else None
    advancing = asyncio.create_task(clock.advance(1.0))
    bench.release("running")
    for _ in range(ticks):
        await asyncio.sleep(0)

    target: asyncio.Task[Any] = closing if closing is not None else tasks[victim]
    accepted = target.cancel()
    await asyncio.wait((target,))
    assert target.cancelled() == accepted

    bench.release_all()
    await advancing
    await controller.aclose()
    await asyncio.gather(*tasks.values(), return_exceptions=True)
    assert clock.pending_timers == 0
    assert controller.snapshot().in_flight == 0
