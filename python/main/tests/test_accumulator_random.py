"""Random operations, each run checked against the accumulator's invariants.

Submit, cancel, advance, release, raise, short result, flush, drain and
cancel-pending, with flush and `aclose` calls cancelled too. A failure names its
seed, so it replays exactly.
"""

import asyncio
import random
import sys
import warnings
from collections import Counter
from collections.abc import Sequence
from typing import Any, Literal

import pytest
from _accumulator_helpers import KINDS, Kind

from limitful import (
    AsyncAccumulator,
    BatchFinished,
    BatchStarted,
    Compensation,
    ContractViolationError,
    JobFinished,
    JobRejected,
    LimitfulWarning,
    RateController,
    Reject,
    Wait,
    WeightedAsyncAccumulator,
)
from limitful.testing import EventRecorder, ManualClock, settle

SEEDS = range(20)
EAGER = (False, True) if sys.version_info >= (3, 12) else (False,)
How = Literal["ok", "raise", "short"]


class World:
    """One random accumulator, what was done to it, and what it did."""

    def __init__(self, seed: int, kind: Kind, gated: bool) -> None:
        self.rng = rng = random.Random(seed)
        self.clock = ManualClock()
        self.weighted = kind == "weighted"
        self.run_alone = rng.random() < 0.5
        self.keyed = rng.random() < 0.3
        self.size = rng.randint(1, 4)
        self.max_weight = rng.randint(3, 8)
        self.slots = rng.randint(1, 3)
        self.max_queued = rng.randint(1, 8)
        self.sent: Counter[int] = Counter()
        self.weights: dict[int, int] = {}
        self.gates: list[asyncio.Future[How]] = []
        self.left: set[int] = set()
        self.compensated: Counter[int] = Counter()
        self.compensations: Counter[str] = Counter()
        self.running = 0
        self.peak = 0
        self.problems: list[str] = []
        self.tasks: dict[int, asyncio.Task[str]] = {}
        self.calls: list[asyncio.Task[None]] = []
        self.number = 0
        self.gate = RateController(
            rng.randint(1, 2),
            max_queued=rng.choice([1, 2, 50]),
            execution_timeout=rng.choice([None, None, 1.3]),
            queue_wait_timeout=rng.choice([None, None, 0.9]),
            clock=self.clock,
        )
        self.compensating = rng.random() < 0.5
        with warnings.catch_warnings():
            # Senseless setups are part of what is tried.
            warnings.simplefilter("ignore", LimitfulWarning)
            self.acc = self._build(gated)
        self.events = EventRecorder()
        self.acc.subscribe(self.events)

    def _build(self, gated: bool) -> AsyncAccumulator[int, str]:
        rng = self.rng
        common: dict[str, Any] = {
            "accumulation_interval": rng.choice([0.5, 1.0]),
            "max_queued": self.max_queued,
            "max_concurrent_batches": self.slots,
            "overflow": rng.choice([Reject(), Wait(max_waiting=rng.randint(1, 4))]),
            "pre_admission_timeout": rng.choice([None, 0.4]),
            "queue_wait_timeout": rng.choice([None, 0.7, 2.0]),
            "item_execution_timeout": rng.choice([None, 0.6]),
            "batch_execution_timeout": rng.choice([None, 1.1]),
            "compensate": self.compensate if self.compensating else None,
            "controller": self.gate if gated else None,
            "clock": self.clock,
        }
        if self.keyed:
            batch: Any = self.keyed_batch
            common["key"] = int
        else:
            batch = self.batch
            common["mismatch"] = rng.choice(["fail-batch", "fail-missing"])
        if not self.weighted:
            return AsyncAccumulator(batch, max_batch_size=self.size, **common)
        return WeightedAsyncAccumulator(
            batch,
            weight=lambda number: self.weights[number],
            max_batch_weight=self.max_weight,
            over_max="run-alone" if self.run_alone else "reject",
            **common,
        )

    # The user's functions.

    async def _call(self, items: Sequence[int]) -> tuple[How, list[str | Exception]]:
        self.running += 1
        self.peak = max(self.peak, self.running)
        self._check_batch(items)
        gate: asyncio.Future[How] = asyncio.get_running_loop().create_future()
        self.gates.append(gate)
        results: list[str | Exception] = [
            f"r{number}" if number % 7 else ValueError(number) for number in items
        ]
        try:
            how = await gate
        except asyncio.CancelledError:
            if self.rng.random() < 0.3:  # a function that ignores its cancellation
                await asyncio.sleep(0)
                return "ok", results
            raise
        finally:
            self.running -= 1
        if how == "raise":
            raise KeyError("boom")
        return how, results

    def _check_batch(self, items: Sequence[int]) -> None:
        for number in items:
            self.sent[number] += 1
            if number in self.left:
                self.problems.append(f"{number} ran after it left")
        alone = self.run_alone and len(items) == 1
        if not self.weighted and len(items) > self.size:
            self.problems.append("oversize")
        if self.weighted and not alone and self._total(items) > self.max_weight:
            self.problems.append("overweight")

    def _total(self, items: Sequence[int]) -> int:
        return sum(self.weights[number] for number in items)

    async def batch(self, items: Sequence[int]) -> list[str | Exception]:
        how, results = await self._call(items)
        return results[:-1] if how == "short" else results

    async def keyed_batch(self, items: Sequence[int]) -> dict[int, str | Exception]:
        how, results = await self._call(items)
        keyed = dict(zip(items, results, strict=True))
        if how == "short":
            del keyed[items[-1]]
        return keyed

    async def compensate(self, context: Compensation[int, str]) -> None:
        self.compensations[context.batch_id] += 1
        for entry in context.affected:
            self.compensated[entry.item] += 1
        if self.rng.random() < 0.3:
            await self.clock.sleep_until(self.clock.now() + 0.3)
        if self.rng.random() < 0.3:
            raise RuntimeError("compensation")

    # The operations.

    def submit(self) -> None:
        self.number += 1
        extra = 2 if self.rng.random() < 0.2 else 0
        self.weights[self.number] = self.rng.randint(1, self.max_weight + extra)
        call = self.acc.submit(self.number, id=str(self.number))
        self.tasks[self.number] = asyncio.create_task(call)

    async def flush(self, before: list["asyncio.Task[str]"]) -> None:
        await self.acc.flush()
        if not all(task.done() for task in before):
            self.problems.append("flush returned before an earlier submission ended")

    async def operate(self) -> None:
        rng = self.rng
        choice = rng.random()
        if choice < 0.42:
            self.submit()
        elif choice < 0.55 and self.tasks:
            number = rng.choice(list(self.tasks))
            if not self.tasks[number].done():
                self.tasks[number].cancel()
                if rng.random() < 0.5:
                    await settle()
                    if not self.sent[number]:
                        self.left.add(number)
        elif choice < 0.70 and self.gates:
            gate = self.gates.pop(rng.randrange(len(self.gates)))
            if not gate.done():
                answers: tuple[How, ...] = ("ok", "ok", "ok", "raise", "short")
                gate.set_result(rng.choice(answers))
        elif choice < 0.84:
            await self.clock.advance(rng.choice([0.1, 0.3, 0.5]))
        elif choice < 0.91:
            self.calls.append(asyncio.create_task(self.flush(list(self.tasks.values()))))
        elif choice < 0.93:
            self.calls.append(asyncio.create_task(self.acc.aclose()))
        elif choice < 0.97 and self.calls:
            rng.choice(self.calls).cancel()
        else:
            await settle()
        if rng.random() < 0.5:
            await settle()
            self.left.update(
                number
                for number, task in self.tasks.items()
                if task.done() and not self.sent[number]
            )

    async def close(self) -> None:
        mode: Literal["drain", "cancel-pending"] = self.rng.choice(["drain", "cancel-pending"])
        closing = asyncio.create_task(self.acc.aclose(mode=mode))
        for _ in range(300):
            await settle()
            if closing.done():
                break
            if mode == "drain" or self.rng.random() >= 0.5:
                for gate in self.gates:
                    if not gate.done():
                        gate.set_result("ok")
                self.gates.clear()
            await self.clock.advance(0.3)
        assert closing.done(), "aclose never returned"
        await closing
        await settle()

    # The invariants.

    def check(self) -> None:
        assert self.running == 0
        assert all(task.done() for task in self.tasks.values()), "a caller hangs"
        assert all(call.done() for call in self.calls), "a flush or aclose hangs"
        for call in self.calls:
            if not call.cancelled():
                call.result()
        assert self.peak <= self.slots
        assert self.problems == []
        assert all(count == 1 for count in self.sent.values())
        self._check_events()
        if self.compensating:
            self._check_compensation()
        assert self.acc.snapshot().totals.started == sum(self.sent.values())

    def _check_events(self) -> None:
        finished = Counter(event.job_id for event in self.events.of_type(JobFinished))
        rejected = Counter(event.job_id for event in self.events.of_type(JobRejected))
        assert all(count == 1 for count in (finished + rejected).values())
        # A task cancelled before its first step submitted nothing.
        expected = {
            str(number)
            for number, task in self.tasks.items()
            if not task.cancelled() or str(number) in finished
        }
        assert set(finished) | set(rejected) == expected
        ends = self.events.of_type(BatchFinished)
        started = Counter(event.batch_id for event in self.events.of_type(BatchStarted))
        assert started == Counter(event.batch_id for event in ends)
        assert all(event.error is not None for event in ends if event.outcome == "failed")
        assert all(count == 1 for count in self.compensations.values())

    def _check_compensation(self) -> None:
        """Compensation covers exactly the items whose callers did not get their entry."""
        answers = (KeyError, ValueError, ContractViolationError)
        for number in self.sent:
            task = self.tasks[number]
            got = not task.cancelled() and (
                task.exception() is None or isinstance(task.exception(), answers)
            )
            assert self.compensated[number] == (0 if got else 1), (number, task)


@pytest.mark.parametrize("seed", SEEDS)
@pytest.mark.parametrize("eager", EAGER)
@pytest.mark.parametrize("gated", [False, True], ids=["alone", "rate-controller"])
@pytest.mark.parametrize("kind", KINDS)
async def test_random_operations_keep_the_invariants(
    kind: Kind, gated: bool, eager: bool, seed: int, loop_errors: list[dict[str, Any]]
) -> None:
    if eager and sys.version_info >= (3, 12):
        asyncio.get_running_loop().set_task_factory(asyncio.eager_task_factory)
    world = World(seed, kind, gated)
    for _ in range(world.rng.randint(10, 60)):
        await world.operate()
        snapshot = world.acc.snapshot()
        assert snapshot.queued <= world.max_queued
        assert snapshot.in_flight_batches <= world.slots
    await world.close()
    world.check()
    await world.gate.aclose(mode="cancel-pending")
    await settle()
    assert world.clock.pending_timers == 0
    assert asyncio.all_tasks() == {asyncio.current_task()}
    assert loop_errors == []
    for task in world.tasks.values():
        if not task.cancelled():
            task.exception()
