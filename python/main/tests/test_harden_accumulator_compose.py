"""Random accumulators over borrowed controllers, grouped and dynamic ones included.

A `GroupedRateController` or `DynamicGroupController` needs `group=`, so it is borrowed
through an adapter that picks one per batch. Two accumulators share each controller,
jobs of the controller submit into them too, and the controller is sometimes closed
first. Checked from inside the batch function, the compensation and the events:

- a batch never exceeds its size or weight bound (one over-max item alone excepted);
- never more batches at once than the accumulator, or the controller's limit, allows;
- a throughput limit holds for the batch starts;
- every submit ends exactly once, and the totals add up;
- each item whose caller did not get its entry is compensated once, and only those,
  and `aclose` returns only after every compensation has ended;
- nothing runs after close, and no timer is left.

`LIMITFUL_HARDEN_SEEDS=<count>` widens the sweep; a failure names its seed and step.
"""

import asyncio
import os
import random
import sys
import warnings
from collections import Counter
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from typing import Any, TypeVar, TypeVarTuple

import pytest
import pytest_asyncio
from _core_helpers import clean_loop  # noqa: F401

from limitful import (
    AsyncAccumulator,
    Compensation,
    DynamicGroupController,
    Group,
    GroupConfig,
    GroupedRateController,
    JobFinished,
    JobQueued,
    JobRejected,
    LimitfulError,
    LimitfulWarning,
    RateController,
    Reject,
    SlidingWindow,
    ThroughputController,
    UnboundedWait,
    Wait,
    WeightedAsyncAccumulator,
)
from limitful.testing import EventRecorder, ManualClock, settle

SEEDS = int(os.environ.get("LIMITFUL_HARDEN_SEEDS", "0")) or 120
TASK_FACTORIES = ["lazy", "eager"] if sys.version_info >= (3, 12) else ["lazy"]
KINDS = ("rate", "throughput", "grouped", "dynamic")

T = TypeVar("T")
Ts = TypeVarTuple("Ts")


@pytest_asyncio.fixture(params=TASK_FACTORIES)
async def task_factory(request: pytest.FixtureRequest) -> AsyncIterator[None]:
    loop = asyncio.get_running_loop()
    previous = loop.get_task_factory()
    if request.param == "eager":
        loop.set_task_factory(getattr(asyncio, "eager_task_factory"))  # noqa: B009
    try:
        yield
    finally:
        loop.set_task_factory(previous)


class Borrowed:
    """A grouped or dynamic controller with a group chosen for each `run`."""

    def __init__(
        self,
        controller: "GroupedRateController | DynamicGroupController",
        groups: Sequence[str],
        rng: random.Random,
    ) -> None:
        self.controller = controller
        self.groups = groups
        self.rng = rng

    @property
    def name(self) -> str:
        return self.controller.name

    async def run(self, fn: Callable[[*Ts], Awaitable[T]], /, *args: *Ts) -> T:
        return await self.controller.run(fn, *args, group=self.rng.choice(self.groups))


class Lane:
    """One accumulator and what its items and batches did."""

    def __init__(self, world: "World", label: str) -> None:
        self.world = world
        rng = world.rng
        self.label = label
        self.weighted = rng.random() < 0.5
        self.run_alone = rng.random() < 0.5
        self.size = rng.randint(1, 4)
        self.max_weight = rng.randint(3, 8)
        self.slots = rng.randint(1, 3)
        self.running = 0
        self.weights: dict[str, int] = {}
        self.tasks: dict[str, asyncio.Task[object]] = {}
        self.sent: Counter[str] = Counter()
        self.entries: dict[str, str] = {}
        self.compensated: Counter[str] = Counter()
        self.compensations = 0
        self.batches = 0
        self.number = 0
        options: dict[str, Any] = {
            "accumulation_interval": rng.choice([0.5, 1.0]),
            "max_queued": rng.randint(1, 8),
            "overflow": rng.choice([Reject(), Wait(max_waiting=2), UnboundedWait()]),
            "max_concurrent_batches": self.slots,
            "queue_wait_timeout": rng.choice([None, None, 3.0]),
            "pre_admission_timeout": rng.choice([None, None, 2.0]),
            "item_execution_timeout": rng.choice([None, None, 2.0]),
            "batch_execution_timeout": rng.choice([None, None, 3.0]),
            "compensate": self.compensate if rng.random() < 0.6 else None,
            "controller": world.borrowed,
            "clock": world.clock,
            "name": label,
        }
        self.compensating = options["compensate"] is not None
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", LimitfulWarning)
            self.acc: AsyncAccumulator[str, str]
            if self.weighted:
                self.acc = WeightedAsyncAccumulator(
                    self.batch,
                    weight=self.weights.__getitem__,
                    max_batch_weight=self.max_weight,
                    max_batch_size=rng.choice([None, self.size]),
                    over_max="run-alone" if self.run_alone else "reject",
                    **options,
                )
            else:
                self.acc = AsyncAccumulator(self.batch, max_batch_size=self.size, **options)
        self.events = EventRecorder()
        self.acc.subscribe(self.events)
        self.acc.subscribe(lambda _event: world.meddle(self))

    async def batch(self, items: Sequence[str]) -> list[str]:
        world = self.world
        if world.closed.get(self.label):
            world.problems.append(f"{self.label}: a batch ran after close")
        self.batches += 1
        self.running += 1
        world.running_batches += 1
        world.starts.append(world.clock.now())
        if self.running > self.slots:
            world.problems.append(f"{self.label}: {self.running} batches, {self.slots} slots")
        if world.cap is not None and world.running_batches > world.cap:
            world.problems.append(f"{world.running_batches} batches under a cap of {world.cap}")
        total = sum(self.weights[item] for item in items)
        if self.weighted:
            if total > self.max_weight and not (self.run_alone and len(items) == 1):
                world.problems.append(f"{self.label}: weight {total} > {self.max_weight}")
        elif len(items) > self.size:
            world.problems.append(f"{self.label}: {len(items)} items > {self.size}")
        if not items:
            world.problems.append(f"{self.label}: an empty batch")
        for item in items:
            self.sent[item] += 1
        try:
            gate = world.gate()
            how = await gate
            if how == "raise":
                raise ValueError(f"batch of {self.label}")
            results = [f"{item}!" for item in items]
            for item, result in zip(items, results, strict=True):
                self.entries[item] = result
            return results[:-1] if how == "short" else results
        finally:
            self.running -= 1
            world.running_batches -= 1

    async def compensate(self, context: "Compensation[str, str]") -> None:
        world = self.world
        if world.closed.get(self.label):
            world.problems.append(f"{self.label}: compensation ran after close")
        self.compensations += 1
        self.compensations_running = True
        for affected in context.affected:
            self.compensated[affected.item] += 1
        world.compensating += 1
        try:
            how = await world.gate()
            if how == "raise":
                raise RuntimeError("compensation failed")
        finally:
            world.compensating -= 1
            if world.closed.get(self.label):
                world.problems.append(f"{self.label}: compensation outlived close")

    def submit(self) -> None:
        rng = self.world.rng
        self.number += 1
        item = f"{self.label}-{self.number}"
        heavy = self.max_weight + 2 if rng.random() < 0.08 else self.max_weight
        self.weights[item] = rng.randint(1, heavy) if self.weighted else 1
        self.tasks[item] = asyncio.create_task(self.acc.submit(item, id=item))

    def verify(self) -> None:
        """After close: one end per item, exact compensation, totals that add up."""
        label = self.label
        ends: Counter[str] = Counter(
            event.job_id
            for event in self.events.events
            if isinstance(event, (JobFinished, JobRejected))
        )
        assert set(ends.values()) <= {1}, f"{label}: ended twice {+ends}"
        for item, task in self.tasks.items():
            assert task.done(), f"{label}: {item} never answered"
            # A task cancelled before its first step never submitted anything.
            if not task.cancelled():
                assert ends[item] == 1, f"{label}: {item} has {ends[item]} end events"
        assert max(self.sent.values(), default=0) <= 1 or self.world.retries, f"{label}: sent twice"
        totals = self.acc.snapshot().totals
        told: Counter[str] = Counter(
            event.outcome if isinstance(event, JobFinished) else "rejected"
            for event in self.events.events
            if isinstance(event, (JobFinished, JobRejected))
        )
        assert (
            totals.succeeded,
            totals.failed,
            totals.cancelled,
            totals.timed_out,
            totals.rejected,
        ) == (
            told["succeeded"],
            told["failed"],
            told["cancelled"],
            told["timed-out"],
            told["rejected"],
        ), (label, totals, told)
        assert totals.accepted == len(self.events.of_type(JobQueued)), (label, totals)
        assert self.acc.snapshot().queued == 0
        assert self.acc.snapshot().in_flight_batches == 0
        for item, task in self.tasks.items():
            got = not task.cancelled() and task.exception() is None
            if got:
                assert task.result() == f"{item}!", (label, item, task.result())
                assert not self.compensated[item], f"{label}: {item} compensated after success"
            elif not task.cancelled():
                error = task.exception()
                assert isinstance(error, (LimitfulError, ValueError)), (label, item, error)
            assert self.compensated[item] <= 1, f"{label}: {item} compensated twice"
            if self.compensating and self.sent[item] and self.abandoned(item, task):
                assert self.compensated[item] == 1, (
                    f"{label}: {item} was sent, its caller got nothing "
                    f"({'cancelled' if task.cancelled() else repr(task.exception())}), "
                    "and it was not compensated"
                )

    def abandoned(self, item: str, task: "asyncio.Task[object]") -> bool:
        """Whether the caller of a sent item was let go instead of given the entry."""
        outcome = next(
            (
                event.outcome
                for event in self.events.events
                if isinstance(event, JobFinished) and event.job_id == item
            ),
            None,
        )
        return outcome in ("cancelled", "timed-out")


class World:
    def __init__(self, seed: int, kind: str) -> None:
        self.rng = rng = random.Random(seed)
        self.clock = ManualClock()
        self.kind = kind
        self.gates: list[asyncio.Future[str]] = []
        self.problems: list[str] = []
        self.starts: list[float] = []
        self.running_batches = 0
        self.compensating = 0
        self.closed: dict[str, bool] = {}
        self.released = False
        # How often a listener acts in the middle of a publication.
        self.meddle_rate = rng.choice([0.0, 0.0, 0.03, 0.1])
        self.meddle_budget = 20
        self.retries = False
        self.cap: int | None = None
        self.rate: tuple[int, int] | None = None
        self.calls: list[asyncio.Task[object]] = []
        self.closers: list[asyncio.Task[None]] = []
        self.controller: Any
        self.borrowed: Any
        settings: dict[str, Any] = {
            "max_queued": rng.choice([1, 2, 50]),
            "execution_timeout": rng.choice([None, None, 2.5]),
            "queue_wait_timeout": rng.choice([None, None, 1.5]),
        }
        grace = rng.choice([None, 2.0])
        if kind == "rate":
            self.cap = rng.randint(1, 3)
            self.controller = RateController(
                self.cap, clock=self.clock, graceful_shutdown_period=grace, **settings
            )
            self.borrowed = self.controller
        elif kind == "throughput":
            self.rate = (rng.randint(1, 3), rng.randint(2, 4))
            self.controller = ThroughputController(
                self.rate[0],
                self.rate[1],
                strategy=SlidingWindow(),
                clock=self.clock,
                graceful_shutdown_period=grace,
                **settings,
            )
            self.borrowed = self.controller
        else:
            names = ("g", "h")
            ceiling = rng.choice([None, 1, 2])
            limits = {name: rng.randint(1, 2) for name in names}
            self.cap = sum(limits.values()) if ceiling is None else min(ceiling, 4)
            if kind == "grouped":
                self.controller = GroupedRateController(
                    groups={n: Group(concurrency=limits[n], **settings) for n in names},
                    global_concurrency=ceiling,
                    clock=self.clock,
                    graceful_shutdown_period=grace,
                )
            else:
                self.controller = DynamicGroupController(
                    configure_group=lambda key: GroupConfig.rate(limits[key], **settings),
                    idle_time_to_live=1.0,
                    max_active_groups=rng.randint(1, 2),
                    global_concurrency=ceiling,
                    clock=self.clock,
                    graceful_shutdown_period=grace,
                )
            self.borrowed = Borrowed(self.controller, names, rng)
        self.lanes = [Lane(self, f"acc{i}") for i in range(2)]
        self.controller.subscribe(lambda _event: self.meddle(self.rng.choice(self.lanes)))

    def meddle(self, lane: Lane) -> None:
        """What a listener of an accumulator or of the controller might do."""
        rng = self.rng
        if not self.meddle_budget or rng.random() >= self.meddle_rate:
            return
        self.meddle_budget -= 1
        roll = rng.random()
        live = [task for task in lane.tasks.values() if not task.done()]
        if roll < 0.4:
            lane.submit()
        elif roll < 0.7 and live:
            rng.choice(live).cancel()
        elif roll < 0.8:
            self.close(lane, rng.choice(["drain", "cancel-pending"]))
        elif roll < 0.9:
            self.calls.append(asyncio.create_task(lane.acc.flush()))
        else:
            self.release()

    def gate(self) -> "asyncio.Future[str]":
        gate: asyncio.Future[str] = asyncio.get_running_loop().create_future()
        if self.released or self.rng.random() < 0.2:
            gate.set_result("ok")
        else:
            self.gates.append(gate)
        return gate

    def release(self) -> None:
        open_gates = [gate for gate in self.gates if not gate.done()]
        if not open_gates:
            return
        roll = self.rng.random()
        how = "raise" if roll < 0.15 else "short" if roll < 0.2 else "ok"
        self.rng.choice(open_gates).set_result(how)

    async def outer(self, lane: Lane) -> object:
        """A job of the borrowed controller that submits into an accumulator."""
        lane.submit()
        task = lane.tasks[f"{lane.label}-{lane.number}"]
        # Not awaited here: the batch may need the slot this job holds.
        await asyncio.sleep(0)
        return task

    async def step(self) -> None:
        rng = self.rng
        roll = rng.random()
        lane = rng.choice(self.lanes)
        live = [t for t in lane.tasks.values() if not t.done()]
        if roll < 0.38:
            lane.submit()
        elif roll < 0.42:
            self.calls.append(asyncio.create_task(self.borrowed.run(self.outer, lane)))
        elif roll < 0.58:
            self.release()
        elif roll < 0.68 and live:
            rng.choice(live).cancel()
        elif roll < 0.71:
            self.calls.append(asyncio.create_task(lane.acc.flush()))
        elif roll < 0.74 and self.calls:
            rng.choice(self.calls).cancel()
        elif roll < 0.96:
            await self.clock.advance(rng.choice([0.25, 0.5, 1.0, 2.0, 5.0]))
        elif roll < 0.975:
            self.close(lane, rng.choice(["drain", "cancel-pending"]))
        elif roll < 0.98:
            mode: Any = rng.choice(["drain", "cancel-pending"])
            self.closers.append(asyncio.create_task(self.controller.aclose(mode=mode)))
        elif self.closers:
            rng.choice(self.closers).cancel()

    def close(self, lane: Lane, mode: Any) -> None:
        closer = asyncio.create_task(lane.acc.aclose(mode=mode))

        def closed(done: "asyncio.Task[None]") -> None:
            if done.cancelled():
                return
            if done.exception() is not None:
                self.problems.append(f"aclose raised {done.exception()!r}")
                return
            self.closed[lane.label] = True
            if lane.running:
                self.problems.append(f"{lane.label}: closed with {lane.running} batches running")

        closer.add_done_callback(closed)
        self.closers.append(closer)

    def check(self) -> None:
        assert self.problems == [], self.problems[:4]
        if self.rate is not None:
            limit, per = self.rate
            for at in self.starts:
                held = sum(1 for other in self.starts if at - per + 1e-6 < other <= at)
                assert held <= limit, f"{held} batch starts within {per}s of {at}"

    async def finish(self) -> None:
        self.released = True
        self.meddle_rate = 0.0
        for gate in self.gates:
            if not gate.done():
                gate.set_result("ok")
        for lane in self.lanes:
            self.close(lane, "drain")
        await settle()
        for _ in range(200):
            if all(closer.done() for closer in self.closers):
                break
            await self.clock.advance(5)
        assert all(c.done() for c in self.closers), (
            f"close hangs; {self.clock.pending_timers} timers, "
            f"{[lane.acc.snapshot() for lane in self.lanes]}"
        )
        assert self.compensating == 0, "a compensation outlived aclose"
        closer = asyncio.create_task(self.controller.aclose())
        await settle()
        for _ in range(100):
            if closer.done() and all(call.done() for call in self.calls):
                break
            await self.clock.advance(5)
        assert closer.done(), "the controller's close hangs"
        assert all(call.done() for call in self.calls), "a flush or job never returned"
        for call in self.calls:
            if not call.cancelled():
                call.exception()
        await settle()
        self.check()
        assert self.clock.pending_timers == 0
        for lane in self.lanes:
            lane.verify()


async def run_world(seed: int, kind: str, steps: int = 70) -> Counter[str]:
    world = World(seed, kind)
    step = -1
    try:
        for step in range(steps):  # noqa: B007  # the failure message names it
            await world.step()
            await settle()
            world.check()
        await world.finish()
    except AssertionError as error:
        raise AssertionError(f"{kind} seed {seed}, step {step}: {error}") from error
    finally:
        world.released = True
        for gate in world.gates:
            if not gate.done():
                gate.set_result("ok")
    return Counter(
        batches=sum(lane.batches for lane in world.lanes),
        compensations=sum(lane.compensations for lane in world.lanes),
    )


@pytest.mark.parametrize("kind", KINDS)
@pytest.mark.parametrize("batch", range(3))
async def test_composed_accumulators_keep_bounds_and_answer_everything(
    task_factory: None, kind: str, batch: int
) -> None:
    total: Counter[str] = Counter()
    per_batch = SEEDS // 3
    for seed in range(batch * per_batch, (batch + 1) * per_batch):
        total += await run_world(seed, kind)
    assert total["batches"] and total["compensations"]
