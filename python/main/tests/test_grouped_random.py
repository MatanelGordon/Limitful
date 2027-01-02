"""Random histories checked against a model that shares no code with the library.

Two oracles:
- the exact one replays the documented rule (the longest-waiting eligible job starts next)
  and predicts every start, then checks that priorities change no turn between groups;
- the chaotic one mixes every way a job can end and checks, from inside the jobs, that no
  ceiling is passed, that no job waits while it could run, and that nothing is left behind.
"""

import asyncio
import random
import sys
from collections import Counter, deque
from collections.abc import AsyncIterator
from typing import Any

import pytest
import pytest_asyncio
from _core_helpers import clean_loop  # noqa: F401

from limitful import (
    Group,
    GroupedRateController,
    JobFinished,
    JobRejected,
    Reject,
    UnboundedWait,
    Wait,
)
from limitful.testing import EventRecorder, ManualClock, settle

NAMES = ("a", "b", "c")
OVERFLOWS: tuple[Reject | Wait | UnboundedWait, ...] = (
    Reject(),
    Wait(max_waiting=2),
    UnboundedWait(),
)
TASK_FACTORIES = ["lazy", "eager"] if sys.version_info >= (3, 12) else ["lazy"]


@pytest_asyncio.fixture(params=TASK_FACTORIES)
async def task_factory(request: pytest.FixtureRequest) -> AsyncIterator[None]:
    """Run the test on the ordinary loop and, where Python has it, with eager tasks."""
    loop = asyncio.get_running_loop()
    previous = loop.get_task_factory()
    if request.param == "eager":
        loop.set_task_factory(getattr(asyncio, "eager_task_factory"))  # noqa: B009
    try:
        yield
    finally:
        loop.set_task_factory(previous)


class Model:
    """The documented rule, written as plainly as possible."""

    def __init__(self, limits: dict[str, int], ceiling: int | None) -> None:
        self.limits = limits
        self.ceiling = ceiling
        self.queues: dict[str, deque[int]] = {name: deque() for name in limits}
        self.turns: dict[str, deque[int]] = {name: deque() for name in limits}
        self.running: dict[int, str] = {}
        self.started: list[int] = []
        self.group_of: dict[int, str] = {}

    def submit(self, number: int, group: str) -> None:
        self.group_of[number] = group
        self.queues[group].append(number)
        self.turns[group].append(number)
        self.start_what_may()

    def end(self, number: int) -> None:
        if number in self.running:
            del self.running[number]
            self.start_what_may()
        else:
            self.withdraw(number, self.queues[self.group_of[number]].index(number))

    def withdraw(self, number: int, place: int = -1) -> None:
        """Take `number`'s turn and the queued job at `place` out of its group."""
        group = self.group_of[number]
        del self.queues[group][place]
        # Its own turn, or the newest one when a more urgent job already spent it.
        if number in self.turns[group]:
            self.turns[group].remove(number)
        else:
            self.turns[group].pop()
        self.start_what_may()

    def start_what_may(self) -> None:
        while self.ceiling is None or len(self.running) < self.ceiling:
            busy = Counter(self.running.values())
            heads = [
                (turns[0], name)
                for name, turns in self.turns.items()
                if turns and busy[name] < self.limits[name]
            ]
            if not heads:
                return
            _, name = min(heads)
            self.turns[name].popleft()
            # Which job of the group starts does not matter for the order of the groups.
            number = self.queues[name].popleft()
            self.running[number] = name
            self.started.append(number)


async def _replay(seed: int, *, priorities: bool) -> tuple[list[int], list[str], Model]:
    """One random history; returns the real starts, their groups, and the model."""
    chance = random.Random(seed)
    names = NAMES[: chance.randint(2, 3)]
    limits = {name: chance.randint(1, 3) for name in names}
    ceiling = chance.choice([None, 1, 2, 3, 4])
    model = Model(limits, ceiling)
    gates: dict[int, asyncio.Event] = {}
    started: list[int] = []
    calls: dict[int, asyncio.Task[None]] = {}
    running: Counter[str] = Counter()
    passed_a_limit: list[str] = []  # a job's own assert would only be its failure

    async def job(number: int, group: str) -> None:
        started.append(number)
        running[group] += 1
        if running[group] > limits[group]:
            passed_a_limit.append(f"group {group}")
        if ceiling is not None and running.total() > ceiling:
            passed_a_limit.append("ceiling")
        try:
            await gates[number].wait()
        finally:
            running[group] -= 1

    def release_one() -> None:
        """End one running job, in the controller and in the model."""
        chosen = chance.choice(sorted(model.running))
        real = chosen
        if priorities:  # the controller may be running another job of the same group
            group = model.group_of[chosen]
            real = next(n for n in started if model.group_of[n] == group and not gates[n].is_set())
        gates[real].set()
        model.end(chosen)

    def check() -> None:
        assert passed_a_limit == []
        if priorities:
            assert [model.group_of[n] for n in started] == [
                model.group_of[n] for n in model.started
            ]
        else:
            assert started == model.started

    groups = {name: Group(concurrency=limit, max_queued=500) for name, limit in limits.items()}
    async with GroupedRateController(groups=groups, global_concurrency=ceiling) as controller:
        try:
            for number in range(chance.randint(15, 60)):
                live = [n for n, call in calls.items() if not call.done()]
                roll = chance.random()
                if roll < 0.55 or not live:
                    group = chance.choice(names)
                    gates[number] = asyncio.Event()
                    priority = chance.randint(-2, 2) if priorities else 0
                    calls[number] = asyncio.create_task(
                        controller.run(job, number, group, group=group, priority=priority)
                    )
                    model.submit(number, group)
                elif roll < 0.85:
                    release_one()
                else:
                    chosen = chance.choice(live)
                    if not priorities:
                        calls[chosen].cancel()
                        model.end(chosen)
                    elif waiting := [n for n in live if n not in started]:
                        # Only queued jobs: which running job is which is not modelled.
                        chosen = chance.choice(waiting)
                        calls[chosen].cancel()
                        model.withdraw(chosen)
                await settle()
                check()
            while model.running:
                release_one()
                await settle()
                check()
        finally:  # a failed check must not leave the drain waiting on a gate
            for gate in gates.values():
                gate.set()
        await asyncio.gather(*calls.values(), return_exceptions=True)
        snapshot = controller.snapshot()
    assert passed_a_limit == []
    assert snapshot.in_flight == 0
    assert [group.queued for group in snapshot.groups.values()] == [0] * len(names)
    return started, [model.group_of[n] for n in started], model


# GRC-001, GRC-002, GRC-007, GRC-008: every start is the one the documented rule predicts.
@pytest.mark.parametrize("batch", range(8))
async def test_random_histories_start_exactly_what_the_rule_says(
    task_factory: None, batch: int
) -> None:
    for seed in range(batch * 40, (batch + 1) * 40):
        started, _, model = await _replay(seed, priorities=False)
        assert started == model.started, f"seed {seed}"


# GRC-007: priorities reorder jobs inside a group; the groups take their turns as without.
@pytest.mark.parametrize("batch", range(4))
async def test_random_priorities_change_no_turn_between_groups(batch: int) -> None:
    for seed in range(batch * 40, (batch + 1) * 40):
        _, order, model = await _replay(seed, priorities=True)
        assert order == [model.group_of[n] for n in model.started], f"seed {seed}"


class Chaos:
    """One random controller, its jobs, and what the jobs see of each other."""

    def __init__(self, seed: int) -> None:
        self.chance = random.Random(seed)
        self.clock = ManualClock()
        self.events = EventRecorder()
        self.limits = {name: self.chance.randint(1, 3) for name in NAMES}
        self.ceiling = self.chance.choice([None, 1, 2, 3, 5])
        self.running: Counter[str] = Counter()
        self.gates: dict[str, asyncio.Event] = {}
        self.calls: dict[str, asyncio.Task[None]] = {}
        self.closing: list[asyncio.Task[None]] = []
        self.everything_released = False
        self.passed_a_limit: list[str] = []
        self.controller = GroupedRateController(
            groups={name: self._group(limit) for name, limit in self.limits.items()},
            global_concurrency=self.ceiling,
            graceful_shutdown_period=self.chance.choice([None, 3]),
            clock=self.clock,
        )
        self.controller.subscribe(self.events)

    def _group(self, limit: int) -> Group:
        chance = self.chance
        return Group(
            concurrency=limit,
            max_queued=chance.randint(1, 4),
            overflow=chance.choice(OVERFLOWS),
            pre_admission_timeout=chance.choice([None, 4]),
            queue_wait_timeout=chance.choice([None, 6]),
            execution_timeout=chance.choice([None, 5]),
        )

    def _gate(self, name: str) -> asyncio.Event:
        gate = self.gates.setdefault(name, asyncio.Event())
        if self.everything_released:
            gate.set()
        return gate

    async def job(self, name: str, group: str, stubborn: bool, fails: bool) -> None:
        self.running[group] += 1
        if self.running[group] > self.limits[group]:
            self.passed_a_limit.append(f"group {group}")
        if self.ceiling is not None and self.running.total() > self.ceiling:
            self.passed_a_limit.append("ceiling")
        try:
            try:
                await self._gate(name).wait()
            except asyncio.CancelledError:
                if stubborn:
                    await self._gate(name).wait()  # unwinds only when released
                raise
            if fails:
                raise ValueError(name)
        finally:
            self.running[group] -= 1

    async def step(self, number: int) -> None:
        chance = self.chance
        roll = chance.random()
        live = [name for name, call in self.calls.items() if not call.done()]
        if roll < 0.45:
            name, group = f"j{number}", chance.choice(NAMES)
            options: dict[str, Any] = {"priority": chance.randint(0, 3), "id": name}
            if chance.random() < 0.2:
                options["deadline"] = chance.choice([0, 2, 7])
            self.calls[name] = asyncio.create_task(
                self.controller.run(
                    self.job,
                    name,
                    group,
                    chance.random() < 0.2,
                    chance.random() < 0.15,
                    group=group,
                    **options,
                )
            )
        elif roll < 0.65 and self.gates:
            self._gate(chance.choice(sorted(self.gates))).set()
        elif roll < 0.77 and live:
            self.calls[chance.choice(live)].cancel()
        elif roll < 0.96:
            await self.clock.advance(chance.choice([0, 1, 2, 5]))
        elif chance.random() < 0.5:
            mode: Any = chance.choice(["drain", "cancel-pending"])
            self.closing.append(asyncio.create_task(self.controller.aclose(mode=mode)))

    def check(self) -> None:
        """After every step, with the loop idle."""
        assert self.passed_a_limit == []
        snapshot = self.controller.snapshot()
        room = self.ceiling is None or self.running.total() < self.ceiling
        for name, group in snapshot.groups.items():
            assert group.in_flight == self.running[name]
            assert 0 <= group.queued <= group.max_queued
            if room and self.running[name] < self.limits[name]:
                assert group.queued == 0, f"a job of {name!r} waits although it could run"
            if group.waiting_for_queue:
                assert group.queued == group.max_queued
        assert snapshot.in_flight == self.running.total()

    def release_all(self) -> None:
        self.everything_released = True
        for gate in self.gates.values():
            gate.set()

    async def finish(self) -> None:
        self.release_all()
        self.closing.append(asyncio.create_task(self.controller.aclose()))
        await settle()
        await self.clock.advance(100)
        await asyncio.gather(*self.closing)
        await asyncio.gather(*self.calls.values(), return_exceptions=True)
        await settle()
        assert self.passed_a_limit == []
        assert self.clock.pending_timers == 0
        snapshot = self.controller.snapshot()
        assert snapshot.in_flight == 0
        for group in snapshot.groups.values():
            assert (group.in_flight, group.queued, group.waiting_for_queue) == (0, 0, 0)
        ended = Counter(
            event.job_id
            for event in self.events.events
            if isinstance(event, (JobFinished, JobRejected))
        )
        assert set(ended.values()) <= {1}, "a job ended twice"
        # A caller cancelled before its task first ran never submitted anything.
        unannounced = [
            n for n, call in self.calls.items() if n not in ended and not call.cancelled()
        ]
        assert unannounced == [], "a job vanished without an event"


# GRC-001, GRC-002, GRC-011: the ceilings hold and nothing leaks under every interleaving of
# submissions, cancellations, the three timeout stages, deadlines and both shutdown modes.
@pytest.mark.parametrize("batch", range(10))
async def test_chaotic_histories_keep_the_ceilings_and_leak_nothing(
    task_factory: None, batch: int
) -> None:
    for seed in range(batch * 40, (batch + 1) * 40):
        chaos = Chaos(seed)
        try:
            for number in range(70):
                await chaos.step(number)
                await settle()
                try:
                    chaos.check()
                except AssertionError as error:
                    raise AssertionError(f"seed {seed}, step {number}: {error}") from error
            await chaos.finish()
        finally:
            chaos.release_all()  # or a failure would leave stubborn jobs unwinding for ever
