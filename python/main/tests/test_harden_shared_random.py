"""Limits shared by several controllers, joining and leaving while loaded.

`RateController`s claim through one in-memory scope, over a scope wrapper that
answers some loop turns late, so that cancellations, timeouts and shutdowns land
while a claim or a release is in flight. No more jobs than the limit may run in
all of them together, no queue may stall while the scope has room, and every
claim must come back.

`ThroughputController`s take a loose share of one rate; each must keep its own
share as the membership changes.
"""

import asyncio
import random
import sys
import warnings
from collections.abc import Awaitable, Callable
from fractions import Fraction
from types import CoroutineType
from typing import Any

import pytest
from _harden_core_helpers import BoomError, chaos_policy, pick_overflow, run_seeds, seeds

from limitful import (
    ClaimDecision,
    ControllerClosedError,
    CreditsSpent,
    DeadlineUnreachableError,
    EffectiveLimitChanged,
    FixedWindow,
    GrantedClaim,
    InMemorySynchronization,
    JobCancelledError,
    JobStarted,
    LimitfulWarning,
    QueueFullError,
    RateController,
    ScopeStatus,
    SlidingWindow,
    SynchronizationClaim,
    SynchronizationScope,
    ThroughputController,
    TimedOutError,
    WaitingRoomFullError,
)
from limitful._synchronization import LOOSE_CAPABILITIES
from limitful.testing import ManualClock, settle

EAGER = (False, True) if sys.version_info >= (3, 12) else (False,)
_EXPECTED = (
    BoomError,
    asyncio.CancelledError,
    ControllerClosedError,
    DeadlineUnreachableError,
    JobCancelledError,
    QueueFullError,
    TimedOutError,
    WaitingRoomFullError,
)


class SlowScope:
    """An in-memory scope whose claims and releases take a few loop turns."""

    def __init__(self, inner: SynchronizationScope, rng: random.Random) -> None:
        self.inner = inner
        self._rng = rng
        self.name = inner.name
        self.capabilities = inner.capabilities

    async def _late(self) -> None:
        for _ in range(self._rng.choice([0, 0, 1, 2, 5])):
            await asyncio.sleep(0)

    async def claim(self, request: SynchronizationClaim, /) -> ClaimDecision:
        await self._late()
        decision = await self.inner.claim(request)
        await self._late()
        return decision

    async def release(self, claim: GrantedClaim, /) -> None:
        await self._late()
        await self.inner.release(claim)

    def wait_changed(self) -> "CoroutineType[Any, Any, None]":
        return self.inner.wait_changed()  # type: ignore[return-value]  # the same coroutine

    def status(self) -> ScopeStatus:
        return self.inner.status()


class _Base:
    """Gated jobs, caller tasks and shutdown, over a changing set of controllers."""

    def __init__(self, seed: int) -> None:
        self.rng = random.Random(seed)
        self.clock = ManualClock()
        self.controllers: list[Any] = []
        self.closers: dict[int, asyncio.Task[None]] = {}
        self.tasks: list[asyncio.Task[object]] = []
        self.gates: list[asyncio.Future[str]] = []
        self.running: list[int] = []  # per controller
        self.open = False
        self.problems: list[str] = []
        self.log: list[str] = []
        self.number = 0

    def note(self, what: str) -> None:
        self.log.append(f"{self.clock.now():g} {what}")

    def problem(self, what: str) -> None:
        self.problems.append(f"t={self.clock.now():g}: {what}")

    async def body(self, index: int) -> int:
        self.enter(index)
        try:
            if self.open:
                return index
            gate: asyncio.Future[str] = asyncio.get_running_loop().create_future()
            self.gates.append(gate)
            if await gate == "fail":
                raise BoomError(index)
            return index
        finally:
            self.running[index] -= 1

    def enter(self, index: int) -> None:
        self.running[index] += 1
        self.note(f"body on {index}")

    async def _slot(self, index: int) -> object:
        async with self.controllers[index].slot():
            return await self.body(index)

    def submit(self) -> None:
        index = self.rng.randrange(len(self.controllers))
        options: dict[str, Any] = {}
        if self.rng.random() < 0.3:
            options["priority"] = self.rng.randint(-1, 2)
        if self.rng.random() < 0.15:
            options["deadline"] = self.rng.choice([0.0, 1.0, 3.0])
        work: Awaitable[object]
        if self.rng.random() < 0.2 and not options:
            work = self._slot(index)
        else:
            work = self.controllers[index].run(self.body, index, **options)
        self.tasks.append(asyncio.ensure_future(work))
        self.note(f"submit to {index} {options}")

    def cancel(self) -> None:
        live = [task for task in self.tasks if not task.done()]
        if live:
            task = self.rng.choice(live)
            task.cancel()
            self.note(f"cancel task {self.tasks.index(task)}")

    def release(self) -> None:
        self.gates = [gate for gate in self.gates if not gate.done()]
        if self.gates:
            gate = self.gates.pop(self.rng.randrange(len(self.gates)))
            gate.set_result("ok" if self.rng.random() < 0.8 else "fail")
            self.note("release")

    def release_all(self) -> None:
        self.open = True
        for gate in self.gates:
            if not gate.done():
                gate.set_result("ok")
        self.gates.clear()

    def leave(self, index: int, mode: Any) -> None:
        self.closers[index] = asyncio.create_task(self.controllers[index].aclose(mode=mode))
        self.note(f"{index} leaves: {mode}")

    def escalate(self) -> None:
        if self.closers:
            index = self.rng.choice(list(self.closers))
            if not self.closers[index].done():
                self.tasks.append(
                    asyncio.ensure_future(self.controllers[index].aclose(mode="cancel-pending"))
                )
                self.note(f"{index} escalates")

    def after_advance(self) -> None:
        """What a subclass does as controllers finish closing."""

    async def finish(self) -> None:
        self.release_all()
        for index in range(len(self.controllers)):
            if index not in self.closers:
                self.leave(index, self.rng.choice(["drain", "drain", "cancel-pending"]))
        for _ in range(300):
            await settle()
            self.after_advance()
            await settle()
            if all(task.done() for task in [*self.tasks, *self.closers.values()]):
                break
            self.release_all()
            await self.clock.advance(1.0)
        stuck = [task for task in [*self.tasks, *self.closers.values()] if not task.done()]
        if stuck:
            counts = [
                (c.snapshot().state, c.snapshot().in_flight, c.snapshot().queued)
                for c in self.controllers
            ]
            self.problem(f"hang: {len(stuck)} tasks, timers={self.clock.pending_timers} {counts}")
            for task in stuck:
                task.cancel()
            return
        for task in self.tasks:
            if (
                not task.cancelled()
                and (error := task.exception()) is not None
                and not isinstance(error, _EXPECTED)
            ):
                self.problem(f"a caller got {error!r}")
        for closer in self.closers.values():
            closer.result()

    def check_end(self) -> None:
        for index, controller in enumerate(self.controllers):
            snapshot = controller.snapshot()
            left = (snapshot.in_flight, snapshot.queued, snapshot.waiting_for_queue)
            if snapshot.state != "closed" or left != (0, 0, 0) or self.running[index]:
                self.problem(f"{index} after close: {snapshot.state} {left}")
            totals = snapshot.totals
            ended = totals.succeeded + totals.failed + totals.cancelled + totals.timed_out
            if ended < totals.accepted:
                self.problem(f"{index}: {totals.accepted} accepted, {ended} ended")
        if self.clock.pending_timers:
            self.problem(f"{self.clock.pending_timers} timers leaked")


class SharedSlots(_Base):
    def __init__(self, seed: int) -> None:
        super().__init__(seed)
        rng = self.rng
        self.limit = rng.randint(1, 3)
        self.provider = InMemorySynchronization(clock=self.clock)
        self.inner = self.provider.scope("shared")
        # Jobs each controller had committed to when its limit last moved: one whose
        # claim was in flight then may still start (reported, HC-3).
        self.committed: dict[int, int] = {}
        for _ in range(rng.randint(1, 3)):
            self.join()

    def join(self) -> None:
        rng = self.rng
        index = len(self.controllers)
        self.running.append(0)
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", LimitfulWarning)
            controller = RateController(
                self.limit,
                max_queued=rng.randint(1, 4),
                overflow=pick_overflow(rng),
                queue_wait_timeout=rng.choice([None, None, 2.0]),
                pre_admission_timeout=rng.choice([None, 1.0]),
                execution_timeout=rng.choice([None, None, 2.5]),
                graceful_shutdown_period=rng.choice([None, 1.0]),
                adaptive=chaos_policy(rng) if rng.random() < 0.25 else None,
                synchronization=SlowScope(self.inner, rng),
                clock=self.clock,
            )
        controller.subscribe(lambda event: self.meter(index, event))
        self.controllers.append(controller)
        self.note(f"{index} joins")

    def meter(self, index: int, event: object) -> None:
        if isinstance(event, EffectiveLimitChanged):
            self.committed[index] = self.controllers[index]._concurrency.in_use
        elif isinstance(event, JobStarted):
            snapshot = self.controllers[index].snapshot()
            limit = snapshot.effective_concurrency
            if snapshot.in_flight > max(limit, self.committed.get(index, 0)):
                self.problem(f"{index}: start at {snapshot.in_flight}/{limit}")

    def enter(self, index: int) -> None:
        super().enter(index)
        if sum(self.running) > self.limit:
            self.problem(f"{self.running} running, shared limit {self.limit}")

    def check_quiet(self) -> None:
        total = sum(self.running)
        for index, controller in enumerate(self.controllers):
            snapshot = controller.snapshot()
            if snapshot.in_flight != self.running[index]:
                self.problem(f"{index}: in_flight {snapshot.in_flight}, {self.running[index]} run")
            room = total < self.limit and snapshot.in_flight < snapshot.effective_concurrency
            if snapshot.queued and room:
                self.problem(f"{index} stalls: {snapshot.queued} queued, {total}/{self.limit}")

    async def step(self) -> None:
        rng = self.rng
        choice = rng.random()
        if choice < 0.40:
            self.submit()
        elif choice < 0.52:
            self.cancel()
        elif choice < 0.70:
            self.release()
        elif choice < 0.80:
            await self.clock.advance(rng.choice([0.5, 1.0, 2.5]))
        elif choice < 0.83 and len(self.controllers) < 5:
            self.join()
        elif choice < 0.86:
            alive = [i for i in range(len(self.controllers)) if i not in self.closers]
            if alive:
                self.leave(rng.choice(alive), rng.choice(["drain", "cancel-pending"]))
        elif choice < 0.88:
            self.escalate()
        else:
            for _ in range(rng.randint(1, 8)):
                await asyncio.sleep(0)  # part of the way into a claim or a release
        if rng.random() < 0.4:
            await settle()
            self.check_quiet()

    async def check_released(self) -> None:
        """Every claim came back: the whole limit can be taken again."""
        await settle()
        if self.inner._total:  # type: ignore[attr-defined]  # the in-memory scope's own count
            self.problem(f"{self.inner._total} claims never released")  # type: ignore[attr-defined]
        await self.provider.aclose()


def _slots(eager: bool) -> Callable[[int], Awaitable[Any]]:
    async def make(seed: int) -> SharedSlots:
        if eager and sys.version_info >= (3, 12):
            asyncio.get_running_loop().set_task_factory(asyncio.eager_task_factory)
        world = SharedSlots(seed)
        for _ in range(world.rng.randint(10, 80)):
            await world.step()
        await world.finish()
        world.check_end()
        await world.check_released()
        return world

    return make


@pytest.mark.parametrize("eager", EAGER)
@pytest.mark.parametrize("batch", seeds(400), ids=lambda batch: f"from-{batch.start}")
async def test_controllers_sharing_slots(
    batch: range, eager: bool, loop_errors: list[dict[str, Any]]
) -> None:
    await run_seeds(batch, _slots(eager), loop_errors)


class Membership:
    """The instances of one loose scope, and the signal that they changed."""

    def __init__(self, split: bool) -> None:
        self.live: list[int] = []
        self.split = split
        self.changed = asyncio.Event()

    def signal(self) -> None:
        changed, self.changed = self.changed, asyncio.Event()
        changed.set()


class LooseMember:
    """One instance's scope: a live count, and with `split` its own part."""

    name = "rate"
    capabilities = LOOSE_CAPABILITIES

    def __init__(self, members: Membership, index: int) -> None:
        self.members = members
        self.index = index
        if members.split:
            self.local_share = self._part

    def _part(self, limit: int) -> int:
        live = self.members.live
        if self.index not in live:
            return 0
        return limit // len(live) + (live.index(self.index) < limit % len(live))

    async def claim(self, request: SynchronizationClaim, /) -> ClaimDecision:
        raise AssertionError("a loose rate makes no claim")

    async def release(self, claim: GrantedClaim, /) -> None:
        raise AssertionError("a loose rate makes no claim")

    def wait_changed(self) -> "CoroutineType[Any, Any, None]":
        return self._wait(self.members.changed)  # type: ignore[return-value]  # mypy says Coroutine

    async def _wait(self, changed: asyncio.Event) -> None:
        await changed.wait()

    def status(self) -> ScopeStatus:
        return ScopeStatus("loose", "healthy", max(1, len(self.members.live)))


class SharedRate(_Base):
    def __init__(self, seed: int) -> None:
        super().__init__(seed)
        rng = self.rng
        self.limit = rng.randint(2, 7)
        self.per = rng.choice([1.0, 2.0, 4.0])
        self.fixed = rng.random() < 0.5
        # With strategy changes while loaded, each instance is held to twice the limit
        # in any one period, which no strategy exceeds; else to its share exactly.
        self.switching = rng.random() < 0.3
        self.members = Membership(split=rng.random() < 0.5)
        self.starts: list[list[Fraction]] = []
        for _ in range(rng.randint(1, 3)):
            self.join()

    def join(self) -> None:
        rng = self.rng
        index = len(self.controllers)
        # A split that gives a member nothing makes its drain wait for another to leave.
        if self.members.split and len(self.members.live) >= self.limit:
            return
        self.members.live.append(index)
        self.running.append(0)
        self.starts.append([])
        controller = ThroughputController(
            self.limit,
            self.per,
            strategy=FixedWindow() if self.fixed else SlidingWindow(),
            max_queued=rng.randint(1, 5),
            overflow=pick_overflow(rng),
            queue_wait_timeout=rng.choice([None, None, 5.0]),
            graceful_shutdown_period=rng.choice([None, 3.0]),
            synchronization=LooseMember(self.members, index),
            clock=self.clock,
        )
        # Fixed windows count from each controller's own activation.
        anchor = Fraction(self.clock.now())
        controller.subscribe(lambda event: self.meter(index, anchor, event))
        self.controllers.append(controller)
        self.members.signal()
        self.note(f"{index} joins, live {self.members.live}")

    def meter(self, index: int, anchor: Fraction, event: object) -> None:
        if not isinstance(event, CreditsSpent):
            return
        now, per = Fraction(event.occurred_at), Fraction(self.per)
        slack = Fraction(1, 10**7)
        live = len(self.members.live)
        scope = self.controllers[index].options.synchronization
        share = scope.local_share(self.limit) if self.members.split else self.limit // live
        past = self.starts[index]
        if self.switching:
            used = sum(1 for at in past if at + per > now + slack)
            if used + 1 > 2 * self.limit:
                self.problem(f"{index}: {used}+1 in one period, limit {self.limit}")
        elif share == 0:
            if self.members.split:
                self.problem(f"{index} started with no share")
            elif past and now - past[-1] < per * live / self.limit - slack:
                gap = float(now - past[-1])
                self.problem(f"{index}: {gap:g}s apart, {live} live, limit {self.limit}")
        else:
            if self.fixed:
                window = (now - anchor + slack) // per
                used = sum(1 for at in past if (at - anchor + slack) // per == window)
            else:
                used = sum(1 for at in past if at + per > now + slack)
            if used and used + 1 > share:
                self.problem(f"{index}: {used}+1 over its share {share} ({live} live)")
        past.append(now)

    def after_advance(self) -> None:
        for index, closer in self.closers.items():
            if closer.done() and index in self.members.live:
                self.members.live.remove(index)
                self.members.signal()
                self.note(f"{index} is gone, live {self.members.live}")

    def check_quiet(self) -> None:
        for index, controller in enumerate(self.controllers):
            snapshot = controller.snapshot()
            if snapshot.in_flight != self.running[index]:
                self.problem(f"{index}: in_flight {snapshot.in_flight}, {self.running[index]} run")
            idle = self.members.split and snapshot.synchronization.local_share == 0
            if snapshot.queued and not idle and not self.clock.pending_timers:
                self.problem(f"{index} stalls: {snapshot.queued} queued and no timer")

    async def step(self) -> None:
        rng = self.rng
        choice = rng.random()
        if choice < 0.40:
            self.submit()
        elif choice < 0.48:
            self.cancel()
        elif choice < 0.58:
            self.release()
        elif choice < 0.80:
            await self.clock.advance(rng.choice([0.25, 0.5, 1.0, 2.0, 4.0]))
        elif choice < 0.85 and len(self.controllers) < 10:
            self.join()
        elif choice < 0.89:
            alive = [i for i in range(len(self.controllers)) if i not in self.closers]
            if alive:
                self.leave(rng.choice(alive), rng.choice(["drain", "cancel-pending"]))
        elif choice < 0.91:
            self.escalate()
        elif choice < 0.94:
            index = rng.randrange(len(self.controllers))
            if index not in self.closers:
                await self.touch(index)
        await settle()
        self.after_advance()
        await settle()
        self.check_quiet()

    async def touch(self, index: int) -> None:
        """A query, which takes the current share with no job, or a strategy change."""
        controller = self.controllers[index]
        controller.snapshot()
        controller.can_start_now()
        if self.switching:
            strategy = self.rng.choice([FixedWindow(), SlidingWindow()])
            await controller.update(strategy=strategy)
            self.note(f"{index} updates to {strategy}")


def _rate(eager: bool) -> Callable[[int], Awaitable[Any]]:
    async def make(seed: int) -> SharedRate:
        if eager and sys.version_info >= (3, 12):
            asyncio.get_running_loop().set_task_factory(asyncio.eager_task_factory)
        world = SharedRate(seed)
        for _ in range(world.rng.randint(10, 80)):
            await world.step()
        await world.finish()
        world.check_end()
        return world

    return make


@pytest.mark.parametrize("eager", EAGER)
@pytest.mark.parametrize("batch", seeds(300), ids=lambda batch: f"from-{batch.start}")
async def test_controllers_sharing_a_rate(
    batch: range, eager: bool, loop_errors: list[dict[str, Any]]
) -> None:
    await run_seeds(batch, _rate(eager), loop_errors)
