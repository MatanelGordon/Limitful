"""Random traffic over many keys, checked step by step against an independent model.

The model knows nothing of the implementation: it is the documented behaviour
written a second time, on integer time. After every operation and every unit of
time, each caller's outcome, each group's counts, the totals and the evictions
must match exactly.
"""

import asyncio
import random
import sys
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Literal

import pytest
from _core_helpers import clean_loop  # noqa: F401

from limitful import (
    DynamicGroupController,
    GroupCapacityReachedError,
    GroupConfig,
    GroupEvicted,
    GroupResolutionError,
    InvalidJobOptionsError,
    JobCancelledError,
    LimitfulEvent,
    QueueFullError,
    Reject,
    SlidingWindow,
    TimedOutError,
    Wait,
    WaitingRoomFullError,
)
from limitful._errors import ControllerClosedError
from limitful.testing import ManualClock, settle

CloseMode = Literal["drain", "cancel-pending"]
BAD = ("raise", "junk", "tp")
KEYS = ("a", "b", "c", "d", "e", "read", "closer", *BAD)
Outcome = tuple[str, str]


@dataclass(frozen=True)
class Policy:
    limit: int
    max_queued: int
    room: int  # 0 rejects
    queue_wait: int | None
    pre_admission: int | None
    execution: int | None


@dataclass(frozen=True)
class Setup:
    seed: int
    max_groups: int
    ttl: int
    ceiling: int | None
    grace: int | None

    def policy(self, key: str, generation: int) -> Policy:
        rng = random.Random(f"{self.seed}:{key}:{generation}")
        # Waiting callers and a global ceiling are not mixed: which group's waiter
        # gets in first at one instant is then unspecified.
        room = 1 if self.ceiling is None and rng.random() < 0.6 else 0
        return Policy(
            limit=rng.randint(1, 2),
            max_queued=rng.randint(1, 2),
            room=room,
            queue_wait=rng.choice((None, 7)),
            pre_admission=rng.choice((None, 3)) if room else None,
            execution=rng.choice((None, 4)),
        )


def setup_of(seed: int) -> Setup:
    rng = random.Random(seed)
    return Setup(
        seed=seed,
        max_groups=rng.randint(2, 4),
        ttl=rng.randint(2, 6),
        ceiling=rng.choice((None, None, 2, 3)),
        grace=rng.choice((None, None, 3)),
    )


@dataclass
class Job:
    id: int
    key: str
    since: int = 0  # when it was parked, queued or started, by state
    sequence: int = 0
    cancelled: str | None = None  # why running work was asked to stop
    late: bool = False  # started after shutdown began


@dataclass
class Group:
    policy: Policy
    idle_since: int
    waiting: list[Job] = field(default_factory=list[Job])
    queued: list[Job] = field(default_factory=list[Job])
    running: list[Job] = field(default_factory=list[Job])

    @property
    def idle(self) -> bool:
        return not (self.waiting or self.queued or self.running)


class Model:
    def __init__(self, setup: Setup, *, eager: bool) -> None:
        self.setup = setup
        self.eager = eager
        self.now = 0
        self.groups: dict[str, Group] = {}
        self.generations: dict[str, int] = {}
        self.outcomes: dict[int, Outcome] = {}
        self.totals = dict.fromkeys(
            ("accepted", "started", "succeeded", "failed", "rejected", "cancelled", "timed_out"), 0
        )
        self.evicted: list[str] = []
        self.state = "running"
        self.grace_ends: int | None = None
        self.grace_over = False
        self.close_wanted: CloseMode | None = None
        self._sequence = 0

    # -- operations ---------------------------------------------------------

    def answer(self, job: Job, kind: str, detail: str = "") -> None:
        self.outcomes.setdefault(job.id, (kind, detail))

    def refuse(self, job: Job, kind: str) -> None:
        self.totals["rejected"] += 1
        self.answer(job, kind)

    def submit(self, job: Job, *, cost: bool) -> None:
        if self.state != "running":
            return self.refuse(job, "closed")
        group = self.groups.get(job.key)
        if group is None:
            group = self.create(job)
            if group is None:
                return None
        if cost:
            self.answer(job, "cost")
        else:
            self.enter(group, job)
        if group.idle:
            group.idle_since = self.now  # any use restarts the idle time
        return None

    def create(self, job: Job) -> Group | None:
        if len(self.groups) >= self.setup.max_groups:
            self.refuse(job, "capacity")
            return None
        generation = self.generations.get(job.key, 0)
        self.generations[job.key] = generation + 1
        if job.key in BAD:
            self.refuse(job, "unsupported" if job.key == "tp" else "resolution")
            return None
        if job.key == "closer":
            if self.eager:  # the shutdown runs inside `configure_group`
                self.close("drain")
                self.refuse(job, "closed")
                return None
            self.close_wanted = "drain"  # it runs after this batch of submissions
        group = self.groups[job.key] = Group(self.setup.policy(job.key, generation), self.now)
        return group

    def enter(self, group: Group, job: Job) -> None:
        policy = group.policy
        if group.waiting or len(group.queued) >= policy.max_queued:
            if not policy.room:
                return self.refuse(job, "queue-full")
            if len(group.waiting) >= policy.room:
                return self.refuse(job, "room-full")
            job.since = self.now
            group.waiting.append(job)
        else:
            self.enqueue(group, job)
        self.pump()
        return None

    def enqueue(self, group: Group, job: Job) -> None:
        self._sequence += 1
        job.sequence, job.since = self._sequence, self.now
        self.totals["accepted"] += 1
        group.queued.append(job)

    def running_total(self) -> int:
        return sum(len(group.running) for group in self.groups.values())

    def pump(self) -> None:
        while True:
            heads = [
                group
                for group in self.groups.values()
                if group.queued and len(group.running) < group.policy.limit
            ]
            if heads and (self.setup.ceiling is None or self.running_total() < self.setup.ceiling):
                group = min(heads, key=lambda g: g.queued[0].sequence)
                job = group.queued.pop(0)
                job.since, job.late = self.now, self.state != "running"
                group.running.append(job)
                self.totals["started"] += 1
                continue
            admitted = False
            for group in self.groups.values():
                while group.waiting and len(group.queued) < group.policy.max_queued:
                    self.enqueue(group, group.waiting.pop(0))
                    admitted = True
            if not admitted:
                return

    def finish(self, job: Job, *, failed: bool) -> None:
        """The work of a running job has really ended."""
        group = self.groups[job.key]
        group.running.remove(job)
        if job.cancelled is None:
            self.totals["failed" if failed else "succeeded"] += 1
            self.answer(job, "boom" if failed else "ok")
        else:
            self.totals["timed_out" if job.cancelled == "timeout" else "cancelled"] += 1
        self.pump()
        if group.idle:
            group.idle_since = self.now

    def cancel(self, job: Job) -> None:
        """The caller of a job that is not answered yet goes away."""
        self.answer(job, "caller-cancelled")
        group = self.groups[job.key]
        if job in group.running:
            job.cancelled = job.cancelled or "caller"
            return
        (group.waiting if job in group.waiting else group.queued).remove(job)
        self.totals["cancelled"] += 1
        self.pump()
        if group.idle:
            group.idle_since = self.now

    # -- shutdown -----------------------------------------------------------

    def close(self, mode: CloseMode) -> None:
        if self.state == "closed":
            return
        if self.state == "running":
            self.state = "draining" if mode == "drain" else "cancelling"
            if self.setup.grace is not None:
                self.grace_ends = self.now + self.setup.grace
            for group in self.groups.values():
                for job in group.waiting:
                    self.totals["rejected"] += 1
                    self.answer(job, "closed")
                group.waiting.clear()
            if mode == "cancel-pending":
                self.cancel_queued()
                if self.setup.grace is None:
                    self.cancel_running()
        elif mode == "cancel-pending" and self.state == "draining":
            self.escalate()

    def escalate(self) -> None:
        self.state = "cancelling"
        self.cancel_queued()
        if self.setup.grace is None or self.grace_over:
            self.cancel_running()

    def cancel_queued(self) -> None:
        for group in self.groups.values():
            for job in group.queued:
                self.totals["cancelled"] += 1
                self.answer(job, "library-cancelled", "queued")
            group.queued.clear()

    def cancel_running(self, only: Callable[[Job], bool] = lambda job: True) -> None:
        for group in self.groups.values():
            for job in group.running:
                if job.cancelled is None and only(job):
                    job.cancelled = "shutdown"
                    self.answer(job, "library-cancelled", "executing")

    def settle_down(self) -> None:
        """After a step: a shutdown with nothing left is over."""
        if self.state in ("draining", "cancelling") and all(g.idle for g in self.groups.values()):
            self.state = "closed"
            self.groups.clear()

    # -- time ---------------------------------------------------------------

    def tick(self) -> None:
        self.now += 1
        ends = self.grace_ends
        grace_due = ends is not None and not self.grace_over and ends <= self.now
        for group in self.groups.values():
            policy = group.policy
            for job in list(group.waiting):
                if (
                    policy.pre_admission is not None
                    and job.since + policy.pre_admission <= self.now
                ):
                    self.time_out(group, group.waiting, job, "pre-admission")
            for job in list(group.queued):
                if policy.queue_wait is not None and job.since + policy.queue_wait <= self.now:
                    self.time_out(group, group.queued, job, "queue-wait")
            for job in group.running:
                if policy.execution is None or job.since + policy.execution > self.now:
                    continue
                # Timers fire in the order they were armed: a job started after the
                # shutdown began armed its timer after the grace timer.
                if job.cancelled is None and not (grace_due and job.late):
                    job.cancelled = "timeout"
                    self.answer(job, "timed-out", "execution")
        self.pump()
        if grace_due:
            self.grace_over = True
            if self.state == "draining":
                self.escalate()
            else:
                self.cancel_running()
        if self.state == "running":
            for key, group in list(self.groups.items()):
                if group.idle and group.idle_since + self.setup.ttl <= self.now:
                    del self.groups[key]
                    self.evicted.append(key)

    def time_out(self, group: Group, place: list[Job], job: Job, stage: str) -> None:
        place.remove(job)
        self.totals["timed_out"] += 1
        self.answer(job, "timed-out", stage)
        if group.idle:
            group.idle_since = self.now

    # -- reading ------------------------------------------------------------

    def can_start_now(self, key: str) -> bool:
        if self.state != "running":
            return False
        group = self.groups.get(key)
        if group is None:
            if len(self.groups) >= self.setup.max_groups:
                return False
        elif group.queued or len(group.running) >= group.policy.limit:
            return False
        return self.setup.ceiling is None or self.running_total() < self.setup.ceiling


class BoomError(Exception):
    pass


def outcome_of(task: "asyncio.Task[int]") -> Outcome:
    if task.cancelled():
        return ("caller-cancelled", "")
    error = task.exception()
    if error is None:
        return ("ok", "")
    if isinstance(error, TimedOutError):
        return ("timed-out", error.stage)
    if isinstance(error, JobCancelledError):
        return ("library-cancelled", error.stage)
    kinds: dict[type[BaseException], str] = {
        BoomError: "boom",
        ControllerClosedError: "closed",
        QueueFullError: "queue-full",
        WaitingRoomFullError: "room-full",
        GroupCapacityReachedError: "capacity",
        GroupResolutionError: "resolution",
        ValueError: "unsupported",
        InvalidJobOptionsError: "cost",
    }
    return (kinds[type(error)], "")


class Run:
    def __init__(self, seed: int, *, eager: bool) -> None:
        self.rng = random.Random(f"ops:{seed}")
        self.setup = setup_of(seed)
        self.model = Model(self.setup, eager=eager)
        self.eager = eager
        self.clock = ManualClock()
        self.controller = DynamicGroupController(
            configure_group=self.configure,
            idle_time_to_live=self.setup.ttl,
            max_active_groups=self.setup.max_groups,
            global_concurrency=self.setup.ceiling,
            graceful_shutdown_period=self.setup.grace,
            clock=self.clock,
        )
        self.controller.subscribe(self.listen)
        self.generations: dict[str, int] = {}
        self.tasks: list[asyncio.Task[int]] = []
        self.jobs: list[Job] = []
        self.gates: dict[int, asyncio.Event] = {}
        self.fail: set[int] = set()
        self.working: dict[int, str] = {}  # the user functions running now, and their keys
        self.evicted: list[str] = []
        self.closers: list[asyncio.Task[None]] = []
        self.seen: set[str] = set()

    def configure(self, key: str) -> GroupConfig:
        generation = self.generations.get(key, 0)
        self.generations[key] = generation + 1
        if key == "raise":
            raise KeyError("no policy")
        if key == "junk":
            junk: Any = 8
            return junk  # type: ignore[no-any-return]  # what an untyped caller can do
        if key == "tp":
            return GroupConfig.throughput(1, 1.0, strategy=SlidingWindow(), max_queued=1)
        if key == "read":  # re-entering for reading is allowed
            self.controller.snapshot()
            self.controller.can_start_now("a")
            assert self.controller.group_snapshot(key) is None
        if key == "closer":
            self.close("drain")
        policy = self.setup.policy(key, generation)
        return GroupConfig.rate(
            policy.limit,
            max_queued=policy.max_queued,
            overflow=Wait(max_waiting=policy.room) if policy.room else Reject(),
            queue_wait_timeout=policy.queue_wait,
            pre_admission_timeout=policy.pre_admission,
            execution_timeout=policy.execution,
        )

    def close(self, mode: CloseMode) -> None:
        self.closers.append(
            asyncio.get_running_loop().create_task(self.controller.aclose(mode=mode))
        )

    def listen(self, event: LimitfulEvent) -> None:
        if isinstance(event, GroupEvicted):
            # The invariant, from the user's side and without the model.
            assert event.group not in self.working.values(), "a group with running work"
            self.evicted.append(event.group)

    async def work(self, number: int, key: str) -> int:
        self.working[number] = key
        gate = self.gates.setdefault(number, asyncio.Event())
        try:
            try:
                await gate.wait()
            except asyncio.CancelledError:
                await gate.wait()  # unwinds only when the run lets it
                raise
            if number in self.fail:
                raise BoomError
            return number
        finally:
            del self.working[number]

    # -- operations ---------------------------------------------------------

    async def op_submit(self) -> None:
        batch: list[tuple[Job, bool]] = []
        for _ in range(self.rng.choice((1, 1, 1, 2, 3, 5))):
            number = len(self.tasks)
            key = self.rng.choices(KEYS, weights=(12, 10, 8, 6, 4, 3, 0.4, 1, 1, 1))[0]
            cost = self.rng.random() < 0.05
            options: dict[str, Any] = {"cost": 1} if cost else {}
            run: Any = self.controller.run
            job = Job(number, key)
            self.jobs.append(job)
            task = asyncio.create_task(run(self.work, number, key, group=key, **options))
            self.tasks.append(task)
            batch.append((job, cost))
            if self.eager:  # it has been submitted already
                self.model.submit(job, cost=cost)
        await settle()
        if not self.eager:
            for job, cost in batch:
                self.model.submit(job, cost=cost)
            if self.model.close_wanted is not None:
                self.model.close(self.model.close_wanted)
                self.model.close_wanted = None

    async def op_cancel_unstarted(self) -> None:
        """Cancel a caller before its task has had a turn: nothing was submitted."""
        if self.eager:
            return
        number = len(self.tasks)
        task = asyncio.create_task(self.controller.run(self.work, number, "a", group="a"))
        task.cancel()
        self.tasks.append(task)
        job = Job(number, "a")
        self.jobs.append(job)
        self.model.answer(job, "caller-cancelled")

    async def op_release(self) -> None:
        running = [job for group in self.model.groups.values() for job in group.running]
        if not running:
            return
        job = self.rng.choice(running)
        failed = self.rng.random() < 0.15
        if failed:
            self.fail.add(job.id)
        self.gates.setdefault(job.id, asyncio.Event()).set()
        self.model.finish(job, failed=failed)

    async def op_cancel(self) -> None:
        unanswered = [job for job in self.jobs if job.id not in self.model.outcomes]
        if not unanswered:
            return
        job = self.rng.choice(unanswered)
        self.tasks[job.id].cancel()
        self.model.cancel(job)

    async def op_advance(self) -> None:
        for _ in range(self.rng.choice((1, 1, 2, 3, 8))):
            await self.clock.advance(1)
            self.model.tick()
            await self.check()

    async def op_close(self) -> None:
        mode: CloseMode = self.rng.choice(("drain", "cancel-pending"))
        self.close(mode)
        await settle()
        self.model.close(mode)

    # -- checking -------------------------------------------------------------

    async def check(self) -> None:
        await settle()
        model = self.model
        model.settle_down()
        where = f"seed {self.setup.seed} at {model.now}"
        answered = {n: outcome_of(task) for n, task in enumerate(self.tasks) if task.done()}
        assert answered == model.outcomes, where
        self.seen.update(kind for kind, _ in answered.values())
        running = {job.id for group in model.groups.values() for job in group.running}
        assert set(self.working) == running, where
        if self.setup.ceiling is not None:
            assert len(self.working) <= self.setup.ceiling, where
        for key in KEYS:
            seen = self.controller.group_snapshot(key)
            group = model.groups.get(key)
            if group is None:
                assert seen is None, f"{where}: {key} should be gone"
                continue
            assert seen is not None, f"{where}: {key} was lost"
            counts = (seen.in_flight, seen.queued, seen.waiting_for_queue)
            expected = (len(group.running), len(group.queued), len(group.waiting))
            assert counts == expected, f"{where}: {key}"
        snapshot = self.controller.snapshot()
        assert snapshot.active_groups == len(model.groups) <= self.setup.max_groups, where
        totals = {name: getattr(snapshot.totals, name) for name in model.totals}
        assert totals == model.totals, where
        assert sorted(self.evicted) == sorted(model.evicted), where
        assert snapshot.evictions == len(model.evicted), where
        for key in ("a", "e"):
            assert self.controller.can_start_now(key) == model.can_start_now(key), f"{where}: {key}"

    async def go(self, steps: int) -> None:
        operations = (
            (self.op_submit, 40),
            (self.op_release, 24),
            (self.op_cancel, 8),
            (self.op_advance, 22),
            (self.op_cancel_unstarted, 2),
            (self.op_close, 0.6),
        )
        for _ in range(steps):
            operation = self.rng.choices(
                [o for o, _ in operations], weights=[w for _, w in operations]
            )[0]
            await operation()
            await self.check()
        # Wind down: close, then let every piece of work end.
        await self.op_close()
        await self.check()
        while self.model.state != "closed":
            if self.model.running_total():
                await self.op_release()
            else:
                await self.op_advance()
            await self.check()
        await asyncio.gather(*self.closers)
        await settle()
        assert self.clock.pending_timers == 0
        assert self.controller.snapshot().active_groups == 0


async def run_seed(seed: int, *, eager: bool = False, steps: int = 120) -> Run:
    run = Run(seed, eager=eager)
    await run.go(steps)
    return run


@pytest.mark.parametrize("first", range(0, 120, 20))
async def test_random_traffic_matches_the_model(first: int) -> None:
    for seed in range(first, first + 20):
        await run_seed(seed)


@pytest.mark.skipif(sys.version_info < (3, 12), reason="eager task factory is 3.12+")
@pytest.mark.parametrize("first", range(0, 60, 20))
async def test_random_traffic_under_an_eager_task_factory(first: int) -> None:
    loop = asyncio.get_running_loop()
    loop.set_task_factory(asyncio.eager_task_factory)  # type: ignore[attr-defined]  # 3.12+
    try:
        for seed in range(first, first + 20):
            await run_seed(seed, eager=True)
    finally:
        loop.set_task_factory(None)


async def test_the_random_runs_reach_every_kind_of_ending() -> None:
    """A model that never exercises a path proves nothing about it."""
    seen: set[str] = set()
    for seed in range(40):
        seen |= (await run_seed(seed)).seen

    assert seen >= {
        "ok",
        "boom",
        "timed-out",
        "caller-cancelled",
        "library-cancelled",
        "closed",
        "queue-full",
        "room-full",
        "capacity",
        "resolution",
        "unsupported",
        "cost",
    }
