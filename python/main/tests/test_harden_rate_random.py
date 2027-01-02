"""Random runs of a `RateController`: every shape of submission, every shutdown.

Each run checks that no more jobs run than the ceiling, that a start never goes
above the limit of that moment, that the queue and the waiting room stay within
their bounds and never stall, that timeouts and deadlines fire, that every job
ends exactly once and that closing leaves nothing behind.
"""

import asyncio
import random
import sys
import warnings
from typing import Any

import pytest
from _harden_core_helpers import (
    EPSILON,
    World,
    chaos_classify,
    chaos_policy,
    pick_overflow,
    run_seeds,
    seeds,
)

from limitful import (
    JobStarted,
    LimitfulWarning,
    RateController,
    Reject,
    Wait,
)
from limitful.testing import ManualClock, settle

EAGER = (False, True) if sys.version_info >= (3, 12) else (False,)


class RateWorld(World):
    controller: RateController

    def __init__(self, seed: int) -> None:
        super().__init__(seed)
        rng = self.rng
        self.concurrency = rng.randint(1, 4)
        self.max_queued = rng.randint(1, 4)
        self.overflow = pick_overflow(rng)
        self.pre_admission = rng.choice([None, None, 0.5, 2.0])
        self.queue_wait = rng.choice([None, None, 1.0, 3.0])
        self.execution = rng.choice([None, None, 1.5, 4.0])
        adaptive = chaos_policy(rng) if rng.random() < 0.35 else None
        with warnings.catch_warnings():
            warnings.simplefilter("ignore", LimitfulWarning)
            self.controller = RateController(
                self.concurrency,
                max_queued=self.max_queued,
                overflow=self.overflow,
                pre_admission_timeout=self.pre_admission,
                queue_wait_timeout=self.queue_wait,
                execution_timeout=self.execution,
                graceful_shutdown_period=rng.choice([None, None, 1.0, 3.0]),
                adaptive=adaptive,
                classify=chaos_classify(rng) if adaptive and rng.random() < 0.5 else None,
                clock=self.clock,
            )
        self.controller.subscribe(self.watch)
        self.wrapped = self.controller.wrap(self.body)
        self.shared = self.controller.wrap(self.body, share_job_by=lambda key: key)

    def map_options(self) -> dict[str, Any]:
        if self.rng.random() < 0.5:
            return {}
        return {"max_pending": self.rng.randint(1, self.concurrency + self.max_queued)}

    def on_start_event(self, event: JobStarted) -> None:
        snapshot = self.controller.snapshot()
        if snapshot.in_flight > snapshot.effective_concurrency:
            self.problem(f"start at {snapshot.in_flight}/{snapshot.effective_concurrency}")
        if not event.job_id.isdigit():
            return
        call = self.calls[int(event.job_id)]
        waited = self.clock.now() - call.submitted
        if call.deadline is not None and waited > call.deadline + EPSILON:
            self.problem(f"{call.key} started {waited:g}s after, deadline {call.deadline:g}")
        if (
            self.queue_wait is not None
            and isinstance(self.overflow, Reject)
            and waited >= self.queue_wait - EPSILON
        ):
            self.problem(f"{call.key} started after waiting {waited:g}s")

    def on_body(self, key: int) -> None:
        if self.running > self.concurrency:
            self.problem(f"{self.running} running, ceiling {self.concurrency}")

    def check_quiet(self) -> None:
        """What holds whenever the loop has nothing left to do."""
        snapshot = self.controller.snapshot()
        effective = snapshot.effective_concurrency
        if not 1 <= effective <= self.concurrency:
            self.problem(f"effective limit {effective}")
        if snapshot.queued > self.max_queued:
            self.problem(f"queued {snapshot.queued} of {self.max_queued}")
        if (
            isinstance(self.overflow, Wait)
            and snapshot.waiting_for_queue > self.overflow.max_waiting
        ):
            self.problem(f"waiting {snapshot.waiting_for_queue} of {self.overflow.max_waiting}")
        if snapshot.queued and snapshot.in_flight < effective:
            self.problem(f"stall: {snapshot.queued} queued, {snapshot.in_flight}/{effective}")
        if snapshot.waiting_for_queue and snapshot.queued < self.max_queued:
            self.problem("a caller waits outside a queue with room")
        if snapshot.in_flight != self.holding:
            self.problem(f"in_flight {snapshot.in_flight}, holding {self.holding}")
        self._check_overdue()

    def _check_overdue(self) -> None:
        now = self.clock.now()
        for call in self.calls.values():
            if call.kind not in ("run", "slot") or call.task is None or call.task.done():
                continue
            job = str(call.key)
            if job not in self.job_started_at:
                if call.deadline is not None and now > call.submitted + call.deadline + EPSILON:
                    self.problem(f"{call.key} still waits past its deadline")
                if (
                    self.queue_wait is not None
                    and isinstance(self.overflow, Reject)
                    and now > call.submitted + self.queue_wait + EPSILON
                ):
                    self.problem(f"{call.key} still waits past the queue-wait timeout")
            elif call.kind == "run" and self.execution is not None:
                if now > self.job_started_at[job] + self.execution + EPSILON:
                    self.problem(f"{call.key} still unanswered past the execution timeout")

    def try_start_now(self) -> None:
        """`can_start_now` said yes, so the next job must start at once."""
        options: dict[str, Any] = {"priority": self.rng.randint(-2, 2)}
        if not self.controller.can_start_now(**options):
            return
        call = self.new_call("run")
        call.task = asyncio.ensure_future(
            self.controller.run(self.body, call.key, id=str(call.key), **options)
        )
        self.note(f"submit {call.key} after can_start_now")
        self.promised: str = str(call.key)

    async def step(self) -> None:
        rng = self.rng
        choice = rng.random()
        self.promised = ""
        if choice < 0.30:
            self.submit(rng.choice(["run", "run", "run", "slot", "wrap", "retry-in", "retry-out"]))
        elif choice < 0.34:
            self.submit_map()
        elif choice < 0.37:
            self.submit_shared()
        elif choice < 0.40:
            await settle()  # what was already on its way is counted first
            self.try_start_now()
        elif choice < 0.52:
            await self.cancel_one()
        elif choice < 0.70:
            self.release_one()
        elif choice < 0.90:
            await self.clock.advance(rng.choice([0.25, 0.5, 0.5, 1.0, 2.0]))
        elif choice < 0.915:
            self.close_some()
        elif choice < 0.93:
            self.cancel_closer()
        elif choice < 0.94 and self.controller._adaptive is not None:
            self.controller._adaptive.set_ceiling(rng.randint(1, self.concurrency))
        if self.promised or rng.random() < 0.6:
            await settle()
            if self.promised and self.promised not in self.job_started_at:
                self.problem(f"can_start_now lied for {self.promised}")
            self.check_quiet()


def _world(eager: bool) -> Any:
    async def make(seed: int) -> RateWorld:
        if eager and sys.version_info >= (3, 12):
            asyncio.get_running_loop().set_task_factory(asyncio.eager_task_factory)
        world = RateWorld(seed)
        for _ in range(world.rng.randint(10, 80)):
            await world.step()
        await world.finish()
        world.check_end()
        return world

    return make


@pytest.mark.parametrize("eager", EAGER)
@pytest.mark.parametrize("batch", seeds(500), ids=lambda batch: f"from-{batch.start}")
async def test_random_runs_of_a_rate_controller(
    batch: range, eager: bool, loop_errors: list[dict[str, Any]]
) -> None:
    await run_seeds(batch, _world(eager), loop_errors)


# The selection order, written again from its description: highest priority
# first, FIFO within it, every 8th start the job queued longest (D-112 default).
class Order:
    def __init__(self, seed: int) -> None:
        self.rng = random.Random(f"order-{seed}")
        self.clock = ManualClock()
        self.max_queued = self.rng.randint(2, 12)
        self.concurrency = self.rng.randint(1, 3)
        self.controller = RateController(
            self.concurrency,
            max_queued=self.max_queued,
            queue_wait_timeout=self.rng.choice([None, 6.0]),
            clock=self.clock,
        )
        self.controller.subscribe(self.watch)
        self.waiting: dict[str, tuple[int, int]] = {}  # id -> priority, arrival
        self.arrivals = 0
        self.taken = 0
        self.problems: list[str] = []
        self.gates: dict[str, asyncio.Event] = {}
        self.tasks: dict[str, asyncio.Task[None]] = {}

    def expected(self) -> str:
        if (self.taken + 1) % 8 == 0:
            return min(self.waiting, key=lambda job: self.waiting[job][1])
        return min(self.waiting, key=lambda job: (-self.waiting[job][0], self.waiting[job][1]))

    def watch(self, event: object) -> None:
        if isinstance(event, JobStarted):
            want = self.expected()
            if event.job_id != want:
                self.problems.append(f"start {self.taken}: {event.job_id}, expected {want}")
            del self.waiting[event.job_id]
            self.taken += 1

    async def work(self, job: str) -> None:
        await self.gates[job].wait()

    def submit(self) -> None:
        self.arrivals += 1
        job = str(self.arrivals)
        priority = self.rng.choice([0, 0, 1, 2, 5])
        snapshot = self.controller.snapshot()
        accepted = snapshot.queued < self.max_queued
        if accepted:
            self.waiting[job] = (priority, self.arrivals)
        self.gates[job] = asyncio.Event()
        self.tasks[job] = asyncio.create_task(
            self.controller.run(self.work, job, id=job, priority=priority)
        )

    async def step(self) -> None:
        choice = self.rng.random()
        if choice < 0.55:
            self.submit()
        elif choice < 0.80:
            running = [
                job
                for job, task in self.tasks.items()
                if job not in self.waiting and not task.done() and not self.gates[job].is_set()
            ]
            if running:
                self.gates[self.rng.choice(running)].set()
        elif choice < 0.92 and self.waiting:
            job = self.rng.choice(list(self.waiting))
            self.tasks[job].cancel()
            del self.waiting[job]
        else:
            await self.clock.advance(1.0)
        await settle()
        # Forget what the queue-wait timeout removed.
        for job in list(self.waiting):
            if self.tasks[job].done():
                del self.waiting[job]


@pytest.mark.parametrize("batch", seeds(200), ids=lambda batch: f"from-{batch.start}")
async def test_priorities_and_the_fairness_turn(batch: range) -> None:
    for seed in batch:
        order = Order(seed)
        for _ in range(order.rng.randint(20, 120)):
            await order.step()
        for gate in order.gates.values():
            gate.set()
        await order.controller.aclose(mode="cancel-pending")
        await asyncio.gather(*order.tasks.values(), return_exceptions=True)
        assert order.problems == [], f"seed {seed}"
        assert order.clock.pending_timers == 0, f"seed {seed}"
