"""Random runs of a `DeferredRetryQueue`, alone or over a `RateController`.

Every accepted job ends exactly once, never runs more often than its policy
allows, holds no slot while it waits between two attempts, starts no attempt
once the queue is cancelling, and closing leaves nothing behind.
"""

import asyncio
import random
import sys
from collections import Counter
from collections.abc import Awaitable, Callable
from typing import Any

import pytest
from _harden_core_helpers import BoomError, run_seeds, seeds

from limitful import (
    ControllerClosedError,
    DeferredRetryQueue,
    Err,
    JobCancelledError,
    Ok,
    QueueFullError,
    RateController,
    RetryExhaustedError,
    RetryFinished,
    TimedOutError,
    UnboundedWait,
    retry,
)
from limitful.testing import ManualClock, settle

EAGER = (False, True) if sys.version_info >= (3, 12) else (False,)


class Deferred:
    def __init__(self, seed: int) -> None:
        self.rng = rng = random.Random(seed)
        self.clock = ManualClock()
        self.attempts = rng.randint(1, 4)
        self.max_queued = rng.randint(1, 5)
        self.concurrency = rng.randint(1, 3)
        self.controller: RateController | None = None
        fn: Callable[[int], Awaitable[int]] = self.body
        if rng.random() < 0.5:
            self.controller = RateController(
                self.concurrency,
                overflow=UnboundedWait(),
                max_queued=rng.randint(1, 3),
                execution_timeout=rng.choice([None, 2.0]),
                clock=self.clock,
            )
            fn = self.controller.wrap(self.body)
        policy = retry(
            attempts=self.attempts,
            delay=rng.choice([0.0, 0.5, 1.0, 2.0]),
            on_event=self.hook,
            clock=self.clock,
        )
        self.queue = DeferredRetryQueue(fn, policy=policy, max_queued=self.max_queued)
        self.queue.subscribe(self.watch)
        self.accepted: dict[str, int] = {}  # job id -> key
        self.ended: dict[str, RetryFinished] = {}
        self.told: Counter[str] = Counter()
        self.runs: Counter[int] = Counter()
        self.succeeded: set[int] = set()
        self.gates: list[asyncio.Future[str]] = []
        self.closers: list[asyncio.Task[None]] = []
        self.running = 0
        self.number = 0
        self.open = False
        self.cancelled_at_all = False
        self.problems: list[str] = []
        self.log: list[str] = []

    def note(self, what: str) -> None:
        self.log.append(f"{self.clock.now():g} {what}")

    def problem(self, what: str) -> None:
        self.problems.append(f"t={self.clock.now():g}: {what}")

    async def body(self, key: int) -> int:
        self.runs[key] += 1
        self.running += 1
        self.note(f"attempt {self.runs[key]} of {key}")
        state = self.queue.snapshot()
        # Over a controller an attempt made before the cancel may still be queued there.
        over = self.controller is not None
        if self.queue._state == "closed" or (self.queue._state == "cancelling" and not over):
            self.problem(f"{key} started an attempt while {self.queue._state}")
        if state.pending > self.max_queued:
            self.problem(f"{state.pending} pending of {self.max_queued}")
        if self.controller is not None and self.running > self.concurrency:
            self.problem(f"{self.running} running, concurrency {self.concurrency}")
        try:
            if self.open:
                how = "ok" if self.rng.random() < 0.5 else "fail"
            else:
                gate: asyncio.Future[str] = asyncio.get_running_loop().create_future()
                self.gates.append(gate)
                how = await gate
            if how == "fail":
                raise BoomError(key)
            self.succeeded.add(key)
            return key
        finally:
            self.running -= 1

    def hook(self, event: object) -> None:
        if isinstance(event, RetryFinished):
            self.told[event.job_id] += 1

    def watch(self, event: object) -> None:
        if isinstance(event, RetryFinished):
            if event.job_id in self.ended:
                self.problem(f"{event.job_id} ended twice")
            self.ended[event.job_id] = event

    async def submit(self) -> None:
        self.number += 1
        pending = self.queue.snapshot().pending
        closing = self.queue._state != "running"  # `submit` reads it before it awaits
        try:
            job = await self.queue.submit(self.number)
        except ControllerClosedError:
            if not closing:
                self.problem("refused as closed while running")
        except QueueFullError:
            if pending < self.max_queued:
                self.problem(f"full with {pending} of {self.max_queued}")
        else:
            if closing:
                self.problem("accepted while closing")
            self.accepted[job] = self.number
            self.note(f"submit {self.number}")

    def release(self) -> None:
        self.gates = [gate for gate in self.gates if not gate.done()]
        if self.gates:
            gate = self.gates.pop(self.rng.randrange(len(self.gates)))
            gate.set_result("ok" if self.rng.random() < 0.5 else "fail")

    def release_all(self) -> None:
        self.open = True
        for gate in self.gates:
            if not gate.done():
                gate.set_result("ok" if self.rng.random() < 0.5 else "fail")
        self.gates.clear()

    def close(self) -> None:
        mode: Any = self.rng.choice(["drain", "cancel-pending"])
        self.cancelled_at_all |= mode == "cancel-pending"
        self.closers.append(asyncio.create_task(self.queue.aclose(mode=mode)))
        self.note(f"aclose {mode}")

    async def step(self) -> None:
        rng = self.rng
        choice = rng.random()
        if choice < 0.35:
            await self.submit()
        elif choice < 0.62:
            self.release()
        elif choice < 0.85:
            await self.clock.advance(rng.choice([0.25, 0.5, 1.0, 2.5]))
        elif choice < 0.88:
            self.close()
        elif choice < 0.90:
            live = [task for task in self.closers if not task.done()]
            if live:
                rng.choice(live).cancel()
        else:
            for _ in range(rng.randint(1, 6)):
                await asyncio.sleep(0)
        if rng.random() < 0.5:
            await settle()
            if self.controller is not None:
                in_flight = self.controller.snapshot().in_flight
                if in_flight != self.running:
                    self.problem(f"in_flight {in_flight}, running {self.running}")

    async def finish(self) -> None:
        if not self.closers:
            self.close()
        self.release_all()
        last = asyncio.create_task(self.queue.aclose())
        for _ in range(100):
            await settle()
            if last.done():
                break
            self.release_all()
            await self.clock.advance(1.0)
        if not last.done():
            self.problem(f"hang: {self.queue.snapshot()}")
            last.cancel()
            return
        await last
        if self.controller is not None:
            await self.controller.aclose()
        await settle()

    def check_end(self) -> None:
        snapshot = self.queue.snapshot()
        if snapshot.pending or snapshot.delayed or self.running:
            self.problem(f"left: {snapshot}, running {self.running}")
        if set(self.ended) != set(self.accepted):
            self.problem(f"ended {len(self.ended)} of {len(self.accepted)} accepted")
        totals = snapshot.totals
        if (
            totals.accepted
            != totals.succeeded + totals.failed + totals.cancelled + totals.timed_out
        ):
            self.problem(f"totals do not add up: {totals}")
        for job, event in self.ended.items():
            key = self.accepted[job]
            runs = self.runs[key]
            if self.told[job] != 1:
                self.problem(f"on_event told {self.told[job]} times of {key}")
            if runs > self.attempts:
                self.problem(f"{key} ran {runs} times of {self.attempts}")
            # Over a controller an attempt can be counted before its function runs.
            if event.attempts != runs and self.controller is None:
                self.problem(f"{key}: event says {event.attempts} attempts, ran {runs}")
            match event.outcome:
                case Ok(value=value):
                    if value != key or key not in self.succeeded:
                        self.problem(f"{key} reported {value!r}")
                case Err(error=RetryExhaustedError()):
                    if event.attempts != self.attempts or key in self.succeeded:
                        self.problem(f"{key} exhausted after {event.attempts}")
                case Err(error=JobCancelledError()):
                    if not self.cancelled_at_all:
                        self.problem(f"{key} cancelled by a drain")
                case Err(error=error):
                    if not (isinstance(error, TimedOutError) and self.controller is not None):
                        self.problem(f"{key} ended with {error!r}")
        if self.clock.pending_timers:
            self.problem(f"{self.clock.pending_timers} timers leaked")


def _world(eager: bool) -> Callable[[int], Awaitable[Any]]:
    async def make(seed: int) -> Deferred:
        if eager and sys.version_info >= (3, 12):
            asyncio.get_running_loop().set_task_factory(asyncio.eager_task_factory)
        world = Deferred(seed)
        for _ in range(world.rng.randint(5, 60)):
            await world.step()
        await world.finish()
        world.check_end()
        return world

    return make


@pytest.mark.parametrize("eager", EAGER)
@pytest.mark.parametrize("batch", seeds(300), ids=lambda batch: f"from-{batch.start}")
async def test_random_runs_of_a_deferred_retry_queue(
    batch: range, eager: bool, loop_errors: list[dict[str, Any]]
) -> None:
    await run_seeds(batch, _world(eager), loop_errors)
