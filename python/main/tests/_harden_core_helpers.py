"""A seeded random world around one controller, and the checks every run shares.

`World` submits through every shape (run, slot, wrap, map, retry inside and
outside), cancels callers at random points and shuts the controller down in every
mode at a random point. The user functions count themselves from inside.

Replay one seed with `LIMITFUL_HARDEN_SEED=<n>`; widen a sweep with
`LIMITFUL_HARDEN_SEEDS=<count>`.
"""

import asyncio
import gc
import os
import random
from collections import Counter
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from typing import Any

from limitful import (
    AdaptiveCapacityPolicy,
    AdaptiveSample,
    AlreadyQueuedError,
    ControllerClosedError,
    DeadlineUnreachableError,
    Err,
    JobCancelledError,
    JobFinished,
    JobRejected,
    JobStarted,
    Keep,
    LimitfulEvent,
    Nominal,
    Ok,
    OutcomeClass,
    QueueFullError,
    Reject,
    RetryExhaustedError,
    SetCapacity,
    TaskFailedError,
    TimedOutError,
    UnboundedWait,
    Wait,
    WaitingRoomFullError,
    adaptive_policy,
    retry,
)
from limitful._options import Overflow
from limitful.testing import ManualClock, settle

EPSILON = 1e-6


def seeds(default: int, batches: int = 10) -> list[range]:
    """The seeds to run, in `batches` groups so that a sweep keeps few test ids."""
    one = os.environ.get("LIMITFUL_HARDEN_SEED")
    if one is not None:
        return [range(int(one), int(one) + 1)]
    count = int(os.environ.get("LIMITFUL_HARDEN_SEEDS", default))
    size = max(1, -(-count // batches))
    return [range(first, min(first + size, count)) for first in range(0, count, size)]


class BoomError(Exception):
    """The failure of a user function."""


def chaos_policy(rng: random.Random) -> AdaptiveCapacityPolicy[None]:
    def answer(state: None, sample: AdaptiveSample) -> Any:
        assert 0.0 <= sample.utilization <= 1.0, sample
        assert 1 <= sample.effective <= sample.maximum, sample
        roll = rng.randrange(10)
        if roll == 0:
            raise RuntimeError("policy bug")
        if roll == 1:
            return None, Nominal("rest")
        if roll <= 3:
            return None, Keep("stay")
        return None, SetCapacity(rng.randint(-2, 12), "move")

    return adaptive_policy(
        answer,
        initial=None,
        nominal=rng.choice([None, 1, 2, 9]),
        evaluate_every=rng.choice([0.5, 1.0]),
    )


def chaos_classify(rng: random.Random) -> Callable[[Exception], OutcomeClass]:
    meanings: tuple[OutcomeClass, ...] = ("success", "transient-failure", "overloaded", "throttled")

    def means(error: Exception) -> OutcomeClass:
        if rng.randrange(8) == 0:
            raise RuntimeError("classifier bug")
        return rng.choice(meanings)

    return means


def pick_overflow(rng: random.Random) -> Overflow:
    choices: list[Overflow] = [
        Reject(),
        Reject(),
        Wait(max_waiting=rng.randint(1, 3)),
        UnboundedWait(),
    ]
    return rng.choice(choices)


@dataclass
class Call:
    """One logical job, or one item of a map."""

    key: int
    kind: str  # run, slot, wrap, retry-in, retry-out, map
    stubborn: bool
    auto: bool  # ends by itself
    attempts: int = 1
    submitted: float = 0.0
    deadline: float | None = None
    cost: int = 1
    task: "asyncio.Task[object] | None" = None


class World:
    """The shared half of a random run. A subclass builds `self.controller`."""

    controller: Any

    def __init__(self, seed: int, *, eager: bool = False) -> None:
        self.seed = seed
        self.rng = random.Random(seed)
        self.clock = ManualClock()
        self.problems: list[str] = []
        self.calls: dict[int, Call] = {}
        self.runs: Counter[int] = Counter()
        self.returned: Counter[int] = Counter()
        self.first_start: dict[int, float] = {}
        self.forbidden: set[int] = set()
        self.cancelled: set[int] = set()
        self.maps: dict[int, list[int]] = {}
        self.map_tasks: dict[int, asyncio.Task[object]] = {}
        self.extra: list[asyncio.Task[object]] = []
        self.gates: list[tuple[int, asyncio.Future[str]]] = []
        self.late: list[asyncio.Event] = []
        self.running = 0
        # `retry-in` jobs hold their slot through the backoff (D-261).
        self.retrying = 0
        self.retrying_in_body = 0
        self.open = False
        self.closers: list[asyncio.Task[None]] = []
        self.terminal: Counter[str] = Counter()
        self.started_ids: Counter[str] = Counter()
        self.job_started_at: dict[str, float] = {}
        self.seen_ids: set[str] = set()
        self.outcomes: Counter[str] = Counter()
        self.rejections = 0
        self.number = 0
        self.log: list[str] = []
        self.wrapped: Any = None
        self.shared: Any = None

    # -- what a subclass says --------------------------------------------------

    def options(self) -> dict[str, Any]:
        """Random job options for one submission."""
        options: dict[str, Any] = {}
        if self.rng.random() < 0.4:
            options["priority"] = self.rng.randint(-2, 2)
        if self.rng.random() < 0.25:
            options["deadline"] = self.rng.choice([0.0, 0.5, 1.0, 2.5, 6.0])
        return options

    def on_start_event(self, event: JobStarted) -> None:
        pass

    def on_body(self, key: int) -> None:
        pass

    def map_options(self) -> dict[str, Any]:
        return {}

    def note(self, what: str) -> None:
        self.log.append(f"{self.clock.now():g} {what}")

    def problem(self, what: str) -> None:
        self.problems.append(f"t={self.clock.now():g}: {what}")

    # -- events ----------------------------------------------------------------

    def watch(self, event: LimitfulEvent) -> None:
        job_id = getattr(event, "job_id", None)
        if job_id is not None:
            self.seen_ids.add(job_id)
        if isinstance(event, JobStarted):
            self.started_ids[event.job_id] += 1
            if self.terminal[event.job_id]:
                self.problem(f"{event.job_id} started after it ended")
            self.job_started_at[event.job_id] = self.clock.now()
            self.note(f"start {event.job_id[:6]}")
            self.on_start_event(event)
        elif isinstance(event, JobFinished):
            self.terminal[event.job_id] += 1
            self.outcomes[event.outcome] += 1
            self.note(f"finished {event.job_id[:6]} {event.outcome}")
        elif isinstance(event, JobRejected):
            self.terminal[event.job_id] += 1
            self.rejections += 1
            self.note(f"rejected {event.job_id[:6]} {event.reason}")

    # -- the user functions ----------------------------------------------------

    def enter_body(self, key: int) -> None:
        self.runs[key] += 1
        self.running += 1
        self.first_start.setdefault(key, self.clock.now())
        self.note(f"body {key}")
        if key in self.forbidden:
            self.problem(f"{key} ran after its caller was told it would not")
        if self.controller.snapshot().state == "closed":
            self.problem(f"{key} ran after close")
        self.on_body(key)

    async def hold(self, key: int) -> str:
        call = self.calls[key]
        if call.auto or self.open:
            await asyncio.sleep(0)
            return "ok" if self.rng.random() < 0.8 else "fail"
        gate: asyncio.Future[str] = asyncio.get_running_loop().create_future()
        self.gates.append((key, gate))
        try:
            return await gate
        except asyncio.CancelledError:
            if call.stubborn and not self.open:
                late = asyncio.Event()
                self.late.append(late)
                await late.wait()
            raise

    async def body(self, key: int) -> int:
        self.enter_body(key)
        inner = self.calls[key].kind == "retry-in"
        self.retrying_in_body += inner
        try:
            how = await self.hold(key)
        finally:
            self.running -= 1
            self.retrying_in_body -= inner
        if how == "fail":
            raise BoomError(key)
        self.returned[key] += 1
        return key

    # -- the shapes of submission ------------------------------------------------

    def new_call(self, kind: str) -> Call:
        self.number += 1
        call = Call(
            self.number,
            kind,
            stubborn=self.rng.random() < 0.2,
            auto=self.rng.random() < 0.15,
            submitted=self.clock.now(),
        )
        self.calls[call.key] = call
        return call

    @property
    def holding(self) -> int:
        """How many jobs hold capacity, counted from inside the user functions."""
        return self.running + self.retrying - self.retrying_in_body

    async def _holding(self, retried: Callable[[int], Awaitable[int]], key: int) -> int:
        self.retrying += 1
        try:
            return await retried(key)
        finally:
            self.retrying -= 1

    async def _slot(self, call: Call, options: dict[str, Any]) -> object:
        async with self.controller.slot(id=str(call.key), **options):
            self.enter_body(call.key)
            try:
                how = await self.hold(call.key)
            finally:
                self.running -= 1
            if how == "fail":
                raise BoomError(call.key)
            self.returned[call.key] += 1
            return call.key

    def submit(self, kind: str) -> Call:
        rng = self.rng
        call = self.new_call(kind)
        options = self.options()
        call.deadline = options.get("deadline")
        call.cost = options.get("cost", 1)
        work: Awaitable[object]
        if kind == "run":
            work = self.controller.run(self.body, call.key, id=str(call.key), **options)
        elif kind == "slot":
            work = self._slot(call, options)
        elif kind == "wrap":
            call.deadline, call.cost = None, 1
            work = self.wrapped(call.key)
        else:
            call.attempts = rng.randint(1, 4)
            policy = retry(
                attempts=call.attempts, delay=rng.choice([0.0, 0.5, 1.0]), clock=self.clock
            )
            if kind == "retry-in":
                work = self.controller.run(
                    self._holding, policy(self.body), call.key, id=str(call.key), **options
                )
            else:
                call.deadline, call.cost = None, 1
                work = policy(self.wrapped)(call.key)
        call.task = asyncio.ensure_future(work)
        self.note(f"submit {call.key} {kind} {options}")
        return call

    async def _consume(self, number: int, keys: list[int], capture: bool, take: int) -> object:
        options = self.map_options()
        pause = self.rng.random() < 0.3
        seen: list[object] = []
        try:
            async with self.controller.map(self.body, keys, capture=capture, **options) as results:
                async for result in results:
                    seen.append(result)
                    if len(seen) >= take:
                        break
                    if pause:
                        await self.clock.sleep_until(self.clock.now() + 0.5)
        finally:
            # Whatever has not run when the block is left never does.
            self.forbidden.update(key for key in keys if not self.runs[key])
        self._check_map(keys, capture, seen)
        return seen

    def _check_map(self, keys: list[int], capture: bool, seen: Sequence[object]) -> None:
        for key, result in zip(keys, seen, strict=False):
            if not capture:
                if result != key:
                    self.problem(f"map gave {result!r} at the place of {key}")
            elif isinstance(result, Ok):
                if result.value != key or not self.returned[key]:
                    self.problem(f"map gave {result!r} at the place of {key}")
            else:
                assert isinstance(result, Err)
                error = result.error
                if isinstance(error, TaskFailedError):
                    if error.cause.args != (key,):
                        self.problem(f"map gave {error!r} at the place of {key}")
                elif self.never_ran(error) and self.runs[key]:
                    self.problem(f"map item {key} ran and got {error!r}")

    def submit_map(self) -> None:
        rng = self.rng
        keys: list[int] = []
        for _ in range(rng.randint(1, 5)):
            keys.append(self.new_call("map").key)
        number = keys[0]
        capture = rng.random() < 0.6
        take = rng.randint(1, 8)
        self.maps[number] = keys
        self.map_tasks[number] = asyncio.create_task(self._consume(number, keys, capture, take))
        self.note(f"map {keys} capture={capture} take={take}")

    def submit_shared(self) -> None:
        # Several callers of one job: its key is the first argument of the group.
        key = self.rng.randint(-3, -1)
        call = self.calls.get(key)
        if call is None:
            call = self.calls[key] = Call(key, "shared", stubborn=False, auto=False)
        self.extra.append(asyncio.ensure_future(self.shared(key)))
        self.note(f"shared {key}")

    # -- cancellation, gates and shutdown ------------------------------------------

    async def cancel_one(self) -> None:
        rng = self.rng
        pool: list[tuple[str, int]] = [
            ("call", key)
            for key, call in self.calls.items()
            if call.task is not None and not call.task.done()
        ]
        pool += [("map", key) for key, task in self.map_tasks.items() if not task.done()]
        pool += [("extra", n) for n, task in enumerate(self.extra) if not task.done()]
        if not pool:
            return
        what, key = rng.choice(pool)
        looked = rng.random() < 0.5
        if what == "call":
            task = self.calls[key].task
            assert task is not None
        elif what == "map":
            task = self.map_tasks[key]
        else:
            task = self.extra[key]
        task.cancel()
        self.cancelled.add(key if what != "extra" else -1000 - key)
        self.note(f"cancel {what} {key}")
        if not looked:
            return
        await settle()
        if what == "call" and self.calls[key].kind in ("run", "slot", "retry-in"):
            if not self.runs[key]:
                self.forbidden.add(key)
        elif what == "map":
            self.forbidden.update(item for item in self.maps[key] if not self.runs[item])

    def release_one(self) -> None:
        if self.late and self.rng.random() < 0.4:
            self.late.pop(self.rng.randrange(len(self.late))).set()
            return
        self.gates = [(key, gate) for key, gate in self.gates if not gate.done()]
        if self.gates:
            key, gate = self.gates.pop(self.rng.randrange(len(self.gates)))
            how = "ok" if self.rng.random() < 0.65 else "fail"
            self.note(f"release {key} {how}")
            gate.set_result(how)

    def release_all(self) -> None:
        self.open = True
        for _, gate in self.gates:
            if not gate.done():
                gate.set_result("ok")
        self.gates.clear()
        for late in self.late:
            late.set()
        self.late.clear()

    async def _scoped(self, leave: asyncio.Event) -> None:
        async with self.controller:
            await leave.wait()

    def close_some(self) -> None:
        rng = self.rng
        if (
            not self.closers
            and self.controller.snapshot().state == "running"
            and rng.random() < 0.25
        ):
            leave = asyncio.Event()
            scoped = asyncio.create_task(self._scoped(leave))
            asyncio.get_running_loop().call_soon(leave.set)
            self.closers.append(scoped)
            self.note("async with exit")
            return
        mode = rng.choice(["drain", "cancel-pending"])
        self.closers.append(asyncio.create_task(self.controller.aclose(mode=mode)))
        self.note(f"aclose {mode}")

    def cancel_closer(self) -> None:
        live = [task for task in self.closers if not task.done()]
        if live:
            self.rng.choice(live).cancel()
            self.note("cancel a closer")

    # -- the end -----------------------------------------------------------------

    def pending_tasks(self) -> list["asyncio.Task[Any]"]:
        tasks: list[asyncio.Task[Any]] = [c.task for c in self.calls.values() if c.task]
        tasks += [*self.map_tasks.values(), *self.extra]
        return [task for task in tasks if not task.done()]

    def unblock(self) -> None:
        """Whatever else may hold a drain back, such as a quota only the caller fills."""

    async def finish(self) -> None:
        if not self.closers:
            self.close_some()
        self.release_all()
        await settle()
        last = asyncio.create_task(self.controller.aclose())
        for _ in range(400):
            await settle()
            if last.done() and not self.pending_tasks():
                break
            self.release_all()
            self.unblock()
            await self.clock.advance(1.0)
        if not last.done() or self.pending_tasks():
            snapshot = self.controller.snapshot()
            self.problem(
                f"hang: closed={last.done()} tasks={len(self.pending_tasks())} "
                f"timers={self.clock.pending_timers} in_flight={snapshot.in_flight} "
                f"queued={snapshot.queued} waiting={snapshot.waiting_for_queue}"
            )
            last.cancel()
            for task in self.pending_tasks():
                task.cancel()
            await asyncio.wait((last,), timeout=0)
            return
        await last
        for closer in self.closers:
            if not closer.done():
                self.problem("a shutdown caller hangs")
            elif not closer.cancelled() and closer.exception() is not None:
                self.problem(f"aclose raised {closer.exception()!r}")
        await settle()

    # -- the checks --------------------------------------------------------------

    def never_ran(self, error: BaseException) -> bool:
        """Whether `error` says the job did not start."""
        if isinstance(error, TimedOutError):
            return error.stage != "execution"
        if isinstance(error, JobCancelledError):
            return error.stage == "queued"
        return isinstance(
            error,
            (
                QueueFullError,
                WaitingRoomFullError,
                DeadlineUnreachableError,
                AlreadyQueuedError,
                ControllerClosedError,
            ),
        )

    def check_outcomes(self) -> None:
        for key, call in self.calls.items():
            if call.kind != "shared" and self.runs[key] > call.attempts:
                self.problem(f"{key} ran {self.runs[key]} times of {call.attempts}")
            task = call.task
            if task is None or not task.done():
                continue
            if task.cancelled():
                if key not in self.cancelled:
                    self.problem(f"{key} was cancelled by nobody")
                continue
            error = task.exception()
            if error is None:
                if task.result() != key or not self.returned[key]:
                    self.problem(f"{key} answered {task.result()!r} without returning")
            elif isinstance(error, BoomError):
                if error.args != (key,) or not self.runs[key] or self.returned[key]:
                    self.problem(f"{key} got {error!r}")
            elif isinstance(error, RetryExhaustedError):
                if self.runs[key] != call.attempts and call.kind != "retry-out":
                    self.problem(f"{key} exhausted after {self.runs[key]} of {call.attempts}")
            elif self.never_ran(error):
                if self.runs[key] and call.kind != "retry-out":
                    self.problem(f"{key} ran and got {error!r}")
            elif not isinstance(error, (TimedOutError, JobCancelledError)):
                self.problem(f"{key} got {error!r}")
            if (
                call.kind in ("run", "slot", "retry-in")
                and str(key) not in self.seen_ids
                and not isinstance(error, DeadlineUnreachableError)
            ):
                self.problem(f"{key} was never announced: {error!r}")
        for task in self.extra:
            self._check_shared(task)
        for task in self.map_tasks.values():
            if (
                task.done()
                and not task.cancelled()
                and (error := task.exception()) is not None
                and (not (isinstance(error, (BoomError, TimedOutError)) or self.never_ran(error)))
            ) and not isinstance(error, JobCancelledError):
                self.problem(f"map raised {error!r}")

    def _check_shared(self, task: "asyncio.Task[object]") -> None:
        if not task.done() or task.cancelled():
            return
        error = task.exception()
        if error is not None and not (
            isinstance(error, (BoomError, TimedOutError, JobCancelledError))
            or self.never_ran(error)
        ):
            self.problem(f"a shared caller got {error!r}")

    def check_events(self) -> None:
        for job_id in self.seen_ids:
            if self.terminal[job_id] != 1:
                self.problem(f"job {job_id} ended {self.terminal[job_id]} times")
        if any(count > 1 for count in self.started_ids.values()):
            self.problem("a job started twice")
        totals = self.controller.snapshot().totals
        counted = (
            totals.started,
            totals.succeeded,
            totals.failed,
            totals.cancelled,
            totals.timed_out,
            totals.rejected,
        )
        heard = (
            sum(self.started_ids.values()),
            self.outcomes["succeeded"],
            self.outcomes["failed"],
            self.outcomes["cancelled"],
            self.outcomes["timed-out"],
            self.rejections,
        )
        if counted != heard:
            self.problem(f"totals {counted} differ from events {heard}")

    def check_end(self) -> None:
        self.check_outcomes()
        self.check_events()
        snapshot = self.controller.snapshot()
        left = (snapshot.in_flight, snapshot.queued, snapshot.waiting_for_queue, self.running)
        if snapshot.state != "closed" or left != (0, 0, 0, 0):
            self.problem(f"after close: {snapshot.state}, in flight/queued/waiting/running {left}")
        if self.clock.pending_timers:
            self.problem(f"{self.clock.pending_timers} timers leaked")


async def run_seeds(
    batch: range,
    make: Callable[[int], Awaitable[World]],
    loop_errors: list[dict[str, Any]],
) -> None:
    """Run each seed's world and fail with its number and the tail of what it did."""
    for seed in batch:
        world = None
        try:
            world = await make(seed)
            gc.collect(0)
            await settle()
            left = [task for task in asyncio.all_tasks() if task is not asyncio.current_task()]
            if left:
                world.problem(f"tasks left: {left[:3]}")
            if loop_errors:
                world.problem(f"loop errors: {loop_errors[:3]}")
            assert not world.problems, "\n".join([*world.problems[:8], "--", *world.log[-60:]])
        except BaseException as error:
            raise AssertionError(f"seed {seed} (LIMITFUL_HARDEN_SEED={seed}): {error}") from error
