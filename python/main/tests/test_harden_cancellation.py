"""Cancel a caller at every event-loop turn of one scenario, so no stage is skipped.

Each test runs its scenario once per turn. Whatever the turn: a cancelled caller
ends cancelled, every other caller gets its own outcome, no limit is exceeded,
the counters balance, close returns, and no task or timer is left.
"""

import asyncio
import itertools
from collections.abc import Awaitable, Callable, Coroutine, Sequence
from contextlib import suppress
from typing import Any

import pytest
from _harden_faults_helpers import Gauge, StepClock, drive, finish, loop_is_idle, outcome_of

from limitful import (
    AsyncAccumulator,
    Compensation,
    ControllerClosedError,
    DeferredRetryQueue,
    DynamicGroupController,
    Group,
    GroupCapacityReachedError,
    GroupConfig,
    GroupedRateController,
    InMemorySynchronization,
    JobCancelledError,
    Probe,
    RateController,
    RetryFinished,
    SlidingWindow,
    ThroughputController,
    TimedOutError,
    TokenBucket,
    Wait,
    retry,
)
from limitful.testing import EventRecorder

Check = Callable[[list["asyncio.Task[Any]"], set[int]], None]


def spawn(work: Coroutine[Any, Any, Any], name: str) -> "asyncio.Task[Any]":
    # The coroutine itself is the task: one cancelled before its first step is closed cleanly.
    return asyncio.create_task(work, name=name)


def by_name(name: object, turns: int = 2, cleanup: int = 1) -> str:
    """The sharing key of `Gauge.job`, whose signature it has to have."""
    return str(name)


def cancel_plan(
    tasks: Sequence["asyncio.Task[Any]"], plan: dict[int, int], cancelled: set[int]
) -> dict[int, Callable[[], None]]:
    """`plan` maps a task's index to the turn it is cancelled in."""
    actions: dict[int, list[int]] = {}
    for victim, turn in plan.items():
        actions.setdefault(turn, []).append(victim)

    def make(victims: list[int]) -> Callable[[], None]:
        def act() -> None:
            for victim in victims:
                if tasks[victim].cancel():
                    cancelled.add(victim)

        return act

    return {turn: make(victims) for turn, victims in actions.items()}


def require_cancelled(tasks: list["asyncio.Task[Any]"], cancelled: set[int]) -> None:
    for index, task in enumerate(tasks):
        if index in cancelled:
            assert task.cancelled(), f"caller {index} swallowed its cancellation: {task}"
        else:
            assert not task.cancelled(), f"caller {index} was cancelled for another"


def require_balanced(totals: Any) -> None:
    # A caller that left the waiting room is counted as ended and never as accepted.
    ended = totals.succeeded + totals.failed + totals.cancelled + totals.timed_out
    assert ended >= totals.accepted >= totals.started, f"accepted jobs without an outcome: {totals}"


# -- RateController: running, queued and waiting outside a full queue -------


@pytest.mark.parametrize("victims", [(0,), (1,), (2,), (3,), (0, 1), (1, 2), (0, 2)])
async def test_rate_cancel_at_every_turn(
    victims: tuple[int, ...], loop_errors: list[dict[str, Any]]
) -> None:
    async def scenario(plan: dict[int, int]) -> int:
        clock, gauge = StepClock(), Gauge()
        limiter = RateController(1, max_queued=1, overflow=Wait(max_waiting=5), clock=clock)
        tasks = [spawn(limiter.run(gauge.job, i), f"c{i}") for i in range(4)]
        cancelled: set[int] = set()
        turns = await drive(tasks, clock, cancel_plan(tasks, plan, cancelled))
        require_cancelled(tasks, cancelled)
        for index, task in enumerate(tasks):
            if index not in cancelled:
                assert task.result() == index
        shot = limiter.snapshot()
        assert (shot.in_flight, shot.queued, shot.waiting_for_queue) == (0, 0, 0)
        require_balanced(shot.totals)
        assert gauge.peak <= 1 and gauge.running == 0
        await finish(spawn(limiter.aclose(), "close"), clock)
        return turns

    last = await scenario({})
    for turn in range(last + 2):
        for offset in range(3 if len(victims) > 1 else 1):
            await scenario({v: turn + n * offset for n, v in enumerate(victims)})
    assert loop_errors == []


@pytest.mark.parametrize("victim", [0, 1, 2, 3])
async def test_rate_cancel_racing_every_stage_timeout(
    victim: int, loop_errors: list[dict[str, Any]]
) -> None:
    async def scenario(plan: dict[int, int]) -> int:
        clock, gauge = StepClock(), Gauge()
        limiter = RateController(
            1,
            max_queued=1,
            overflow=Wait(max_waiting=5),
            pre_admission_timeout=3,
            queue_wait_timeout=2,
            execution_timeout=1.5,
            clock=clock,
        )

        async def slow(index: int) -> int:
            gauge.running += 1
            gauge.peak = max(gauge.peak, gauge.running)
            try:
                await clock.sleep_until(clock.now() + 1 + index % 2)
                return index
            finally:
                try:
                    await asyncio.sleep(0)
                finally:
                    gauge.running -= 1

        tasks = [spawn(limiter.run(slow, i), f"c{i}") for i in range(4)]
        cancelled: set[int] = set()
        turns = await drive(tasks, clock, cancel_plan(tasks, plan, cancelled))
        require_cancelled(tasks, cancelled)
        for index, task in enumerate(tasks):
            if index not in cancelled:
                result = outcome_of(task)
                assert result == index or isinstance(result, TimedOutError), result
        # A timed-out job may still be unwinding although its caller has its answer.
        closing = spawn(limiter.aclose(), "close")
        await finish(closing, clock)
        shot = limiter.snapshot()
        assert (shot.in_flight, shot.queued, shot.waiting_for_queue) == (0, 0, 0)
        require_balanced(shot.totals)
        assert gauge.peak <= 1 and gauge.running == 0
        return turns

    last = await scenario({})
    for turn in range(last + 2):
        await scenario({victim: turn})
    assert loop_errors == []


# -- closing while a caller leaves, and a closer that leaves ----------------


@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
@pytest.mark.parametrize("period", [None, 1.0])
async def test_a_cancelled_closer_does_not_stop_the_close(
    mode: Any, period: float | None, loop_errors: list[dict[str, Any]]
) -> None:
    async def scenario(plan: dict[int, int]) -> int:
        clock, gauge = StepClock(), Gauge()
        limiter = RateController(
            1,
            max_queued=1,
            overflow=Wait(max_waiting=5),
            graceful_shutdown_period=period,
            clock=clock,
        )
        tasks = [spawn(limiter.run(gauge.job, i, 4, 2), f"c{i}") for i in range(3)]
        for _ in range(3):
            await asyncio.sleep(0)
        tasks.append(spawn(limiter.aclose(mode=mode), "closer"))
        cancelled: set[int] = set()
        turns = await drive(tasks, clock, cancel_plan(tasks, plan, cancelled))
        require_cancelled(tasks, cancelled)
        for index in range(3):
            if index not in cancelled:
                result = outcome_of(tasks[index])
                assert result == index or isinstance(
                    result, (JobCancelledError, ControllerClosedError)
                ), result
        await finish(spawn(limiter.aclose(), "again"), clock)
        shot = limiter.snapshot()
        assert shot.state == "closed"
        assert (shot.in_flight, shot.queued, shot.waiting_for_queue) == (0, 0, 0)
        require_balanced(shot.totals)
        assert gauge.peak <= 1 and gauge.running == 0
        return turns

    last = await scenario({})
    for victim in (0, 1, 2, 3):
        for turn in range(last + 2):
            await scenario({victim: turn})
    assert loop_errors == []


# -- slot and map -------------------------------------------------------------


@pytest.mark.parametrize("victim", [0, 1, 2])
async def test_slot_cancel_at_every_turn(victim: int, loop_errors: list[dict[str, Any]]) -> None:
    async def scenario(plan: dict[int, int]) -> int:
        clock, gauge = StepClock(), Gauge()
        limiter = RateController(1, clock=clock)

        async def block(index: int) -> int:
            async with limiter.slot():
                await gauge.job(index)
            return index

        tasks = [
            spawn(block(0), "s0"),
            spawn(block(1), "s1"),
            spawn(limiter.run(gauge.job, 2), "r"),
        ]
        cancelled: set[int] = set()
        turns = await drive(tasks, clock, cancel_plan(tasks, plan, cancelled))
        require_cancelled(tasks, cancelled)
        for index, task in enumerate(tasks):
            if index not in cancelled:
                assert task.result() == index
        shot = limiter.snapshot()
        assert (shot.in_flight, shot.queued) == (0, 0)
        require_balanced(shot.totals)
        assert gauge.peak <= 1 and gauge.running == 0
        await finish(spawn(limiter.aclose(), "close"), clock)
        return turns

    last = await scenario({})
    for turn in range(last + 2):
        await scenario({victim: turn})
    assert loop_errors == []


@pytest.mark.parametrize("capture_results", [False, True])
async def test_map_consumer_cancel_at_every_turn(
    capture_results: bool, loop_errors: list[dict[str, Any]]
) -> None:
    async def scenario(plan: dict[int, int]) -> int:
        clock, gauge = StepClock(), Gauge()
        limiter = RateController(2, max_queued=2, overflow=Wait(max_waiting=8), clock=clock)

        async def consume() -> int:
            seen = 0
            options: Any = {"max_pending": 3, "capture": capture_results}
            async with limiter.map(gauge.job, range(5), **options) as results:
                async for _ in results:
                    seen += 1
            return seen

        tasks = [spawn(consume(), "map"), spawn(limiter.run(gauge.job, "other"), "other")]
        cancelled: set[int] = set()
        turns = await drive(tasks, clock, cancel_plan(tasks, plan, cancelled))
        require_cancelled(tasks, cancelled)
        if 0 not in cancelled:
            assert tasks[0].result() == 5
        assert tasks[1].result() == "other"
        await finish(spawn(limiter.aclose(), "close"), clock)
        shot = limiter.snapshot()
        assert (shot.in_flight, shot.queued, shot.waiting_for_queue) == (0, 0, 0)
        require_balanced(shot.totals)
        assert gauge.peak <= 2 and gauge.running == 0
        return turns

    last = await scenario({})
    for turn in range(last + 2):
        await scenario({0: turn})
    assert loop_errors == []


# -- shared and deduplicated calls ---------------------------------------------


@pytest.mark.parametrize("victims", [(0,), (1,), (2,), (0, 1), (1, 2), (0, 2), (0, 1, 2), (3,)])
async def test_shared_call_cancel_at_every_turn(
    victims: tuple[int, ...], loop_errors: list[dict[str, Any]]
) -> None:
    async def scenario(plan: dict[int, int]) -> int:
        clock, gauge = StepClock(), Gauge()
        limiter = RateController(1, clock=clock)
        shared = limiter.wrap(gauge.job, share_job_by=by_name)
        # 0, 1 and 2 share one job; 3 has its own key and waits behind it.
        tasks = [spawn(shared("k"), f"a{i}") for i in range(3)]
        tasks.append(spawn(shared("other"), "b"))
        cancelled: set[int] = set()
        turns = await drive(tasks, clock, cancel_plan(tasks, plan, cancelled))
        require_cancelled(tasks, cancelled)
        for index, task in enumerate(tasks):
            if index not in cancelled:
                assert task.result() == ("other" if index == 3 else "k")
        assert gauge.started.count("k") <= 1
        # A later call of the same key is a new job, never one that was cancelled.
        after = spawn(shared("k"), "after")
        await drive([after], clock)
        assert after.result() == "k"
        shot = limiter.snapshot()
        assert (shot.in_flight, shot.queued) == (0, 0)
        require_balanced(shot.totals)
        assert gauge.peak <= 1 and gauge.running == 0
        await finish(spawn(limiter.aclose(), "close"), clock)
        return turns

    last = await scenario({})
    for turn in range(last + 2):
        for offset in range(3 if len(victims) > 1 else 1):
            await scenario({v: turn + n * offset for n, v in enumerate(victims)})
    assert loop_errors == []


@pytest.mark.parametrize("victim", [0, 1])
async def test_deduplicated_key_is_freed_by_every_cancellation(
    victim: int, loop_errors: list[dict[str, Any]]
) -> None:
    async def scenario(plan: dict[int, int]) -> int:
        clock, gauge = StepClock(), Gauge()
        limiter = RateController(1, clock=clock)
        once = limiter.wrap(gauge.job, deduplicate_by=by_name)
        tasks = [spawn(limiter.run(gauge.job, "head"), "head"), spawn(once("k"), "k")]
        cancelled: set[int] = set()
        turns = await drive(tasks, clock, cancel_plan(tasks, plan, cancelled))
        require_cancelled(tasks, cancelled)
        again = [spawn(once("k"), "again")]
        await drive(again, clock)
        result = outcome_of(again[0])
        assert result == "k", result
        await finish(spawn(limiter.aclose(), "close"), clock)
        return turns

    last = await scenario({})
    for turn in range(last + 2):
        await scenario({victim: turn})
    assert loop_errors == []


# -- throughput, grouped and dynamic -------------------------------------------


@pytest.mark.parametrize("strategy", [SlidingWindow(), TokenBucket(capacity=2)])
@pytest.mark.parametrize("victim", [0, 2, 3])
async def test_throughput_cancel_at_every_turn(
    strategy: Any, victim: int, loop_errors: list[dict[str, Any]]
) -> None:
    async def scenario(plan: dict[int, int]) -> int:
        clock, gauge = StepClock(), Gauge()
        limiter = ThroughputController(2, 1.0, strategy=strategy, clock=clock)
        starts: list[float] = []

        async def job(index: int) -> int:
            starts.append(clock.now())
            await gauge.job(index)
            return index

        tasks = [spawn(limiter.run(job, i), f"c{i}") for i in range(6)]
        cancelled: set[int] = set()
        turns = await drive(tasks, clock, cancel_plan(tasks, plan, cancelled))
        require_cancelled(tasks, cancelled)
        for index, task in enumerate(tasks):
            if index not in cancelled:
                assert task.result() == index
        if isinstance(strategy, SlidingWindow):
            for first in starts:
                inside = [at for at in starts if first <= at < first + 1.0 - 1e-9]
                assert len(inside) <= 2, starts
        else:
            for first, second in itertools.combinations(range(len(starts)), 2):
                allowed = 2 + (starts[second] - starts[first]) * 2 + 1e-6
                assert second - first + 1 <= allowed, starts
        shot = limiter.snapshot()
        assert (shot.in_flight, shot.queued) == (0, 0)
        require_balanced(shot.totals)
        await finish(spawn(limiter.aclose(), "close"), clock)
        return turns

    last = await scenario({})
    for turn in range(last + 2):
        await scenario({victim: turn})
    assert loop_errors == []


@pytest.mark.parametrize("victim", [0, 1, 2, 3])
async def test_grouped_cancel_at_every_turn(victim: int, loop_errors: list[dict[str, Any]]) -> None:
    async def scenario(plan: dict[int, int]) -> int:
        clock, gauge = StepClock(), Gauge()
        per_group = {"a": 0, "b": 0}
        peaks = {"a": 0, "b": 0}
        limiter = GroupedRateController(
            groups={"a": Group(concurrency=1), "b": Group(concurrency=2)},
            global_concurrency=2,
            clock=clock,
        )

        async def job(group: str, index: int) -> int:
            per_group[group] += 1
            peaks[group] = max(peaks[group], per_group[group])
            try:
                await gauge.job(index)
            finally:
                per_group[group] -= 1
            return index

        tasks = [
            spawn(limiter.run(job, "ab"[i % 2], i, group="ab"[i % 2]), f"c{i}") for i in range(6)
        ]
        cancelled: set[int] = set()
        turns = await drive(tasks, clock, cancel_plan(tasks, plan, cancelled))
        require_cancelled(tasks, cancelled)
        for index, task in enumerate(tasks):
            if index not in cancelled:
                assert task.result() == index
        assert gauge.peak <= 2 and peaks["a"] <= 1 and peaks["b"] <= 2
        assert limiter.snapshot().in_flight == 0
        for group in limiter.snapshot().groups.values():
            require_balanced(group.totals)
        await finish(spawn(limiter.aclose(), "close"), clock)
        return turns

    last = await scenario({})
    for turn in range(last + 2):
        await scenario({victim: turn})
    assert loop_errors == []


@pytest.mark.parametrize("victim", [0, 1, 2, 3])
async def test_dynamic_cancel_at_every_turn(victim: int, loop_errors: list[dict[str, Any]]) -> None:
    async def scenario(plan: dict[int, int]) -> int:
        clock, gauge = StepClock(), Gauge()
        limiter = DynamicGroupController(
            configure_group=lambda key: GroupConfig.rate(1, max_queued=4),
            idle_time_to_live=1.0,
            max_active_groups=2,
            global_concurrency=1,
            clock=clock,
        )
        keys = ["a", "b", "a", "c"]
        tasks = [spawn(limiter.run(gauge.job, i, group=keys[i]), f"c{i}") for i in range(4)]
        cancelled: set[int] = set()
        turns = await drive(tasks, clock, cancel_plan(tasks, plan, cancelled))
        require_cancelled(tasks, cancelled)
        for index, task in enumerate(tasks):
            if index not in cancelled:
                result = outcome_of(task)
                assert result == index or (
                    index == 3 and isinstance(result, GroupCapacityReachedError)
                ), result
        assert gauge.peak <= 1 and gauge.running == 0
        require_balanced(limiter.snapshot().totals)
        # Both places are free again once the groups have been idle long enough.
        late = spawn(clock.sleep_until(clock.now() + 2), "idle")
        await drive([late], clock)
        for _ in range(5):
            await asyncio.sleep(0)
        assert limiter.snapshot().active_groups == 0, limiter.snapshot()
        await finish(spawn(limiter.aclose(), "close"), clock)
        return turns

    last = await scenario({})
    for turn in range(last + 2):
        await scenario({victim: turn})
    assert loop_errors == []


# -- accumulator: forming, running, behind a controller, in compensation --------


@pytest.mark.parametrize("with_controller", [False, True])
@pytest.mark.parametrize("victims", [(0,), (1,), (3,), (0, 1), (0, 2)])
async def test_accumulator_cancel_at_every_turn(
    with_controller: bool, victims: tuple[int, ...], loop_errors: list[dict[str, Any]]
) -> None:
    async def scenario(plan: dict[int, int]) -> int:
        clock, gauge = StepClock(), Gauge()
        calls: list[list[int]] = []
        undone: list[list[int]] = []
        limiter = RateController(1, clock=clock) if with_controller else None

        async def batch(items: Sequence[int]) -> list[int]:
            calls.append(list(items))
            await gauge.job("batch", 3, 1)
            return [item * 10 for item in items]

        async def compensate(context: Compensation[int, int]) -> None:
            await asyncio.sleep(0)
            undone.append([entry.item for entry in context.affected])

        box: AsyncAccumulator[int, int] = AsyncAccumulator(
            batch,
            max_batch_size=2,
            accumulation_interval=1.0,
            max_queued=2,
            overflow=Wait(max_waiting=4),
            compensate=compensate,
            controller=limiter,
            clock=clock,
        )
        tasks = [spawn(box.submit(i), f"c{i}") for i in range(5)]
        cancelled: set[int] = set()
        turns = await drive(tasks, clock, cancel_plan(tasks, plan, cancelled))
        require_cancelled(tasks, cancelled)
        for index, task in enumerate(tasks):
            if index not in cancelled:
                assert task.result() == index * 10
        await finish(spawn(box.aclose(), "close"), clock)
        sent = [item for call in calls for item in call]
        assert len(sent) == len(set(sent)), calls
        assert set(range(5)) - cancelled <= set(sent)
        # Every item that ran for a caller who never got it is compensated, once.
        lost = sorted(item for item in sent if item in cancelled)
        assert sorted(item for batch_ in undone for item in batch_) == lost, (calls, undone)
        shot = box.snapshot()
        assert (shot.queued, shot.in_flight_batches) == (0, 0)
        require_balanced(shot.totals)
        assert gauge.peak <= 1 and gauge.running == 0
        if limiter is not None:
            await finish(spawn(limiter.aclose(), "close-limiter"), clock)
        return turns

    last = await scenario({})
    for turn in range(last + 2):
        for offset in range(3 if len(victims) > 1 else 1):
            await scenario({v: turn + n * offset for n, v in enumerate(victims)})
    assert loop_errors == []


@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
async def test_accumulator_close_and_flush_at_every_turn(
    mode: Any, loop_errors: list[dict[str, Any]]
) -> None:
    async def scenario(close_at: int, plan: dict[int, int]) -> int:
        clock, gauge = StepClock(), Gauge()
        limiter = RateController(1, clock=clock)

        ran: list[int] = []
        undone: list[int] = []

        async def batch(items: Sequence[int]) -> list[int]:
            ran.extend(items)
            await gauge.job("batch", 3, 1)
            return list(items)

        async def compensate(context: Compensation[int, int]) -> None:
            for _ in range(3):
                await asyncio.sleep(0)
            undone.extend(entry.item for entry in context.affected)

        box: AsyncAccumulator[int, int] = AsyncAccumulator(
            batch,
            max_batch_size=2,
            accumulation_interval=1.0,
            max_queued=2,
            overflow=Wait(max_waiting=4),
            compensate=compensate,
            controller=limiter,
            clock=clock,
        )
        tasks = [spawn(box.submit(i), f"c{i}") for i in range(5)]
        tasks.append(spawn(box.flush(), "flush"))
        closers: list[asyncio.Task[Any]] = []
        cancelled: set[int] = set()
        actions = cancel_plan(tasks, plan, cancelled)
        before = actions.get(close_at)

        def close() -> None:
            if before is not None:
                before()
            closers.append(spawn(box.aclose(mode=mode), "closer"))

        actions[close_at] = close
        # The close may be asked for after the last caller is done.
        turns = await drive(tasks, clock, actions)
        if not closers:
            close()
        await drive(closers, clock)
        require_cancelled(tasks, cancelled)
        for index in range(5):
            if index not in cancelled:
                result = outcome_of(tasks[index])
                assert result == index or isinstance(
                    result, (ControllerClosedError, JobCancelledError)
                ), result
        if 5 not in cancelled:
            tasks[5].result()
        # The first close returns only after compensation has run.
        answered = {i for i in range(5) if i not in cancelled and outcome_of(tasks[i]) == i}
        lost = [item for item in ran if item not in answered]
        assert sorted(undone) == sorted(lost), (ran, undone, cancelled)
        assert set(undone) <= set(ran) and len(undone) == len(set(undone))
        await finish(spawn(box.aclose(), "again"), clock)
        shot = box.snapshot()
        assert (shot.queued, shot.in_flight_batches) == (0, 0)
        require_balanced(shot.totals)
        await finish(spawn(limiter.aclose(), "close-limiter"), clock)
        return turns

    last = await scenario(1_000, {})
    for close_at in range(1, last + 2):
        await scenario(close_at, {})
    for victim in (0, 2, 5):
        for close_at in (1, 3, 6):
            for turn in range(last + 2):
                await scenario(close_at, {victim: turn})
    assert loop_errors == []


# -- retry: attempts and backoff -------------------------------------------------


@pytest.mark.parametrize("outside", [False, True])
async def test_retry_cancel_at_every_turn(outside: bool, loop_errors: list[dict[str, Any]]) -> None:
    async def scenario(plan: dict[int, int]) -> int:
        clock, gauge = StepClock(), Gauge()
        limiter = RateController(1, clock=clock)
        policy = retry(attempts=3, delay=1.0, clock=clock)
        attempts: list[str] = []
        callers: dict[str, asyncio.Task[str]] = {}
        late: list[str] = []

        def flaky(name: str) -> Callable[[], Awaitable[str]]:
            async def call() -> str:
                # One already under way when the cancel lands is allowed to begin.
                if callers[name].done():
                    late.append(name)
                attempts.append(name)
                await gauge.job(name)
                if attempts.count(name) < 3:
                    raise ValueError(name)
                return name

            return call

        if outside:
            calls = [policy(limiter.wrap(flaky(n)))() for n in "ab"]
        else:
            calls = [limiter.run(policy(flaky(n))) for n in "ab"]
        tasks = [spawn(call, n) for call, n in zip(calls, "ab", strict=True)]
        callers.update(zip("ab", tasks, strict=True))
        cancelled: set[int] = set()
        turns = await drive(tasks, clock, cancel_plan(tasks, plan, cancelled))
        # Nothing of a cancelled caller is attempted however long one waits.
        tried = len(attempts)
        for _ in range(5):
            clock.fire_next()
            for _ in range(10):
                await asyncio.sleep(0)
        assert len(attempts) == tried, attempts
        require_cancelled(tasks, cancelled)
        for index, task in enumerate(tasks):
            if index not in cancelled:
                assert task.result() == "ab"[index]
        assert late == [], "an attempt started after its caller had cancelled"
        assert gauge.peak <= 1 and gauge.running == 0
        await finish(spawn(limiter.aclose(), "close"), clock)
        return turns

    last = await scenario({})
    for victim in (0, 1):
        for turn in range(last + 2):
            await scenario({victim: turn})
    assert loop_errors == []


@pytest.mark.parametrize("mode", ["drain", "cancel-pending"])
async def test_deferred_retry_queue_reports_every_job_once_when_closed_at_any_turn(
    mode: Any, loop_errors: list[dict[str, Any]]
) -> None:
    async def scenario(close_at: int, escalate: int | None) -> int:
        clock, recorder = StepClock(), EventRecorder()
        tried: dict[int, int] = {}

        async def work(index: int) -> int:
            tried[index] = tried.get(index, 0) + 1
            await asyncio.sleep(0)
            if tried[index] < 1 + index:
                raise ValueError(index)
            return index

        queue = DeferredRetryQueue(work, policy=retry(attempts=3, delay=1.0), clock=clock)
        queue.subscribe(recorder)
        ids: list[str] = []

        async def submit_all() -> None:
            for index in range(4):
                ids.append(await queue.submit(index))

        submitter = spawn(submit_all(), "submit")
        closers: list[asyncio.Task[Any]] = []
        actions: dict[int, Callable[[], object]] = {
            close_at: lambda: closers.append(spawn(queue.aclose(mode=mode), "closer"))
        }
        if escalate is not None:
            actions[close_at + escalate] = lambda: closers.append(
                spawn(queue.aclose(mode="cancel-pending"), "escalate")
            )
        turns = 0
        while (
            not submitter.done() or not all(c.done() for c in closers) or queue.snapshot().pending
        ):
            if turns in actions:
                actions.pop(turns)()
            await asyncio.sleep(0)
            turns += 1
            assert turns < 500
            if submitter.done() and loop_is_idle():
                clock.fire_next()
        for closer in closers:
            closer.result()
        with suppress(ControllerClosedError):
            submitter.result()
        await finish(spawn(queue.aclose(), "again"), clock)
        finished = [event.job_id for event in recorder.of_type(RetryFinished)]
        assert sorted(finished) == sorted(ids), (ids, finished)
        totals = queue.snapshot().totals
        assert totals.accepted == len(ids)
        require_balanced(totals)
        return turns

    await scenario(400, None)
    for close_at in range(0, 40):
        await scenario(close_at, None)
    if mode == "drain":
        for close_at in range(0, 30, 2):
            for escalate in range(1, 12):
                await scenario(close_at, escalate)
    assert loop_errors == []


# -- a synchronizer call in flight ------------------------------------------------


@pytest.mark.parametrize("victim", [0, 1, 2])
async def test_cancel_while_a_memory_claim_is_in_flight(
    victim: int, loop_errors: list[dict[str, Any]]
) -> None:
    async def scenario(plan: dict[int, int]) -> int:
        clock, gauge = StepClock(), Gauge()
        async with InMemorySynchronization() as provider:
            scope = provider.scope("s")
            one = RateController(3, synchronization=scope, clock=clock)
            two = RateController(3, synchronization=scope, clock=clock)
            tasks = [
                spawn(one.run(gauge.job, 0), "c0"),
                spawn(one.run(gauge.job, 1), "c1"),
                spawn(two.run(gauge.job, 2), "c2"),
                spawn(two.run(gauge.job, 3), "c3"),
                spawn(one.run(gauge.job, 4), "c4"),
                spawn(two.run(gauge.job, 5), "c5"),
            ]
            cancelled: set[int] = set()
            turns = await drive(tasks, clock, cancel_plan(tasks, plan, cancelled))
            require_cancelled(tasks, cancelled)
            for index, task in enumerate(tasks):
                if index not in cancelled:
                    assert task.result() == index
            assert gauge.peak <= 3 and gauge.running == 0
            for limiter in (one, two):
                closing = spawn(limiter.aclose(), "close")
                await drive([closing], clock)
                require_balanced(limiter.snapshot().totals)
            # Every claim went back: the whole limit is there for a third borrower.
            third = RateController(3, synchronization=scope, clock=clock)
            probes = [spawn(third.run(gauge.job, i, 5, 0), f"p{i}") for i in range(3)]
            gauge.peak = 0
            await drive(probes, clock)
            assert gauge.peak == 3, "a claim was not given back"
            await drive([spawn(third.aclose(), "close")], clock)
        return turns

    last = await scenario({})
    for turn in range(last + 2):
        await scenario({victim: turn})
    assert loop_errors == []


# -- probe ------------------------------------------------------------------------


@pytest.mark.parametrize("victim", [0, 1])
async def test_probe_refresh_cancel_at_every_turn(
    victim: int, loop_errors: list[dict[str, Any]]
) -> None:
    async def scenario(plan: dict[int, int]) -> int:
        clock = StepClock()
        reads = 0

        async def read() -> int:
            nonlocal reads
            reads += 1
            await asyncio.sleep(0)
            await asyncio.sleep(0)
            return reads

        probe = Probe(read, every=10.0, clock=clock)
        tasks = [spawn(probe.refresh(), "a"), spawn(probe.refresh(), "b")]
        cancelled: set[int] = set()
        turns = await drive(tasks, clock, cancel_plan(tasks, plan, cancelled))
        require_cancelled(tasks, cancelled)
        for index, task in enumerate(tasks):
            if index not in cancelled:
                assert task.result() is None
        again = spawn(probe.refresh(), "again")
        await drive([again], clock)
        again.result()
        value = probe.current()
        assert value is not None and value.value == reads
        await finish(spawn(probe.aclose(), "close"), clock)
        return turns

    last = await scenario({})
    for turn in range(last + 2):
        await scenario({victim: turn})
    assert loop_errors == []
