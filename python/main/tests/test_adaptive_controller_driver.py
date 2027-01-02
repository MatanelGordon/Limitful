"""The reusable driver on the engine's real parts, as a controller other than the rate one would.

The scheduler tells the driver that there is work (`on_busy`) and how a job's work
ended (`on_ran`); the driver owns the sampling timer and the ordering rule.
"""

import asyncio
from functools import partial
from typing import Any

import pytest
from _adaptive_controller_helpers import (
    Classifier,
    Script,
    backing_off,
    changes,
    classify,
    failing_classifier,
    refuse,
)
from _core_helpers import Bench, OnePerPeriod, Rig, clean_loop  # noqa: F401

from limitful import (
    AdaptiveCapacityPolicy,
    EffectiveLimitChanged,
    JobFinished,
    JobStarted,
    SetCapacity,
    TimedOutError,
)
from limitful._adaptive import AdaptiveEngine
from limitful._adaptive._driver import AdaptiveDriver
from limitful._options import ParsedJobOptions
from limitful._scheduler import (
    ConcurrencyGate,
    Gate,
    Job,
    QueueSettings,
    Scheduler,
    TaskExecution,
)
from limitful._scheduler._jobs import Finished
from limitful.testing import ManualClock, settle


class Driven:
    """One queue with its own concurrency gate and its own driver."""

    def __init__(
        self,
        rig: Rig,
        name: str,
        policy: AdaptiveCapacityPolicy[Any],
        ceiling: int,
        *extra: Gate,
        means: Classifier = classify,
    ) -> None:
        self.rig = rig
        self.engine = AdaptiveEngine(policy, ceiling=ceiling, classify=means)
        self.gate = ConcurrencyGate(self.engine.effective)
        self.queue: Scheduler = rig.scheduler(name, self.gate, *extra)
        self.driver = AdaptiveDriver(
            self.engine,
            dispatcher=rig.dispatcher,
            hub=rig.hub,
            source=name,
            set_limit=self._set_limit,
            utilization=lambda: self.gate.in_use / self.gate.limit,
            queued=lambda: self.queue.queued,
            busy=lambda: not self.queue.idle,
        )
        self.driver.follow(self.queue)

    def _set_limit(self, limit: int) -> None:
        self.gate.limit = limit


async def test_the_sampler_starts_with_the_first_work_and_stops_once_found_idle(
    clock: ManualClock,
) -> None:
    rig, script, bench = Rig(clock), Script(), Bench()
    driven = Driven(rig, "q", script.policy(), 2)
    await settle()
    assert clock.pending_timers == 0

    rig.submit(driven.queue, lambda: bench.job("a"))
    await settle()
    assert clock.pending_timers == 1

    await clock.advance(1.0)
    assert len(script.samples) == 1
    bench.release("a")
    await clock.advance(1.0)  # this tick finds nothing and is the last one
    assert (len(script.samples), clock.pending_timers) == (1, 0)
    await rig.close()


async def test_queued_work_alone_keeps_the_sampler_running(clock: ManualClock) -> None:
    # A time-paced gate (as throughput has) can hold a job while nothing runs.
    rig, script, bench = Rig(clock), Script(), Bench()
    pace = OnePerPeriod(10.0)
    driven = Driven(rig, "q", script.policy(), 2, pace)
    rig.submit(driven.queue, lambda: bench.job("a"))
    rig.submit(driven.queue, lambda: bench.job("b"))
    bench.release_all()

    await clock.advance(3.0)

    assert [(s.queued, s.utilization) for s in script.samples] == [(1, 0.0)] * 3
    await clock.advance(20.0)
    assert clock.pending_timers == 0
    await rig.close()


async def test_eligible_work_is_dispatched_before_the_load_is_sampled(clock: ManualClock) -> None:
    # The pace opens exactly at the sampling time: a sample taken first would read 0.
    rig, script, bench = Rig(clock), Script(), Bench()
    driven = Driven(rig, "q", script.policy(), 1, OnePerPeriod(1.0))
    bench.release("a")
    rig.submit(driven.queue, lambda: bench.job("a"))
    rig.submit(driven.queue, lambda: bench.job("b"))

    await clock.advance(1.0)

    assert (script.samples[0].utilization, script.samples[0].queued) == (1.0, 0)
    bench.release_all()
    await clock.advance(2.0)
    await rig.close()


async def test_a_raised_ceiling_pumps_the_waiting_jobs_at_once(clock: ManualClock) -> None:
    rig, script, bench = Rig(clock), Script(), Bench()
    driven = Driven(rig, "q", script.policy(), 1)
    for name in "abc":
        rig.submit(driven.queue, partial(bench.job, name))
    await settle()
    assert bench.started == ["a"]

    driven.driver.set_ceiling(3)
    await settle()

    assert bench.started == ["a", "b", "c"]
    assert changes(rig.events) == [(1, 3, "ceiling-changed")]
    order = [type(e) for e in rig.events.events]
    assert order.index(EffectiveLimitChanged) < order.index(JobStarted, 1)
    bench.release_all()
    await rig.close()


async def test_a_lowered_ceiling_cancels_nothing_and_admits_nothing_until_below(
    clock: ManualClock,
) -> None:
    rig, script, bench = Rig(clock), Script(), Bench()
    driven = Driven(rig, "q", script.policy(), 3)
    for name in "abcde":
        rig.submit(driven.queue, partial(bench.job, name))
    await settle()

    driven.driver.set_ceiling(1)
    await settle()
    assert (bench.running, bench.cancelled) == (3, [])

    bench.release("a", "b")
    await settle()
    assert bench.started == ["a", "b", "c"]  # one still running, at the new limit
    bench.release("c")
    await settle()
    assert bench.started == ["a", "b", "c", "d"]
    assert changes(rig.events) == [(3, 1, "ceiling-changed")]
    bench.release_all()
    await rig.close()


async def test_a_failure_is_applied_before_the_freed_slot_is_offered(clock: ManualClock) -> None:
    rig, script, bench = Rig(clock), Script(), Bench()
    script.answers = [SetCapacity(3, "probe-up")]
    # A failing classifier falls back at once, without waiting for a tick.
    driven = Driven(rig, "q", script.policy(nominal=1), 3, means=failing_classifier)
    rig.submit(driven.queue, lambda: bench.job("hold"))
    await clock.advance(1.0)
    assert driven.gate.limit == 3

    async def fail_when_released() -> str:
        await bench.job("fails")
        return await refuse("throttled")

    rig.submit(driven.queue, fail_when_released)
    rig.submit(driven.queue, lambda: bench.job("other"))
    rig.submit(driven.queue, lambda: bench.job("next"))
    await settle()
    assert bench.started == ["hold", "fails", "other"]

    bench.release("fails")
    await settle()

    assert driven.gate.limit == 1
    assert bench.started == ["hold", "fails", "other"]  # "next" was not given the slot
    [finished] = rig.events.of_type(JobFinished)
    events = rig.events.events
    assert events.index(rig.events.of_type(EffectiveLimitChanged)[-1]) < events.index(finished)
    bench.release_all()
    await rig.close()


async def test_one_driver_per_queue_keeps_the_limits_apart(clock: ManualClock) -> None:
    rig, bench = Rig(clock), Bench()
    left = Driven(rig, "left", backing_off(), 4)
    right = Driven(rig, "right", backing_off(), 4)
    rig.submit(left.queue, lambda: refuse("throttled"))
    rig.submit(left.queue, lambda: bench.job("l"))
    rig.submit(right.queue, lambda: bench.job("r"))

    await clock.advance(1.0)

    assert (left.gate.limit, right.gate.limit) == (2, 4)
    assert [e.source for e in rig.events.of_type(EffectiveLimitChanged)] == ["left"]
    bench.release_all()
    await clock.advance(1.0)
    await rig.close()


async def test_a_stopped_driver_leaves_no_timer(clock: ManualClock) -> None:
    rig, script, bench = Rig(clock), Script(), Bench()
    driven = Driven(rig, "q", script.policy(), 2)
    rig.submit(driven.queue, lambda: bench.job("a"))
    await settle()

    driven.driver.stop()
    await settle()

    assert clock.pending_timers == 0
    bench.release_all()
    await clock.advance(5.0)
    assert script.samples == []
    await rig.close()


async def test_a_stop_signal_from_the_policy_still_leaves_the_reduced_limit_written(
    clock: ManualClock,
) -> None:
    rig, script, bench = Rig(clock), Script(), Bench()
    script.answers = [SetCapacity(3, "up"), KeyboardInterrupt()]
    driven = Driven(rig, "q", script.policy(nominal=1), 3)
    rig.submit(driven.queue, lambda: bench.job("a"))
    await clock.advance(1.0)
    assert driven.gate.limit == 3

    # Called directly: inside the timer task it would end the test's own loop.
    with pytest.raises(KeyboardInterrupt):
        driven.driver._tick()

    assert driven.gate.limit == 1
    bench.release_all()
    await clock.advance(2.0)
    await rig.close()


async def test_the_scheduler_tells_how_each_run_ended_and_nothing_of_cancelled_ones(
    clock: ManualClock,
) -> None:
    rig, bench = Rig(clock), Bench()
    settings = QueueSettings(execution_timeout=2.0)
    queue = rig.scheduler("q", ConcurrencyGate(3), settings=settings)
    told: list[BaseException | None] = []
    busy: list[int] = []
    queue.on_ran = told.append
    queue.on_busy = lambda: busy.append(queue.in_flight)
    boom = LookupError("no such order")

    async def fail() -> str:
        raise boom

    bench.release("ok")
    rig.submit(queue, lambda: bench.job("ok"))
    rig.submit(queue, fail)
    await settle()
    assert told == [None, boom]
    assert busy  # told whenever the queue has work

    rig.submit(queue, lambda: bench.job("slow"))
    cancelled = rig.submit(queue, lambda: bench.job("gone"))
    await settle()
    rig.calls[-1].cancel()
    await clock.advance(2.0)

    assert len(told) == 3
    late = told[2]
    assert isinstance(late, TimedOutError)
    assert (late.stage, late.source) == ("execution", "q")
    assert cancelled.error is None
    await rig.close()


class _Manual:
    """Work that ends when the test calls `finished`."""

    cancellable_by_shutdown = True
    done = False

    def __init__(self) -> None:
        self.end: tuple[Job, Finished] | None = None

    def start(self, job: Job, finished: Finished) -> None:
        self.end = (job, finished)

    def cancel(self) -> None:
        raise AssertionError("not cancelled in this test")


async def test_a_hook_that_raises_a_stop_signal_does_not_strand_the_queue(
    clock: ManualClock,
) -> None:
    rig, bench = Rig(clock), Bench()
    queue = rig.scheduler("q", ConcurrencyGate(1))

    def stop(raised: BaseException | None) -> None:
        raise KeyboardInterrupt

    queue.on_ran = stop
    work = _Manual()
    first = queue.submit(work, ParsedJobOptions(), task_name="first")
    second = queue.submit(
        TaskExecution(lambda: bench.job("second"), controller="q"),
        ParsedJobOptions(),
        task_name="second",
    )
    calls = [asyncio.create_task(queue.join(job)) for job in (first, second)]
    await settle()
    assert work.end is not None
    job, finished = work.end

    with pytest.raises(KeyboardInterrupt):
        finished(job, "value", None, False)

    await settle()
    assert bench.started == ["second"]
    assert [e.task_name for e in rig.events.of_type(JobFinished)] == ["first"]
    queue.on_ran = None
    bench.release_all()
    await asyncio.gather(*calls)
    await rig.close()
