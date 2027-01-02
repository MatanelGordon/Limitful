"""`RateController(adaptive=, classify=)`: construction, defaults, and when a timer exists."""

import asyncio
import warnings
from typing import Any

import pytest
from _adaptive_controller_helpers import Script, backing_off, changes, refuse
from _core_helpers import Bench, clean_loop, spawn  # noqa: F401

from limitful import (
    DefaultOverclockPolicy,
    LimitfulWarning,
    OutcomeClass,
    RateController,
)
from limitful.testing import EventRecorder, ManualClock, settle


# AC-001: a controller built without naming a policy performs no adaptation at all.
async def test_without_a_policy_nothing_adapts_and_classify_is_never_called(
    clock: ManualClock,
) -> None:
    asked: list[Exception] = []
    events = EventRecorder()
    bench = Bench()

    def spy(error: Exception) -> OutcomeClass:
        asked.append(error)
        return "throttled"

    async with RateController(2, classify=spy, clock=clock) as controller:
        with controller.subscribe(events):
            running = [spawn(controller.run(bench.job, name)) for name in "abc"]
            await clock.advance(60.0)  # two running and one queued, and still no timer
            assert clock.pending_timers == 0
            bench.release_all()
            await asyncio.gather(*running)
            failed = await asyncio.gather(
                *(controller.run(refuse, "throttled") for _ in range(5)), return_exceptions=True
            )
            await clock.advance(60.0)
            assert clock.pending_timers == 0
            assert controller.snapshot().effective_concurrency == 2
    assert len(failed) == 5
    assert asked == []
    assert changes(events) == []


async def test_no_timer_exists_before_first_use_and_none_after_close(clock: ManualClock) -> None:
    script, bench = Script(), Bench()
    controller = RateController(2, adaptive=script.policy(), clock=clock)
    await settle()
    assert clock.pending_timers == 0
    assert controller.snapshot().effective_concurrency == 2
    assert controller.can_start_now()
    assert clock.pending_timers == 0  # reading starts nothing

    job = spawn(controller.run(bench.job, "a"))
    await settle()
    assert clock.pending_timers == 1
    bench.release_all()
    await job
    await controller.aclose()

    assert clock.pending_timers == 0
    await clock.advance(10.0)
    assert script.samples == []


async def test_an_idle_controller_stops_sampling_at_its_next_tick(clock: ManualClock) -> None:
    script, bench = Script(), Bench()
    async with RateController(2, adaptive=script.policy(), clock=clock) as controller:
        bench.release_all()
        await controller.run(bench.job, "a")
        await settle()
        assert clock.pending_timers == 1  # a momentary zero does not stop the sampler

        await clock.advance(1.0)
        assert clock.pending_timers == 0
        await clock.advance(100.0)
        assert script.samples == []

        # The next submission starts it again, one interval from now.
        gate = asyncio.Event()
        held = asyncio.create_task(controller.run(gate.wait))
        await clock.advance(0.999)
        assert script.samples == []
        await clock.advance(0.001)
        assert [sample.at for sample in script.samples] == [102.0]
        gate.set()
        await held


async def test_a_momentary_zero_does_not_restart_the_interval(clock: ManualClock) -> None:
    script, bench = Script(), Bench()
    async with RateController(2, adaptive=script.policy(), clock=clock) as controller:
        bench.release("a")
        await controller.run(bench.job, "a")
        await clock.advance(0.7)
        held = spawn(controller.run(bench.job, "b"))
        await clock.advance(0.3)

        assert [sample.at for sample in script.samples] == [1.0]
        bench.release_all()
        await held


async def test_the_options_record_keeps_the_policy_and_the_classifier() -> None:
    policy = backing_off()

    def means(error: Exception) -> OutcomeClass:
        return "ignore"

    async with RateController(3, adaptive=policy, classify=means) as controller:
        assert controller.options.adaptive is policy
        assert controller.options.classify is means
    async with RateController(3) as plain:
        assert (plain.options.adaptive, plain.options.classify) == (None, None)


# AC-012: the number given to the controller is the ceiling; the policy states the nominal value.
async def test_the_controller_starts_at_the_nominal_value_and_reports_both(
    clock: ManualClock,
) -> None:
    script, bench = Script(), Bench()
    async with RateController(8, adaptive=script.policy(nominal=3), clock=clock) as controller:
        tasks = [spawn(controller.run(bench.job, str(n))) for n in range(10)]
        await settle()
        seen = controller.snapshot()
        assert (seen.concurrency, seen.effective_concurrency, seen.in_flight) == (8, 3, 3)
        assert seen.synchronization.local_share == 3
        assert controller.options.concurrency == 8
        bench.release_all()
        await asyncio.gather(*tasks)


def test_a_setup_that_makes_no_sense_warns_at_the_callers_line() -> None:
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", LimitfulWarning)
        controller = RateController(8, adaptive=backing_off(nominal=12))

    [warning] = caught
    assert warning.category is LimitfulWarning
    assert "nominal=12 is above the ceiling 8" in str(warning.message)
    assert warning.filename == __file__
    assert controller.snapshot().effective_concurrency == 8


def test_every_message_of_check_is_reported() -> None:
    preset = DefaultOverclockPolicy(
        nominal=4, enter_after=1, exit_after=1, max_duration=0.5, cooldown=1
    )
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", LimitfulWarning)
        RateController(4, adaptive=preset)

    assert len(caught) == 2


@pytest.mark.parametrize("with_policy", [False, True])
def test_an_async_or_uncallable_classifier_is_refused(with_policy: bool) -> None:
    async def later(error: Exception) -> OutcomeClass:
        return "ignore"

    policy = backing_off() if with_policy else None
    for bad in (later, 5):
        untyped: Any = bad
        with pytest.raises(TypeError, match="classify"):
            RateController(1, adaptive=policy, classify=untyped)


def test_a_bare_function_is_not_a_policy() -> None:
    untyped: Any = lambda state, sample: None  # noqa: E731

    with pytest.raises(TypeError, match="adaptive_policy"):
        RateController(1, adaptive=untyped)
