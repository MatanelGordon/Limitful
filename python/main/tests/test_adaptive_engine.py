"""The clock-free engine a controller drives (`limitful._adaptive.AdaptiveEngine`)."""

import asyncio
import inspect
from collections.abc import Callable, Sequence
from dataclasses import FrozenInstanceError
from typing import Any

import pytest

from limitful import (
    AdaptiveCapacityPolicy,
    AdaptivePolicyFailed,
    AdaptiveSample,
    CapacityProposal,
    DefaultOverclockPolicy,
    EffectiveLimitChanged,
    JobCancelledError,
    Keep,
    Nominal,
    OutcomeClass,
    SetCapacity,
    adaptive_policy,
)
from limitful._adaptive import AdaptiveEngine


def scripted(
    *proposals: Any, nominal: int | None = None, seen: list[AdaptiveSample] | None = None
) -> AdaptiveCapacityPolicy[int]:
    """A policy that answers with `proposals` in turn; an exception is raised."""

    def answer(index: int, sample: AdaptiveSample) -> tuple[int, CapacityProposal]:
        if seen is not None:
            seen.append(sample)
        proposal = proposals[index] if index < len(proposals) else Keep("script-over")
        if isinstance(proposal, BaseException):
            raise proposal
        return index + 1, proposal

    return adaptive_policy(answer, initial=0, nominal=nominal)


def back_off(state: None, sample: AdaptiveSample) -> tuple[None, CapacityProposal]:
    pressure = sample.outcomes.get("throttled", 0) + sample.outcomes.get("overloaded", 0)
    if pressure:
        return None, SetCapacity(sample.effective // 2, "downstream-pressure")
    return None, Keep("calm")


def tick(engine: AdaptiveEngine, now: float, *, utilization: float = 1.0, queued: int = 5) -> int:
    return engine.evaluate(now=now, utilization=utilization, queued=queued).current


def overclocked_engine() -> AdaptiveEngine:
    """Nominal 2 under a ceiling of 4, overclocked at t=4."""
    policy = DefaultOverclockPolicy(
        nominal=2, enter_after=3.0, exit_after=1.0, max_duration=10.0, cooldown=30.0
    )
    engine = AdaptiveEngine(policy, ceiling=4)
    assert [tick(engine, now) for now in (1.0, 2.0, 3.0, 4.0)] == [2, 2, 2, 4]
    return engine


@pytest.mark.parametrize(
    ("policy_nominal", "starts_at"), [(None, 8), (5, 5), (8, 8), (12, 8), (1, 1)]
)
def test_the_effective_limit_starts_at_the_nominal_value_within_the_ceiling(
    policy_nominal: int | None, starts_at: int
) -> None:
    seen: list[AdaptiveSample] = []
    engine = AdaptiveEngine(scripted(nominal=policy_nominal, seen=seen), ceiling=8)

    assert (engine.nominal, engine.effective, engine.ceiling) == (starts_at, starts_at, 8)
    tick(engine, 1.0)
    assert (seen[0].nominal, seen[0].effective, seen[0].maximum) == (starts_at, starts_at, 8)
    assert seen[0].minimum == 1


def test_the_interval_is_the_policys_in_seconds() -> None:
    policy = DefaultOverclockPolicy(
        nominal=1, enter_after=1, exit_after=1, max_duration=1, cooldown=1, evaluate_every=5
    )

    assert AdaptiveEngine(policy, ceiling=2).interval == 5.0


def test_check_asks_the_policy_about_the_current_ceiling() -> None:
    engine = AdaptiveEngine(scripted(nominal=12), ceiling=8)

    [message] = engine.check()
    assert "above the ceiling 8" in message

    engine.set_ceiling(20)
    assert engine.check() == ()


# AC-022 (engine only): one immutable, normalized context; a reason code comes back and the
# policy has nothing of the controller's to change.
def test_the_policy_gets_one_immutable_normalized_sample() -> None:
    seen: list[AdaptiveSample] = []
    engine = AdaptiveEngine(scripted(Nominal("steady"), seen=seen), ceiling=8)
    engine.record("success")

    adjustment = engine.evaluate(now=12.5, utilization=1.75, queued=3)

    assert seen == [AdaptiveSample(8, 8, 1, 8, 1.0, 3, {"success": 1}, 12.5)]
    assert adjustment.reason == "steady"
    with pytest.raises(FrozenInstanceError):
        seen[0].effective = 2  # type: ignore[misc]  # the write under test
    with pytest.raises(TypeError):
        seen[0].outcomes["success"] = 9  # type: ignore[index]  # the write under test


@pytest.mark.parametrize(("given", "normalized"), [(-0.5, 0.0), (float("nan"), 0.0), (0.4, 0.4)])
def test_utilization_is_kept_between_zero_and_one(given: float, normalized: float) -> None:
    seen: list[AdaptiveSample] = []
    engine = AdaptiveEngine(scripted(seen=seen), ceiling=8)

    tick(engine, 1.0, utilization=given)

    assert seen[0].utilization == normalized


def test_outcomes_are_counted_per_interval() -> None:
    seen: list[AdaptiveSample] = []
    engine = AdaptiveEngine(scripted(seen=seen), ceiling=8)
    outcomes: Sequence[OutcomeClass] = ("success", "success", "throttled", "caller-error")
    for outcome in outcomes:
        engine.record(outcome)

    tick(engine, 1.0)
    engine.record("overloaded")
    tick(engine, 2.0)
    tick(engine, 3.0)

    assert [dict(sample.outcomes) for sample in seen] == [
        {"success": 2, "throttled": 1, "caller-error": 1},
        {"overloaded": 1},
        {},
    ]
    assert dict(seen[0].outcomes) == {"success": 2, "throttled": 1, "caller-error": 1}


def test_an_outcome_recorded_while_the_policy_runs_counts_in_the_next_sample() -> None:
    seen: list[AdaptiveSample] = []

    def record_during(state: None, sample: AdaptiveSample) -> tuple[None, CapacityProposal]:
        seen.append(sample)
        engine.record("success")
        return None, Keep("steady")

    engine = AdaptiveEngine(adaptive_policy(record_during, initial=None), ceiling=8)

    tick(engine, 1.0)
    tick(engine, 2.0)

    assert [dict(sample.outcomes) for sample in seen] == [{}, {"success": 1}]


def test_an_unknown_outcome_name_is_refused() -> None:
    engine = AdaptiveEngine(scripted(), ceiling=8)

    with pytest.raises(ValueError, match="outcome"):
        engine.record("slow")  # type: ignore[arg-type]  # the bad value under test


# AC-006 (engine only): ignored outcomes never reach the sample.
def test_ignored_outcomes_reach_no_adaptive_input() -> None:
    seen: list[AdaptiveSample] = []
    engine = AdaptiveEngine(scripted(seen=seen), ceiling=8, classify=lambda error: "ignore")

    engine.record("ignore")
    engine.record_failure(ValueError("boom"))
    tick(engine, 1.0)

    assert dict(seen[0].outcomes) == {}


# AC-007 (engine only): with no classifier every failure is a neutral transient one.
def test_without_a_classifier_raw_failures_never_reduce_capacity() -> None:
    seen: list[AdaptiveSample] = []

    def watch(state: None, sample: AdaptiveSample) -> tuple[None, CapacityProposal]:
        seen.append(sample)
        return back_off(state, sample)

    engine = AdaptiveEngine(adaptive_policy(watch, initial=None), ceiling=8)
    for _ in range(100):
        engine.record_failure(TimeoutError("429 Too Many Requests"))

    assert tick(engine, 1.0) == 8
    assert dict(seen[0].outcomes) == {"transient-failure": 100}


# AC-002 (engine only): throttled outcomes reach the policy, which reduces.
# AC-003 (engine only): overloaded outcomes do too.
@pytest.mark.parametrize("outcome", ["throttled", "overloaded"])
def test_a_classified_pressure_outcome_reduces_the_effective_limit(outcome: OutcomeClass) -> None:
    engine = AdaptiveEngine(
        adaptive_policy(back_off, initial=None), ceiling=8, classify=lambda error: outcome
    )
    engine.record_failure(RuntimeError("slow down"))

    adjustment = engine.evaluate(now=1.0, utilization=1.0, queued=0)

    assert (adjustment.previous, adjustment.current, engine.effective) == (8, 4, 4)
    assert adjustment.reason == "downstream-pressure"


def test_caller_errors_never_move_the_limit() -> None:
    engine = AdaptiveEngine(
        adaptive_policy(back_off, initial=None), ceiling=8, classify=lambda error: "caller-error"
    )
    for _ in range(10_000):
        engine.record_failure(ValueError("bad payload"))

    assert tick(engine, 1.0) == 8


# AC-008 (engine only): a cancellation handed over by mistake is not counted.
def test_cancellation_is_never_classified_or_counted() -> None:
    seen: list[AdaptiveSample] = []
    asked: list[Exception] = []

    def classify(error: Exception) -> OutcomeClass:
        asked.append(error)
        return "throttled"

    engine = AdaptiveEngine(scripted(seen=seen), ceiling=8, classify=classify)

    adjustment = engine.record_failure(asyncio.CancelledError())
    tick(engine, 1.0)

    assert asked == []
    assert dict(seen[0].outcomes) == {}
    assert adjustment.error is None


def test_a_job_cancelled_by_shutdown_is_not_a_failure_to_count() -> None:
    seen: list[AdaptiveSample] = []
    engine = AdaptiveEngine(scripted(seen=seen), ceiling=8)

    engine.record_failure(JobCancelledError(stage="executing"))
    tick(engine, 1.0)

    assert dict(seen[0].outcomes) == {}


def raising(error: Exception) -> OutcomeClass:
    raise KeyError("classifier bug")


def nonsense(error: Exception) -> OutcomeClass:
    return "slow"  # type: ignore[return-value]  # the bad value under test


def unhashable(error: Exception) -> OutcomeClass:
    return ["throttled"]  # type: ignore[return-value]  # the bad value under test


def cancelled(error: Exception) -> OutcomeClass:
    raise asyncio.CancelledError


# AC-010 (engine only): a failing classifier ends the overclock.
@pytest.mark.parametrize("classify", [raising, nonsense, unhashable, cancelled])
def test_a_failing_classifier_falls_back_to_nominal_and_is_reported(
    classify: Callable[[Exception], OutcomeClass],
) -> None:
    seen: list[AdaptiveSample] = []
    engine = AdaptiveEngine(
        scripted(SetCapacity(8, "up"), seen=seen, nominal=4), ceiling=8, classify=classify
    )
    tick(engine, 1.0)

    adjustment = engine.record_failure(RuntimeError("job failed"))

    assert (adjustment.previous, adjustment.current, engine.effective) == (8, 4, 4)
    assert isinstance(adjustment.error, Exception)
    assert adjustment.reason == "classifier-failed"
    tick(engine, 2.0)
    assert dict(seen[1].outcomes) == {"transient-failure": 1}


# AC-010 (engine only): a failing policy falls back to nominal, never upward.
def test_a_raising_policy_ends_the_overclock_and_keeps_its_state() -> None:
    bug = RuntimeError("policy bug")
    calls: list[int] = []

    def flaky(count: int, sample: AdaptiveSample) -> tuple[int, CapacityProposal]:
        calls.append(count)
        if len(calls) == 2:
            raise bug
        return count + 1, SetCapacity(8, "up")

    engine = AdaptiveEngine(adaptive_policy(flaky, initial=0, nominal=4), ceiling=8)
    tick(engine, 1.0)

    adjustment = engine.evaluate(now=2.0, utilization=1.0, queued=1)

    assert (adjustment.previous, adjustment.current, adjustment.reason) == (8, 4, "policy-failed")
    assert adjustment.error is bug
    tick(engine, 3.0)
    assert calls == [0, 1, 1]  # the failed call did not advance the state


# AC-010 (engine only): below nominal the lower value is held.
def test_a_raising_policy_below_nominal_never_jumps_upward() -> None:
    engine = AdaptiveEngine(
        scripted(SetCapacity(6, "probe-lower"), RuntimeError("policy bug")), ceiling=8
    )
    assert tick(engine, 1.0) == 6

    adjustment = engine.evaluate(now=2.0, utilization=1.0, queued=1)

    assert (adjustment.previous, adjustment.current) == (6, 6)
    assert isinstance(adjustment.error, RuntimeError)


def test_a_cancelled_error_from_policy_code_does_not_escape_to_the_sampler() -> None:
    engine = AdaptiveEngine(scripted(asyncio.CancelledError()), ceiling=8)

    adjustment = engine.evaluate(now=1.0, utilization=1.0, queued=1)

    assert isinstance(adjustment.error, RuntimeError)
    assert isinstance(adjustment.error.__cause__, asyncio.CancelledError)


class _Unusual(BaseException):
    pass


@pytest.mark.parametrize("stop", [KeyboardInterrupt(), SystemExit(), GeneratorExit()])
def test_a_base_exception_from_the_policy_propagates(stop: BaseException) -> None:
    engine = AdaptiveEngine(scripted(SetCapacity(8, "up"), stop, nominal=4), ceiling=8)
    tick(engine, 1.0)

    with pytest.raises(type(stop)) as raised:
        tick(engine, 2.0)

    assert raised.value is stop
    assert engine.effective == 4  # the overclock does not outlive the policy


def test_any_other_base_exception_from_the_policy_is_reported() -> None:
    engine = AdaptiveEngine(scripted(SetCapacity(8, "up"), _Unusual(), nominal=4), ceiling=8)
    tick(engine, 1.0)

    adjustment = engine.evaluate(now=2.0, utilization=1.0, queued=1)

    assert (adjustment.previous, adjustment.current) == (8, 4)
    assert isinstance(adjustment.error, RuntimeError)
    assert isinstance(adjustment.error.__cause__, _Unusual)


def test_a_keyboard_interrupt_from_the_classifier_lowers_the_limit_and_propagates() -> None:
    def interrupted(error: Exception) -> OutcomeClass:
        raise KeyboardInterrupt

    engine = AdaptiveEngine(
        scripted(SetCapacity(8, "up"), nominal=4), ceiling=8, classify=interrupted
    )
    tick(engine, 1.0)

    with pytest.raises(KeyboardInterrupt):
        engine.record_failure(RuntimeError())

    assert engine.effective == 4


def test_the_outcomes_of_a_failed_evaluation_reach_the_next_one() -> None:
    seen: list[AdaptiveSample] = []
    engine = AdaptiveEngine(scripted(RuntimeError("bug"), seen=seen), ceiling=8)
    engine.record("throttled")
    engine.record("success")
    tick(engine, 1.0)
    engine.record("success")

    tick(engine, 2.0)

    assert dict(seen[1].outcomes) == {"throttled": 1, "success": 2}
    assert dict(seen[0].outcomes) == {"throttled": 1, "success": 1}


async def _async_answer(state: int, sample: AdaptiveSample) -> tuple[int, CapacityProposal]:
    return state, Keep("never")


def test_a_policy_that_returns_a_coroutine_fails_and_leaves_none_unawaited() -> None:
    made: list[Any] = []

    def sneaky(state: int, sample: AdaptiveSample) -> Any:
        made.append(_async_answer(state, sample))
        return made[-1]

    engine = AdaptiveEngine(adaptive_policy(sneaky, initial=0), ceiling=8)

    adjustment = engine.evaluate(now=1.0, utilization=1.0, queued=1)

    assert isinstance(adjustment.error, TypeError)
    assert inspect.getcoroutinestate(made[0]) == "CORO_CLOSED"


@pytest.mark.parametrize(
    "answer",
    [
        None,
        (0,),
        (0, Keep("a"), 1),
        [0, Keep("a")],
        (0, None),
        (0, "keep"),
        (0, SetCapacity(2.5, "fraction")),  # type: ignore[arg-type]  # the bad value under test
        (0, SetCapacity(True, "bool")),
        (0, Nominal(None)),  # type: ignore[arg-type]  # the bad value under test
    ],
)
def test_an_invalid_answer_keeps_the_limit_and_is_reported(answer: Any) -> None:
    engine = AdaptiveEngine(adaptive_policy(lambda state, sample: answer, initial=0), ceiling=8)

    adjustment = engine.evaluate(now=1.0, utilization=1.0, queued=1)

    assert (adjustment.previous, adjustment.current) == (8, 8)
    assert isinstance(adjustment.error, (TypeError, ValueError))
    assert adjustment.reason == "policy-failed"


# AC-011 (engine only): a proposal outside the envelope is clamped.
# AC-012 (engine only): the effective limit never passes the ceiling N.
@pytest.mark.parametrize(
    ("proposed", "applied"), [(9, 8), (10**30, 8), (8, 8), (1, 1), (0, 1), (-99, 1)]
)
def test_a_proposal_is_clamped_to_the_envelope(proposed: int, applied: int) -> None:
    engine = AdaptiveEngine(scripted(SetCapacity(proposed, "test"), nominal=4), ceiling=8)

    assert tick(engine, 1.0) == applied
    assert engine.effective == applied


# AC-013 (engine only, as amended by D-266): room above nominal alone enables no overclock.
def test_a_policy_that_never_asks_for_more_stays_at_nominal_under_a_higher_ceiling() -> None:
    engine = AdaptiveEngine(adaptive_policy(back_off, initial=None, nominal=4), ceiling=8)

    for now in range(1, 100):
        assert tick(engine, float(now), utilization=1.0, queued=1000) == 4


def test_nominal_returns_to_the_nominal_value_and_keep_changes_nothing() -> None:
    engine = AdaptiveEngine(
        scripted(SetCapacity(2, "down"), Keep("wait"), Nominal("recovered")), ceiling=8
    )

    assert [tick(engine, float(now)) for now in (1, 2, 3)] == [2, 2, 8]


# AC-015 (engine only): expiry needs only evaluations, no outcome or signal.
def test_the_overclock_expires_with_no_new_signal() -> None:
    engine = overclocked_engine()

    assert [tick(engine, float(now)) for now in range(5, 14)] == [4] * 9
    adjustment = engine.evaluate(now=14.0, utilization=1.0, queued=5)

    assert (adjustment.previous, adjustment.current, adjustment.reason) == (4, 2, "max-duration")


# AC-016 (engine only): a stale signal returns capacity to nominal at that sample.
def test_a_stale_safety_signal_returns_the_limit_to_nominal_at_once() -> None:
    reading: list[float | None] = [0.0]
    policy = DefaultOverclockPolicy(
        nominal=2,
        enter_after=1.0,
        exit_after=1.0,
        max_duration=60.0,
        cooldown=30.0,
        safety=lambda: reading[0],
    )
    engine = AdaptiveEngine(policy, ceiling=4)
    assert [tick(engine, 1.0), tick(engine, 2.0)] == [2, 4]

    reading[0] = None

    adjustment = engine.evaluate(now=3.0, utilization=1.0, queued=5)

    assert (adjustment.previous, adjustment.current) == (4, 2)
    [failed, changed] = adjustment.events("api", 3.0)
    assert isinstance(failed, AdaptivePolicyFailed) and "stale" in str(failed.error)
    assert isinstance(changed, EffectiveLimitChanged)
    # Still stale, now at nominal: quiet.
    assert engine.evaluate(now=4.0, utilization=1.0, queued=5).error is None
    reading[0] = 0.0
    assert tick(engine, 5.0) == 2  # cooling down


def test_an_invalid_safety_reading_is_reported_at_every_sample() -> None:
    policy = DefaultOverclockPolicy(
        nominal=2,
        enter_after=1.0,
        exit_after=1.0,
        max_duration=60.0,
        cooldown=30.0,
        safety=lambda: 47.0,
    )
    engine = AdaptiveEngine(policy, ceiling=4)

    for now in range(1, 20):
        adjustment = engine.evaluate(now=float(now), utilization=1.0, queued=5)
        assert isinstance(adjustment.error, ValueError) and adjustment.current == 2


# AC-002 (engine only): the shipped preset gives up its overclock when throttled.
def test_a_throttled_outcome_ends_the_presets_overclock() -> None:
    engine = overclocked_engine()
    engine.record("throttled")

    adjustment = engine.evaluate(now=5.0, utilization=1.0, queued=5)

    assert (adjustment.previous, adjustment.current) == (4, 2)
    assert adjustment.reason == "dependency-pressure"


# AC-010 (engine only): a raising safety signal never leaves the overclock behind.
def test_a_raising_safety_signal_ends_the_overclock_and_starts_the_cooldown() -> None:
    broken: list[bool] = [False]

    def safety() -> float:
        if broken[0]:
            raise OSError("no reading")
        return 0.0

    policy = DefaultOverclockPolicy(
        nominal=2,
        enter_after=1.0,
        exit_after=1.0,
        max_duration=60.0,
        cooldown=30.0,
        safety=safety,
    )
    engine = AdaptiveEngine(policy, ceiling=4)
    assert [tick(engine, 1.0), tick(engine, 2.0)] == [2, 4]

    broken[0] = True
    adjustment = engine.evaluate(now=3.0, utilization=1.0, queued=5)
    broken[0] = False

    assert (adjustment.previous, adjustment.current) == (4, 2)
    assert isinstance(adjustment.error, OSError)
    assert [tick(engine, float(now)) for now in range(4, 34)] == [2] * 30


# AC-017 (engine only): going idle ends the overclock, so no headroom waits.
def test_going_idle_ends_an_overclock_and_costs_a_cooldown() -> None:
    engine = overclocked_engine()  # cooldown 30, dwell 3

    adjustment = engine.idle()

    assert (adjustment.previous, adjustment.current, adjustment.reason) == (4, 2, "idle")
    # It ended by t=5, so work that resumes at t=20 still waits until t=35.
    assert [tick(engine, float(now)) for now in range(20, 38)] == [2] * 18
    assert tick(engine, 38.0) == 4


def test_an_idle_period_longer_than_the_cooldown_has_served_it() -> None:
    engine = overclocked_engine()
    engine.idle()

    assert [tick(engine, float(now)) for now in (1000, 1001, 1002, 1003)] == [2, 2, 2, 4]


def test_going_idle_keeps_a_reduced_limit() -> None:
    engine = AdaptiveEngine(scripted(SetCapacity(3, "down")), ceiling=8)
    tick(engine, 1.0)

    adjustment = engine.idle()

    assert (adjustment.previous, adjustment.current) == (3, 3)
    assert engine.effective == 3


def test_outcomes_from_before_an_idle_period_reach_the_next_sample() -> None:
    seen: list[AdaptiveSample] = []
    engine = AdaptiveEngine(scripted(seen=seen), ceiling=8)
    engine.record("throttled")

    engine.idle()
    tick(engine, 50.0)

    assert dict(seen[0].outcomes) == {"throttled": 1}


# AC-025 (engine only): shutdown ends the overclock and nothing raises it again.
def test_closing_ends_the_overclock_and_no_later_proposal_raises_the_limit() -> None:
    engine = AdaptiveEngine(
        scripted(
            SetCapacity(8, "up"),
            SetCapacity(8, "again"),
            SetCapacity(2, "down"),
            Nominal("back"),
            nominal=4,
        ),
        ceiling=8,
    )
    tick(engine, 1.0)

    adjustment = engine.close()

    assert (adjustment.previous, adjustment.current, adjustment.reason) == (8, 4, "shutdown")
    assert [tick(engine, float(now)) for now in (2, 3, 4)] == [4, 2, 2]
    assert engine.close().previous == engine.effective == 2


def test_raising_the_ceiling_moves_an_untouched_limit_with_it() -> None:
    engine = AdaptiveEngine(scripted(), ceiling=8)

    adjustment = engine.set_ceiling(20)

    assert (adjustment.previous, adjustment.current, adjustment.reason) == (
        8,
        20,
        "ceiling-changed",
    )
    assert (engine.nominal, engine.effective, engine.ceiling) == (20, 20, 20)


def test_a_new_ceiling_never_raises_a_reduced_limit() -> None:
    engine = AdaptiveEngine(scripted(SetCapacity(3, "down")), ceiling=8)
    tick(engine, 1.0)

    assert engine.set_ceiling(20).current == 3
    assert (engine.nominal, engine.effective) == (20, 3)


def test_lowering_the_ceiling_lowers_the_limit_at_once() -> None:
    engine = overclocked_engine()

    assert engine.set_ceiling(3).current == 3
    assert engine.set_ceiling(1).current == 1
    assert (engine.nominal, engine.effective) == (1, 1)


def test_a_policys_own_nominal_value_follows_the_ceiling_up_to_itself() -> None:
    engine = AdaptiveEngine(scripted(nominal=10), ceiling=4)

    assert engine.set_ceiling(30).current == 10


def test_a_reduced_limit_that_meets_a_lowered_ceiling_stays_reduced() -> None:
    engine = AdaptiveEngine(scripted(SetCapacity(3, "down")), ceiling=8)
    tick(engine, 1.0)

    assert engine.set_ceiling(3).current == 3
    assert engine.set_ceiling(8).current == 3


def test_a_lower_ceiling_and_back_never_restores_a_reduced_limit() -> None:
    engine = AdaptiveEngine(scripted(SetCapacity(3, "down")), ceiling=8)
    tick(engine, 1.0)

    assert engine.set_ceiling(2).current == 2
    assert engine.set_ceiling(8).current == 2


@pytest.mark.parametrize("back", [Nominal("recovered"), SetCapacity(8, "recovered")])
def test_once_the_policy_returns_to_nominal_the_limit_follows_the_ceiling_again(
    back: CapacityProposal,
) -> None:
    engine = AdaptiveEngine(scripted(SetCapacity(3, "down"), back), ceiling=8)
    tick(engine, 1.0)
    tick(engine, 2.0)

    assert engine.set_ceiling(20).current == 20


def test_a_limit_a_failure_left_below_nominal_is_not_raised_by_a_ceiling() -> None:
    engine = AdaptiveEngine(scripted(SetCapacity(3, "down"), RuntimeError("bug")), ceiling=8)
    tick(engine, 1.0)
    tick(engine, 2.0)

    assert engine.set_ceiling(3).current == 3
    assert engine.set_ceiling(20).current == 3


@pytest.mark.parametrize("ceiling", [0, -1])
def test_the_ceiling_must_be_at_least_one(ceiling: int) -> None:
    with pytest.raises(ValueError, match="ceiling"):
        AdaptiveEngine(scripted(), ceiling=ceiling)
    with pytest.raises(ValueError, match="ceiling"):
        AdaptiveEngine(scripted(), ceiling=8).set_ceiling(ceiling)


# AC-024 (engine only): recording outcomes never evaluates the policy.
def test_recording_outcomes_never_calls_the_policy() -> None:
    seen: list[AdaptiveSample] = []
    engine = AdaptiveEngine(scripted(seen=seen), ceiling=8)

    for _ in range(1000):
        engine.record("throttled")
        engine.record_failure(RuntimeError())

    assert seen == []


# AC-018 (engine only, changes and failures only): each has its event.
def test_a_change_and_a_failure_become_the_documented_events() -> None:
    engine = AdaptiveEngine(
        scripted(SetCapacity(6, "probe-lower"), Keep("wait"), RuntimeError("bug"), nominal=4),
        ceiling=8,
    )
    up = engine.evaluate(now=1.0, utilization=1.0, queued=1)
    kept = engine.evaluate(now=2.0, utilization=1.0, queued=1)
    failed = engine.evaluate(now=3.0, utilization=1.0, queued=1)

    assert up.events("search", 1.0) == (
        EffectiveLimitChanged("search", 1.0, 4, 4, 6, "probe-lower"),
    )
    assert kept.events("search", 2.0) == ()
    assert failed.error is not None
    assert failed.events("search", 3.0) == (
        AdaptivePolicyFailed("search", 3.0, failed.error, 4),
        EffectiveLimitChanged("search", 3.0, 4, 6, 4, "policy-failed"),
    )


class _Custom:
    """A hand-written policy, satisfying the protocol structurally."""

    nominal: int | None = None
    evaluate_every = 1.0

    def check(self, ceiling: int) -> Sequence[str]:
        return [f"ceiling is {ceiling}"]

    def initial_state(self) -> None:
        return None

    def __call__(self, state: None, sample: AdaptiveSample, /) -> tuple[None, CapacityProposal]:
        return None, Keep("steady")


def test_a_hand_written_policy_works() -> None:
    engine = AdaptiveEngine(_Custom(), ceiling=3)

    assert engine.check() == ("ceiling is 3",)
    assert tick(engine, 1.0) == 3


@pytest.mark.parametrize("answer", ["too many", b"x", None, 5, {"a warning"}])
def test_a_check_that_does_not_return_a_sequence_of_messages_is_refused(answer: Any) -> None:
    class Odd(_Custom):
        def check(self, ceiling: int) -> Any:
            return answer

    engine = AdaptiveEngine(Odd(), ceiling=8)

    with pytest.raises(TypeError, match="check"):
        engine.check()


@pytest.mark.parametrize(
    ("member", "value", "error"),
    [
        ("nominal", 0, ValueError),
        ("nominal", "5", TypeError),
        ("evaluate_every", 0, ValueError),
        ("check", None, TypeError),
        ("initial_state", None, TypeError),
    ],
)
def test_a_broken_policy_is_refused_at_construction(
    member: str, value: object, error: type[Exception]
) -> None:
    policy = _Custom()
    setattr(policy, member, value)

    with pytest.raises(error, match=member):
        AdaptiveEngine(policy, ceiling=8)


def test_something_that_is_not_a_policy_is_refused_at_construction() -> None:
    with pytest.raises(TypeError, match="adaptive"):
        AdaptiveEngine(back_off, ceiling=8)  # type: ignore[arg-type]  # the bad value under test


def test_a_classifier_must_be_callable() -> None:
    with pytest.raises(TypeError, match="classify"):
        AdaptiveEngine(scripted(), ceiling=8, classify="throttled")  # type: ignore[arg-type]  # the bad value under test


async def _async_classify(error: Exception) -> OutcomeClass:
    return "throttled"


def test_an_async_classifier_is_refused_at_construction() -> None:
    with pytest.raises(TypeError, match="classify must be a plain function, not an async one"):
        AdaptiveEngine(scripted(), ceiling=8, classify=_async_classify)  # type: ignore[arg-type]  # the bad value under test


def test_an_async_policy_is_refused_at_construction() -> None:
    class Async(_Custom):
        async def __call__(  # type: ignore[override]  # the bad member under test
            self, state: None, sample: AdaptiveSample, /
        ) -> tuple[None, CapacityProposal]:
            return None, Keep("never")

    with pytest.raises(TypeError, match="async"):
        AdaptiveEngine(Async(), ceiling=8)  # type: ignore[arg-type]  # the bad value under test


def test_a_classifier_that_returns_a_coroutine_fails_and_leaves_none_unawaited() -> None:
    made: list[Any] = []

    def sneaky(error: Exception) -> Any:
        made.append(_async_classify(error))
        return made[-1]

    engine = AdaptiveEngine(scripted(), ceiling=8, classify=sneaky)

    adjustment = engine.record_failure(RuntimeError())

    assert isinstance(adjustment.error, ValueError)
    assert inspect.getcoroutinestate(made[0]) == "CORO_CLOSED"
