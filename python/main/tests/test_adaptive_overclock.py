"""`DefaultOverclockPolicy` as a pure function of (state, sample)."""

import math
from collections.abc import Callable, Mapping
from datetime import timedelta
from types import MappingProxyType
from typing import Any

import pytest

from limitful import (
    AdaptiveSample,
    CapacityProposal,
    DefaultOverclockPolicy,
    Keep,
    Nominal,
    OutcomeClass,
    SetCapacity,
)

NOMINAL = 10
CEILING = 15


def preset(**changes: Any) -> DefaultOverclockPolicy:
    options: dict[str, Any] = {
        "nominal": NOMINAL,
        "enter_after": 3.0,
        "exit_after": 2.0,
        "max_duration": 20.0,
        "cooldown": 30.0,
    }
    return DefaultOverclockPolicy(**{**options, **changes})


def sample(
    at: float,
    *,
    utilization: float = 1.0,
    queued: int = 5,
    effective: int = NOMINAL,
    nominal: int = NOMINAL,
    maximum: int = CEILING,
    outcomes: Mapping[OutcomeClass, int] | None = None,
) -> AdaptiveSample:
    return AdaptiveSample(
        nominal,
        effective,
        1,
        maximum,
        utilization,
        queued,
        MappingProxyType(dict(outcomes or {})),
        at,
    )


class Run:
    """Feeds samples to a policy, applying each proposal the way a controller would."""

    def __init__(self, policy: DefaultOverclockPolicy) -> None:
        self.policy = policy
        self.state = policy.initial_state()
        self.effective = policy.nominal

    def step(self, at: float, **changes: Any) -> CapacityProposal:
        changes.setdefault("effective", self.effective)
        self.state, proposal = self.policy(self.state, sample(at, **changes))
        match proposal:
            case SetCapacity(capacity=capacity):
                self.effective = capacity
            case Nominal():
                self.effective = self.policy.nominal
        return proposal

    def saturate(self, first: int, last: int, **changes: Any) -> CapacityProposal:
        proposal: CapacityProposal = Keep("none")
        for at in range(first, last + 1):
            proposal = self.step(float(at), **changes)
        return proposal


def overclocked(policy: DefaultOverclockPolicy | None = None) -> Run:
    """A run that entered overclock at t=4."""
    run = Run(policy or preset())
    assert run.saturate(1, 4) == SetCapacity(CEILING, "sustained-demand")
    return run


# AC-014: a single busy sample does not trigger an overclock.
def test_one_saturated_sample_never_overclocks_even_with_a_tiny_dwell() -> None:
    run = Run(preset(enter_after=0.000001))

    assert run.step(100.0) == Nominal("saturation-dwell")
    assert run.effective == NOMINAL


# AC-014: a single busy sample does not trigger an overclock.
def test_entry_waits_for_the_whole_dwell_and_then_jumps_to_the_ceiling() -> None:
    run = Run(preset())

    assert run.step(1.0) == Nominal("saturation-dwell")
    assert run.step(2.0) == Nominal("saturation-dwell")
    assert run.step(3.0) == Nominal("saturation-dwell")
    assert run.step(3.999) == Nominal("saturation-dwell")
    assert run.step(4.0) == SetCapacity(CEILING, "sustained-demand")


@pytest.mark.parametrize(
    "lull",
    [{"queued": 0}, {"utilization": 0.899}],
    ids=["nothing queued", "below the saturation threshold"],
)
def test_a_sample_that_is_not_saturated_restarts_the_dwell(lull: dict[str, Any]) -> None:
    run = Run(preset())
    run.saturate(1, 3)

    assert run.step(4.0, **lull) == Nominal("steady")
    assert run.saturate(5, 6) == Nominal("saturation-dwell")
    assert run.step(7.0 - 0.001) == Nominal("saturation-dwell")


def test_the_saturation_threshold_and_one_queued_job_are_enough() -> None:
    run = Run(preset())

    assert run.saturate(1, 4, utilization=0.9, queued=1) == SetCapacity(CEILING, "sustained-demand")


def test_a_dwell_longer_than_a_gap_in_sampling_starts_again() -> None:
    run = Run(preset())
    run.saturate(1, 3)

    # The controller was idle: nothing says the load stayed high in between.
    assert run.step(100.0) == Nominal("saturation-dwell")
    assert run.step(101.0) == Nominal("saturation-dwell")


def test_a_gap_of_one_and_a_half_intervals_keeps_the_dwell() -> None:
    run = Run(preset())
    run.step(1.0)

    run.step(2.5)
    assert run.step(4.0) == SetCapacity(CEILING, "sustained-demand")


def test_a_gap_just_over_one_and_a_half_intervals_drops_the_dwell() -> None:
    run = Run(preset())
    run.step(1.0)
    run.step(2.5)

    assert run.step(4.001) == Nominal("saturation-dwell")


def test_the_dwell_works_from_time_zero() -> None:
    run = Run(preset())

    assert run.saturate(0, 3) == SetCapacity(CEILING, "sustained-demand")


@pytest.mark.parametrize("maximum", [NOMINAL, NOMINAL - 1])
def test_there_is_no_overclock_without_room_above_nominal(maximum: int) -> None:
    run = Run(preset())

    for at in range(1, 10):
        assert run.step(float(at), maximum=maximum) == Nominal("no-headroom")


def test_an_overclock_is_kept_while_the_extra_capacity_is_used() -> None:
    run = overclocked()

    # Nothing is queued, but more than the nominal value is running.
    just_above_nominal = NOMINAL / CEILING + 0.001
    assert run.saturate(5, 12, queued=0, utilization=just_above_nominal) == Keep("overclocked")
    assert run.effective == CEILING


# AC-014: enter and exit thresholds are distinct.
def test_the_overclock_exits_only_after_the_use_stays_at_or_below_nominal() -> None:
    run = overclocked()
    fits = {"utilization": NOMINAL / CEILING, "queued": 0}

    assert run.step(5.0, **fits) == Keep("overclocked")
    assert run.step(6.0, **fits) == Keep("overclocked")
    assert run.step(6.999, **fits) == Keep("overclocked")
    assert run.step(7.0, **fits) == Nominal("demand-dropped")
    assert run.effective == NOMINAL


# AC-014: enter and exit thresholds are distinct.
def test_a_use_between_the_exit_and_the_enter_threshold_does_not_end_the_overclock() -> None:
    run = overclocked()

    assert run.saturate(5, 12, utilization=0.8, queued=0) == Keep("overclocked")


def test_one_busy_sample_restarts_the_exit_dwell() -> None:
    run = overclocked()
    run.step(5.0, utilization=0.1)
    run.step(6.0, utilization=1.0)

    assert run.step(7.0, utilization=0.1) == Keep("overclocked")
    assert run.step(8.0, utilization=0.1) == Keep("overclocked")
    assert run.step(9.0, utilization=0.1) == Nominal("demand-dropped")


def test_an_overclock_whose_extra_capacity_cannot_be_used_ends_despite_the_queue() -> None:
    run = overclocked()

    # Queued work but a low use: something else (a quota, a spacing) is the gate.
    assert run.saturate(5, 7, utilization=0.2, queued=50) == Nominal("demand-dropped")


def test_the_overclock_expires_after_its_longest_duration() -> None:
    run = overclocked()

    assert run.saturate(5, 23) == Keep("overclocked")
    assert run.step(23.999) == Keep("overclocked")
    assert run.step(24.0) == Nominal("max-duration")


def test_after_an_overclock_the_cooldown_is_served_and_the_dwell_starts_afresh() -> None:
    run = overclocked()
    run.saturate(5, 24)  # expires at t=24; the cooldown ends at t=54

    assert run.saturate(25, 53) == Nominal("cooling-down")
    assert run.step(53.999) == Nominal("cooling-down")
    assert run.step(54.0) == Nominal("saturation-dwell")
    assert run.saturate(55, 56) == Nominal("saturation-dwell")
    assert run.step(57.0) == SetCapacity(CEILING, "sustained-demand")


def test_an_overclock_the_controller_ended_still_costs_a_cooldown() -> None:
    run = overclocked()

    # A failure, an idle period or a shutdown put the limit back to nominal.
    assert run.step(5.0, effective=NOMINAL) == Nominal("overclock-ended")
    assert run.saturate(6, 34) == Nominal("cooling-down")
    assert run.step(35.0) == Nominal("saturation-dwell")


@pytest.mark.parametrize("outcome", ["throttled", "overloaded"])
def test_pressure_from_the_dependency_ends_an_overclock(outcome: OutcomeClass) -> None:
    run = overclocked()

    assert run.step(5.0, outcomes={outcome: 1}) == Nominal("dependency-pressure")
    assert run.effective == NOMINAL
    assert run.step(6.0) == Nominal("cooling-down")


@pytest.mark.parametrize("outcome", ["throttled", "overloaded"])
def test_pressure_from_the_dependency_blocks_entry_and_restarts_the_dwell(
    outcome: OutcomeClass,
) -> None:
    run = Run(preset())
    run.saturate(1, 3)

    assert run.step(4.0, outcomes={outcome: 3}) == Nominal("dependency-pressure")
    assert run.saturate(5, 7) == Nominal("saturation-dwell")


def test_outcomes_without_capacity_meaning_change_nothing() -> None:
    noise: Mapping[OutcomeClass, int] = {
        "success": 5,
        "caller-error": 1000,
        "transient-failure": 1000,
    }
    run = Run(preset())

    assert run.saturate(1, 4, outcomes=noise) == SetCapacity(CEILING, "sustained-demand")
    assert run.saturate(5, 8, outcomes=noise) == Keep("overclocked")


# AC-016: a stale or invalid signal returns capacity to nominal immediately.
@pytest.mark.parametrize(
    ("pressure", "reason"),
    [
        (None, "safety-signal-stale"),
        (math.nan, "safety-signal-invalid"),
        (math.inf, "safety-signal-invalid"),
        (-0.001, "safety-signal-invalid"),
        (1.001, "safety-signal-invalid"),
        (True, "safety-signal-invalid"),
        ("0.1", "safety-signal-invalid"),
        (0.801, "safety-veto"),
        (1.0, "safety-veto"),
    ],
)
def test_a_doubtful_safety_signal_ends_the_overclock_at_that_sample(
    pressure: Any, reason: str
) -> None:
    reading: list[Any] = [0.0]
    run = overclocked(preset(safety=lambda: reading[0]))

    reading[0] = pressure

    assert run.step(5.0) == Nominal(reason)
    assert run.effective == NOMINAL


def test_a_doubtful_safety_signal_blocks_entry_and_restarts_the_dwell() -> None:
    reading: list[float | None] = [0.0]
    run = Run(preset(safety=lambda: reading[0]))
    run.saturate(1, 3)

    reading[0] = None
    assert run.step(4.0) == Nominal("safety-signal-stale")
    reading[0] = 0.0
    assert run.saturate(5, 7) == Nominal("saturation-dwell")


@pytest.mark.parametrize("pressure", [0, 0.0, 0.8])
def test_a_pressure_up_to_the_veto_threshold_allows_the_overclock(pressure: float) -> None:
    run = overclocked(preset(safety=lambda: pressure))

    assert run.step(5.0) == Keep("overclocked")


def test_a_raising_safety_signal_is_the_policy_raising() -> None:
    def broken() -> float:
        raise OSError("no reading")

    policy = preset(safety=broken)

    with pytest.raises(OSError, match="no reading"):
        policy(policy.initial_state(), sample(1.0))


def test_it_never_proposes_more_than_the_ceiling_it_is_told_about() -> None:
    for maximum in (1, NOMINAL - 1, NOMINAL, NOMINAL + 1, CEILING, 1000):
        run = Run(preset(max_duration=4.0, cooldown=2.0))
        for at in range(1, 40):
            proposal = run.step(
                float(at), maximum=maximum, utilization=1.0 if at % 13 else 0.0, queued=at % 11
            )
            if isinstance(proposal, SetCapacity):
                assert proposal.capacity == maximum
                assert maximum > NOMINAL


def test_the_same_state_and_sample_give_the_same_answer() -> None:
    policy = preset()
    state = policy.initial_state()
    state, _ = policy(state, sample(1.0))

    assert policy(state, sample(2.0)) == policy(state, sample(2.0))


def test_a_state_from_somewhere_else_is_refused() -> None:
    with pytest.raises(TypeError, match="initial_state"):
        preset()(None, sample(1.0))


def test_durations_may_be_timedeltas() -> None:
    run = Run(
        preset(
            enter_after=timedelta(seconds=3),
            exit_after=timedelta(seconds=2),
            max_duration=timedelta(seconds=5),
            cooldown=timedelta(seconds=5),
            evaluate_every=timedelta(seconds=1),
        )
    )

    assert run.saturate(1, 4) == SetCapacity(CEILING, "sustained-demand")
    assert run.saturate(5, 9) == Nominal("max-duration")


def test_the_options_are_the_documented_ones_with_their_defaults() -> None:
    policy = preset()

    assert (policy.nominal, policy.enter_after, policy.exit_after) == (NOMINAL, 3.0, 2.0)
    assert (policy.max_duration, policy.cooldown) == (20.0, 30.0)
    assert (policy.safety, policy.evaluate_every) == (None, 1.0)


@pytest.mark.parametrize(
    ("changes", "error", "name"),
    [
        ({"nominal": 0}, ValueError, "nominal"),
        ({"nominal": 2.5}, TypeError, "nominal"),
        ({"nominal": None}, TypeError, "nominal"),
        ({"enter_after": 0}, ValueError, "enter_after"),
        ({"exit_after": -1}, ValueError, "exit_after"),
        ({"max_duration": math.inf}, ValueError, "max_duration"),
        ({"cooldown": 0}, ValueError, "cooldown"),
        ({"evaluate_every": 0}, ValueError, "evaluate_every"),
        ({"cooldown": "soon"}, TypeError, "cooldown"),
        ({"safety": 0.5}, TypeError, "safety"),
    ],
)
def test_bad_options_are_rejected_at_construction(
    changes: dict[str, Any], error: type[Exception], name: str
) -> None:
    with pytest.raises(error, match=name):
        preset(**changes)


def test_it_has_no_maximum_option() -> None:
    options: Callable[..., DefaultOverclockPolicy] = preset

    with pytest.raises(TypeError, match="maximum"):
        options(maximum=20)


def test_a_sound_setup_has_no_warnings() -> None:
    assert preset().check(CEILING) == ()
    assert preset(max_duration=1.0).check(CEILING) == ()


def test_a_nominal_value_at_or_above_the_ceiling_is_a_warning() -> None:
    [at_ceiling] = preset(nominal=8).check(8)
    [above] = preset(nominal=12).check(8)

    assert "nominal=8" in at_ceiling and "no room" in at_ceiling
    assert "nominal=12" in above and "above the ceiling 8" in above


def test_a_longest_overclock_shorter_than_the_sampling_interval_is_a_warning() -> None:
    [warning] = preset(max_duration=0.5).check(CEILING)

    assert "max_duration" in warning and "evaluate_every" in warning
