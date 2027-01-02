"""The engine's limit across a live ceiling change, an idle period and shutdown."""

import random

import pytest
from _adaptive_helpers import overclocked_engine, scripted, tick

from limitful import (
    AdaptiveSample,
    CapacityProposal,
    Keep,
    Nominal,
    OutcomeClass,
    SetCapacity,
    adaptive_policy,
)
from limitful._adaptive import AdaptiveEngine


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


def test_a_ceiling_dip_and_back_gives_what_the_policy_asked_for() -> None:
    engine = AdaptiveEngine(scripted(SetCapacity(3, "down")), ceiling=8)
    tick(engine, 1.0)

    assert engine.set_ceiling(2).current == 2
    assert engine.set_ceiling(8).current == 3


@pytest.mark.parametrize(
    ("back", "followed"), [(Nominal("recovered"), 20), (SetCapacity(8, "recovered"), 8)]
)
def test_only_nominal_makes_the_limit_follow_the_ceiling_again(
    back: CapacityProposal, followed: int
) -> None:
    engine = AdaptiveEngine(scripted(SetCapacity(3, "down"), back), ceiling=8)
    tick(engine, 1.0)
    tick(engine, 2.0)

    assert engine.set_ceiling(20).current == followed


def test_a_limit_a_failure_left_below_nominal_is_not_raised_by_a_ceiling() -> None:
    engine = AdaptiveEngine(scripted(SetCapacity(3, "down"), RuntimeError("bug")), ceiling=8)
    tick(engine, 1.0)
    tick(engine, 2.0)

    assert engine.set_ceiling(3).current == 3
    assert engine.set_ceiling(20).current == 3


def test_a_back_off_is_not_undone_by_a_ceiling_that_meets_it() -> None:
    engine = AdaptiveEngine(scripted(*[SetCapacity(3, "partner-quota")] * 2), ceiling=100)
    assert tick(engine, 1.0) == 3

    engine.set_ceiling(3)
    tick(engine, 2.0)

    assert engine.set_ceiling(100).current == 3


def test_a_ceiling_never_lifts_the_limit_past_what_the_policy_asked_for() -> None:
    engine = AdaptiveEngine(scripted(SetCapacity(10, "partner-quota")), ceiling=8)
    assert tick(engine, 1.0) == 8

    assert engine.set_ceiling(1000).current == 10


def test_keep_while_a_lowered_ceiling_meets_a_reduced_limit_changes_nothing() -> None:
    engine = AdaptiveEngine(scripted(SetCapacity(3, "down"), Keep("hold")), ceiling=8)
    tick(engine, 1.0)
    engine.set_ceiling(3)
    tick(engine, 2.0)

    assert engine.set_ceiling(8).current == 3


def _asks_for_twenty_then_keeps() -> AdaptiveEngine:
    """Nominal 10 under a ceiling of 20, overclocked to 20."""
    engine = AdaptiveEngine(scripted(SetCapacity(20, "up"), nominal=10), ceiling=20)
    assert tick(engine, 1.0) == 20
    return engine


def test_an_overclock_ended_by_idle_is_not_remembered_across_a_ceiling_dip() -> None:
    engine = _asks_for_twenty_then_keeps()
    assert engine.idle().current == 10

    engine.set_ceiling(2)
    engine.set_ceiling(20)

    assert [tick(engine, float(now)) for now in range(2, 52)] == [10] * 50


def test_an_overclock_ended_by_a_failure_is_not_brought_back_by_a_ceiling() -> None:
    engine = AdaptiveEngine(
        scripted(SetCapacity(20, "up"), RuntimeError("bug"), nominal=10), ceiling=20
    )
    tick(engine, 1.0)
    assert tick(engine, 2.0) == 10

    assert engine.set_ceiling(2).current == 2
    assert engine.set_ceiling(30).current == 10


def test_an_overclock_ended_by_idle_under_a_dipped_ceiling_stays_ended() -> None:
    engine = _asks_for_twenty_then_keeps()
    engine.set_ceiling(5)
    engine.idle()

    assert engine.set_ceiling(20).current == 10


# AC-025 (engine only): after shutdown starts a raised ceiling raises nothing.
@pytest.mark.parametrize("proposals", [(), (SetCapacity(3, "down"),)])
def test_a_ceiling_raised_after_close_never_raises_the_limit(
    proposals: tuple[CapacityProposal, ...],
) -> None:
    engine = AdaptiveEngine(scripted(*proposals), ceiling=8)
    tick(engine, 1.0)
    held = engine.close().current

    assert engine.set_ceiling(100).current == held


def test_random_sequences_keep_the_limit_the_policy_last_asked_for() -> None:
    """Checked against a model of "the limit the policy last asked for".

    The model holds one number, or nothing. `SetCapacity(c)` sets it to
    `max(1, c)`, `Nominal` clears it and `Keep` leaves it. A failure or an idle
    period clears it only when it is above the policy's own nominal value, which
    is what ends an overclock. After every step the limit is `min(ceiling, asked)`,
    or `min(ceiling, nominal)` when nothing is asked.
    """
    for seed in range(1000):
        chance = random.Random(seed)
        nominal = chance.choice([None, 1, 3, 8, 30])
        ceiling = chance.randint(1, 20)
        answer: list[CapacityProposal | Exception] = [Keep("start")]

        def scripted_answer(
            state: None,
            sample: AdaptiveSample,
            answer: list[CapacityProposal | Exception] = answer,
        ) -> tuple[None, CapacityProposal]:
            if isinstance(answer[0], Exception):
                raise answer[0]
            return None, answer[0]

        def broken(error: Exception) -> OutcomeClass:
            raise RuntimeError("classifier bug")

        engine = AdaptiveEngine(
            adaptive_policy(scripted_answer, initial=None, nominal=nominal),
            ceiling=ceiling,
            classify=broken,
        )
        asked: int | None = None
        history: list[object] = [nominal, ceiling]
        for step in range(40):
            kind = chance.choice(["set", "set", "nominal", "keep", "raise", "classify", "idle"])
            kind = chance.choice([kind, kind, "ceiling"])
            history.append(kind)
            if kind == "set":
                capacity = chance.randint(-5, 40)
                history.append(capacity)
                answer[0] = SetCapacity(capacity, "set")
                asked = max(1, capacity)
            elif kind == "nominal":
                answer[0] = Nominal("nominal")
                asked = None
            elif kind == "keep":
                answer[0] = Keep("keep")
            elif kind == "raise":
                answer[0] = ValueError("policy bug")
            if kind in ("set", "nominal", "keep", "raise"):
                tick(engine, float(step))
            elif kind == "classify":
                engine.record_failure(ValueError("job"))
            elif kind == "idle":
                engine.idle()
            else:
                ceiling = chance.randint(1, 40)
                history.append(ceiling)
                engine.set_ceiling(ceiling)
            ends_overclock = kind in ("raise", "classify", "idle")
            if ends_overclock and asked is not None and nominal is not None and asked > nominal:
                asked = None
            configured = ceiling if nominal is None else nominal
            expected = min(ceiling, configured if asked is None else asked)
            assert engine.effective == expected, (seed, history)
