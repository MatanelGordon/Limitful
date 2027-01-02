"""Fixed and sliding windows at gate level: explicit `now`, no clock."""

import math
import random

import pytest
from _throughput_helpers import Job, commit, greedy_starts, start

from limitful._throughput import Blocked, FixedWindowGate, SlidingWindowGate

EDGE = 1e-9


# TC-001 (gate only): the fixed window grants `limit` credits per aligned window.
def test_fixed_window_grants_the_limit_then_waits_for_the_boundary() -> None:
    gate = FixedWindowGate(2, 1.0, now=0.0)

    assert start(gate, 0.25) is None
    assert start(gate, 0.5) is None
    assert start(gate, 0.75) == Blocked(1.0)
    assert start(gate, 0.999) == Blocked(1.0)
    assert start(gate, 1.0) is None


def test_fixed_windows_are_aligned_to_activation_not_to_the_first_start() -> None:
    gate = FixedWindowGate(1, 10.0, now=3.0)

    assert start(gate, 12.0) is None
    assert start(gate, 12.5) == Blocked(13.0)
    assert start(gate, 13.0) is None
    assert start(gate, 45.0) is None
    assert start(gate, 45.5) == Blocked(53.0)


def test_a_time_within_a_nanosecond_of_the_boundary_is_at_the_boundary() -> None:
    gate = FixedWindowGate(1, 1.0, now=0.0)
    commit(gate, 0.0)

    assert start(gate, 1.0 - 3 * EDGE) == Blocked(1.0)
    assert gate.check(Job(), 1.0 - EDGE) is None
    ten_tenths = 0.0
    for _ in range(10):
        ten_tenths += 0.1  # not `sum`, which compensates the error from 3.12 on
    assert ten_tenths < 1.0
    assert start(gate, ten_tenths) is None


def test_an_earlier_now_never_reopens_a_window_that_was_spent_from() -> None:
    gate = FixedWindowGate(1, 1.0, now=0.0)
    commit(gate, 1.5)

    assert start(gate, 0.999) == Blocked(2.0)
    assert gate.available(0.999) == 0
    assert start(gate, 1.75) == Blocked(2.0)


def test_the_tolerance_widens_to_a_float_step_on_a_very_large_clock() -> None:
    origin = 3.1e7  # here one float step is 3.7 ns
    gate = FixedWindowGate(1, 1.0, now=origin)
    commit(gate, origin)

    assert gate.check(Job(), math.nextafter(origin + 1.0, 0.0)) is None
    assert start(gate, origin + 0.999) == Blocked(origin + 1.0)


def test_fixed_window_weighs_cost_and_keeps_the_rest_for_a_smaller_job() -> None:
    gate = FixedWindowGate(5, 1.0, now=0.0)

    assert start(gate, 0.0, cost=3) is None
    assert start(gate, 0.0, cost=3) == Blocked(1.0)
    assert start(gate, 0.0, cost=2) is None
    assert gate.available(0.0) == 0
    assert gate.available(1.0) == 5


# TC-002 (gate only): the sliding window counts the credits of the last `per` seconds.
def test_sliding_window_frees_each_start_exactly_one_period_later() -> None:
    gate = SlidingWindowGate(2, 1.0)

    assert start(gate, 0.25) is None
    assert start(gate, 0.75) is None
    assert start(gate, 1.0) == Blocked(1.25)
    assert start(gate, 1.249) == Blocked(1.25)
    assert start(gate, 1.25) is None
    assert start(gate, 1.25) == Blocked(1.75)


def test_sliding_window_waits_for_as_many_old_starts_as_the_cost_needs() -> None:
    gate = SlidingWindowGate(5, 10.0)
    commit(gate, 0.0, cost=2)
    commit(gate, 1.0, cost=2)
    commit(gate, 2.0, cost=1)

    assert gate.check(Job(3), 3.0) == Blocked(11.0)
    assert gate.check(Job(2), 3.0) == Blocked(10.0)
    assert gate.available(3.0) == 0
    assert gate.available(10.0) == 2


def test_a_start_after_the_period_was_shortened_leaves_after_the_new_period() -> None:
    gate = SlidingWindowGate(2, 3600.0)
    commit(gate, 0.0)
    gate.update(10.0, limit=2, per=1.0)
    commit(gate, 10.0)

    assert start(gate, 10.5) == Blocked(11.0)
    assert start(gate, 11.0) is None
    # The old start still owes its old period.
    assert start(gate, 12.0) is None
    assert start(gate, 12.5) == Blocked(13.0)


def test_a_clock_that_steps_back_does_not_shorten_the_window() -> None:
    gate = SlidingWindowGate(2, 1.0)
    commit(gate, 10.0)
    commit(gate, 9.5)  # the clock went back half a second

    assert gate.check(Job(), 10.6) == Blocked(11.0)


def test_cancelled_reservations_do_not_stay_in_the_sliding_log() -> None:
    gate = SlidingWindowGate(10, 86_400.0)
    for _ in range(100):
        first, second = commit(gate, 0.0), commit(gate, 0.0)
        gate.cancel(first)
        gate.cancel(second)

    assert len(gate._log) <= 10


def test_live_period_changes_match_an_independent_model() -> None:
    """Old starts keep the longer period, new ones get the current one."""
    for seed in range(300):
        rng = random.Random(seed)
        limit, per = rng.randint(2, 10), rng.choice([0.5, 1.0, 5.0])
        gate = SlidingWindowGate(limit, per)
        now = 0.0
        model: list[tuple[float, float, int]] = []  # start, expiry, cost
        for _ in range(120):
            now += rng.choice([0.0, 0.0, per / 7, per / 3, per])
            if rng.random() < 0.1:
                limit, per = rng.randint(2, 10), rng.choice([0.5, 1.0, 5.0])
                gate.update(now, limit=limit, per=per)
                model = [(a, max(e, a + per), c) for a, e, c in model if e > now + 1e-9]
            cost = rng.randint(1, limit)
            used = sum(c for _, expiry, c in model if expiry > now + 1e-9)
            granted = start(gate, now, cost) is None
            assert granted == (used + cost <= limit), (seed, now)
            if granted:
                model.append((now, now + per, cost))


@pytest.mark.parametrize("gate_class", [FixedWindowGate, SlidingWindowGate])
def test_a_cost_over_the_limit_never_gets_a_time(
    gate_class: type[FixedWindowGate] | type[SlidingWindowGate],
) -> None:
    gate = (
        FixedWindowGate(3, 1.0, now=0.0)
        if gate_class is FixedWindowGate
        else SlidingWindowGate(3, 1.0)
    )

    assert gate.check(Job(4), 0.0) == Blocked(None)
    assert gate.earliest_start(Job(4), [], 0.0) is None
    assert gate.max_cost == 3


def test_check_changes_nothing() -> None:
    gate = SlidingWindowGate(1, 1.0)
    for _ in range(3):
        assert gate.check(Job(), 0.0) is None

    assert gate.available(0.0) == 1


# TC-006 (gate only): release returns nothing to a time limit.
def test_release_gives_no_credit_back() -> None:
    for gate in (FixedWindowGate(1, 1.0, now=0.0), SlidingWindowGate(1, 1.0)):
        job = commit(gate, 0.0)
        gate.release(job)

        assert start(gate, 0.5) == Blocked(1.0)


# TC-014 (gate only): a commit that never launched is given back whole.
def test_cancel_gives_the_credits_back() -> None:
    for gate in (FixedWindowGate(3, 1.0, now=0.0), SlidingWindowGate(3, 1.0)):
        kept = commit(gate, 0.0, cost=1)
        dropped = commit(gate, 0.25, cost=2)
        gate.cancel(dropped)

        assert gate.available(0.5) == 2
        gate.cancel(kept)
        assert gate.available(0.5) == 3


def test_cancel_after_the_window_ended_does_not_enlarge_the_next_one() -> None:
    gate = FixedWindowGate(2, 1.0, now=0.0)
    stale = commit(gate, 0.0, cost=2)
    commit(gate, 1.0, cost=2)
    gate.cancel(stale)

    assert gate.available(1.5) == 0


def test_cancel_after_a_sliding_start_left_the_window_changes_nothing() -> None:
    gate = SlidingWindowGate(2, 1.0)
    stale = commit(gate, 0.0, cost=2)
    commit(gate, 1.0, cost=2)
    gate.cancel(stale)

    assert gate.available(1.5) == 0
    assert gate.available(2.0) == 2


def test_release_and_cancel_of_a_job_the_gate_never_saw_are_harmless() -> None:
    gate = SlidingWindowGate(1, 1.0)
    gate.release(Job())
    gate.cancel(Job())

    assert gate.available(0.0) == 1


# JO-016 (gate only): the estimate is the schedule the pump would follow.
@pytest.mark.parametrize("sliding", [False, True])
def test_earliest_start_follows_the_queue_ahead(sliding: bool) -> None:
    def build() -> FixedWindowGate | SlidingWindowGate:
        return SlidingWindowGate(5, 1.0) if sliding else FixedWindowGate(5, 1.0, now=0.0)

    costs = [3, 4, 1, 5, 2, 2]
    gate = build()
    commit(gate, 0.0, cost=2)
    reference = build()
    commit(reference, 0.0, cost=2)
    *ahead, mine = greedy_starts(reference, costs, now=0.25)

    estimate = gate.earliest_start(Job(mine[1]), [Job(cost) for _, cost in ahead], 0.25)

    assert estimate == mine[0]
    assert gate.available(0.25) == 3  # the projection spent nothing


def test_earliest_start_is_now_when_the_job_fits() -> None:
    gate = SlidingWindowGate(2, 1.0)

    assert gate.earliest_start(Job(), [Job()], 7.5) == 7.5
    assert gate.earliest_start(Job(), [Job(), Job()], 7.5) == 8.5


def test_earliest_start_is_unknown_behind_a_job_that_can_never_start() -> None:
    gate = FixedWindowGate(2, 1.0, now=0.0)

    assert gate.earliest_start(Job(1), [Job(3)], 0.0) is None


def test_no_aligned_window_ever_holds_more_than_the_limit() -> None:
    for seed in range(30):
        rng = random.Random(seed)
        limit, per = rng.randint(1, 20), rng.choice([0.1, 0.3, 1.0, 7.0])
        gate = FixedWindowGate(limit, per, now=0.0)
        spent: dict[int, int] = {}
        now = 0.0
        for _ in range(200):
            now += rng.choice([0.0, per / 7, per / 2, per, 2 * per])
            cost = rng.randint(1, limit)
            if start(gate, now, cost) is None:
                window = (round(now * 1e9) + 1) // round(per * 1e9)
                spent[window] = spent.get(window, 0) + cost
        assert max(spent.values()) <= limit, seed


def test_no_moving_window_ever_holds_more_than_the_limit() -> None:
    for seed in range(30):
        rng = random.Random(seed)
        limit, per = rng.randint(1, 20), rng.choice([0.1, 0.3, 1.0, 7.0])
        gate = SlidingWindowGate(limit, per)
        costs = [rng.randint(1, limit) for _ in range(100)]
        now, starts = 0.0, []
        for cost in costs:
            now += rng.choice([0.0, 0.0, per / 7, per / 3])
            [(now, _)] = greedy_starts(gate, [cost], now)
            starts.append((now, cost))
        for at, _ in starts:
            inside = sum(cost for other, cost in starts if at - per + 2e-9 < other <= at)
            assert inside <= limit, seed
