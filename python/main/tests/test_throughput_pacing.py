"""Minimum start spacing and smooth pacing at gate level."""

from _throughput_helpers import Job, commit, greedy_starts, start

from limitful._throughput import Blocked, PacingGate


# TC-011 (gate only): the configured spacing alone delays the next start.
def test_spacing_delays_the_next_start() -> None:
    gate = PacingGate(spacing=0.5, smooth=None)

    assert start(gate, 1.0) is None
    assert start(gate, 1.25) == Blocked(1.5)
    assert start(gate, 1.499) == Blocked(1.5)
    assert start(gate, 1.5) is None


def test_smooth_pacing_advances_by_the_cost_of_the_start() -> None:
    gate = PacingGate(spacing=None, smooth=(10, 1.0))

    assert start(gate, 0.0, cost=5) is None
    assert start(gate, 0.0) == Blocked(0.5)
    assert start(gate, 0.5) is None
    assert start(gate, 0.5) == Blocked(0.6)


def test_a_late_start_is_the_new_baseline_so_missed_ticks_are_not_replayed() -> None:
    gate = PacingGate(spacing=None, smooth=(10, 1.0))
    commit(gate, 0.0)

    assert start(gate, 5.0) is None
    assert start(gate, 5.0) == Blocked(5.1)


def test_the_stricter_of_spacing_and_smoothing_wins() -> None:
    gate = PacingGate(spacing=0.25, smooth=(10, 1.0))

    commit(gate, 0.0, cost=1)
    assert start(gate, 0.1) == Blocked(0.25)
    commit(gate, 0.25, cost=5)
    assert start(gate, 0.5) == Blocked(0.75)


def test_pacing_sets_no_ceiling_on_cost() -> None:
    gate = PacingGate(spacing=1.0, smooth=(1, 1.0))

    assert gate.max_cost is None


def test_release_keeps_the_pacing_debt_and_cancel_returns_it() -> None:
    gate = PacingGate(spacing=1.0, smooth=None)
    gate.release(commit(gate, 0.0))
    assert start(gate, 0.5) == Blocked(1.0)

    second = commit(gate, 1.0)
    gate.cancel(second)

    assert start(gate, 1.0) is None


def test_cancel_of_an_older_reservation_waits_for_the_newer_ones() -> None:
    gate = PacingGate(spacing=1.0, smooth=None)
    first = commit(gate, 0.0)
    second = commit(gate, 1.0)
    gate.cancel(first)
    assert start(gate, 1.5) == Blocked(2.0)

    gate.cancel(second)

    assert start(gate, 0.0) is None


def test_earliest_start_adds_up_the_queue_ahead() -> None:
    gate = PacingGate(spacing=0.2, smooth=(10, 1.0))
    commit(gate, 0.0)
    reference = PacingGate(spacing=0.2, smooth=(10, 1.0))
    commit(reference, 0.0)
    *ahead, mine = greedy_starts(reference, [1, 5, 1, 1], now=0.05)

    estimate = gate.earliest_start(Job(mine[1]), [Job(cost) for _, cost in ahead], 0.05)

    assert estimate == mine[0]
    assert start(gate, 0.1) == Blocked(0.2)
