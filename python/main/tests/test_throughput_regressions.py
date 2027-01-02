"""Regressions found in the review of the throughput gates, and rules it found untested."""

import pytest
from _throughput_helpers import Job, commit, start

from limitful import FixedWindow, ManualQuota, SlidingWindow, TokenBucket
from limitful._throughput import Blocked, PacingGate, SlidingWindowGate, build_gate


def test_a_start_after_the_period_was_shortened_leaves_after_the_new_period() -> None:
    gate = build_gate(2, 3600.0, strategy=SlidingWindow(), now=0.0)
    commit(gate, 0.0)
    gate.update(10.0, per=1.0, largest_queued_cost=0)
    commit(gate, 10.0)

    assert start(gate, 10.5) == Blocked(11.0)
    assert start(gate, 11.0) is None


def test_a_manual_quota_gets_a_cancelled_reservation_back_after_an_adjustment() -> None:
    quota = ManualQuota(capacity=100, initial_credits=10)
    gate = build_gate(100, 1.0, strategy=SlidingWindow(), now=0.0, quota=quota)
    job = commit(gate, 0.0, cost=10)
    gate.adjust_quota(1, now=0.0)
    gate.cancel(job)

    snapshot = gate.quota_snapshot(0.0)
    assert snapshot is not None and snapshot.balance == 11


def test_cancelled_reservations_do_not_stay_in_the_sliding_log() -> None:
    gate = SlidingWindowGate(10, 86_400.0)
    for _ in range(100):
        first, second = commit(gate, 0.0), commit(gate, 0.0)
        gate.cancel(first)
        gate.cancel(second)

    assert len(gate._log) <= 10


def test_switching_to_a_sliding_window_counts_the_last_period() -> None:
    gate = build_gate(10, 1.0, strategy=FixedWindow(), now=0.0)
    commit(gate, 0.9, cost=10)
    gate.update(1.0, strategy=SlidingWindow(), largest_queued_cost=0)

    assert start(gate, 1.0) is not None


def test_new_initial_tokens_on_a_live_bucket_are_refused_not_ignored() -> None:
    gate = build_gate(1, 1.0, strategy=TokenBucket(capacity=5), now=0.0)

    with pytest.raises(ValueError, match="initial_tokens"):
        gate.update(0.0, strategy=TokenBucket(capacity=5, initial_tokens=0), largest_queued_cost=0)


def test_a_staged_fixed_limit_decides_the_cost_ceiling_at_once() -> None:
    gate = build_gate(2, 1.0, strategy=FixedWindow(), now=0.0)
    gate.update(0.0, limit=5, largest_queued_cost=0)
    assert gate.refusal(5) is None
    gate.update(0.0, limit=1, largest_queued_cost=0)
    assert gate.refusal(2) is not None


def test_a_smooth_gap_rounds_up() -> None:
    gate = PacingGate(spacing=None, smooth=(3, 1.0))
    commit(gate, 0.0)
    assert gate.check(Job(), 0.1) == Blocked(0.333333334)


def test_a_clock_that_steps_back_does_not_shorten_the_window() -> None:
    gate = SlidingWindowGate(2, 1.0)
    commit(gate, 10.0)
    commit(gate, 9.5)  # the clock went back half a second

    assert gate.check(Job(), 10.6) == Blocked(11.0)
