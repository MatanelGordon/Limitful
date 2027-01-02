"""The stored allowance: manual, refill and reset quotas."""

from datetime import timedelta

import pytest
from _throughput_helpers import Job, commit, greedy_starts, start

from limitful import ManualQuota, RefillQuota, ResetQuota
from limitful._throughput import Blocked, QuotaGate, QuotaSnapshot


def test_a_manual_quota_changes_only_when_adjusted() -> None:
    gate = QuotaGate(ManualQuota(capacity=5, initial_credits=2), now=0.0)

    assert start(gate, 0.0, cost=2) is None
    assert start(gate, 1e6) == Blocked(None)
    assert gate.earliest_start(Job(), [], 1e6) is None
    assert gate.adjust(3, now=1e6) == 3
    assert start(gate, 1e6, cost=3) is None
    assert gate.snapshot(1e6) == QuotaSnapshot(balance=0, capacity=5, next_boundary_in=None)


def test_adjust_is_capped_at_capacity_and_clamped_at_zero() -> None:
    gate = QuotaGate(ManualQuota(capacity=5, initial_credits=2), now=0.0)

    assert gate.adjust(100, now=0.0) == 5
    assert gate.adjust(-2, now=0.0) == 3
    assert gate.adjust(-100, now=0.0) == 0
    assert gate.adjust(0, now=0.0) == 0


@pytest.mark.parametrize("delta", [1.5, "1", None, True])
def test_adjust_refuses_a_delta_that_is_not_an_int(delta: object) -> None:
    gate = QuotaGate(ManualQuota(capacity=5, initial_credits=2), now=0.0)

    with pytest.raises(TypeError, match="delta"):
        gate.adjust(delta, now=0.0)  # type: ignore[arg-type]  # the point of the test

    assert gate.snapshot(0.0).balance == 2


# TC-012 (gate only): refill adds its amount at each elapsed interval and stops at capacity.
def test_refill_adds_per_elapsed_interval_and_never_passes_capacity() -> None:
    gate = QuotaGate(RefillQuota(capacity=10, initial_credits=1, credits=3, every=2.0), now=1.0)

    assert gate.snapshot(1.0) == QuotaSnapshot(balance=1, capacity=10, next_boundary_in=2.0)
    assert gate.snapshot(2.999).balance == 1
    assert gate.snapshot(3.0).balance == 4
    assert gate.snapshot(7.5) == QuotaSnapshot(balance=10, capacity=10, next_boundary_in=1.5)
    assert gate.snapshot(1000.0).balance == 10


def test_refill_wakes_at_the_boundary_that_brings_enough() -> None:
    gate = QuotaGate(RefillQuota(capacity=10, initial_credits=0, credits=3, every=2.0), now=0.0)

    assert gate.check(Job(7), 0.0) == Blocked(6.0)
    assert start(gate, 5.999, cost=7) == Blocked(6.0)
    assert start(gate, 6.0, cost=7) is None
    assert gate.snapshot(6.0).balance == 2


# TC-013 (gate only): reset replaces the balance at its boundary and discards what was left.
def test_reset_replaces_the_balance_at_each_boundary() -> None:
    gate = QuotaGate(ResetQuota(capacity=10, credits=4, every=timedelta(seconds=60)), now=0.0)

    assert gate.snapshot(0.0) == QuotaSnapshot(balance=4, capacity=10, next_boundary_in=60.0)
    commit(gate, 0.0, cost=1)
    assert gate.snapshot(59.999).balance == 3
    assert gate.snapshot(60.0).balance == 4
    assert gate.adjust(6, now=60.0) == 10
    assert gate.snapshot(120.0).balance == 4  # the unused ten are discarded


def test_reset_blocks_until_the_boundary() -> None:
    gate = QuotaGate(ResetQuota(capacity=2, credits=2, every=60.0), now=0.0)
    commit(gate, 10.0, cost=2)

    assert start(gate, 59.999) == Blocked(60.0)
    assert start(gate, 60.0) is None


def test_a_cost_above_what_a_reset_brings_waits_for_an_adjustment() -> None:
    gate = QuotaGate(ResetQuota(capacity=10, credits=4, every=60.0), now=0.0)

    assert gate.max_cost == 4  # refused at submission: a reset never brings more
    assert gate.check(Job(5), 0.0) == Blocked(None)
    assert gate.earliest_start(Job(5), [], 0.0) is None
    gate.adjust(1, now=0.0)
    assert start(gate, 0.0, cost=5) is None


# TC-008 (gate only): a cost above the capacity can never start.
def test_a_cost_over_the_capacity_never_gets_a_time() -> None:
    gate = QuotaGate(RefillQuota(capacity=5, initial_credits=5, credits=1, every=1.0), now=0.0)

    assert gate.max_cost == 5
    assert gate.check(Job(6), 0.0) == Blocked(None)
    assert gate.earliest_start(Job(6), [], 0.0) is None


def test_release_gives_nothing_back_and_cancel_does() -> None:
    gate = QuotaGate(ManualQuota(capacity=5, initial_credits=5), now=0.0)
    gate.release(commit(gate, 0.0, cost=2))
    assert gate.snapshot(0.0).balance == 3

    gate.cancel(commit(gate, 0.0, cost=2))

    assert gate.snapshot(0.0).balance == 3


def test_cancel_after_a_boundary_has_been_spent_from_returns_nothing() -> None:
    gate = QuotaGate(ResetQuota(capacity=5, credits=5, every=1.0), now=0.0)
    stale = commit(gate, 0.0, cost=2)
    commit(gate, 1.0, cost=1)
    gate.cancel(stale)

    assert gate.snapshot(1.0).balance == 4


def test_cancel_before_the_boundary_was_applied_is_as_if_never_spent() -> None:
    gate = QuotaGate(RefillQuota(capacity=5, initial_credits=2, credits=2, every=1.0), now=0.0)
    gate.cancel(commit(gate, 0.0, cost=2))

    assert gate.snapshot(1.0).balance == 4


def test_cancel_after_an_adjustment_returns_nothing() -> None:
    gate = QuotaGate(ManualQuota(capacity=5, initial_credits=5), now=0.0)
    job = commit(gate, 0.0, cost=2)
    gate.adjust(10, now=0.0)
    commit(gate, 0.0, cost=5)
    gate.cancel(job)

    assert gate.snapshot(0.0).balance == 0


@pytest.mark.parametrize("delta", [0, 1, -3])
def test_an_unclamped_adjustment_keeps_a_cancelled_reservation_refundable(delta: int) -> None:
    gate = QuotaGate(ManualQuota(capacity=100, initial_credits=20), now=0.0)
    job = commit(gate, 0.0, cost=10)
    gate.adjust(delta, now=0.0)

    gate.cancel(job)

    assert gate.snapshot(0.0).balance == 20 + delta


def test_a_refund_never_exceeds_what_never_spending_would_have_left() -> None:
    gate = QuotaGate(ManualQuota(capacity=10, initial_credits=10), now=0.0)
    first = commit(gate, 0.0, cost=5)
    gate.adjust(5, now=0.0)  # without the first spend this would have hit the capacity
    commit(gate, 0.0, cost=4)

    gate.cancel(first)

    assert gate.snapshot(0.0).balance == 6


@pytest.mark.parametrize(
    "quota",
    [
        RefillQuota(capacity=6, initial_credits=1, credits=4, every=1.0),
        ResetQuota(capacity=6, credits=4, every=1.0),
    ],
)
def test_earliest_start_follows_the_queue_ahead(quota: RefillQuota | ResetQuota) -> None:
    *ahead, mine = greedy_starts(QuotaGate(quota, now=0.0), [1, 3, 4, 2, 4], now=0.5)
    gate = QuotaGate(quota, now=0.0)

    estimate = gate.earliest_start(Job(mine[1]), [Job(cost) for _, cost in ahead], 0.5)

    assert estimate == mine[0]
