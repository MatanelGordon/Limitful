"""The effective limit: a lower allowance under the configured ceiling, set at run time."""

import math
import random
from fractions import Fraction

import pytest
from _throughput_helpers import Job, commit, start

from limitful import FixedWindow, ManualQuota, SlidingWindow, TokenBucket
from limitful._options import Strategy
from limitful._throughput import Blocked, ThroughputGate, build_gate

CEILING = 100
STRATEGIES: list[Strategy] = [FixedWindow(), SlidingWindow(), TokenBucket(capacity=CEILING)]


def gate_of(strategy: Strategy, limit: int = CEILING, per: float = 1.0) -> ThroughputGate:
    return build_gate(limit, per, strategy=strategy, now=0.0)


def test_a_reduction_applies_inside_the_current_fixed_window() -> None:
    gate = gate_of(FixedWindow())
    commit(gate, 0.1, cost=30)

    gate.set_effective_limit(0.1, 10)

    assert gate.available_credits(0.1) == 0
    assert start(gate, 0.2) == Blocked(1.0)
    assert start(gate, 1.0, cost=10) is None
    assert start(gate, 1.0) == Blocked(2.0)


def test_a_raise_applies_at_once_up_to_the_ceiling() -> None:
    gate = gate_of(SlidingWindow())
    gate.set_effective_limit(0.0, 10)
    commit(gate, 0.0, cost=10)
    assert start(gate, 0.0) == Blocked(1.0)

    gate.set_effective_limit(0.0, CEILING)

    assert start(gate, 0.0, cost=90) is None
    assert start(gate, 0.0) == Blocked(1.0)


@pytest.mark.parametrize("bad", [0, -1, CEILING + 1])
def test_the_effective_limit_stays_between_one_and_the_ceiling(bad: int) -> None:
    gate = gate_of(SlidingWindow())

    with pytest.raises(ValueError, match="effective limit"):
        gate.set_effective_limit(0.0, bad)
    assert gate.reading(0.0).effective_limit == CEILING


@pytest.mark.parametrize("strategy", STRATEGIES)
def test_it_changes_neither_the_ceiling_nor_what_can_be_submitted(strategy: Strategy) -> None:
    gate = build_gate(
        CEILING,
        1.0,
        strategy=strategy,
        now=0.0,
        quota=ManualQuota(capacity=500, initial_credits=400),
    )

    gate.set_effective_limit(0.0, 10)

    assert (gate.limit, gate.max_cost, gate.refusal(CEILING)) == (CEILING, CEILING, None)
    reading = gate.reading(0.0)
    assert (reading.limit, reading.effective_limit) == (CEILING, 10)
    snapshot = gate.quota_snapshot(0.0)
    assert snapshot is not None and (snapshot.balance, snapshot.capacity) == (400, 500)


@pytest.mark.parametrize("strategy", [FixedWindow(), SlidingWindow()])
def test_a_job_above_the_effective_limit_starts_in_an_empty_window(strategy: Strategy) -> None:
    gate = gate_of(strategy)
    gate.set_effective_limit(0.0, 10)
    commit(gate, 0.0)

    assert start(gate, 0.5, cost=50) == Blocked(1.0)
    assert start(gate, 1.0, cost=50) is None
    assert start(gate, 1.5) == Blocked(2.0)


def test_the_bucket_keeps_its_tokens_and_refills_at_the_effective_rate() -> None:
    gate = gate_of(TokenBucket(capacity=20), limit=10)

    gate.set_effective_limit(0.0, 5)

    assert gate.available_credits(0.0) == 20
    commit(gate, 0.0, cost=20)
    assert start(gate, 0.0, cost=7) == Blocked(1.4)


def test_the_smooth_gap_follows_the_effective_limit() -> None:
    gate = build_gate(10, 1.0, strategy=SlidingWindow(), now=0.0, smooth=True)
    gate.set_effective_limit(0.0, 5)
    commit(gate, 0.0)

    assert start(gate, 0.1) == Blocked(0.2)


def test_repeating_the_same_effective_limit_does_not_lose_a_refund() -> None:
    gate = gate_of(TokenBucket(capacity=10), limit=10)
    gate.set_effective_limit(0.0, 5)
    job = commit(gate, 0.0, cost=10)

    gate.set_effective_limit(0.0, 5)
    gate.cancel(job)

    assert gate.available_credits(0.0) == 10


@pytest.mark.parametrize("strategy", STRATEGIES)
def test_update_resets_the_effective_limit_only_when_it_exceeds_the_new_ceiling(
    strategy: Strategy,
) -> None:
    gate = gate_of(strategy, limit=10)
    gate.set_effective_limit(0.0, 8)

    def updated(limit: int) -> int:
        gate.update(0.0, limit=limit, largest_queued_cost=0)
        return gate.reading(0.0).effective_limit

    assert [updated(20), updated(5), updated(20)] == [8, 5, 5]


def test_without_an_effective_limit_the_allowance_follows_the_limit() -> None:
    gate = gate_of(SlidingWindow(), limit=10)

    gate.update(0.0, limit=20, largest_queued_cost=0)

    assert gate.reading(0.0).effective_limit == 20
    assert start(gate, 0.0, cost=20) is None


@pytest.mark.parametrize("new", [FixedWindow(), SlidingWindow(), TokenBucket(capacity=CEILING)])
@pytest.mark.parametrize("old", [FixedWindow(), SlidingWindow()])
def test_a_strategy_switch_keeps_the_effective_limit(old: Strategy, new: Strategy) -> None:
    gate = gate_of(old)
    gate.set_effective_limit(0.0, 10)
    commit(gate, 0.0, cost=50)  # above the effective limit, into an empty window

    gate.update(0.5, strategy=new, largest_queued_cost=0)

    assert gate.reading(0.5).effective_limit == 10
    assert gate.available_credits(0.5) == 0
    assert gate.limit == CEILING


# A bucket keeps no start log, so what it spent must be charged against the limit:
# charged against the effective one, a restore would hand the spent burst out again.
@pytest.mark.parametrize("new", [FixedWindow(), SlidingWindow()])
@pytest.mark.parametrize("spent", [0, 60, 95, CEILING])
def test_leaving_a_bucket_while_lowered_does_not_reissue_what_it_spent(
    new: Strategy, spent: int
) -> None:
    gate = gate_of(TokenBucket(capacity=CEILING))
    if spent:
        commit(gate, 0.0, cost=spent)
    gate.set_effective_limit(0.0, 10)

    gate.update(0.0, strategy=new, largest_queued_cost=0)

    assert gate.available_credits(0.0) == max(0, 10 - spent)
    gate.set_effective_limit(0.0, CEILING)
    assert gate.available_credits(0.0) == CEILING - spent


@pytest.mark.parametrize("seed", range(60))
def test_window_strategies_match_an_oracle_while_the_effective_limit_moves(seed: int) -> None:
    """A job fits under the effective limit, or else only into an empty window.

    Times are eighths of a second, exact in floating point.
    """
    rng = random.Random(seed)
    limit = rng.randint(1, 20)
    sliding = seed % 2 == 0
    gate = gate_of(SlidingWindow() if sliding else FixedWindow(), limit=limit)
    now, allowance = 0.0, limit
    history: list[tuple[float, int]] = []
    for _ in range(300):
        now += rng.choice([0.0, 0.0, 0.125, 0.25, 0.875, 1.0, 2.5])
        if rng.random() < 0.15:
            allowance = rng.randint(1, limit)
            gate.set_effective_limit(now, allowance)
        opened = now - 1.0 if sliding else math.floor(now) - 0.125
        used = sum(cost for when, cost in history if when > opened)
        assert gate.available_credits(now) == max(0, allowance - used), (seed, now)
        cost = rng.randint(1, limit)
        blocked = start(gate, now, cost)
        fits = used + cost <= allowance or used == 0
        assert (blocked is None) == fits, (seed, now, cost, used, allowance)
        if blocked is None:
            history.append((now, cost))
        else:
            assert blocked.until is not None and blocked.until > now


@pytest.mark.parametrize("seed", range(40))
def test_the_bucket_matches_an_oracle_while_the_effective_limit_moves(seed: int) -> None:
    rng = random.Random(seed)
    limit, capacity = rng.randint(1, 20), rng.randint(1, 30)
    gate = gate_of(TokenBucket(capacity=capacity), limit=limit)
    now, allowance, tokens = 0.0, limit, Fraction(capacity)
    for _ in range(300):
        step = rng.choice([0.0, 0.0, 0.125, 0.25, 0.875, 1.0, 2.5])
        now += step
        tokens = min(Fraction(capacity), tokens + Fraction(step) * allowance)
        if rng.random() < 0.15:
            allowance = rng.randint(1, limit)
            gate.set_effective_limit(now, allowance)
        assert gate.available_credits(now) == math.floor(tokens), (seed, now)
        cost = rng.randint(1, capacity)
        job = Job(cost)
        blocked = gate.check(job, now)
        assert (blocked is None) == (cost <= tokens), (seed, now, cost, allowance)
        if blocked is None:
            gate.commit(job, now)
            tokens -= cost
        else:
            assert blocked.until is not None and blocked.until > now
