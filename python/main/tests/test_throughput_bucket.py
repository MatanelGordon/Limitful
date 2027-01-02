"""The token bucket at gate level."""

import math
import random
from fractions import Fraction

from _throughput_helpers import Job, commit, greedy_starts, start

from limitful._throughput import Blocked, TokenBucketGate


# TC-003 (gate only): the bucket starts full, spends tokens and refills at limit/per.
def test_a_full_bucket_bursts_to_capacity_then_refills_at_the_rate() -> None:
    gate = TokenBucketGate(10, 1.0, capacity=3, initial_tokens=None, now=0.0)

    for _ in range(3):
        assert start(gate, 0.0) is None
    assert start(gate, 0.0) == Blocked(0.1)
    assert start(gate, 0.099) == Blocked(0.1)
    assert start(gate, 0.1) is None
    assert start(gate, 0.1) == Blocked(0.2)


def test_the_bucket_never_holds_more_than_its_capacity() -> None:
    gate = TokenBucketGate(10, 1.0, capacity=3, initial_tokens=None, now=0.0)

    assert gate.available(100.0) == 3
    commit(gate, 100.0, cost=3)
    assert gate.available(100.25) == 2
    assert gate.available(500.0) == 3


def test_initial_tokens_are_refilled_from_activation() -> None:
    gate = TokenBucketGate(1, 2.0, capacity=5, initial_tokens=0, now=4.0)

    assert gate.available(4.0) == 0
    assert start(gate, 4.0) == Blocked(6.0)
    assert gate.available(8.0) == 2
    assert gate.check(Job(3), 8.0) == Blocked(10.0)


def test_a_rate_that_does_not_divide_evenly_rounds_the_wait_up() -> None:
    gate = TokenBucketGate(3, 1.0, capacity=1, initial_tokens=None, now=0.0)
    commit(gate, 0.0)

    assert start(gate, 0.333333332) == Blocked(0.333333334)
    assert start(gate, 0.333333334) is None


def test_a_cost_over_the_capacity_never_gets_a_time() -> None:
    gate = TokenBucketGate(100, 1.0, capacity=5, initial_tokens=None, now=0.0)

    assert gate.max_cost == 5
    assert gate.check(Job(6), 0.0) == Blocked(None)
    assert gate.earliest_start(Job(6), [], 0.0) is None


def test_release_gives_no_token_back() -> None:
    gate = TokenBucketGate(1, 1.0, capacity=1, initial_tokens=None, now=0.0)
    gate.release(commit(gate, 0.0))

    assert start(gate, 0.5) == Blocked(1.0)


def test_cancel_gives_the_tokens_back_newest_or_oldest_first() -> None:
    for newest_first in (True, False):
        gate = TokenBucketGate(1, 1.0, capacity=5, initial_tokens=None, now=0.0)
        first, second = commit(gate, 0.0, cost=2), commit(gate, 0.0, cost=3)
        for job in (second, first) if newest_first else (first, second):
            gate.cancel(job)

        assert gate.available(0.0) == 5, newest_first


def test_cancel_never_returns_what_the_refill_has_already_replaced() -> None:
    gate = TokenBucketGate(1, 1.0, capacity=5, initial_tokens=None, now=0.0)
    older = commit(gate, 0.0, cost=5)
    gate.release(commit(gate, 100.0, cost=4))  # the bucket was full again by then
    gate.cancel(older)

    assert gate.available(100.0) == 1


def test_earliest_start_follows_the_queue_ahead() -> None:
    def build() -> TokenBucketGate:
        return TokenBucketGate(7, 1.0, capacity=5, initial_tokens=2, now=0.0)

    costs = [3, 4, 1, 5, 2]
    *ahead, mine = greedy_starts(build(), costs, now=0.5)
    gate = build()

    estimate = gate.earliest_start(Job(mine[1]), [Job(cost) for _, cost in ahead], 0.5)

    assert estimate == mine[0]
    assert gate.available(0.5) == 5


def test_the_bucket_matches_a_model_kept_in_exact_fractions() -> None:
    """Periods and steps are exact binary fractions; the model never rounds."""
    for seed in range(60):
        rng = random.Random(seed)
        limit, capacity = rng.randint(1, 20), rng.randint(1, 20)
        per = rng.choice([0.25, 1.0, 8.0])
        gate = TokenBucketGate(limit, per, capacity=capacity, initial_tokens=None, now=0.0)
        rate = Fraction(limit) / Fraction(per)
        now, tokens = 0.0, Fraction(capacity)
        for _ in range(200):
            step = rng.choice([0.0, per / 8, per / 2, per, 3 * per])
            now += step
            tokens = min(Fraction(capacity), tokens + Fraction(step) * rate)
            assert gate.available(now) == math.floor(tokens), (seed, now)
            cost = rng.randint(1, capacity)
            blocked = start(gate, now, cost)
            if cost <= tokens:
                assert blocked is None, (seed, now)
                tokens -= cost
            else:
                ready = Fraction(now) + (cost - tokens) / rate
                assert blocked is not None and blocked.until is not None, (seed, now)
                late = Fraction(blocked.until) - ready  # a float cannot hold every ns
                assert Fraction(-1, 10**12) < late < Fraction(2, 10**9), (seed, now)
