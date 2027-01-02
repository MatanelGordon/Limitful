"""The one gate a controller uses: factory, joint estimate, snapshot, live update."""

import math
import random
from collections.abc import Callable
from datetime import timedelta
from typing import Any

import pytest
from _throughput_helpers import Job, commit, greedy_starts, start

from limitful import (
    FixedWindow,
    ManualQuota,
    RefillQuota,
    ResetQuota,
    SlidingWindow,
    TokenBucket,
)
from limitful._options import Strategy
from limitful._throughput import Blocked, QuotaSnapshot, ThroughputGate, _base, build_gate

STRATEGIES: list[Strategy] = [FixedWindow(), SlidingWindow(), TokenBucket(capacity=4)]


def gate_of(strategy: Strategy, limit: int = 4, per: float = 1.0, **options: Any) -> ThroughputGate:
    return build_gate(limit, per, strategy=strategy, now=0.0, **options)


# TC-001 (gate only): each shipped strategy can be selected.
# TC-002 (gate only): each shipped strategy can be selected.
# TC-003 (gate only): each shipped strategy can be selected.
@pytest.mark.parametrize("strategy", STRATEGIES)
def test_each_shipped_strategy_builds_its_own_gate(strategy: Strategy) -> None:
    gate = gate_of(strategy)

    assert gate.strategy == strategy
    assert (gate.limit, gate.per, gate.max_cost) == (4, 1.0, 4)
    for _ in range(4):
        assert start(gate, 0.0) is None
    assert start(gate, 0.0) is not None


# TC-004 (gate only): the factory has no default strategy.
def test_the_strategy_is_required() -> None:
    with pytest.raises(TypeError, match="strategy"):
        build_gate(1, 1.0, now=0.0)  # type: ignore[call-arg]  # the point of the test


@pytest.mark.parametrize(
    ("build", "error", "message"),
    [
        (lambda: build_gate(0, 1.0, strategy=FixedWindow(), now=0.0), ValueError, "limit"),
        (lambda: build_gate(1.5, 1.0, strategy=FixedWindow(), now=0.0), TypeError, "limit"),  # type: ignore[arg-type]
        (lambda: build_gate(1, 0, strategy=FixedWindow(), now=0.0), ValueError, "per"),
        (lambda: build_gate(1, float("inf"), strategy=FixedWindow(), now=0.0), ValueError, "per"),
        (lambda: build_gate(1, 1e-12, strategy=FixedWindow(), now=0.0), ValueError, "per"),
        (lambda: build_gate(1, 1.0, strategy=SlidingWindow, now=0.0), TypeError, "SlidingWindow"),  # type: ignore[arg-type]
        (lambda: build_gate(1, 1.0, strategy=None, now=0.0), TypeError, "strategy"),  # type: ignore[arg-type]
        (
            lambda: build_gate(1, 1.0, strategy=FixedWindow(), smooth=1, now=0.0),  # type: ignore[arg-type]
            TypeError,
            "smooth",
        ),
        (
            lambda: build_gate(1, 1.0, strategy=FixedWindow(), minimum_start_spacing=0.0, now=0.0),
            ValueError,
            "minimum_start_spacing",
        ),
        (
            lambda: build_gate(1, 1.0, strategy=FixedWindow(), quota=5, now=0.0),  # type: ignore[arg-type]
            TypeError,
            "quota",
        ),
    ],
)
def test_invalid_configuration_fails_at_construction(
    build: Callable[[], object], error: type[Exception], message: str
) -> None:
    with pytest.raises(error, match=message):
        build()


def test_very_long_periods_are_accepted() -> None:
    gate = build_gate(1, timedelta(days=365), strategy=FixedWindow(), now=0.0)
    commit(gate, 0.0)

    assert start(gate, 1.0) == Blocked(365 * 86_400.0)
    assert build_gate(1, 1e300, strategy=SlidingWindow(), now=0.0).per == 1e300


# TC-007 (gate only): an unsupported cost has an actionable reason.
# TC-008 (gate only): the quota capacity bounds the cost.
@pytest.mark.parametrize(
    ("strategy", "quota", "ceiling", "named"),
    [
        (FixedWindow(), None, 4, "limit"),
        (SlidingWindow(), None, 4, "limit"),
        (TokenBucket(capacity=9), None, 9, "TokenBucket"),
        (TokenBucket(capacity=9), ManualQuota(capacity=3, initial_credits=0), 3, "quota"),
        (SlidingWindow(), ResetQuota(capacity=30, credits=30, every=1.0), 4, "limit"),
    ],
)
def test_a_cost_that_can_never_start_is_named(
    strategy: Strategy, quota: ManualQuota | ResetQuota | None, ceiling: int, named: str
) -> None:
    gate = gate_of(strategy, quota=quota)

    assert gate.max_cost == ceiling
    assert gate.refusal(ceiling) is None
    reason = gate.refusal(ceiling + 1)
    assert reason is not None and named in reason and str(ceiling) in reason
    assert gate.check(Job(ceiling + 1), 0.0) == Blocked(None)


# The quota is a second balance beside the pace.
def test_the_pace_and_the_quota_keep_separate_balances() -> None:
    gate = gate_of(SlidingWindow(), limit=10, quota=ResetQuota(capacity=2, credits=2, every=60.0))
    commit(gate, 0.0)
    commit(gate, 0.0)

    assert gate.available_credits(0.0) == 8
    assert gate.quota_snapshot(0.0) == QuotaSnapshot(balance=0, capacity=2, next_boundary_in=60.0)
    assert start(gate, 59.999) == Blocked(60.0)
    assert start(gate, 60.0) is None


def test_the_stricter_gate_wins_and_names_the_later_time() -> None:
    gate = gate_of(
        FixedWindow(),
        limit=1,
        per=1.0,
        minimum_start_spacing=3.0,
        quota=RefillQuota(capacity=5, initial_credits=1, credits=1, every=2.0),
    )
    commit(gate, 0.0)

    assert start(gate, 0.5) == Blocked(3.0)


def test_cancel_gives_back_to_every_part() -> None:
    gate = gate_of(
        TokenBucket(capacity=4),
        smooth=True,
        quota=ManualQuota(capacity=5, initial_credits=5),
    )
    gate.cancel(commit(gate, 0.0, cost=4))

    assert gate.available_credits(0.0) == 4
    assert gate.quota_snapshot(0.0) == QuotaSnapshot(balance=5, capacity=5, next_boundary_in=None)
    assert start(gate, 0.0, cost=4) is None


def test_without_a_quota_there_is_none_to_read_or_adjust() -> None:
    gate = gate_of(FixedWindow())

    assert gate.quota_snapshot(0.0) is None
    with pytest.raises(ValueError, match="quota"):
        gate.adjust_quota(1, now=0.0)


def test_adjust_quota_returns_the_new_balance() -> None:
    gate = gate_of(FixedWindow(), quota=ManualQuota(capacity=5, initial_credits=0))

    assert start(gate, 0.0) == Blocked(None)
    assert gate.adjust_quota(2, now=0.0) == 2
    assert start(gate, 0.0) is None


def test_the_reading_says_when_a_job_could_start() -> None:
    gate = gate_of(FixedWindow(), limit=2)

    assert gate.next_eligible_in(0.25) == 0.0
    commit(gate, 0.25, cost=2)
    assert gate.next_eligible_in(0.25) == 0.75
    assert gate.next_eligible_in(0.25, cost=3) is None
    empty = gate_of(FixedWindow(), quota=ManualQuota(capacity=1, initial_credits=0))
    assert empty.next_eligible_in(0.0) is None


# JO-016 (gate only): the estimate matches the schedule, every limit together.
@pytest.mark.parametrize("strategy", STRATEGIES)
@pytest.mark.parametrize("smooth", [False, True])
def test_earliest_start_is_the_joint_schedule(strategy: Strategy, smooth: bool) -> None:
    def build() -> ThroughputGate:
        return gate_of(
            strategy,
            smooth=smooth,
            minimum_start_spacing=0.07,
            quota=RefillQuota(capacity=6, initial_credits=3, credits=3, every=0.9),
        )

    costs = [2, 4, 1, 3, 4, 1, 2]
    reference = build()
    commit(reference, 0.0)
    *ahead, mine = greedy_starts(reference, costs, now=0.1)
    gate = build()
    commit(gate, 0.0)
    before = (gate.available_credits(0.1), gate.quota_snapshot(0.1))

    estimate = gate.earliest_start(Job(mine[1]), [Job(cost) for _, cost in ahead], 0.1)

    assert estimate == mine[0]
    assert (gate.available_credits(0.1), gate.quota_snapshot(0.1)) == before


def test_update_of_a_fixed_window_waits_for_the_next_boundary() -> None:
    gate = gate_of(FixedWindow(), limit=2, per=1.0)
    commit(gate, 0.25, cost=2)

    gate.update(0.5, limit=5, per=2.0, largest_queued_cost=0)

    assert (gate.limit, gate.per) == (5, 2.0)
    assert gate.available_credits(0.5) == 0
    assert start(gate, 0.75) == Blocked(1.0)
    assert gate.available_credits(1.0) == 5
    commit(gate, 1.0, cost=5)
    assert start(gate, 2.5) == Blocked(3.0)  # the new windows are aligned to the boundary
    assert start(gate, 3.0) is None


def test_a_lower_fixed_limit_does_not_rewrite_the_active_window() -> None:
    gate = gate_of(FixedWindow(), limit=4)
    commit(gate, 0.0)

    gate.update(0.0, limit=2, largest_queued_cost=0)

    assert start(gate, 0.0, cost=3) is None
    assert gate.available_credits(1.0) == 2


def test_the_estimate_knows_about_a_staged_update() -> None:
    gate = gate_of(FixedWindow(), limit=1)
    commit(gate, 0.0)
    gate.update(0.0, limit=3, largest_queued_cost=0)

    assert gate.earliest_start(Job(3), [], 0.0) == 1.0


def test_a_second_update_before_the_boundary_replaces_the_first() -> None:
    gate = gate_of(FixedWindow(), limit=2)
    gate.update(0.25, limit=9, largest_queued_cost=0)
    gate.update(0.5, limit=3, largest_queued_cost=0)

    assert gate.available_credits(0.5) == 2
    assert gate.available_credits(1.0) == 3


def test_a_higher_sliding_limit_counts_what_was_already_spent() -> None:
    gate = gate_of(SlidingWindow(), limit=2)
    commit(gate, 0.0, cost=2)

    gate.update(0.5, limit=3, largest_queued_cost=0)

    assert gate.available_credits(0.5) == 1


@pytest.mark.parametrize("new_per", [0.5, 4.0])
def test_a_new_sliding_period_never_frees_an_old_start_early(new_per: float) -> None:
    gate = gate_of(SlidingWindow(), limit=1, per=2.0)
    commit(gate, 0.0)

    gate.update(1.0, per=new_per, largest_queued_cost=0)

    assert start(gate, 1.999) == Blocked(max(2.0, new_per))
    assert start(gate, max(2.0, new_per)) is None


@pytest.mark.parametrize("new_per", [0.5, 4.0])
def test_a_start_after_a_period_change_is_held_for_the_new_period(new_per: float) -> None:
    gate = gate_of(SlidingWindow(), limit=2, per=2.0)
    commit(gate, 0.0)
    gate.update(1.0, per=new_per, largest_queued_cost=0)
    commit(gate, 1.0)
    old_leaves, new_leaves = max(2.0, new_per), 1.0 + new_per

    assert start(gate, 1.0) == Blocked(min(old_leaves, new_leaves))
    assert start(gate, min(old_leaves, new_leaves)) is None


def test_a_higher_bucket_rate_mints_no_tokens() -> None:
    gate = gate_of(TokenBucket(capacity=10), limit=10)
    commit(gate, 0.0, cost=10)

    gate.update(0.5, limit=100, strategy=TokenBucket(capacity=100), largest_queued_cost=0)

    assert gate.available_credits(0.5) == 5
    assert gate.available_credits(0.6) == 15
    assert gate.max_cost == 100


def test_a_smaller_bucket_clamps_the_stored_tokens() -> None:
    gate = gate_of(TokenBucket(capacity=10), limit=10)

    gate.update(0.0, strategy=TokenBucket(capacity=2), largest_queued_cost=0)

    assert gate.available_credits(0.0) == 2


def test_a_new_bucket_period_keeps_the_stored_tokens() -> None:
    gate = gate_of(TokenBucket(capacity=10, initial_tokens=5), limit=10)

    gate.update(0.0, per=100.0, largest_queued_cost=0)

    assert gate.available_credits(0.0) == 5
    assert gate.available_credits(10.0) == 6


def test_a_slower_pace_extends_the_debt_of_the_last_start() -> None:
    gate = gate_of(SlidingWindow(), limit=10, smooth=True)
    commit(gate, 0.0)

    gate.update(0.0, limit=2, largest_queued_cost=0)

    assert start(gate, 0.25) == Blocked(0.5)


def test_a_faster_pace_does_not_shorten_the_debt_of_the_last_start() -> None:
    gate = gate_of(SlidingWindow(), limit=2, smooth=True)
    commit(gate, 0.0)

    gate.update(0.0, limit=10, largest_queued_cost=0)

    assert start(gate, 0.25) == Blocked(0.5)


@pytest.mark.parametrize("old", STRATEGIES)
@pytest.mark.parametrize("new", STRATEGIES)
def test_a_new_strategy_starts_charged_with_what_was_spent(old: Strategy, new: Strategy) -> None:
    gate = gate_of(old)
    commit(gate, 0.0, cost=3)

    gate.update(0.0, strategy=new, largest_queued_cost=0)

    assert gate.strategy == new
    assert gate.available_credits(0.0) == 1


def test_a_cancel_after_a_strategy_change_returns_nothing_to_the_new_one() -> None:
    gate = gate_of(SlidingWindow())
    job = commit(gate, 0.0, cost=3)
    gate.update(0.0, strategy=FixedWindow(), largest_queued_cost=0)
    gate.cancel(job)

    assert gate.available_credits(0.0) == 1


@pytest.mark.parametrize(
    ("change", "error"),
    [
        ({"limit": 0}, ValueError),
        ({"per": -1.0}, ValueError),
        ({"strategy": "sliding"}, TypeError),
        ({"limit": 9, "per": 0}, ValueError),
        ({"limit": 2, "largest_queued_cost": 3}, ValueError),
    ],
)
def test_a_refused_update_changes_nothing(change: dict[str, Any], error: type[Exception]) -> None:
    gate = gate_of(SlidingWindow())
    commit(gate, 0.0)

    with pytest.raises(error):
        gate.update(0.0, **{"largest_queued_cost": 0, **change})

    assert (gate.limit, gate.per, gate.strategy) == (4, 1.0, SlidingWindow())
    assert gate.available_credits(0.0) == 3


# TC-023 (gate only): nothing here counts the jobs still running.
def test_unfinished_jobs_do_not_hold_the_next_window() -> None:
    gate = gate_of(FixedWindow(), limit=1)

    for second in range(5):
        commit(gate, float(second))  # never released


def test_a_cancel_after_a_bucket_update_returns_nothing() -> None:
    gate = gate_of(TokenBucket(capacity=10), limit=10)
    job = commit(gate, 0.0, cost=4)
    gate.update(0.0, limit=20, largest_queued_cost=0)

    gate.cancel(job)

    assert gate.available_credits(0.0) == 6


def test_an_update_that_changes_nothing_keeps_a_cancel_whole() -> None:
    gate = gate_of(TokenBucket(capacity=10), limit=10)
    job = commit(gate, 0.0, cost=4)
    gate.update(0.0, largest_queued_cost=0)

    gate.cancel(job)

    assert gate.available_credits(0.0) == 10


def test_a_cancel_after_a_slower_pace_keeps_the_slower_wait_of_the_earlier_start() -> None:
    gate = gate_of(SlidingWindow(), limit=10, smooth=True)
    commit(gate, 0.0)
    job = commit(gate, 0.1)
    gate.update(0.1, limit=2, largest_queued_cost=0)

    gate.cancel(job)

    assert start(gate, 0.25) == Blocked(0.5)


def test_update_requires_the_largest_queued_cost() -> None:
    gate = gate_of(SlidingWindow())

    with pytest.raises(TypeError, match="largest_queued_cost"):
        gate.update(0.0, limit=2)  # type: ignore[call-arg]  # the point of the test


def test_the_reading_separates_the_configured_limit_from_the_one_in_force() -> None:
    gate = gate_of(FixedWindow(), limit=10)
    commit(gate, 0.0)

    gate.update(0.5, limit=5, largest_queued_cost=0)

    assert (gate.limit, gate.limit_in_force(0.5), gate.available_credits(0.5)) == (5, 10, 9)
    assert gate.reading(0.5).limit_in_force == 10
    assert (gate.limit_in_force(1.0), gate.reading(1.0).limit_in_force) == (5, 5)


@pytest.mark.parametrize("strategy", STRATEGIES)
def test_a_period_within_the_tolerance_is_refused(strategy: Strategy) -> None:
    with pytest.raises(ValueError, match="per must be at least 1e-06 s"):
        gate_of(strategy, per=5e-7)
    gate = gate_of(strategy)

    with pytest.raises(ValueError, match="per must be at least 1e-06 s"):
        gate.update(0.0, per=5e-7, largest_queued_cost=0)
    assert gate.per == 1.0
    assert gate_of(strategy, per=1e-6).per == 1e-6


def test_a_quota_period_within_the_tolerance_is_refused() -> None:
    with pytest.raises(ValueError, match="ResetQuota.every must be at least 1e-06 s"):
        gate_of(FixedWindow(), quota=ResetQuota(capacity=1, credits=1, every=5e-7))


def test_the_configured_initial_tokens_may_be_repeated() -> None:
    gate = gate_of(TokenBucket(capacity=5, initial_tokens=2))
    gate.update(0.0, strategy=TokenBucket(capacity=7), largest_queued_cost=0)

    gate.update(0.0, strategy=TokenBucket(capacity=9, initial_tokens=2), largest_queued_cost=0)

    assert gate.max_cost == 9
    assert gate.available_credits(0.0) == 2


def test_a_reset_quota_refuses_a_cost_no_reset_can_bring() -> None:
    gate = gate_of(SlidingWindow(), limit=100, quota=ResetQuota(capacity=10, credits=4, every=60.0))

    assert gate.max_cost == 4
    assert gate.refusal(4) is None
    reason = gate.refusal(5)
    assert reason is not None and "credits=4" in reason


def test_the_window_before_the_running_one_is_still_owed_after_a_switch() -> None:
    gate = gate_of(FixedWindow(), limit=10)
    commit(gate, 0.9, cost=10)
    commit(gate, 1.5)  # a new window: the ten are now in the one before it
    gate.cancel(commit(gate, 1.5))

    gate.update(1.6, strategy=SlidingWindow(), largest_queued_cost=0)

    assert gate.available_credits(1.6) == 0
    # The ten ended with their window at 1.0, so they leave one period after it.
    assert start(gate, 1.6) == Blocked(2.0)
    assert gate.available_credits(2.0) == 9


@pytest.mark.parametrize("seed", range(40))
def test_no_strategy_switch_forgets_what_the_last_period_started(seed: int) -> None:
    """An oracle of its own: it only adds up the starts it saw.

    Times are eighths of a second, exact in floating point. A bucket's own rule
    allows more than `limit` in a period, so its starts are replaced, on leaving
    it, by the tokens it was short of.
    """
    rng = random.Random(seed)
    limit = rng.randint(2, 12)
    strategies: list[Strategy] = [FixedWindow(), SlidingWindow(), TokenBucket(capacity=limit)]
    current: Strategy = rng.choice(strategies)
    gate = gate_of(current, limit=limit)
    now, anchor = 0.0, 0.0
    history: list[tuple[float, int]] = []  # when, cost
    held: list[tuple[Job, tuple[float, int]]] = []  # started, not yet launched or ended

    def recent(since: float) -> int:
        return sum(cost for when, cost in history if when > since)

    for _ in range(400):
        now += rng.choice([0.0, 0.0, 0.125, 0.25, 0.5, 0.875, 1.0, 2.5])
        if rng.random() < 0.15:
            new = rng.choice([s for s in strategies if type(s) is not type(current)])
            before = gate.available_credits(now)
            if isinstance(current, TokenBucket):
                history = [(now, limit - before)]
            gate.update(now, strategy=new, largest_queued_cost=0)
            current, anchor = new, now
            owed = 0 if not history else recent(now - 1.0)
            assert gate.available_credits(now) <= min(before, max(0, limit - owed))
        cost = rng.randint(1, limit)
        job = Job(cost)
        if gate.check(job, now) is not None:
            continue
        gate.commit(job, now)
        history.append((now, cost))
        held.append((job, history[-1]))
        if isinstance(current, SlidingWindow):
            assert recent(now - 1.0) <= limit, (now, history)
        elif isinstance(current, FixedWindow):
            opened = anchor + math.floor(now - anchor)
            in_window = sum(c for when, c in history if when >= opened)
            assert in_window <= limit, (now, history)
        # Some launch and some are withdrawn; a withdrawn one never happened.
        while held and rng.random() < 0.5:
            ended, entry = held.pop(rng.randrange(len(held)))
            if rng.random() < 0.6:
                gate.release(ended)
                continue
            gate.cancel(ended)
            for position in range(len(history) - 1, -1, -1):
                if history[position] is entry:  # a switch from a bucket replaces them
                    del history[position]
                    break


def test_the_estimate_drops_jobs_ahead_that_will_have_left_the_queue() -> None:
    gate = gate_of(SlidingWindow(), limit=1)
    commit(gate, 0.0)
    ahead = [Job(start_by=1.5) for _ in range(100)]

    # The first starts at 1.0, the others give up at 1.5, the next slot is 2.0.
    assert gate.earliest_start(Job(), ahead, 0.0) == 2.0


def test_a_job_ahead_that_cannot_start_in_time_still_blocks_until_it_leaves() -> None:
    gate = gate_of(SlidingWindow(), limit=100, quota=ManualQuota(capacity=9, initial_credits=3))

    assert gate.earliest_start(Job(), [Job(cost=5)], 0.0) is None
    assert gate.earliest_start(Job(), [Job(cost=5, start_by=2.0)], 0.0) == 2.0


def test_a_job_ahead_that_would_start_as_it_leaves_is_not_counted() -> None:
    gate = gate_of(SlidingWindow(), limit=1)
    commit(gate, 0.0)

    assert gate.earliest_start(Job(), [Job(start_by=1.0), Job()], 0.0) == 2.0
    assert gate.earliest_start(Job(), [Job(start_by=1.1), Job()], 0.0) == 3.0


def _fresh_estimate(gate: ThroughputGate, job: Job, ahead: list[Job], now: float) -> float | None:
    gate._changed()  # forget the walk kept from the last query
    return gate.earliest_start(job, ahead, now)


@pytest.mark.parametrize("seed", range(20))
def test_a_kept_walk_answers_like_a_fresh_one(seed: int) -> None:
    """Two gates live the same history; only one keeps its walk between queries."""
    rng = random.Random(seed)
    limit, per = rng.randint(2, 8), rng.choice([0.3, 1.0, 7.0])
    strategies: list[Strategy] = [FixedWindow(), SlidingWindow(), TokenBucket(capacity=limit)]
    strategy = rng.choice(strategies)
    quota = rng.choice(
        [
            None,
            ManualQuota(capacity=60, initial_credits=30),
            RefillQuota(capacity=12, initial_credits=5, credits=3, every=per * 1.7),
            ResetQuota(capacity=12, credits=9, every=per * 2.3),
        ]
    )
    pacing: dict[str, Any] = rng.choice([{}, {"smooth": True}, {"minimum_start_spacing": per / 9}])
    gates = [gate_of(strategy, limit=limit, per=per, quota=quota, **pacing) for _ in range(2)]
    queue: list[Job] = []
    held: list[Job] = []
    now = 0.0
    for _ in range(300):
        now += rng.choice([0.0, 0.0, 0.0, per / 97, per / 7, per])
        roll = rng.random()
        if roll < 0.35:
            cost = rng.randint(1, min(limit, 5))
            start_by = now + rng.choice([per / 2, 2 * per, 9 * per]) if rng.random() < 0.3 else None
            position = len(queue) if rng.random() < 0.85 else rng.randint(0, len(queue))
            queue.insert(position, Job(cost, start_by=start_by))
        elif roll < 0.40 and queue:
            queue.pop(rng.randrange(len(queue)))
        elif roll < 0.55 and queue and gates[0].check(queue[0], now) is None:
            held.append(queue.pop(0))
            for gate in gates:
                gate.commit(held[-1], now)
        elif roll < 0.62 and held:
            job = held.pop(rng.randrange(len(held)))
            end = rng.choice([ThroughputGate.release, ThroughputGate.cancel])
            for gate in gates:
                end(gate, job)
        elif roll < 0.63:
            allowance = rng.randint(1, gates[0].limit)
            for gate in gates:
                gate.set_effective_limit(now, allowance)
        elif roll < 0.64:
            new_limit = rng.randint(5, 9)
            for gate in gates:
                gate.update(now, limit=new_limit, largest_queued_cost=min(limit, 5))
        elif roll < 0.66 and quota is not None:
            delta = rng.randint(-4, 6)
            for gate in gates:
                gate.adjust_quota(delta, now=now)
        request = Job(rng.randint(1, min(limit, 5)))
        kept = gates[0].earliest_start(request, queue, now)
        assert kept == _fresh_estimate(gates[1], request, queue, now), (seed, now, len(queue))


def test_a_quota_that_ran_out_in_the_walk_is_judged_again_later() -> None:
    quota = ManualQuota(capacity=10, initial_credits=4)
    gate = gate_of(SlidingWindow(), limit=10, per=10.0, smooth=True, quota=quota)
    queue = [Job(1), Job(2, start_by=1.5), Job(2)]

    assert gate.earliest_start(Job(1), queue, 0.0) is None  # the last one cannot start

    # Asked later, the second job leaves unstarted, and its credits are not spent.
    assert gate.earliest_start(Job(1), queue, 0.6) == 3.6


def test_a_burst_of_estimates_walks_each_queued_job_once(monkeypatch: pytest.MonkeyPatch) -> None:
    gate = gate_of(SlidingWindow(), limit=10)
    for _ in range(10):
        commit(gate, 0.0)
    steps = 0
    settle_of = _base.settle

    def counted(*args: Any) -> Any:
        nonlocal steps
        steps += 1
        return settle_of(*args)

    monkeypatch.setattr(_base, "settle", counted)
    queue: list[Job] = []
    for index in range(1000):
        # Time passes between submissions, but not up to the next start.
        assert gate.earliest_start(Job(), queue, index * 1e-4) == 1.0 + index // 10
        queue.append(Job())

    assert steps <= 2 * 1000
