"""Calls back into the dynamic group table from a child that is being closed."""

import random
import sys

import pytest
from _groups_helpers import TTL, FakeChild, Harness

from limitful import (
    ControllerClosedError,
    GroupCapacityReachedError,
    GroupCreated,
)


@pytest.mark.parametrize("limit", [1, 2])
def test_a_close_that_submits_to_the_newcomer_leaves_one_child_for_it(limit: int) -> None:
    harness = Harness(max_active_groups=limit)
    first = harness.touch("a", 0.0)
    if limit == 2:
        harness.touch("c", 0.0)

    def submit_newcomer() -> None:
        harness.start("new", TTL)

    first.on_close = submit_newcomer

    child = harness.start("new", TTL)

    assert [built.key for built in harness.built].count("new") == 1
    assert harness.table.get("new") is child
    assert (child.work, child.closed) == (2, 0)
    assert [e.group for e in harness.recorder.of_type(GroupCreated)].count("new") == 1
    assert harness.table.snapshot(global_concurrency=None).aggregate_exposure == 1


def test_a_revived_group_goes_to_the_back_of_the_recheck_rotation() -> None:
    # One refusal looks at 8 unlisted groups. A group that was idle and came
    # back must wait its turn behind the ones that have been waiting.
    harness = Harness(max_active_groups=9)
    harness.touch("revived", 0.0)
    for number in range(8):
        harness.start(str(number), 0.0)
    harness.start("revived", 1.0)
    before = [child.idle_reads for child in harness.built]

    with pytest.raises(GroupCapacityReachedError):
        harness.start("new", 2.0)

    assert [child.idle_reads - seen for child, seen in zip(harness.built, before, strict=True)] == [
        0,
        *[1] * 8,
    ]


@pytest.mark.parametrize("limit", [1, 2, 4])
def test_random_use_with_closes_that_submit_keeps_one_child_per_key(
    limit: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    unexpected: list[BaseException] = []
    monkeypatch.setattr(sys, "excepthook", lambda kind, error, trace: unexpected.append(error))
    keys = [f"k{number}" for number in range(limit + 3)]
    for seed in range(200):
        _random_run(random.Random(seed), keys, limit)
        assert unexpected == [], f"seed {seed}"


def _random_run(chance: random.Random, keys: list[str], limit: int) -> None:
    harness = Harness(max_active_groups=limit)
    table = harness.table
    now = 0.0

    def submit(key: str, *, stays_busy: bool) -> None:
        try:
            if stays_busy:
                harness.start(key, now)
            else:
                harness.touch(key, now)
        except (GroupCapacityReachedError, ControllerClosedError):
            pass

    def arm(child: FakeChild) -> None:
        if child.on_close is None and chance.random() < 0.5:
            key, stays_busy = chance.choice(keys), chance.random() < 0.5
            child.on_close = lambda: submit(key, stays_busy=stays_busy)

    for step in range(60):
        roll = chance.random()
        busy = [child for _, child in table.children() if child.work]
        if roll < 0.5:
            submit(chance.choice(keys), stays_busy=chance.random() < 0.5)
        elif roll < 0.65 and busy:
            harness.finish(chance.choice(busy).key, now)
        elif roll < 0.75 and busy:
            chance.choice(busy).work -= 1  # an end nobody reports
        elif roll < 0.85:
            table.expire(now)
        else:
            now += chance.choice([1.0, TTL, 2 * TTL])
        for child in harness.built:
            arm(child)

        live = [child for _, child in table.children()]
        assert len(live) <= limit, step
        # Every child is either live and open, or gone and closed exactly once.
        for child in harness.built:
            assert child.closed == (0 if child in live else 1), (step, child.key)
        idle, unlisted = set(table._idle), set(table._unlisted)
        assert not idle & unlisted, step
        assert idle | unlisted == {key for key, _ in table.children()}, step

    for _, child in table.children():
        child.work = 0
    table.dispose()
    assert [child.closed for child in harness.built] == [1] * len(harness.built)
