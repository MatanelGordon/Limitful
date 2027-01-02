"""The dynamic group table: the key limit, counters, events and shutdown."""

import pytest
from _groups_helpers import TTL, Harness, one_slot

from limitful import (
    ControllerClosedError,
    FixedWindow,
    GroupCapacityReached,
    GroupCapacityReachedError,
    GroupConfig,
    GroupCreated,
    GroupEvicted,
    GroupResolutionError,
)


def mixed(key: str) -> GroupConfig:
    """`t*` keys are throughput groups; the number after the first letter is the limit."""
    limit = int(key[1:])
    if key.startswith("t"):
        return GroupConfig.throughput(limit, 1.0, strategy=FixedWindow(), max_queued=1)
    return GroupConfig.rate(limit, max_queued=1)


# --- the key limit -----------------------------------------------------------


# DGC-014 (table only): at the limit the newcomer is refused and no live group goes.
# DGC-017 (table only): the count never passes the limit.
def test_the_limit_refuses_the_newcomer_before_configuring_it() -> None:
    harness = Harness(max_active_groups=3)
    harness.start("a", 0.0)
    harness.start("b", 0.0)  # N - 1
    assert harness.table.can_admit("c", 0.0)
    harness.start("c", 0.0)  # N

    assert not harness.table.can_admit("d", 0.0)
    with pytest.raises(GroupCapacityReachedError) as caught:
        harness.start("d", 0.0)  # N + 1

    assert (caught.value.source, caught.value.job_id) == ("tenants", None)
    assert harness.configured == ["a", "b", "c"]
    assert [child.closed for child in harness.built] == [0, 0, 0]
    assert harness.recorder.of_type(GroupCapacityReached) == [
        GroupCapacityReached("tenants", 0.0, "d", 3)
    ]
    assert harness.start("a", 0.0).work == 2  # a known key is still served at the limit
    assert harness.table.can_admit("a", 0.0)
    snapshot = harness.table.snapshot(global_concurrency=None)
    assert (snapshot.active_groups, snapshot.high_water_mark, snapshot.refusals) == (3, 3, 1)


# DGC-016 (table only): expired groups are swept before a refusal.
def test_only_a_group_idle_for_the_full_ttl_makes_room() -> None:
    harness = Harness(max_active_groups=2)
    harness.start("busy", 0.0)
    idle = harness.touch("idle", 0.0)

    assert not harness.table.can_admit("new", TTL - 0.001)
    with pytest.raises(GroupCapacityReachedError):
        harness.start("new", TTL - 0.001)
    assert idle.closed == 0

    assert harness.table.can_admit("new", TTL)
    assert idle.closed == 0  # asking changes nothing
    harness.start("new", TTL)

    assert idle.closed == 1
    assert [event.group for event in harness.recorder.of_type(GroupEvicted)] == ["idle"]
    kinds = [type(event) for event in harness.recorder.events][-2:]
    assert kinds == [GroupEvicted, GroupCreated]


def test_every_expired_group_is_swept_when_room_is_needed() -> None:
    harness = Harness(max_active_groups=3)
    harness.touch("a", 0.0)
    harness.touch("b", 1.0)
    harness.touch("c", 2.0)

    harness.start("d", 1.0 + TTL)

    evicted = harness.recorder.of_type(GroupEvicted)
    assert [(event.group, event.active_groups, event.idle_for) for event in evicted] == [
        ("a", 2, 1.0 + TTL),
        ("b", 1, TTL),
    ]
    assert harness.table.get("c") is not None


def test_evictions_are_announced_even_when_the_newcomer_then_fails() -> None:
    def configure(key: str) -> GroupConfig:
        if key == "bad":
            raise KeyError(key)
        return one_slot(key)

    harness = Harness(max_active_groups=1, configure_group=configure)
    harness.touch("a", 0.0)

    with pytest.raises(GroupResolutionError):
        harness.start("bad", TTL)

    assert [event.group for event in harness.recorder.of_type(GroupEvicted)] == ["a"]
    assert harness.table.snapshot(global_concurrency=None).active_groups == 0


def test_a_nested_newcomer_sweeps_when_the_one_being_configured_fills_the_table() -> None:
    def configure(key: str) -> GroupConfig:
        if key == "outer":
            # "old" is not yet old enough: the group being configured takes the other place.
            assert not harness.table.can_admit("inner", TTL - 1.0)
            assert harness.table.can_admit("inner", TTL)
            harness.start("inner", TTL)
        return one_slot(key)

    harness = Harness(max_active_groups=2, configure_group=configure)
    harness.touch("old", 0.0)
    harness.start("outer", 0.0)

    assert [key for key, _ in harness.table.children()] == ["inner", "outer"]
    assert [event.group for event in harness.recorder.of_type(GroupEvicted)] == ["old"]


def test_a_refusal_reports_the_live_groups_not_the_limit() -> None:
    def configure(key: str) -> GroupConfig:
        if key == "outer":
            with pytest.raises(GroupCapacityReachedError):
                harness.start("inner", 0.0)
        return one_slot(key)

    harness = Harness(max_active_groups=1, configure_group=configure)
    harness.start("outer", 0.0)

    [refused] = harness.recorder.of_type(GroupCapacityReached)
    assert (refused.group, refused.active_groups) == ("inner", 0)


class Abort(BaseException):
    """Not an `Exception`, like a cancellation."""


def test_evictions_are_announced_before_a_base_exception_leaves() -> None:
    def configure(key: str) -> GroupConfig:
        if key == "abort":
            raise Abort
        return one_slot(key)

    harness = Harness(max_active_groups=1, configure_group=configure)
    harness.touch("a", 0.0)

    with pytest.raises(Abort):
        harness.start("abort", TTL)

    assert [event.group for event in harness.recorder.of_type(GroupEvicted)] == ["a"]


# --- counters, exposure and events -------------------------------------------


# DGC-020 (table only), DGC-019 (table only): counts and aggregate exposure.
def test_the_snapshot_counts_policies_and_reports_exposure() -> None:
    harness = Harness(configure_group=mixed, max_active_groups=3)
    harness.start("r4", 0.0)
    harness.touch("r7", 0.0)

    rate_only = harness.table.snapshot(global_concurrency=None)
    assert (rate_only.rate_groups, rate_only.throughput_groups) == (2, 0)
    assert rate_only.aggregate_exposure == 11

    harness.touch("t100", 1.0)
    mixed_open = harness.table.snapshot(global_concurrency=None)
    assert (mixed_open.rate_groups, mixed_open.throughput_groups) == (2, 1)
    assert mixed_open.aggregate_exposure == "unbounded"
    assert harness.table.snapshot(global_concurrency=5).aggregate_exposure == 5

    harness.table.expire(1.0 + TTL)
    after = harness.table.snapshot(global_concurrency=None)
    assert (after.active_groups, after.rate_groups, after.throughput_groups) == (1, 1, 0)
    assert (after.aggregate_exposure, after.high_water_mark, after.evictions) == (4, 3, 2)
    assert after.refusals == 0


def test_an_empty_table_exposes_nothing() -> None:
    snapshot = Harness().table.snapshot(global_concurrency=None)

    assert (snapshot.active_groups, snapshot.aggregate_exposure) == (0, 0)


# DGC-021 (table only): each lifecycle event fires once per occurrence.
def test_each_lifecycle_event_fires_once() -> None:
    harness = Harness(max_active_groups=1)
    harness.touch("a", 1.0)
    harness.touch("a", 2.0)
    harness.start("a", 3.0)
    with pytest.raises(GroupCapacityReachedError):
        harness.start("b", 4.0)
    with pytest.raises(GroupCapacityReachedError):
        harness.start("b", 5.0)
    harness.finish("a", 6.0)
    harness.table.expire(6.0 + TTL)
    harness.table.expire(7.0 + TTL)

    assert harness.recorder.events == [
        GroupCreated("tenants", 1.0, "a", 1),
        GroupCapacityReached("tenants", 4.0, "b", 1),
        GroupCapacityReached("tenants", 5.0, "b", 1),
        GroupEvicted("tenants", 6.0 + TTL, "a", 0, TTL),
    ]


def test_no_event_is_built_when_nobody_listens(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse_to_build(*args: object) -> None:
        raise AssertionError("an event was built with no listener")

    for name in ("GroupCreated", "GroupEvicted", "GroupCapacityReached"):
        monkeypatch.setattr(f"limitful._groups._table.{name}", refuse_to_build)
    harness = Harness(max_active_groups=1)
    harness.subscription()

    harness.start("a", 0.0)
    with pytest.raises(GroupCapacityReachedError):
        harness.start("b", 0.0)
    harness.finish("a", 0.0)
    harness.touch("b", TTL)

    assert harness.table.snapshot(global_concurrency=None).evictions == 1


# --- shutdown ----------------------------------------------------------------


# DGC-022 (table only): a closing table takes no new groups and no new submissions.
def test_a_closed_table_refuses_work_and_stops_expiring() -> None:
    harness = Harness()
    idle = harness.touch("idle", 0.0)
    busy = harness.start("busy", 0.0)

    harness.table.close()
    harness.table.close()

    for key in ("idle", "busy", "new"):
        assert not harness.table.can_admit(key, 0.0)
        with pytest.raises(ControllerClosedError) as caught:
            harness.start(key, 0.0)
        assert caught.value.source == "tenants"
    assert harness.configured == ["idle", "busy"]
    assert harness.table.next_expiry() is None
    assert harness.table.expire(1e9) == []
    assert harness.table.children() == [("idle", idle), ("busy", busy)]
    assert (idle.closed, busy.closed) == (0, 0)


# DGC-023 (table only): every child is disposed once, and never one with live work.
def test_dispose_closes_every_child_once_all_are_idle() -> None:
    harness = Harness()
    first = harness.touch("a", 0.0)
    second = harness.start("b", 0.0)
    harness.table.close()

    with pytest.raises(RuntimeError, match="live work"):
        harness.table.dispose()
    assert (first.closed, second.closed) == (0, 0)

    harness.finish("b", 1.0)
    assert harness.table.next_expiry() is None  # still closing: no new timer
    harness.table.dispose()
    harness.table.dispose()

    assert (first.closed, second.closed) == (1, 1)
    assert harness.table.children() == []
    assert harness.recorder.of_type(GroupEvicted) == []  # disposal is not eviction
    snapshot = harness.table.snapshot(global_concurrency=None)
    assert (snapshot.active_groups, snapshot.rate_groups, snapshot.aggregate_exposure) == (0, 0, 0)
    assert snapshot.high_water_mark == 2


def test_dispose_alone_also_closes_the_table() -> None:
    harness = Harness()
    harness.touch("a", 0.0)

    harness.table.dispose()

    with pytest.raises(ControllerClosedError):
        harness.start("a", 0.0)


def test_a_table_cannot_be_disposed_while_a_submission_is_in_progress() -> None:
    harness = Harness()

    def into(child: object) -> None:
        with pytest.raises(RuntimeError, match="live work"):
            harness.table.dispose()

    harness.table.submit("a", 0.0, into)

    assert harness.built[0].closed == 0
