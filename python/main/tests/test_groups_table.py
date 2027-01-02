"""The dynamic group table: creation, reuse, idle expiry and the eviction race."""

from datetime import timedelta
from typing import Any

import pytest
from _groups_helpers import TTL, FakeChild, Harness, one_slot

from limitful import (
    GroupCapacityReachedError,
    GroupConfig,
    GroupCreated,
    GroupEvicted,
    GroupResolutionError,
    LimitfulEvent,
)
from limitful._events import EventHub
from limitful._groups import GroupTable

ANY_TABLE: Any = GroupTable


def build(**overrides: Any) -> object:
    options: dict[str, Any] = {
        "configure_group": one_slot,
        "create_child": FakeChild,
        "idle_time_to_live": TTL,
        "max_active_groups": 2,
        "source": "tenants",
        "hub": EventHub(),
    }
    options.update(overrides)
    built: object = ANY_TABLE(**options)
    return built


# --- construction ------------------------------------------------------------


# DGC-007 (table only): both bounds are required.
@pytest.mark.parametrize("missing", ["idle_time_to_live", "max_active_groups"])
def test_the_bounds_have_no_defaults(missing: str) -> None:
    options: dict[str, Any] = {
        "configure_group": one_slot,
        "create_child": FakeChild,
        "idle_time_to_live": TTL,
        "max_active_groups": 2,
        "source": "tenants",
        "hub": EventHub(),
    }
    del options[missing]

    with pytest.raises(TypeError, match=missing):
        ANY_TABLE(**options)


# DGC-008 (table only): there is no "never expire" and no infinite key count.
@pytest.mark.parametrize(
    ("option", "value", "error"),
    [
        ("idle_time_to_live", None, TypeError),
        ("idle_time_to_live", 0, ValueError),
        ("idle_time_to_live", float("inf"), ValueError),
        ("idle_time_to_live", float("nan"), ValueError),
        ("max_active_groups", None, TypeError),
        ("max_active_groups", float("inf"), TypeError),
        ("max_active_groups", 0, ValueError),
        ("max_active_groups", True, TypeError),
    ],
)
def test_an_unbounded_configuration_is_refused(
    option: str, value: object, error: type[Exception]
) -> None:
    with pytest.raises(error, match=option):
        build(**{option: value})


def test_configure_group_must_be_a_synchronous_callable() -> None:
    async def configure(key: str) -> GroupConfig:
        return one_slot(key)

    with pytest.raises(TypeError, match="configure_group"):
        build(configure_group=None)
    with pytest.raises(TypeError, match="synchronous"):
        build(configure_group=configure)


def test_a_timedelta_time_to_live_is_accepted() -> None:
    table = build(idle_time_to_live=timedelta(minutes=1))
    assert isinstance(table, GroupTable)

    assert table.idle_time_to_live == 60.0
    assert table.max_active_groups == 2


# --- creation and reuse ------------------------------------------------------


# DGC-001 (table only), DGC-024 (table only): nothing happens before the first use.
def test_the_first_use_creates_exactly_one_child() -> None:
    harness = Harness()
    assert (harness.configured, harness.built, harness.table.next_expiry()) == ([], [], None)

    child = harness.start("t1", 0.0)

    assert harness.configured == ["t1"]
    assert harness.built == [child]
    assert child.config == GroupConfig.rate(1, max_queued=1)
    assert harness.table.get("t1") is child


# DGC-002 (table only): later uses reuse the child and do not configure again.
def test_later_uses_reuse_the_child() -> None:
    harness = Harness()
    child = harness.start("t1", 0.0)

    assert harness.start("t1", 1.0) is child
    assert harness.configured == ["t1"]


# DGC-003 (table only): a submission made while the group is being announced joins it.
def test_a_second_first_submission_shares_the_child() -> None:
    harness = Harness()
    joined: list[FakeChild] = []

    def again(event: LimitfulEvent) -> None:
        if isinstance(event, GroupCreated):
            joined.append(harness.start(event.group, 0.0))

    harness.hub.subscribe(again)
    first = harness.start("t1", 0.0)

    assert joined == [first]
    assert harness.configured == ["t1"]
    assert first.work == 2


def test_configure_group_cannot_submit_to_the_group_it_is_configuring() -> None:
    def configure(key: str) -> GroupConfig:
        harness.start(key, 0.0)
        return one_slot(key)

    harness = Harness(configure_group=configure)

    with pytest.raises(GroupResolutionError) as caught:
        harness.start("t1", 0.0)

    assert isinstance(caught.value.__cause__, RuntimeError)
    assert "it is configuring" in str(caught.value.__cause__)
    assert harness.built == []


def test_a_group_being_configured_already_counts_against_the_limit() -> None:
    def configure(key: str) -> GroupConfig:
        if key == "outer":
            with pytest.raises(GroupCapacityReachedError):
                harness.start("inner", 0.0)
        return one_slot(key)

    harness = Harness(max_active_groups=1, configure_group=configure)
    harness.start("outer", 0.0)

    assert [child.key for child in harness.built] == ["outer"]


# --- configuration failures --------------------------------------------------


def test_a_raising_configure_group_stores_nothing_and_is_asked_again() -> None:
    failure = KeyError("t1")
    failing = [True]

    def configure(key: str) -> GroupConfig:
        if failing[0]:
            raise failure
        return one_slot(key)

    harness = Harness(max_active_groups=1, configure_group=configure)

    with pytest.raises(GroupResolutionError) as caught:
        harness.start("t1", 0.0)
    assert caught.value.__cause__ is failure
    assert (caught.value.group, caught.value.source) == ("t1", "tenants")
    assert harness.table.get("t1") is None
    assert harness.recorder.events == []

    failing[0] = False
    harness.start("t1", 1.0)  # the failure did not use up the only place
    assert harness.configured == ["t1", "t1"]


@pytest.mark.parametrize("result", [None, {"limit": 1}, 8])
def test_configure_group_must_return_a_group_config(result: Any) -> None:
    harness = Harness(configure_group=lambda key: result)

    with pytest.raises(GroupResolutionError) as caught:
        harness.start("t1", 0.0)

    assert isinstance(caught.value.__cause__, TypeError)
    assert "GroupConfig" in str(caught.value.__cause__)
    assert harness.built == []


def test_a_coroutine_from_configure_group_is_closed() -> None:
    async def later() -> GroupConfig:
        return one_slot("t1")

    build_later: Any = lambda key: later()  # noqa: E731
    harness = Harness(configure_group=build_later)

    # filterwarnings=error would fail the run if it were left un-awaited.
    with pytest.raises(GroupResolutionError):
        harness.start("t1", 0.0)


def test_a_child_that_cannot_be_built_is_a_resolution_error() -> None:
    failure = ValueError("the provider lacks a capability")

    def create_child(key: str, config: GroupConfig) -> FakeChild:
        raise failure

    table = build(create_child=create_child)
    assert isinstance(table, GroupTable)

    with pytest.raises(GroupResolutionError) as caught:
        table.submit("t1", 0.0, lambda child: child)

    assert caught.value.__cause__ is failure
    assert table.get("t1") is None


# --- idle expiry -------------------------------------------------------------


# DGC-009 (table only), DGC-013 (table only): evicted at the TTL, and disposed.
def test_a_group_is_evicted_exactly_when_it_has_been_idle_for_the_ttl() -> None:
    harness = Harness()
    child = harness.touch("t1", 5.0)

    assert harness.table.next_expiry() == 5.0 + TTL
    assert harness.table.expire(5.0 + TTL - 0.001) == []
    assert child.closed == 0
    assert harness.table.expire(5.0 + TTL) == ["t1"]
    assert child.closed == 1
    assert harness.table.get("t1") is None
    assert harness.table.next_expiry() is None
    [evicted] = harness.recorder.of_type(GroupEvicted)
    assert evicted == GroupEvicted("tenants", 5.0 + TTL, "t1", 0, TTL)


# Our choice while DGC-028 is undecided.
def test_the_ttl_starts_when_the_child_became_idle_not_at_the_submission() -> None:
    harness = Harness()
    harness.start("t1", 0.0)
    harness.finish("t1", 5.0)

    assert harness.table.next_expiry() == 5.0 + TTL


def test_a_group_is_kept_until_the_ttl_is_really_over() -> None:
    harness = Harness()
    child = harness.touch("t1", 0.0)

    assert not harness.table.expire(TTL - 1e-6)
    assert child.closed == 0


def test_many_groups_with_one_expiry_all_go_together() -> None:
    harness = Harness(max_active_groups=50)
    keys = [str(number) for number in range(50)]
    for key in keys:
        harness.touch(key, 0.0)

    assert harness.table.expire(TTL - 1e-6) == []
    assert harness.table.next_expiry() == TTL
    assert harness.table.expire(TTL) == keys
    assert harness.table.next_expiry() is None


# DGC-010 (table only), DGC-011 (table only): live work is never evicted.
def test_a_group_with_live_work_is_never_evicted() -> None:
    harness = Harness()
    child = harness.start("t1", 0.0)
    harness.start("t1", 0.0)  # one running, one queued behind it

    harness.finish("t1", 1.0)

    assert harness.table.next_expiry() is None
    assert harness.table.expire(1e9) == []
    assert child.closed == 0


def test_work_the_table_was_not_told_about_still_protects_the_group() -> None:
    harness = Harness()
    child = harness.touch("t1", 0.0)
    child.work = 1  # no observe call

    assert harness.table.expire(1e9) == []
    assert child.closed == 0
    assert harness.table.next_expiry() is None


# The clocks and the engine's timers treat a nanosecond as noise. A table stricter
# than its own timer would evict nothing and be re-armed for the same instant.
def test_a_wake_up_a_hair_early_still_evicts() -> None:
    harness = Harness(max_active_groups=1)
    harness.touch("a", 5.0)
    early = 5.0 + TTL - 5e-10

    assert harness.table.can_admit("b", early)
    assert harness.table.expire(early) == ["a"]


def test_the_next_expiry_is_the_longest_idle_group() -> None:
    harness = Harness()
    harness.touch("a", 1.0)
    harness.touch("b", 2.0)

    assert harness.table.next_expiry() == 1.0 + TTL
    harness.touch("a", 3.0)
    assert harness.table.next_expiry() == 2.0 + TTL
    assert harness.table.expire(2.0 + TTL) == ["b"]
    assert harness.table.expire(3.0 + TTL) == ["a"]


def test_an_older_time_cannot_put_the_idle_order_out_of_step() -> None:
    harness = Harness()
    harness.touch("a", 5.0)
    harness.touch("b", 4.0)  # a controller that read its clock before a re-entrant call

    assert harness.table.next_expiry() == 5.0 + TTL
    assert harness.table.expire(5.0 + TTL) == ["a", "b"]
    assert [event.idle_for for event in harness.recorder.of_type(GroupEvicted)] == [TTL, TTL]


def test_any_use_restarts_the_ttl_even_a_refused_one() -> None:
    harness = Harness()
    harness.touch("t1", 0.0)

    def refused(child: FakeChild) -> None:
        raise ValueError("refused by the child")

    with pytest.raises(ValueError, match="refused"):
        harness.table.submit("t1", 7.0, refused)

    assert harness.table.next_expiry() == 7.0 + TTL


def test_a_repeated_notification_does_not_extend_the_ttl() -> None:
    harness = Harness()
    harness.touch("t1", 0.0)

    harness.table.observe("t1", 6.0)
    harness.table.observe("unknown", 6.0)

    assert harness.table.next_expiry() == TTL


def test_a_busy_observation_takes_a_group_off_the_idle_list() -> None:
    harness = Harness()
    child = harness.touch("t1", 0.0)
    child.work = 1

    harness.table.observe("t1", 1.0)

    assert harness.table.next_expiry() is None


# DGC-012 (table only): a submission for an evictable group revives it.
def test_a_submission_for_an_overdue_group_revives_it() -> None:
    harness = Harness()
    child = harness.touch("t1", 0.0)

    assert harness.start("t1", TTL + 100.0) is child
    assert harness.table.expire(TTL + 100.0) == []
    assert (child.closed, harness.configured) == (0, ["t1"])


# DGC-034 (table only): an evicted group that returns is configured and built again.
def test_a_returning_group_is_new() -> None:
    limits = iter([1, 2])
    harness = Harness(configure_group=lambda key: GroupConfig.rate(next(limits), max_queued=1))
    old = harness.touch("t1", 0.0)
    harness.table.expire(TTL)

    new = harness.touch("t1", TTL)

    assert new is not old
    assert (old.config.limit, new.config.limit) == (1, 2)
    assert harness.configured == ["t1", "t1"]
    assert [event.group for event in harness.recorder.of_type(GroupCreated)] == ["t1", "t1"]


# --- eviction racing a submission -------------------------------------------


def test_a_listener_cannot_evict_the_child_that_is_about_to_be_used() -> None:
    harness = Harness(idle_time_to_live=1.0)
    order: list[str] = []

    def sweep_on_create(event: LimitfulEvent) -> None:
        if isinstance(event, GroupCreated):
            order.append("created")
            assert harness.table.expire(1e9) == []

    def into(child: FakeChild) -> FakeChild:
        order.append(f"submit closed={child.closed}")
        child.work += 1
        return child

    harness.hub.subscribe(sweep_on_create)
    child = harness.table.submit("t1", 0.0, into)

    assert order == ["created", "submit closed=0"]
    assert harness.table.get("t1") is child


def test_a_listener_that_uses_the_new_group_cannot_get_it_evicted() -> None:
    harness = Harness()
    swept: list[list[str]] = []

    def use_and_sweep(event: LimitfulEvent) -> None:
        if isinstance(event, GroupCreated):
            harness.touch(event.group, 0.0)
            swept.append(harness.table.expire(1e9))

    def into(child: FakeChild) -> int:
        return child.closed

    harness.hub.subscribe(use_and_sweep)

    assert harness.table.submit("t1", 0.0, into) == 0
    assert swept == [[]]


def test_a_sweep_during_the_submission_skips_the_held_group() -> None:
    harness = Harness()
    child = harness.touch("t1", 0.0)

    def into(held: FakeChild) -> None:
        assert harness.table.expire(1e9) == []
        harness.table.observe("t1", 1e9)
        assert harness.table.next_expiry() is None

    harness.table.submit("t1", 2.0, into)

    assert child.closed == 0
    assert harness.table.next_expiry() == 2.0 + TTL


def test_a_newcomer_cannot_take_the_place_of_a_group_being_announced() -> None:
    harness = Harness(max_active_groups=1, idle_time_to_live=1.0)
    refused: list[str] = []

    def crowd(event: LimitfulEvent) -> None:
        if isinstance(event, GroupCreated):
            try:
                harness.start("intruder", 1e9)
            except GroupCapacityReachedError:
                refused.append("intruder")

    harness.hub.subscribe(crowd)
    child = harness.start("t1", 0.0)

    assert refused == ["intruder"]
    assert (child.closed, harness.table.get("t1")) == (0, child)


def test_a_listener_may_bring_an_evicted_group_back_at_once() -> None:
    harness = Harness()
    old = harness.touch("t1", 0.0)
    back: list[FakeChild] = []

    def revive(event: LimitfulEvent) -> None:
        if isinstance(event, GroupEvicted):
            back.append(harness.start(event.group, TTL))

    harness.hub.subscribe(revive)
    harness.table.expire(TTL)

    assert old.closed == 1
    assert back[0] is not old
    assert harness.table.get("t1") is back[0]
