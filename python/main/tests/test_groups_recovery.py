"""The dynamic group table under misuse: missed ends, re-entrant calls, failing children."""

import sys
from collections.abc import Generator
from typing import Any

import pytest
from _groups_helpers import TTL, FakeChild, Harness, one_slot

from limitful import (
    ControllerClosedError,
    GroupCapacityReached,
    GroupCapacityReachedError,
    GroupConfig,
    GroupCreated,
    GroupEvicted,
    GroupResolutionError,
    LimitfulEvent,
)
from limitful._events import EventHub
from limitful._groups import GroupTable

SECRET = "sk-live-SECRET"
# The most groups one refusal or expiry may look at again.
BOUND = 8


class Abort(BaseException):
    """Not an `Exception`, like a cancellation."""


def reads(harness: Harness) -> int:
    return sum(child.idle_reads for child in harness.built)


def announced(harness: Harness) -> list[tuple[str, str]]:
    return [
        (type(event).__name__, event.group)
        for event in harness.recorder.events
        if isinstance(event, (GroupCreated, GroupEvicted, GroupCapacityReached))
    ]


def table_of(create_child: Any) -> GroupTable[FakeChild]:
    return GroupTable(
        configure_group=one_slot,
        create_child=create_child,
        idle_time_to_live=TTL,
        max_active_groups=2,
        source="tenants",
        hub=EventHub(),
    )


# --- an end nobody reported --------------------------------------------------


def test_a_group_whose_end_was_never_observed_is_found_at_the_limit() -> None:
    harness = Harness(max_active_groups=1)
    child = harness.start("a", 0.0)
    child.work = 0  # it ended, and nobody told the table

    with pytest.raises(GroupCapacityReachedError):
        harness.start("b", 100.0)

    assert harness.table.next_expiry() == 100.0 + TTL
    harness.start("b", 100.0 + TTL)
    assert child.closed == 1


def test_expire_finds_a_group_whose_end_was_never_observed() -> None:
    harness = Harness()
    child = harness.start("a", 0.0)
    child.work = 0

    assert harness.table.expire(5.0) == []

    assert harness.table.next_expiry() == 5.0 + TTL
    assert harness.table.expire(5.0 + TTL) == ["a"]


@pytest.mark.parametrize("groups", [20, 200])
def test_a_refusal_and_an_expiry_look_at_a_bounded_number_of_groups(groups: int) -> None:
    harness = Harness(max_active_groups=groups)
    for number in range(groups):
        harness.start(str(number), 0.0)

    before = reads(harness)
    with pytest.raises(GroupCapacityReachedError):
        harness.start("new", 1.0)
    assert 0 < reads(harness) - before <= BOUND

    before = reads(harness)
    harness.table.expire(1.0)
    assert 0 < reads(harness) - before <= BOUND


def test_repeated_refusals_reach_every_group() -> None:
    harness = Harness(max_active_groups=100)
    for number in range(100):
        harness.start(str(number), 0.0)
    harness.built[-1].work = 0

    for _ in range(100 // BOUND + 1):
        with pytest.raises(GroupCapacityReachedError):
            harness.start("new", 1.0)

    assert harness.table.next_expiry() == 1.0 + TTL


def test_below_the_limit_nothing_looks_for_a_missed_end_and_no_timer_runs() -> None:
    # The package docstring tells a controller not to rely on the look-again.
    harness = Harness(max_active_groups=100)
    child = harness.start("stuck", 0.0)
    child.work = 0  # it ended, and nobody told the table
    before = child.idle_reads

    for number in range(20):
        harness.start(str(number), TTL * number)

    assert child.idle_reads == before
    assert harness.table.next_expiry() is None

    harness.finish("0", 200.0)  # another group now waits to expire: the timer runs
    harness.table.expire(200.0 + TTL)

    assert harness.table.next_expiry() == 200.0 + TTL + TTL  # and that sweep found it


# --- closing while a group is being made -------------------------------------


def test_closing_during_configure_group_admits_nothing() -> None:
    def configure(key: str) -> GroupConfig:
        harness.table.close()
        return one_slot(key)

    harness = Harness(configure_group=configure)

    with pytest.raises(ControllerClosedError) as caught:
        harness.start("t1", 0.0)

    assert caught.value.source == "tenants"
    assert (harness.built, harness.table.children(), announced(harness)) == ([], [], [])


def test_closing_while_the_child_is_built_closes_the_new_child() -> None:
    built: list[FakeChild] = []

    def create_child(key: str, config: GroupConfig) -> FakeChild:
        table.close()
        built.append(FakeChild(key, config))
        return built[-1]

    table = table_of(create_child)

    with pytest.raises(ControllerClosedError):
        table.submit("t1", 0.0, lambda child: child)

    assert [child.closed for child in built] == [1]
    assert table.children() == []


def test_a_listener_that_closes_the_table_stops_the_submission() -> None:
    harness = Harness()
    used: list[str] = []

    def close(event: LimitfulEvent) -> None:
        if isinstance(event, GroupCreated):
            harness.table.close()

    harness.hub.subscribe(close)

    with pytest.raises(ControllerClosedError):
        harness.table.submit("t1", 0.0, lambda child: used.append(child.key))

    assert used == []


# --- one order for every listener --------------------------------------------


def test_a_group_revived_by_a_listener_is_announced_after_the_whole_sweep() -> None:
    harness = Harness()

    def revive(event: LimitfulEvent) -> None:
        if isinstance(event, GroupEvicted) and event.group == "a":
            harness.start("b", TTL)

    harness.hub.subscribe(revive)
    harness.touch("a", 0.0)
    harness.touch("b", 0.0)
    harness.table.expire(TTL)

    assert announced(harness)[2:] == [
        ("GroupEvicted", "a"),
        ("GroupEvicted", "b"),
        ("GroupCreated", "b"),
    ]


def test_the_newcomer_is_announced_before_what_a_listener_does_next() -> None:
    harness = Harness(max_active_groups=1)

    def try_again(event: LimitfulEvent) -> None:
        if isinstance(event, GroupEvicted):
            with pytest.raises(GroupCapacityReachedError):
                harness.start("a", TTL)

    harness.hub.subscribe(try_again)
    harness.touch("a", 0.0)
    harness.start("new", TTL)

    assert announced(harness)[1:] == [
        ("GroupEvicted", "a"),
        ("GroupCreated", "new"),
        ("GroupCapacityReached", "a"),
    ]


def test_a_nested_call_from_configure_group_keeps_the_order_of_what_happened() -> None:
    def configure(key: str) -> GroupConfig:
        if key == "new":
            harness.start("a", TTL)  # re-creates the group the sweep just removed
        return one_slot(key)

    harness = Harness(max_active_groups=2, configure_group=configure)
    harness.touch("a", 0.0)
    harness.touch("b", 0.0)
    harness.start("new", TTL)

    assert announced(harness)[2:] == [
        ("GroupEvicted", "a"),
        ("GroupEvicted", "b"),
        ("GroupCreated", "a"),
        ("GroupCreated", "new"),
    ]


# --- a child that cannot close -----------------------------------------------


async def test_a_failing_close_loses_no_event_and_fails_nobody(
    loop_errors: list[dict[str, Any]],
) -> None:
    harness = Harness()
    for key in ("a", SECRET, "c"):
        harness.touch(key, 0.0)
    failure = RuntimeError("close failed")
    harness.built[1].close_error = failure

    assert harness.table.expire(TTL) == ["a", SECRET, "c"]

    assert [event.group for event in harness.recorder.of_type(GroupEvicted)] == ["a", SECRET, "c"]
    assert harness.table.snapshot(global_concurrency=None).evictions == 3
    [context] = loop_errors
    assert context["exception"] is failure
    assert "tenants" in context["message"]
    assert SECRET not in repr(context)


async def test_a_newcomer_is_admitted_when_an_evicted_child_cannot_close(
    loop_errors: list[dict[str, Any]],
) -> None:
    harness = Harness(max_active_groups=1)
    harness.touch("a", 0.0).close_error = RuntimeError("close failed")

    child = harness.start("new", TTL)

    assert (child.key, child.work) == ("new", 1)
    assert len(loop_errors) == 1


def test_a_failing_close_outside_a_loop_is_still_reported(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    reported: list[BaseException] = []
    monkeypatch.setattr(sys, "excepthook", lambda kind, error, trace: reported.append(error))
    harness = Harness()
    failure = RuntimeError("close failed")
    harness.touch("a", 0.0).close_error = failure

    assert harness.table.expire(TTL) == ["a"]

    assert reported == [failure]


def test_an_eviction_is_announced_even_if_close_raises_a_base_exception() -> None:
    harness = Harness()
    harness.touch("a", 0.0).close_error = Abort()

    with pytest.raises(Abort):
        harness.table.expire(TTL)

    assert [event.group for event in harness.recorder.of_type(GroupEvicted)] == ["a"]


# --- keys are secrets --------------------------------------------------------


def assert_silent_about_the_key(error: BaseException) -> None:
    assert SECRET not in str(error)
    assert SECRET not in repr(error)


@pytest.mark.parametrize("failing", ["configure_group", "create_child"])
def test_a_resolution_failure_keeps_the_key_out_of_its_message(failing: str) -> None:
    def fail(*args: object) -> Any:
        raise LookupError("no such row")

    table: GroupTable[FakeChild] = GroupTable(
        configure_group=fail if failing == "configure_group" else one_slot,
        create_child=fail if failing == "create_child" else FakeChild,
        idle_time_to_live=TTL,
        max_active_groups=1,
        source="tenants",
        hub=EventHub(),
    )

    with pytest.raises(GroupResolutionError) as caught:
        table.submit(SECRET, 0.0, lambda child: child)

    assert caught.value.group == SECRET
    assert_silent_about_the_key(caught.value)


def test_a_recursive_configuration_and_a_refusal_do_not_name_the_key() -> None:
    def configure(key: str) -> GroupConfig:
        if key == SECRET:
            harness.start(key, 0.0)
        return one_slot(key)

    harness = Harness(max_active_groups=1, configure_group=configure)
    with pytest.raises(GroupResolutionError) as recursive:
        harness.start(SECRET, 0.0)
    assert recursive.value.__cause__ is not None
    assert_silent_about_the_key(recursive.value.__cause__)

    harness.start("other", 0.0)
    with pytest.raises(GroupCapacityReachedError) as refused:
        harness.start(SECRET, 0.0)
    assert_silent_about_the_key(refused.value)


# --- the submission is synchronous -------------------------------------------


def test_an_async_submission_callback_is_refused() -> None:
    harness = Harness()

    async def into(child: FakeChild) -> None:
        child.work += 1

    # filterwarnings=error would fail the run if the coroutine were left un-awaited.
    with pytest.raises(TypeError, match="synchronous"):
        _ = harness.table.submit("a", 0.0, into)

    assert harness.table.next_expiry() == TTL


def test_a_submission_callback_may_not_return_something_to_await() -> None:
    class Pending:
        def __await__(self) -> Generator[None, None, None]:
            yield

    harness = Harness()

    with pytest.raises(TypeError, match="synchronous"):
        _ = harness.table.submit("a", 0.0, lambda child: Pending())


def test_a_busy_and_idle_group_does_not_pile_up_expiry_records() -> None:
    harness = Harness()
    for n in range(1_000):
        harness.touch("a", float(n))
    assert len(harness.table._expiries) < 100
    assert harness.table.next_expiry() == 999.0 + TTL
