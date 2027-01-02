"""Disposing a dynamic group table: every child closed, whatever goes wrong on the way."""

import gc
import sys
import weakref
from collections.abc import ItemsView, Iterator, KeysView, ValuesView
from typing import Any

import pytest
from _groups_helpers import TTL, FakeChild, Harness, one_slot

from limitful import ControllerClosedError, GroupConfig, GroupResolutionError
from limitful._events import EventHub
from limitful._groups import GroupTable

SECRET = "sk-live-SECRET"


class Abort(BaseException):
    """Not an `Exception`, like a `KeyboardInterrupt`."""


class CountingDict(dict[str, Any]):
    """Counts the walks started over it."""

    walks = 0

    def __iter__(self) -> Iterator[str]:
        self.walks += 1
        return super().__iter__()

    def keys(self) -> KeysView[str]:  # type: ignore[override]
        self.walks += 1
        return super().keys()

    def values(self) -> ValuesView[Any]:  # type: ignore[override]
        self.walks += 1
        return super().values()

    def items(self) -> ItemsView[str, Any]:  # type: ignore[override]
        self.walks += 1
        return super().items()


@pytest.fixture
def excepthook(monkeypatch: pytest.MonkeyPatch) -> list[BaseException]:
    """What was reported outside an event loop."""
    reported: list[BaseException] = []
    monkeypatch.setattr(sys, "excepthook", lambda kind, error, trace: reported.append(error))
    return reported


@pytest.mark.parametrize("groups", [1, 500])
def test_disposing_does_not_walk_the_groups_once_per_group(groups: int) -> None:
    # A walk from the front of a dict steps over every slot deleted before it,
    # so one walk per group is quadratic and stalls the loop for seconds.
    harness = Harness(max_active_groups=groups)
    for number in range(groups):
        harness.touch(str(number), 0.0)
    counted = CountingDict(harness.table._entries)
    harness.table._entries = counted

    harness.table.dispose()

    assert counted.walks <= 2  # one to check for live work, one to close
    assert [child.closed for child in harness.built] == [1] * groups


# --- while a group is being made ---------------------------------------------


def test_disposing_during_configure_group_closes_the_table() -> None:
    def configure(key: str) -> GroupConfig:
        if key == "new":
            harness.table.dispose()
        return one_slot(key)

    harness = Harness(configure_group=configure)
    old = harness.touch("old", 0.0)

    with pytest.raises(ControllerClosedError):
        harness.start("new", 1.0)

    assert old.closed == 1
    assert harness.built == [old]
    assert harness.table.children() == []


def test_disposing_while_the_child_is_built_closes_the_new_child() -> None:
    built: list[FakeChild] = []

    def create_child(key: str, config: GroupConfig) -> FakeChild:
        table.dispose()
        built.append(FakeChild(key, config))
        return built[-1]

    table: GroupTable[FakeChild] = GroupTable(
        configure_group=one_slot,
        create_child=create_child,
        idle_time_to_live=TTL,
        max_active_groups=2,
        source="tenants",
        hub=EventHub(),
    )

    with pytest.raises(ControllerClosedError):
        table.submit("new", 0.0, lambda child: child)

    assert [child.closed for child in built] == [1]
    assert table.children() == []


def test_disposing_during_configure_group_still_refuses_live_work() -> None:
    def configure(key: str) -> GroupConfig:
        if key == "new":
            harness.table.dispose()
        return one_slot(key)

    harness = Harness(configure_group=configure)
    busy = harness.start("busy", 0.0)

    with pytest.raises(GroupResolutionError) as caught:
        harness.start("new", 1.0)

    assert "live work" in str(caught.value.__cause__)
    assert busy.closed == 0
    harness.start("other", 2.0)  # still open


# --- a child that cannot close -----------------------------------------------


async def test_dispose_closes_every_child_then_raises_the_first_failure(
    loop_errors: list[dict[str, Any]],
) -> None:
    harness = Harness()
    first, second = RuntimeError("a cannot close"), RuntimeError("c cannot close")
    harness.touch("a", 0.0).close_error = first
    harness.touch("b", 0.0)
    harness.touch(SECRET, 0.0).close_error = second

    with pytest.raises(RuntimeError) as caught:
        harness.table.dispose()

    assert caught.value is first
    assert [child.closed for child in harness.built] == [1, 1, 1]
    assert harness.table.children() == []
    assert harness.table.snapshot(global_concurrency=None).active_groups == 0
    [context] = loop_errors  # the caller has the first; the others are not lost
    assert context["exception"] is second
    assert SECRET not in repr(context)
    harness.table.dispose()  # nothing left, and nothing raised twice


def test_dispose_does_not_raise_the_failure_of_an_eviction(
    excepthook: list[BaseException],
) -> None:
    def configure(key: str) -> GroupConfig:
        if key == "new":
            harness.table.dispose()
        return one_slot(key)

    harness = Harness(max_active_groups=1, configure_group=configure)
    failure = RuntimeError("cannot close")
    harness.touch("a", 0.0).close_error = failure

    # "a" is evicted to make room, and the table is disposed with that failure pending.
    with pytest.raises(ControllerClosedError):
        harness.start("new", TTL)

    assert excepthook == [failure]


# --- interrupted -------------------------------------------------------------


def test_an_interrupted_dispose_can_be_finished(excepthook: list[BaseException]) -> None:
    harness = Harness()
    failure = RuntimeError("a cannot close")
    harness.touch("a", 0.0).close_error = failure
    harness.touch("b", 0.0).close_error = Abort()
    harness.touch(SECRET, 0.0)

    with pytest.raises(Abort):
        harness.table.dispose()

    assert [child.closed for child in harness.built] == [1, 1, 0]
    assert excepthook == [failure]  # not lost with the interruption
    assert [key for key, _ in harness.table.children()] == [SECRET]
    harness.table.observe(SECRET, 1.0)  # a late end of work is harmless
    assert harness.table.next_expiry() is None

    harness.table.dispose()

    assert [child.closed for child in harness.built] == [1, 1, 1]
    assert harness.table.children() == []


def test_observing_after_an_interrupted_dispose_raises_nothing() -> None:
    # A `KeyError` here would put a raw key, often a credential, in a message.
    harness = Harness()
    harness.touch("a", 0.0).close_error = Abort()
    harness.touch(SECRET, 0.0)
    with pytest.raises(Abort):
        harness.table.dispose()

    harness.table.observe(SECRET, 1.0)


def test_a_child_that_disposes_the_table_again_closes_each_child_once() -> None:
    harness = Harness()
    for key in ("a", "b", "c"):
        harness.touch(key, 0.0)
    harness.built[0].on_close = harness.table.dispose

    harness.table.dispose()

    assert [child.closed for child in harness.built] == [1, 1, 1]
    assert harness.table.snapshot(global_concurrency=None).active_groups == 0


def test_a_disposed_table_keeps_no_child_alive() -> None:
    alive: list[weakref.ReferenceType[FakeChild]] = []

    def create_child(key: str, config: GroupConfig) -> FakeChild:
        child = FakeChild(key, config)
        alive.append(weakref.ref(child))
        return child

    table: GroupTable[FakeChild] = GroupTable(
        configure_group=one_slot,
        create_child=create_child,
        idle_time_to_live=TTL,
        max_active_groups=2,
        source="tenants",
        hub=EventHub(),
    )
    table.submit("idle", 0.0, lambda child: None)
    running = table.submit("ran", 0.0, _start)
    running.work = 0  # ended unannounced: this one is on the other list
    del running

    table.dispose()
    gc.collect()

    assert [ref() for ref in alive] == [None, None]


def _start(child: FakeChild) -> FakeChild:
    child.work += 1
    return child
