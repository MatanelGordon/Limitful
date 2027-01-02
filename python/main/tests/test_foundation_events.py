"""Event values, `Subscription`, and the hub resources emit through."""

import asyncio
import dataclasses
from collections.abc import Callable
from typing import Any

import pytest

from limitful import (
    AdaptivePolicyFailed,
    AttemptFailed,
    BatchFinished,
    BatchStarted,
    CallCoalesced,
    CompensationFailed,
    CreditsSpent,
    EffectiveLimitChanged,
    GroupCapacityReached,
    GroupCreated,
    GroupEvicted,
    ItemCarriedOver,
    JobFinished,
    JobQueued,
    JobRejected,
    JobStarted,
    LimitfulEvent,
    Ok,
    PeerEvicted,
    ProbeFailed,
    ProbeRefreshed,
    RetryEvent,
    RetryFinished,
    StateChanged,
    Subscription,
    SynchronizationDegraded,
    SynchronizationRecovered,
)
from limitful._events import EventHub

ERROR = ValueError("boom")

SAMPLES: list[tuple[LimitfulEvent, tuple[str, ...]]] = [
    (JobQueued("s", 1.0, "j", "t", None, 2), ("job_id", "task_name", "group", "queue_depth")),
    (JobStarted("s", 1.0, "j", "t", "g", 0.5), ("job_id", "task_name", "group", "queued_for")),
    (
        JobFinished("s", 1.0, "j", "t", None, "failed", 0.5, ERROR),
        ("job_id", "task_name", "group", "outcome", "duration", "error"),
    ),
    (
        JobRejected("s", 1.0, "j", "t", None, "queue-full"),
        ("job_id", "task_name", "group", "reason"),
    ),
    (CallCoalesced("s", 1.0, "j", "t", None), ("job_id", "task_name", "group")),
    (StateChanged("s", 1.0, "running", "draining"), ("previous", "current")),
    (
        EffectiveLimitChanged("s", 1.0, 8, 8, 4, "slow"),
        ("nominal", "previous", "current", "reason"),
    ),
    (AdaptivePolicyFailed("s", 1.0, ERROR, 4), ("error", "effective")),
    (CreditsSpent("s", 1.0, "j", 1, 9), ("job_id", "cost", "remaining")),
    (GroupCreated("s", 1.0, "g", 1), ("group", "active_groups")),
    (GroupEvicted("s", 1.0, "g", 0, 30.0), ("group", "active_groups", "idle_for")),
    (GroupCapacityReached("s", 1.0, "g", 5), ("group", "active_groups")),
    (BatchStarted("s", 1.0, "b", 3, None, "size"), ("batch_id", "size", "weight", "reason")),
    (BatchFinished("s", 1.0, "b", "succeeded", 0.1), ("batch_id", "outcome", "duration", "error")),
    (ItemCarriedOver("s", 1.0, 4, 7), ("weight", "batch_weight")),
    (CompensationFailed("s", 1.0, "b", ERROR, ("item",)), ("batch_id", "error", "affected")),
    (
        AttemptFailed("s", 1.0, 1, ERROR, "transient-failure", 0.1),
        ("attempt", "error", "classified_as", "next_delay"),
    ),
    (RetryFinished("s", 1.0, "j", 3, Ok(None)), ("job_id", "attempts", "outcome")),
    (ProbeRefreshed("s", 1.0, 2, 0.1), ("generation", "duration")),
    (ProbeFailed("s", 1.0, ERROR, 3), ("error", "consecutive_failures")),
    (SynchronizationDegraded("s", 1.0, "scope", "down", 2), ("scope", "reason", "live_instances")),
    (SynchronizationRecovered("s", 1.0, 4.0), ("degraded_for",)),
    (PeerEvicted("s", 1.0, "i-2", 1), ("instance_id", "live_instances")),
]
IDS = [type(event).__name__ for event, _ in SAMPLES]


def _state(source: str = "s") -> StateChanged:
    return StateChanged(source, 0.0, "running", "draining")


@pytest.mark.parametrize(("event", "fields"), SAMPLES, ids=IDS)
def test_event_payload(event: LimitfulEvent, fields: tuple[str, ...]) -> None:
    names = tuple(field.name for field in dataclasses.fields(event))

    assert names == ("source", "occurred_at", *fields)
    assert isinstance(event, LimitfulEvent)
    assert (event.source, event.occurred_at) == ("s", 1.0)


# OB-006 (helper only): payloads cannot be edited by a handler.
@pytest.mark.parametrize(("event", "fields"), SAMPLES, ids=IDS)
def test_events_are_frozen_and_slotted(event: LimitfulEvent, fields: tuple[str, ...]) -> None:
    assert not hasattr(event, "__dict__")
    for name in ("source", *fields):
        with pytest.raises(dataclasses.FrozenInstanceError):
            setattr(event, name, None)


def test_compensation_failure_must_state_the_affected_items() -> None:
    with pytest.raises(TypeError, match="affected"):
        CompensationFailed("s", 0.0, "b", ERROR)  # type: ignore[call-arg]  # the point of the test


def test_retry_events_share_a_base() -> None:
    assert issubclass(AttemptFailed, RetryEvent)
    assert issubclass(RetryFinished, RetryEvent)


def test_events_match_by_class_and_keyword() -> None:
    match JobFinished("s", 1.0, "j", "t", None, "failed", 0.5, ERROR):
        case JobFinished(task_name=task, outcome="failed", error=error):
            assert (task, error) == ("t", ERROR)
        case _:
            pytest.fail("no match")


# OB-002 (helper only): with no handler subscribed, emitting does nothing and nothing throws.
def test_emitting_without_listeners() -> None:
    hub = EventHub()

    assert hub.has_listeners is False
    hub.emit(_state())


def test_has_listeners_follows_subscriptions() -> None:
    hub = EventHub()

    first = hub.subscribe(lambda _event: None)
    second = hub.subscribe(lambda _event: None)
    assert hub.has_listeners
    first()
    assert hub.has_listeners
    second()

    assert not hub.has_listeners


def test_delivery_is_synchronous_and_in_subscription_order() -> None:
    hub = EventHub()
    seen: list[str] = []
    hub.subscribe(lambda _event: seen.append("a"))
    hub.subscribe(lambda _event: seen.append("b"))
    hub.subscribe(lambda _event: seen.append("c"))

    hub.emit(_state())

    assert seen == ["a", "b", "c"]


def test_the_same_listener_can_subscribe_twice() -> None:
    hub = EventHub()
    seen: list[LimitfulEvent] = []
    first = hub.subscribe(seen.append)
    hub.subscribe(seen.append)

    first()
    hub.emit(_state())

    assert len(seen) == 1


# OB-003 (helper only): a throwing handler neither breaks the emitter nor other handlers.
async def test_a_raising_listener_is_isolated(loop_errors: list[dict[str, Any]]) -> None:
    hub = EventHub()
    seen: list[LimitfulEvent] = []
    failure = RuntimeError("policy bug")

    def broken(_event: LimitfulEvent) -> None:
        raise failure

    hub.subscribe(broken)
    hub.subscribe(seen.append)
    event = _state()

    hub.emit(event)
    hub.emit(event)

    assert seen == [event, event]
    assert [context["exception"] for context in loop_errors] == [failure, failure]
    assert loop_errors[0]["event"] == "StateChanged"
    assert loop_errors[0]["listener"] is broken


# OB-003 (helper only): a handler's own CancelledError does not cancel the emitting task.
async def test_a_listener_raising_cancelled_error_is_isolated(
    loop_errors: list[dict[str, Any]],
) -> None:
    hub = EventHub()

    def broken(_event: LimitfulEvent) -> None:
        raise asyncio.CancelledError

    hub.subscribe(broken)

    hub.emit(_state())
    await asyncio.sleep(0)

    assert len(loop_errors) == 1


def test_a_raising_listener_outside_a_loop_is_still_reported(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    reported: list[BaseException] = []
    monkeypatch.setattr("sys.excepthook", lambda _type, error, _tb: reported.append(error))
    hub = EventHub()

    def broken(_event: LimitfulEvent) -> None:
        raise KeyError("x")

    hub.subscribe(broken)

    hub.emit(_state())

    assert isinstance(reported[0], KeyError)


@pytest.mark.parametrize("control", [KeyboardInterrupt, SystemExit])
def test_process_control_exceptions_are_not_swallowed(control: type[BaseException]) -> None:
    hub = EventHub()
    seen: list[LimitfulEvent] = []

    def stop(_event: LimitfulEvent) -> None:
        raise control

    subscription = hub.subscribe(stop)
    hub.subscribe(seen.append)
    with pytest.raises(control):
        hub.emit(_state("first"))
    subscription()

    hub.emit(_state("second"))

    assert [event.source for event in seen] == ["second"]


def test_unsubscribing_during_delivery_stops_that_listener_at_once() -> None:
    hub = EventHub()
    seen: list[str] = []
    subscriptions: list[Subscription] = []

    def first(_event: LimitfulEvent) -> None:
        seen.append("first")
        for subscription in subscriptions:
            subscription()

    subscriptions.append(hub.subscribe(first))
    subscriptions.append(hub.subscribe(lambda _event: seen.append("second")))
    hub.subscribe(lambda _event: seen.append("third"))

    hub.emit(_state())

    assert seen == ["first", "third"]


def test_subscribing_during_delivery_starts_with_the_next_event() -> None:
    hub = EventHub()
    late: list[str] = []

    def add(_event: LimitfulEvent) -> None:
        hub.subscribe(lambda event: late.append(event.source))
        first()

    first = hub.subscribe(add)

    hub.emit(_state("one"))
    hub.emit(_state("two"))

    assert late == ["two"]


def test_an_event_emitted_by_a_listener_keeps_commit_order() -> None:
    hub = EventHub()
    seen: list[tuple[str, str]] = []

    def chain(event: LimitfulEvent) -> None:
        seen.append(("a", event.source))
        if event.source == "one":
            hub.emit(_state("two"))

    hub.subscribe(chain)
    hub.subscribe(lambda event: seen.append(("b", event.source)))

    hub.emit(_state("one"))

    assert seen == [("a", "one"), ("b", "one"), ("a", "two"), ("b", "two")]


def test_subscription_is_idempotent() -> None:
    calls: list[None] = []
    subscription = Subscription(lambda: calls.append(None))

    subscription()
    subscription()
    with subscription:
        pass

    assert len(calls) == 1


def test_subscription_is_a_context_manager() -> None:
    hub = EventHub()
    seen: list[LimitfulEvent] = []

    with hub.subscribe(seen.append) as subscription:
        assert isinstance(subscription, Subscription)
        hub.emit(_state("inside"))
    hub.emit(_state("outside"))

    assert [event.source for event in seen] == ["inside"]


def test_subscription_unsubscribes_when_the_block_raises() -> None:
    hub = EventHub()

    with pytest.raises(LookupError), hub.subscribe(lambda _event: None):
        raise LookupError

    assert not hub.has_listeners


def test_an_async_listener_is_refused() -> None:
    async def listener(_event: LimitfulEvent) -> None: ...

    with pytest.raises(TypeError, match="async"):
        EventHub().subscribe(listener)  # type: ignore[arg-type]  # the untyped caller


def test_a_listener_must_be_callable() -> None:
    with pytest.raises(TypeError, match="callable"):
        EventHub().subscribe(3)  # type: ignore[arg-type]  # the untyped caller's mistake


def test_a_late_subscriber_gets_nothing_emitted_before_it_subscribed() -> None:
    hub = EventHub()
    late: list[str] = []

    def chain(event: LimitfulEvent) -> None:
        if event.source == "one":
            hub.emit(_state("queued-before"))
            hub.subscribe(lambda later: late.append(later.source))
            hub.emit(_state("emitted-after"))

    hub.subscribe(chain)

    hub.emit(_state("one"))

    assert late == ["emitted-after"]


def test_a_batch_is_delivered_whole_before_anything_a_listener_emits() -> None:
    hub = EventHub()
    first: list[str] = []
    second: list[str] = []

    def reply(event: LimitfulEvent) -> None:
        first.append(event.source)
        if event.source == "one":
            hub.emit_all([_state("reply-1"), _state("reply-2")])
        if event.source == "reply-1":
            hub.emit(_state("later"))

    hub.subscribe(reply)
    hub.subscribe(lambda event: second.append(event.source))

    hub.emit_all([_state("one"), _state("two")])

    assert first == second == ["one", "two", "reply-1", "reply-2", "later"]


def test_a_listener_added_during_a_batch_gets_none_of_it() -> None:
    hub = EventHub()
    late: list[str] = []

    def join(event: LimitfulEvent) -> None:
        if event.source == "one":
            hub.subscribe(lambda later: late.append(later.source))

    hub.subscribe(join)

    hub.emit_all([_state("one"), _state("two")])
    hub.emit(_state("three"))

    assert late == ["three"]


def test_an_empty_batch_and_no_listeners_do_nothing() -> None:
    hub = EventHub()
    hub.emit_all([_state("unheard")])
    seen: list[LimitfulEvent] = []
    hub.subscribe(seen.append)

    hub.emit_all([])

    assert seen == []


# A dynamic group key is the caller's secret, and no library message may carry it.
async def test_the_logged_report_of_a_raising_listener_carries_no_event_field(
    caplog: pytest.LogCaptureFixture,
) -> None:
    asyncio.get_running_loop().set_exception_handler(None)  # asyncio's own, which logs
    hub = EventHub()

    def broken(_event: LimitfulEvent) -> None:
        raise RuntimeError("policy bug")

    hub.subscribe(broken)
    event = GroupCreated("tenants", 987654.125, "sk-live-SECRET", 31337)

    hub.emit(event)

    for shown in ("GroupCreated", "'tenants'", "broken", "policy bug"):
        assert shown in caplog.text
    for hidden in ("sk-live-SECRET", "987654.125", "occurred_at", "group=", "active_groups"):
        assert hidden not in caplog.text


class _RefusesRepr(str):
    def __repr__(self) -> str:
        raise RuntimeError("hostile")


async def test_a_listener_report_survives_a_hostile_source(
    loop_errors: list[dict[str, Any]],
) -> None:
    hub = EventHub()

    def broken(_event: LimitfulEvent) -> None:
        raise KeyError("x")

    hub.subscribe(broken)

    hub.emit(_state(_RefusesRepr("s")))

    assert "source _RefusesRepr" in loop_errors[0]["message"]


def _one(hub: EventHub, event: LimitfulEvent) -> None:
    hub.emit(event)


def _batch_of_one(hub: EventHub, event: LimitfulEvent) -> None:
    hub.emit_all((event,))


def _every_reentrant_case(emit: Callable[[EventHub, LimitfulEvent], None]) -> list[str]:
    hub = EventHub()
    log: list[str] = []
    subscriptions: list[Subscription] = []
    emit(hub, _state("unheard"))

    def late(event: LimitfulEvent) -> None:
        log.append(f"late:{event.source}")

    def first(event: LimitfulEvent) -> None:
        log.append(f"first:{event.source}")
        if event.source == "one":
            emit(hub, _state("nested"))
            hub.subscribe(late)
            subscriptions[0]()  # "second" must not hear "one" any more
            emit(hub, _state("after-joining"))
        elif event.source == "nested":
            emit(hub, _state("nested-twice"))
        elif event.source == "fails":
            emit(hub, _state("from-a-failing-listener"))
            raise ValueError("listener")
        elif event.source == "stop":
            emit(hub, _state("left-queued"))
            raise KeyboardInterrupt

    hub.subscribe(first)
    subscriptions.append(hub.subscribe(lambda event: log.append(f"second:{event.source}")))
    emit(hub, _state("one"))
    emit(hub, _state("fails"))
    with pytest.raises(KeyboardInterrupt):
        emit(hub, _state("stop"))
    emit(hub, _state("next"))
    return log


def test_emit_delivers_exactly_as_a_batch_of_one(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("sys.excepthook", lambda _type, _error, _traceback: None)

    one, batch = _every_reentrant_case(_one), _every_reentrant_case(_batch_of_one)

    assert one == batch
    assert one == [
        "first:one",
        "first:nested",
        "first:after-joining",
        "late:after-joining",
        "first:nested-twice",
        "late:nested-twice",
        "first:fails",
        "late:fails",
        "first:from-a-failing-listener",
        "late:from-a-failing-listener",
        "first:stop",
        "first:left-queued",
        "late:left-queued",
        "first:next",
        "late:next",
    ]
