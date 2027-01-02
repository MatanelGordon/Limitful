"""`RedisHealthcheck`: membership, heartbeats, peer cleanup and health."""

import asyncio
from datetime import timedelta
from typing import Any

import pytest
from _redis_helpers import HEARTBEAT_EVERY, MEMBERS, PREFIX, STALE_AFTER, Link, entries, healthcheck

from limitful import (
    ControllerClosedError,
    PeerEvicted,
    StateChanged,
    SynchronizationDegraded,
    SynchronizationRecovered,
)
from limitful.redis import RedisHealthcheck
from limitful.testing import EventRecorder, FakeRedisAdapter, ManualClock, settle


@pytest.fixture
def server(clock: ManualClock) -> FakeRedisAdapter:
    return FakeRedisAdapter(clock=clock)


def members(server: FakeRedisAdapter) -> dict[str, float]:
    return entries(server, MEMBERS)


def build(server: FakeRedisAdapter, **options: Any) -> RedisHealthcheck:
    arguments: dict[str, Any] = {
        "key_prefix": PREFIX,
        "heartbeat_every": HEARTBEAT_EVERY,
        "stale_after": STALE_AFTER,
    }
    arguments.update(options)
    return RedisHealthcheck(server, **arguments)


@pytest.mark.parametrize(
    ("options", "message"),
    [
        (
            {"heartbeat_every": 30.0, "stale_after": 20.0},
            r"stale_after \(20\) must be at least 60.5",
        ),
        ({"heartbeat_every": 20.0, "stale_after": 20.0}, "at least 40.5"),
        ({"key_prefix": ""}, "key_prefix"),
        ({"key_prefix": "app:{tag}"}, "key_prefix"),
        ({"heartbeat_every": 0.0}, "heartbeat_every"),
        ({"stale_after": -1.0}, "stale_after"),
        ({"backend_timeout": 0.0}, "backend_timeout"),
        ({"instance_id": ""}, "instance_id"),
    ],
)
def test_misconfiguration_is_rejected_at_construction(
    clock: ManualClock, server: FakeRedisAdapter, options: dict[str, Any], message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        build(server, clock=clock, **options)


@pytest.mark.parametrize(
    "options", [{"key_prefix": 3}, {"instance_id": 7}, {"heartbeat_every": "10"}]
)
def test_an_option_of_the_wrong_type_is_rejected(
    server: FakeRedisAdapter, options: dict[str, Any]
) -> None:
    with pytest.raises(TypeError):
        build(server, **options)


def test_durations_may_be_timedeltas(server: FakeRedisAdapter) -> None:
    health = build(server, heartbeat_every=timedelta(seconds=1), stale_after=timedelta(seconds=3))

    assert health.name.startswith("redis-healthcheck")


async def test_nothing_happens_before_first_use(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    link = Link(server, clock=clock)
    health = healthcheck(link, clock)
    await settle()

    assert link.calls == []
    assert clock.pending_timers == 0
    assert health.snapshot().state == "healthy"


async def test_closing_an_unused_healthcheck_touches_nothing(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    link = Link(server, clock=clock)

    await healthcheck(link, clock).aclose()

    assert link.calls == []


# RDS-001: membership is a sorted set, added and removed by id; the count is its cardinality.
async def test_membership_is_a_sorted_set_and_the_count_is_its_cardinality(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    async with healthcheck(server, clock, instance_id="a") as first:
        async with healthcheck(server, clock, instance_id="b") as second:
            await clock.advance(HEARTBEAT_EVERY)

            assert set(members(server)) == {"a", "b"}
            assert first.snapshot().live_instances == 2
            assert second.snapshot().live_instances == 2
        await clock.advance(HEARTBEAT_EVERY)

        assert set(members(server)) == {"a"}
        assert first.snapshot().live_instances == 1


# RDS-002: adding the same id again does not change the count.
async def test_a_repeated_add_of_one_id_counts_once(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    async with (
        healthcheck(server, clock, instance_id="a") as first,
        healthcheck(server, clock, instance_id="a"),
    ):
        await clock.advance(HEARTBEAT_EVERY * 3)

        assert list(members(server)) == ["a"]
        assert first.snapshot().live_instances == 1


# RDS-003: removing the same id again is harmless.
async def test_a_repeated_remove_of_one_id_is_harmless(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    first = healthcheck(server, clock, instance_id="a")
    twin = healthcheck(server, clock, instance_id="a")
    other = healthcheck(server, clock, instance_id="b")
    async with other:
        async with first, twin:
            pass

        assert set(members(server)) == {"b"}


# RDS-007: the heartbeat refreshes the instance's score on the configured interval.
async def test_the_heartbeat_refreshes_the_score_on_the_interval(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    async with healthcheck(server, clock, instance_id="a"):
        joined = members(server)["a"]

        await clock.advance(HEARTBEAT_EVERY - 0.001)
        assert members(server)["a"] == joined

        await clock.advance(0.001)
        assert members(server)["a"] == joined + HEARTBEAT_EVERY * 1000


# RDS-020: scores come from Redis server time, never from the instance's clock.
async def test_the_score_is_the_server_time_not_the_instance_clock() -> None:
    server_clock = ManualClock(start=500.0)
    local = ManualClock(start=90_000.0)
    server = FakeRedisAdapter(clock=server_clock)

    async with healthcheck(server, local, instance_id="a"):
        joined = members(server)["a"]
        assert joined == await server.server_time() * 1000

        await local.advance(HEARTBEAT_EVERY)
        assert members(server)["a"] == joined

        await server_clock.advance(3.0)
        await local.advance(HEARTBEAT_EVERY)
        assert members(server)["a"] == joined + 3000


# RDS-008: any peer removes members older than the staleness threshold; the count drops.
# SP-022: every healthy instance removes peers whose heartbeat is stale.
async def test_a_peer_removes_a_member_that_went_stale(
    clock: ManualClock, server: FakeRedisAdapter, recorder: EventRecorder
) -> None:
    link = Link(server, clock=clock)
    dead = healthcheck(link, clock, instance_id="dead")
    await dead.__aenter__()
    async with healthcheck(server, clock, instance_id="alive") as alive:
        alive.subscribe(recorder)
        link.down()

        await clock.advance(STALE_AFTER)
        assert set(members(server)) == {"dead", "alive"}, "not older than the threshold yet"
        assert alive.snapshot().live_instances == 2

        await clock.advance(HEARTBEAT_EVERY)
        assert set(members(server)) == {"alive"}
        assert alive.snapshot().live_instances == 1
        assert [(e.instance_id, e.live_instances) for e in recorder.of_type(PeerEvicted)] == [
            ("dead", 1)
        ]
    link.up()
    await dead.aclose()


# SP-023: two instances cleaning up the same dead peer leave one consistent result.
async def test_two_instances_cleaning_up_one_dead_peer_agree(
    clock: ManualClock, server: FakeRedisAdapter, recorder: EventRecorder
) -> None:
    link = Link(server, clock=clock)
    dead = healthcheck(link, clock, instance_id="dead")
    await dead.__aenter__()
    async with (
        healthcheck(server, clock, instance_id="a") as first,
        healthcheck(server, clock, instance_id="b") as second,
    ):
        first.subscribe(recorder)
        second.subscribe(recorder)
        link.down()

        await clock.advance(STALE_AFTER + HEARTBEAT_EVERY * 2)

        assert set(members(server)) == {"a", "b"}
        assert first.snapshot().live_instances == 2
        assert second.snapshot().live_instances == 2
        assert [event.instance_id for event in recorder.of_type(PeerEvicted)] == ["dead"]
    link.up()
    await dead.aclose()


# RDS-009: a clean shutdown removes the process's own member.
# RDS-005: and no other one.
async def test_a_clean_shutdown_removes_only_its_own_member(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    async with healthcheck(server, clock, instance_id="b"):
        async with healthcheck(server, clock, instance_id="a"):
            assert set(members(server)) == {"a", "b"}

        assert set(members(server)) == {"b"}
    assert members(server) == {}
    assert clock.pending_timers == 0


async def test_the_default_instance_id_is_new_for_every_healthcheck(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    async with healthcheck(server, clock), healthcheck(server, clock):
        assert len(members(server)) == 2


# SP-010: degraded and recovered transitions are observable.
async def test_losing_and_regaining_redis_is_announced(
    clock: ManualClock, server: FakeRedisAdapter, recorder: EventRecorder
) -> None:
    link = Link(server, clock=clock)
    async with healthcheck(link, clock, instance_id="a") as health:
        health.subscribe(recorder)
        link.down()
        await clock.advance(HEARTBEAT_EVERY)
        assert health.snapshot().state == "degraded"
        await clock.advance(HEARTBEAT_EVERY * 2)

        degraded = recorder.of_type(SynchronizationDegraded)
        assert [(e.source, e.scope, e.live_instances) for e in degraded] == [(health.name, "*", 1)]
        assert degraded[0].reason == "backend-error: ConnectionError: the Redis call failed"

        link.up()
        await clock.advance(HEARTBEAT_EVERY)

        assert health.snapshot().state == "healthy"
        recovered = recorder.of_type(SynchronizationRecovered)
        assert [event.degraded_for for event in recovered] == [HEARTBEAT_EVERY * 3]


# SP-032: a call that takes longer than the timeout, 500 ms by default, marks Redis down.
async def test_a_call_slower_than_500_ms_marks_redis_down(
    clock: ManualClock, server: FakeRedisAdapter, recorder: EventRecorder
) -> None:
    link = Link(server, clock=clock)
    async with healthcheck(link, clock) as health:
        health.subscribe(recorder)
        link.stalled.add("heartbeat")
        await clock.advance(HEARTBEAT_EVERY)

        await clock.advance(0.499)
        assert health.snapshot().state == "healthy"

        await clock.advance(0.001)
        assert health.snapshot().state == "degraded"
        assert recorder.of_type(SynchronizationDegraded)[0].reason == "backend-timeout"
        link.up()


# SP-033: the timeout is configurable.
async def test_the_backend_timeout_is_configurable(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    link = Link(server, clock=clock)
    link.latency = 2.0
    health = healthcheck(link, clock, backend_timeout=3.0)
    entering = asyncio.create_task(health.__aenter__())
    await clock.advance(2.0)
    await entering

    assert health.snapshot().state == "healthy"

    link.latency = 0.0
    await health.aclose()


async def test_entering_waits_for_the_first_heartbeat_but_not_past_the_timeout(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    link = Link(server, clock=clock)
    link.stalled.add("heartbeat")
    health = healthcheck(link, clock)
    entering = asyncio.create_task(health.__aenter__())
    await settle()
    assert not entering.done()

    await clock.advance(0.5)

    assert entering.done()
    assert health.snapshot().state == "degraded"
    link.up()
    await health.aclose()


async def test_cancelling_the_entry_leaves_no_task_and_no_member(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    link = Link(server, clock=clock)
    gate = link.gates["heartbeat"] = asyncio.Event()
    health = healthcheck(link, clock, instance_id="a")
    entering = asyncio.create_task(health.__aenter__())
    await settle()

    entering.cancel()
    await settle()
    gate.set()
    with pytest.raises(asyncio.CancelledError):
        await entering
    await settle()

    assert members(server) == {}
    assert clock.pending_timers == 0


# The heartbeat in flight must not join again after the goodbye.
async def test_closing_waits_for_the_heartbeat_in_flight_before_leaving(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    link = Link(server, clock=clock)
    health = healthcheck(link, clock, instance_id="a")
    await health.__aenter__()
    gate = link.gates["heartbeat"] = asyncio.Event()
    await clock.advance(HEARTBEAT_EVERY)

    closing = asyncio.create_task(health.aclose())
    await settle()
    assert link.count("leave") == 0

    gate.set()
    await closing

    assert members(server) == {}


async def test_closing_during_an_outage_finishes_within_the_backend_timeout(
    clock: ManualClock, server: FakeRedisAdapter, loop_errors: list[dict[str, Any]]
) -> None:
    link = Link(server, clock=clock)
    health = healthcheck(link, clock)
    await health.__aenter__()
    link.stalled.update({"heartbeat", "leave"})
    await clock.advance(HEARTBEAT_EVERY)

    closing = asyncio.create_task(health.aclose())
    await clock.advance(1.0)

    assert closing.done()
    await closing
    assert clock.pending_timers == 0
    assert loop_errors == []


async def test_a_closed_healthcheck_cannot_be_entered(
    clock: ManualClock, server: FakeRedisAdapter, recorder: EventRecorder
) -> None:
    health = healthcheck(server, clock)
    health.subscribe(recorder)
    await health.aclose()

    with pytest.raises(ControllerClosedError):
        await health.__aenter__()
    assert [event.current for event in recorder.of_type(StateChanged)] == ["draining", "closed"]


async def test_a_reply_that_makes_no_sense_degrades_and_the_heartbeat_goes_on(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    class Broken(Link):
        broken = True

        async def evalsha_or_eval(self, script: str, sha1: str, keys: Any, args: Any, /) -> object:
            reply = await super().evalsha_or_eval(script, sha1, keys, args)
            return "nonsense" if self.broken else reply

    link = Broken(server, clock=clock)
    async with healthcheck(link, clock) as health:
        assert health.snapshot().state == "degraded"

        link.broken = False
        await clock.advance(HEARTBEAT_EVERY)

        assert health.snapshot().state == "healthy"


async def test_an_adapter_that_cancels_itself_is_a_backend_failure(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    class Cancelling(Link):
        async def evalsha_or_eval(self, script: str, sha1: str, keys: Any, args: Any, /) -> object:
            raise asyncio.CancelledError

    async with healthcheck(Cancelling(server, clock=clock), clock) as health:
        assert health.snapshot().state == "degraded"


async def test_one_healthcheck_works_on_one_loop_only(
    clock: ManualClock, server: FakeRedisAdapter
) -> None:
    health = healthcheck(server, clock)
    async with health:
        pass

    def use_elsewhere() -> None:
        asyncio.run(health.aclose())

    with pytest.raises(RuntimeError, match="another event loop"):
        await asyncio.to_thread(use_elsewhere)
