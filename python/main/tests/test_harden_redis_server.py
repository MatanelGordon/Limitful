"""Controllers on a real Redis while the server's state is taken from under them.

Set `LIMITFUL_TEST_REDIS_URL` to run these. Each test works under its own random
key prefix and touches only its own keys and connections, except `SCRIPT FLUSH`,
which costs other users of the server nothing but a re-sent script. Time on the
client side is manual, so nothing waits for a heartbeat; the only wall-clock
waits are guards on real replies.
"""

import asyncio
import os
import uuid
from collections.abc import AsyncIterator, Callable
from typing import Any, cast

import pytest
import pytest_asyncio
from redis.asyncio import Redis

from limitful import (
    CloseMode,
    RateController,
    SynchronizationDegraded,
    SynchronizationRecovered,
)
from limitful._redis._scripts import claim_keys, members_key
from limitful.redis import RedisHealthcheck, RedisPyAdapter, RedisSynchronization
from limitful.testing import EventRecorder, ManualClock

pytestmark = pytest.mark.redis

HEARTBEAT_EVERY = 5.0
STALE_AFTER = 600.0
PATIENCE = 10.0
LIMIT = 3


@pytest_asyncio.fixture
async def prefix() -> str:
    return f"limitful-harden-{uuid.uuid4().hex}"


@pytest_asyncio.fixture
async def admin(prefix: str) -> AsyncIterator[Redis]:
    client = Redis.from_url(os.environ["LIMITFUL_TEST_REDIS_URL"], socket_timeout=PATIENCE)
    try:
        await asyncio.wait_for(cast("Any", client.ping()), PATIENCE)
        yield client
    finally:
        keys = [key async for key in client.scan_iter(match=f"*{prefix}*")]
        if keys:
            await client.delete(*keys)
        await client.aclose()


async def until(condition: Callable[[], object], what: str) -> None:
    """Let real replies arrive until `condition` holds."""

    async def poll() -> None:
        while not condition():
            await asyncio.sleep(0.005)

    try:
        await asyncio.wait_for(poll(), PATIENCE)
    except TimeoutError:
        raise AssertionError(f"never happened: {what}") from None


async def pass_time(clock: ManualClock, seconds: float) -> None:
    """Move the clock in steps short enough that a reply arrives before its call times out."""
    for _ in range(round(seconds / 0.1)):
        await clock.advance(0.1)
        await asyncio.sleep(0.01)


async def kill_connections(admin: Redis, name: str) -> int:
    """Close the server side of every connection named `name`."""
    killed = 0
    for one in await cast("Any", admin.client_list()):
        if one.get("name") == name:
            killed += int(await cast("Any", admin.client_kill_filter(_id=one["id"])))
    return killed


class Node:
    """One instance: its own client, healthcheck, synchronizer and controller."""

    def __init__(self, prefix: str, name: str, clock: ManualClock) -> None:
        self.client_name = f"{prefix}-{name}"
        self.client = Redis.from_url(
            os.environ["LIMITFUL_TEST_REDIS_URL"],
            socket_timeout=PATIENCE,
            client_name=self.client_name,
        )
        self.adapter = RedisPyAdapter(self.client)
        self.health = RedisHealthcheck(
            self.adapter,
            key_prefix=prefix,
            heartbeat_every=HEARTBEAT_EVERY,
            stale_after=STALE_AFTER,
            instance_id=name,
            clock=clock,
        )
        self.sync = RedisSynchronization(self.adapter, healthcheck=self.health)
        self.events = EventRecorder()
        self.sync.subscribe(self.events)
        self.limiter: RateController

    async def __aenter__(self) -> "Node":
        await self.health.__aenter__()
        await self.sync.__aenter__()
        self.limiter = RateController(LIMIT, synchronization=self.sync.scope("s"), name="n")
        return self

    async def __aexit__(self, *_: object) -> None:
        # Only a test that failed half way still has work to cancel here.
        await self.close("cancel-pending")

    async def close(self, mode: CloseMode = "drain") -> None:
        await asyncio.wait_for(self.limiter.aclose(mode=mode), PATIENCE)
        await asyncio.wait_for(self.sync.aclose(), PATIENCE)
        await asyncio.wait_for(self.health.aclose(), PATIENCE)
        await self.client.aclose()


class Work:
    """Jobs that stay running until they are told to end."""

    def __init__(self) -> None:
        self.running: list[asyncio.Event] = []
        self.peak = 0
        self.done = 0

    async def job(self) -> None:
        gate = asyncio.Event()
        self.running.append(gate)
        self.peak = max(self.peak, len(self.running))
        try:
            await gate.wait()
        finally:
            self.running.remove(gate)
            self.done += 1

    def end_one(self) -> None:
        if self.running:
            self.running[0].set()


async def drain_all(work: Work, tasks: list["asyncio.Task[None]"], clock: ManualClock) -> None:
    async def finish_jobs() -> None:
        while not all(task.done() for task in tasks):
            work.end_one()
            await asyncio.sleep(0.005)
            await clock.advance(0.2)  # a refused claim asks again

    await asyncio.wait_for(finish_jobs(), PATIENCE * 2)
    for task in tasks:
        task.result()


async def test_the_shared_limit_holds_while_scripts_are_flushed(admin: Redis, prefix: str) -> None:
    clock, work = ManualClock(), Work()
    async with Node(prefix, "a", clock) as first, Node(prefix, "b", clock) as second:
        tasks = [
            asyncio.create_task(node.limiter.run(work.job))
            for node in (first, second)
            for _ in range(8)
        ]
        await until(lambda: len(work.running) == LIMIT, "the limit to fill")
        for _ in range(6):
            await cast("Any", admin.script_flush())
            work.end_one()
            await asyncio.sleep(0.02)
            await clock.advance(0.2)
        await drain_all(work, tasks, clock)
        await first.close()
        await second.close()

    assert (work.done, work.peak) == (16, LIMIT)
    assert first.events.of_type(SynchronizationDegraded) == []
    assert second.events.of_type(SynchronizationDegraded) == []
    assert await admin.exists(claim_keys(prefix, "s")[0], members_key(prefix)) == 0


async def test_lost_data_is_noticed_and_the_running_jobs_are_recorded_again(
    admin: Redis, prefix: str
) -> None:
    clock, work = ManualClock(), Work()
    claims = claim_keys(prefix, "s")[0]
    async with Node(prefix, "a", clock) as first, Node(prefix, "b", clock) as second:
        tasks = [
            asyncio.create_task(node.limiter.run(work.job))
            for node in (first, second)
            for _ in range(5)
        ]
        await until(lambda: len(work.running) == LIMIT, "the limit to fill")
        await pass_time(clock, HEARTBEAT_EVERY)

        await admin.delete(claims, members_key(prefix))
        await pass_time(clock, HEARTBEAT_EVERY)
        for node in (first, second):
            await until(
                lambda node=node: node.events.of_type(SynchronizationRecovered),  # type: ignore[misc]  # bound early
                "a forgotten instance to recover",
            )

        async def recorded() -> None:
            while await cast("Any", admin.zcard(claims)) < len(work.running):
                await pass_time(clock, HEARTBEAT_EVERY)

        await asyncio.wait_for(recorded(), PATIENCE)
        # A claim asked before the loss was noticed may have gone over the limit, as
        # documented under "Lost data". Every start from here on is within it.
        assert len(work.running) >= LIMIT
        while len(work.running) > LIMIT - 1:
            ended = work.done
            work.end_one()
            await until(lambda: work.done > ended, "a job to end")  # noqa: B023
        work.peak = 0
        await drain_all(work, tasks, clock)
        await first.close()
        await second.close()

    assert work.done == 10 and 0 < work.peak <= LIMIT
    assert await admin.exists(claims, members_key(prefix)) == 0


async def test_killed_connections_lose_no_job_and_no_release(admin: Redis, prefix: str) -> None:
    clock, work = ManualClock(), Work()
    async with Node(prefix, "a", clock) as node:
        tasks = [asyncio.create_task(node.limiter.run(work.job)) for _ in range(12)]
        await until(lambda: len(work.running) == LIMIT, "the limit to fill")
        killed = 0
        for _ in range(8):
            killed += await kill_connections(admin, node.client_name)
            work.end_one()
            await asyncio.sleep(0.02)
            await clock.advance(0.2)
        assert killed > 0
        await drain_all(work, tasks, clock)

        # Each dead pooled connection costs one call, so recovery may take some beats.
        async def recovered() -> None:
            await pass_time(clock, HEARTBEAT_EVERY)
            while node.sync.snapshot().state != "healthy":
                await pass_time(clock, HEARTBEAT_EVERY)

        await asyncio.wait_for(recovered(), PATIENCE)
        await pass_time(clock, HEARTBEAT_EVERY)
        await node.close()

    assert work.done == 12
    assert work.peak <= LIMIT
    assert await admin.exists(claim_keys(prefix, "s")[0], members_key(prefix)) == 0


async def test_cancelled_callers_leave_no_claim_on_the_server(admin: Redis, prefix: str) -> None:
    clock, work = ManualClock(), Work()
    claims = claim_keys(prefix, "s")[0]
    async with Node(prefix, "a", clock) as node:
        # Each caller is cancelled at a different moment of its claim's round trip.
        for step in range(40):
            task = asyncio.create_task(node.limiter.run(work.job))
            for _ in range(step):
                await asyncio.sleep(0)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task

        async def emptied() -> None:
            while work.running or await cast("Any", admin.zcard(claims)):
                await asyncio.sleep(0.005)

        await asyncio.wait_for(emptied(), PATIENCE)
        tasks = [asyncio.create_task(node.limiter.run(work.job)) for _ in range(LIMIT)]
        await until(lambda: len(work.running) == LIMIT, "the whole limit to be free")
        await drain_all(work, tasks, clock)
        await node.close()
