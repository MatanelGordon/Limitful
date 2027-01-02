"""Test doubles shared by the Redis tests.

One `FakeRedisAdapter` is the server. Each instance under test talks to it through
its own `Link`, so one instance can lose Redis while its peers keep it.
"""

import asyncio
from collections.abc import Sequence
from dataclasses import replace

from _synchronization_borrower import Borrower

from limitful import (
    ClaimIdentity,
    SlidingWindow,
    SynchronizationClaim,
    SynchronizationScope,
    ThroughputRule,
)
from limitful._redis._scripts import SCRIPTS
from limitful.redis import RedisHealthcheck, RedisValue
from limitful.testing import FakeRedisAdapter, ManualClock, settle

PREFIX = "test:limitful"
HEARTBEAT_EVERY = 5.0
STALE_AFTER = 20.0
MEMBERS = f"{PREFIX}:members"

_NAMES = {script.sha1: script.name for script in SCRIPTS}
EVERY_SCRIPT = frozenset(_NAMES.values())


class Link:
    """One instance's connection to the shared server, with its own faults.

    `failing` scripts raise, `stalled` ones never answer and never reach the
    server, `losing` ones reach the server but their answer is lost, and a gated
    script waits for its event. `calls` records every attempt.
    """

    def __init__(self, server: FakeRedisAdapter, *, clock: ManualClock) -> None:
        self.server = server
        self.clock = clock
        self.calls: list[tuple[str, list[str], list[RedisValue]]] = []
        self.failing: set[str] = set()
        self.stalled: set[str] = set()
        self.losing: set[str] = set()
        self.gates: dict[str, asyncio.Event] = {}
        self.latency = 0.0

    def down(self) -> None:
        self.failing = set(EVERY_SCRIPT)

    def up(self) -> None:
        self.failing.clear()
        self.stalled.clear()
        self.losing.clear()

    def count(self, name: str) -> int:
        return sum(call[0] == name for call in self.calls)

    async def evalsha_or_eval(
        self, script: str, sha1: str, keys: Sequence[str], args: Sequence[RedisValue], /
    ) -> object:
        name = _NAMES[sha1]
        self.calls.append((name, list(keys), list(args)))
        if name in self.stalled:
            await asyncio.Event().wait()
        gate = self.gates.get(name)
        if gate is not None:
            await gate.wait()
        if self.latency:
            await self.clock.sleep_until(self.clock.now() + self.latency)
        if name in self.failing:
            raise ConnectionError("link down")
        reply = await self.server.evalsha_or_eval(script, sha1, keys, args)
        if name in self.losing:
            await asyncio.Event().wait()
        return reply

    async def server_time(self) -> float:
        return await self.server.server_time()


def entries(server: FakeRedisAdapter, key: str) -> dict[str, float]:
    """One sorted set of the fake, member to score."""
    return server._entries(key)


def healthcheck(
    adapter: Link | FakeRedisAdapter,
    clock: ManualClock,
    *,
    instance_id: str | None = None,
    backend_timeout: float = 0.5,
    key_prefix: str = PREFIX,
) -> RedisHealthcheck:
    return RedisHealthcheck(
        adapter,
        key_prefix=key_prefix,
        heartbeat_every=HEARTBEAT_EVERY,
        stale_after=STALE_AFTER,
        instance_id=instance_id,
        backend_timeout=backend_timeout,
        clock=clock,
    )


def request(
    number: int,
    limit: int,
    *,
    scope: str = "s",
    owner: str = "i1",
    group: str | None = None,
    global_limit: int | None = None,
    cost: int = 1,
) -> SynchronizationClaim:
    identity = ClaimIdentity(
        scope=scope,
        instance_incarnation=owner,
        controller="c",
        job_id=f"job-{number}",
        reservation=0,
    )
    return SynchronizationClaim(
        identity=identity, limit=limit, cost=cost, group=group, global_limit=global_limit
    )


def rate_claim() -> SynchronizationClaim:
    """A claim that names a rate."""
    rule = ThroughputRule(period=60.0, strategy=SlidingWindow())
    return replace(request(1, 5), rate=rule)


async def run_two_borrowers(scope: SynchronizationScope) -> None:
    """Two users of one limit of 1, both following "How a controller uses this"."""
    running: list[str] = []
    peak = 0

    async def job() -> None:
        nonlocal peak
        running.append("job")
        peak = max(peak, len(running))
        await asyncio.sleep(0)
        running.pop()

    async with Borrower(scope, name="a") as left, Borrower(scope, name="b") as right:
        for number in range(3):
            left.submit(f"a{number}", job)
            right.submit(f"b{number}", job)
        for _ in range(20):
            await settle()

    assert (len(left.ran), len(right.ran), peak) == (3, 3, 1)
