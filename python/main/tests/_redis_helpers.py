"""Test doubles shared by the Redis tests.

One `FakeRedisAdapter` is the server. Each instance under test talks to it through
its own `Link`, so one instance can lose Redis while its peers keep it.
"""

import asyncio
from collections.abc import Sequence
from dataclasses import replace
from typing import Any

from _synchronization_borrower import Borrower

from limitful import (
    ClaimIdentity,
    GrantedClaim,
    SlidingWindow,
    SynchronizationClaim,
    SynchronizationScope,
    ThroughputRule,
)
from limitful._redis._scripts import SCRIPTS
from limitful.redis import Outage, RedisHealthcheck, RedisSynchronization, RedisValue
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
    script waits for its event. A call on a key in `wrong_type` gets the error a
    real server gives for a key of another type. `calls` records every attempt.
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
        self.wrong_type: set[str] = set()
        # How many claim and release calls may be out at once, as a connection pool.
        self.pool: int | None = None
        self.peak = 0
        self._out = 0
        # Calls the library gave up on and cancelled.
        self.cancelled = 0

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
        if name not in ("claim", "release"):
            return await self._send(name, script, sha1, keys, args)
        if self.pool is not None and self._out >= self.pool:
            raise ConnectionError("Too many connections")
        self._out += 1
        self.peak = max(self.peak, self._out)
        try:
            return await self._send(name, script, sha1, keys, args)
        finally:
            self._out -= 1

    async def _send(
        self,
        name: str,
        script: str,
        sha1: str,
        keys: Sequence[str],
        args: Sequence[RedisValue],
    ) -> object:
        if name in self.stalled:
            try:
                await asyncio.Event().wait()
            except asyncio.CancelledError:
                self.cancelled += 1
                raise
        gate = self.gates.get(name)
        if gate is not None:
            await gate.wait()
        if self.latency:
            await self.clock.sleep_until(self.clock.now() + self.latency)
        if name in self.failing:
            raise ConnectionError("link down")
        if self.wrong_type.intersection(keys):
            raise RuntimeError("WRONGTYPE Operation against a key holding the wrong kind of value")
        reply = await self.server.evalsha_or_eval(script, sha1, keys, args)
        if name in self.losing:
            await asyncio.Event().wait()
        return reply

    async def server_time(self) -> float:
        return await self.server.server_time()


def entries(server: FakeRedisAdapter, key: str) -> dict[str, float]:
    """One sorted set of the fake, member to score."""
    return server._entries(key)


def flush(server: FakeRedisAdapter) -> None:
    """Lose every key, as a server restarted without its data does."""
    server._keys.clear()
    server._expires.clear()


def healthcheck(
    adapter: Link | FakeRedisAdapter,
    clock: ManualClock,
    *,
    instance_id: str | None = None,
    backend_timeout: float = 0.5,
    key_prefix: str = PREFIX,
    every: float = HEARTBEAT_EVERY,
    stale: float = STALE_AFTER,
) -> RedisHealthcheck:
    return RedisHealthcheck(
        adapter,
        key_prefix=key_prefix,
        heartbeat_every=every,
        stale_after=stale,
        instance_id=instance_id,
        backend_timeout=backend_timeout,
        clock=clock,
    )


def request(
    number: int | str,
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


class Instance:
    def __init__(
        self,
        server: FakeRedisAdapter,
        clock: ManualClock,
        name: str,
        outage: Outage | None = None,
        *,
        every: float = HEARTBEAT_EVERY,
        stale: float = STALE_AFTER,
    ) -> None:
        self.name = name
        self.link = Link(server, clock=clock)
        self.health: RedisHealthcheck = healthcheck(
            self.link, clock, instance_id=name, every=every, stale=stale
        )
        self.sync = RedisSynchronization(self.link, healthcheck=self.health, outage=outage)
        self.scope = self.sync.scope("s")
        self.held: list[GrantedClaim] = []
        self._numbers = 0

    async def claim(self, limit: int, **options: Any) -> bool:
        self._numbers += 1
        decision = await self.scope.claim(request(self._numbers, limit, owner=self.name, **options))
        if isinstance(decision, GrantedClaim):
            self.held.append(decision)
            return True
        return False

    async def fill(self, limit: int, **options: Any) -> int:
        """Claim until denied; return how many more were granted."""
        count = 0
        while await self.claim(limit, **options):
            count += 1
            assert count <= 2_000, "the share is not finite"
        return count

    async def release_all(self) -> None:
        while self.held:
            await self.scope.release(self.held.pop())

    async def start(self) -> None:
        await self.health.__aenter__()
        await self.sync.__aenter__()

    async def close(self) -> None:
        self.link.up()
        await self.sync.aclose()
        await self.health.aclose()


class Cluster:
    """Instances on one server, each with its own link to it."""

    def __init__(
        self,
        server: FakeRedisAdapter,
        clock: ManualClock,
        *,
        every: float = HEARTBEAT_EVERY,
        stale: float = STALE_AFTER,
    ) -> None:
        self.every = every
        self.stale = stale
        self.server = server
        self.clock = clock
        self.instances: list[Instance] = []

    async def join(
        self, name: str, outage: Outage | None = None, *, down: bool = False
    ) -> Instance:
        built = Instance(self.server, self.clock, name, outage, every=self.every, stale=self.stale)
        self.instances.append(built)
        if down:
            built.link.down()
        await built.start()
        return built

    async def beat(self) -> None:
        await self.clock.advance(self.every)

    async def close(self) -> None:
        for one in self.instances:
            await one.close()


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
