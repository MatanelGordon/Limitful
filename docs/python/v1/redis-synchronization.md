# Redis synchronization

`limitful.redis` (install `limitful[redis]`) implements the
[SynchronizationProvider](./synchronization-provider.md) Protocol on Redis:

- `RedisSynchronization` — **accurate**: every job asks Redis for an atomic
  claim, so a limit holds exactly across instances while Redis is healthy.
- `LooseRedisSynchronization` — **loose**: each instance enforces
  `limit ÷ live instances` in memory; Redis sees only heartbeats.
- `RedisHealthcheck` — membership and heartbeats in one sorted set, one per
  process, shared by both ([D-205](../../decisions.md#d-205-the-healthcheck-is-a-separate-shareable-abstraction)).

Your application owns the `redis.asyncio.Redis` client; Limitful reaches it
through a small adapter and never closes it.

## Quick start

```python
import asyncio

import httpx
from redis.asyncio import Redis

from limitful import RateController
from limitful.redis import RedisPyAdapter, RedisSynchronization


async def geocode(http: httpx.AsyncClient, address: str) -> dict[str, object]:
    response = await http.get("https://geo.example.com/v1/search", params={"q": address})
    response.raise_for_status()
    hit: dict[str, object] = response.json()[0]
    return hit


async def main() -> None:
    redis = Redis(host="localhost", port=6379)
    try:
        async with (
            RedisSynchronization(
                RedisPyAdapter(redis),
                key_prefix="maps:limitful",
                heartbeat_every=10.0,  # required: no default is chosen (D-086)
                stale_after=45.0,  # required: at least 2 x heartbeat_every + backend_timeout
            ) as sync,
            httpx.AsyncClient() as http,
            RateController(20, max_queued=500, synchronization=sync.scope("geocoder")) as geo,
        ):
            # 20 in flight across every instance
            print(await geo.run(geocode, http, "1 Infinite Loop"))
    finally:
        await redis.aclose()  # the application's client closes after Limitful


asyncio.run(main())
```

Without a `healthcheck=` argument, `RedisSynchronization` creates and owns a
private `RedisHealthcheck` from the same `key_prefix`, `heartbeat_every`,
`stale_after`, and optional `instance_id`; that is why the two durations are
required here too. Pass `healthcheck=` instead to share one healthcheck between
synchronizers, as in the next recipe.

## How it behaves

- **Accurate concurrency:** one Lua script checks the claim count against the
  limit and adds the job's claim id tagged with its instance; the job removes it
  when it ends. Grouped limits check the group and the global ceiling in the
  same script. Throughput reserves against Redis **server** time, never a local
  clock (D-206).
- **Loose:** the per-job check is answered in memory against this instance's
  share; the instance count is re-read about once a minute (D-083).
- **Liveness:** each instance heartbeats its id into one sorted set (score =
  Redis time). Any instance prunes stale peers and their claims; there is no
  leader (D-086, D-201).
- **Outage:** a call that takes longer than `backend_timeout` (500 ms) means
  Redis is down. The time counts from when the call is sent, not while it waits
  for `max_concurrent_calls`. Controllers continue on their last known finite
  share, never fail closed, and reconcile claim ids after recovery (D-199,
  D-208).
- **Recovery:** while degraded, the healthcheck keeps heartbeating every
  `heartbeat_every`. The first heartbeat that answers within `backend_timeout`
  starts recovery; claims are reconciled, then the provider emits
  `SynchronizationRecovered` and accurate claims resume. So Redis coming back is
  noticed within one `heartbeat_every`.
- **After a recovery**, peers may not have recorded their running jobs yet, so
  for one more `heartbeat_every` (plus two `backend_timeout`) an accurate claim
  is granted only if Redis says yes **and** it fits this instance's local share.
  If the loss was long enough for a lease to have ended, or Redis had forgotten
  the instance, an instance with known peers also starts no more jobs than it
  was running when it recovered: finished jobs are replaced, none are added. A
  denied job asks again shortly.
- **A forgotten instance:** when a heartbeat finds that Redis no longer lists
  this instance (data lost, or the process was frozen longer than
  `stale_after`), the provider emits `SynchronizationDegraded` with reason
  `forgotten-by-backend` and recovers as above.
- **One bad key:** a failure that belongs to one key or claim (a key of another
  type under your prefix) is not an outage. That scope answers from the local
  share and reports `"degraded"`; the others keep asking Redis.
- **Cluster:** keys touched by one script share a hash tag derived from
  `key_prefix` and the scope; single-key operations are not tagged (D-087).

## What the limit does not cover

The limit is exact while Redis is healthy and every instance reaches it. Outside
that, these remain:

- **During an outage** each instance keeps what it was running and may start jobs
  up to its local share, so the total can exceed a limit by a bounded amount
  (D-199). Each instance cut off reports `"degraded"`.
- **An instance cut off on its own** keeps its running jobs, but after
  `stale_after` its leases end and its peers may be granted those slots. It
  reports `"degraded"`; its jobs are counted again once it reaches Redis.
- **Lost data** (a flush, a restart or failover without the data) is noticed at
  the next heartbeat. Claims asked before that are checked against what Redis
  still holds.
- **Instances that joined during an outage** start with the startup share, which
  their peers cannot know about until they are recorded.

## Running it

- **One set of timings per `key_prefix`.** Every instance under one prefix needs
  the same `heartbeat_every` and `stale_after`: each one prunes its peers by its
  own `stale_after`. To change them, use a new prefix or restart all instances.
- **No more instances than the limit, with a loose scope.** With a loose scope,
  run no more instances than the limit, or those beyond it start nothing: the
  limit is divided in whole slots, and an instance whose share is 0 waits. The
  same holds for the local share of an accurate scope after a recovery.
- **Connections.** An accurate synchronizer has at most `max_concurrent_calls`
  claim and release calls out at once; releases that wait are sent together. Its
  upkeep adds up to 16 calls and the healthcheck one. Give the client's pool room
  for `max_concurrent_calls + 17` on top of your own use: redis-py 8 allows 100
  by default, and a pool that runs out is read as an outage.
- **Close in order:** controllers, then synchronizers, then a shared
  healthcheck. Closing the healthcheck first leaves its synchronizers degraded
  (`healthcheck-closed`). A synchronizer works on the event loop of its
  healthcheck only.

Full contract: [Redis synchronization](../../subsystems/redis-synchronization.md).

## Recipes

### One healthcheck, an accurate and a loose synchronizer

```python
import asyncio

from redis.asyncio import Redis

from limitful import RateController, SlidingWindow, ThroughputController
from limitful.redis import (
    LooseRedisSynchronization,
    RedisHealthcheck,
    RedisPyAdapter,
    RedisSynchronization,
)


async def capture(payment_id: str) -> None:
    await asyncio.sleep(0)


async def track(event_name: str) -> None:
    await asyncio.sleep(0)


async def main() -> None:
    redis = Redis(host="redis.internal", port=6379)
    adapter = RedisPyAdapter(redis)
    # instance_id is left to its default: a fresh incarnation id for every process
    # start. A hostname plus PID is not unique: PIDs are reused after restarts.
    health = RedisHealthcheck(
        adapter, key_prefix="shop:limitful", heartbeat_every=10.0, stale_after=45.0
    )
    try:
        async with (
            health,  # entered first, closed last: membership is removed at the very end
            RedisSynchronization(adapter, healthcheck=health) as accurate,
            LooseRedisSynchronization(healthcheck=health, resample_every=60.0) as loose,
            RateController(
                80, max_queued=2_000, synchronization=accurate.scope("payments")
            ) as payments,
            ThroughputController(
                20_000,
                60.0,
                strategy=SlidingWindow(),
                max_queued=20_000,
                synchronization=loose.scope("analytics"),
            ) as analytics,
        ):
            await payments.run(capture, "pay-1")  # exact across instances
            await analytics.run(track, "page_view")  # no Redis call per event
    finally:
        await redis.aclose()


asyncio.run(main())
```

One `async with` closes in reverse order: controllers (claims released), then
synchronizers, then the shared healthcheck (membership removed), and `finally`
closes the client last.

### A global rate across instances, from Redis time

**Not built yet.** Shared rate claims do not exist in this version: the code
below raises `ValueError` when it builds the `ThroughputController`, which takes
a loose scope only (`LooseRedisSynchronization`, as in the recipe above).

```python
import asyncio

import httpx
from redis.asyncio import Redis

from limitful import SlidingWindow, ThroughputController
from limitful.redis import RedisPyAdapter, RedisSynchronization


async def send_push(http: httpx.AsyncClient, device: str) -> None:
    (await http.post("https://push.example.com/send", json={"device": device})).raise_for_status()


async def main() -> None:
    redis = Redis(host="localhost", port=6379)
    try:
        async with (
            RedisSynchronization(
                RedisPyAdapter(redis),
                key_prefix="push:limitful",
                heartbeat_every=10.0,
                stale_after=45.0,
            ) as sync,
            httpx.AsyncClient() as http,
            ThroughputController(
                1_000,
                1.0,
                strategy=SlidingWindow(),
                max_queued=50_000,
                synchronization=sync.scope("apns"),
            ) as push,
        ):
            await asyncio.gather(*(push.run(send_push, http, f"device-{n}") for n in range(100)))
    finally:
        await redis.aclose()


asyncio.run(main())
```

### Alert on degraded coordination

```python
import asyncio
import logging

from redis.asyncio import Redis

from limitful import LimitfulEvent, PeerEvicted, SynchronizationDegraded, SynchronizationRecovered
from limitful.redis import Outage, RedisPyAdapter, RedisSynchronization

log = logging.getLogger("limits.coordination")


def on_coordination(event: LimitfulEvent) -> None:
    match event:
        case SynchronizationDegraded(reason=reason, live_instances=live):
            log.error(
                "Redis coordination degraded (%s); dividing by %d known instances", reason, live
            )
        case SynchronizationRecovered(degraded_for=seconds):
            log.warning("Redis coordination recovered after %.1fs", seconds)
        case PeerEvicted(instance_id=instance, live_instances=live):
            log.info("pruned stale peer %s; %d live", instance, live)
        case _:
            pass


async def main() -> None:
    redis = Redis(host="localhost", port=6379)
    try:
        async with RedisSynchronization(
            RedisPyAdapter(redis),
            key_prefix="api:limitful",
            heartbeat_every=5.0,
            stale_after=20.0,
            backend_timeout=0.35,
            outage=Outage(membership="frozen", startup_local_share=2),
        ) as sync:
            with sync.subscribe(on_coordination):
                print(sync.snapshot().state)
    finally:
        await redis.aclose()


asyncio.run(main())
```

### Use another Redis client

The adapter is a two-method Protocol: run a script by SHA with an `EVAL`
fallback, and read server time.

```python
from collections.abc import Sequence
from typing import cast

from redis.asyncio import Redis
from redis.exceptions import NoScriptError

from limitful.redis import RedisAdapter, RedisValue


class PlainRedisAdapter:
    """Equivalent to RedisPyAdapter, shown to illustrate the Protocol."""

    def __init__(self, client: Redis) -> None:
        self._client = client

    async def evalsha_or_eval(
        self, script: str, sha1: str, keys: Sequence[str], args: Sequence[RedisValue], /
    ) -> object:
        try:
            return await self._client.evalsha(sha1, len(keys), *keys, *args)
        except NoScriptError:
            return await self._client.eval(script, len(keys), *keys, *args)

    async def server_time(self) -> float:
        reply = await self._client.eval("return redis.call('TIME')", 0)
        seconds, microseconds = cast("list[bytes]", reply)
        return int(seconds) + int(microseconds) / 1_000_000


def check(adapter: RedisAdapter) -> RedisAdapter:
    return adapter


check(PlainRedisAdapter(Redis(host="localhost", port=6379)))
```

## Options and defaults

| Name | Where | Type | Default | Meaning |
| --- | --- | --- | --- | --- |
| adapter (positional) | healthcheck, accurate | `RedisAdapter` | **required** | `RedisPyAdapter(client)` or your own |
| `key_prefix` | healthcheck; accurate without `healthcheck=` | `str` | **required**: a library default is `Undecided` | Namespaces every key; share or isolate services deliberately. No braces, and not ending in `:claims` |
| `instance_id` | healthcheck; accurate without `healthcheck=` | `str \| None` | a fresh random incarnation id per process start | Override only with a value never reused; a hostname or PID is not one |
| `heartbeat_every` | healthcheck; accurate without `healthcheck=` | `float \| timedelta` | **required**: no value chosen (D-086) | Liveness refresh; also how soon recovery is noticed |
| `stale_after` | healthcheck; accurate without `healthcheck=` | `float \| timedelta` | **required**: `Undecided` | Peer pruning threshold and claim lease; at least `2 x heartbeat_every + backend_timeout` |
| `backend_timeout` | all | `float \| timedelta` | `0.5` ([D-208](../../decisions.md#d-208-backend-calls-time-out-after-500-ms-and-a-timeout-means-the-backend-is-down)) | Slower means down |
| `max_concurrent_calls` | accurate | `int` | `32` | Claim and release calls out at once; see [Running it](#running-it) |
| `healthcheck` | accurate, loose | `RedisHealthcheck` | accurate: owned internally; loose: **required** | Borrowed when passed in |
| `resample_every` | loose | `float \| timedelta` | `60.0` (about once a minute, D-083) | Instance-count refresh |
| `outage` | accurate, loose | `Outage \| None` | `None`: frozen membership, the only defined policy; the default policy is `Undecided` (D-084) | Outage behavior |
| `Outage.startup_local_share` | | `int \| None` | `None`: the utility's own limit | Share for an instance that starts during an outage |
| `clock` | all | `Clock \| None` | loop clock | Heartbeat and outage timing |

## Errors and outcomes

Misconfiguration raises `ValueError` in `__init__`, before anything touches
Redis. A staleness threshold must leave room for a lost heartbeat, or one slow
reply would end the leases of running jobs:

```python
from redis.asyncio import Redis

from limitful.redis import RedisHealthcheck, RedisPyAdapter


def build_healthcheck(redis: Redis) -> RedisHealthcheck | None:
    try:
        return RedisHealthcheck(
            RedisPyAdapter(redis),
            key_prefix="billing:limitful",
            heartbeat_every=30.0,
            stale_after=45.0,  # less than 2 x 30 + 0.5: rejected
        )
    except ValueError as exc:  # "stale_after (45) must be at least 60.5 (...)"
        print("configuration rejected:", exc)
        return None
```

- Redis errors and timeouts are **never** raised to job callers; they degrade
  the provider and emit events.
- `import limitful.redis` without the extra raises
  `ImportError("install limitful[redis]")`.
- Misconfiguration (`stale_after < 2 x heartbeat_every + backend_timeout`, an
  empty `key_prefix`, a non-positive duration) raises `ValueError` in `__init__`. A scope lacking a
  capability its controller needs fails the controller's construction
  ([synchronization-provider.md](./synchronization-provider.md#errors-and-outcomes)).

## Cancellation and deadlines

A claim round trip is bounded by `backend_timeout`, so it cannot hold a job
longer than that. Cancelling a queued job withdraws its pending claim; a granted
claim is released when the job's task really ends, even if its caller was
cancelled (D-248). Uncertain claims keep their
id and are reconciled idempotently after recovery, so nothing is counted twice.

```python
import asyncio

from redis.asyncio import Redis

from limitful import RateController
from limitful.redis import RedisPyAdapter, RedisSynchronization


async def lookup(key: str) -> str:
    await asyncio.sleep(0)
    return key


async def main() -> None:
    redis = Redis(host="localhost", port=6379)
    sync = RedisSynchronization(
        RedisPyAdapter(redis),
        key_prefix="kv:limitful",
        heartbeat_every=10.0,
        stale_after=45.0,
        backend_timeout=0.2,
    )
    try:
        async with (
            sync,
            RateController(
                10, max_queued=100, synchronization=sync.scope("kv"), queue_wait_timeout=1.0
            ) as kv,
            asyncio.timeout(2.0),  # our own budget, around queueing, claim, and the call
        ):
            print(await kv.run(lookup, "user:42"))
    finally:
        await redis.aclose()


asyncio.run(main())
```

## Composition

Use **accurate** where exactness matters more than Redis load (payments, a
vendor's hard cap), **loose** for high-volume limits Redis could not serve per
item (analytics, internal fan-out). Both can share one healthcheck and one
client. A `DynamicGroupController` can give each group its own scope; see
[per-tenant scopes](./synchronization-provider.md#per-tenant-scopes-without-leaking-tenant-ids).
Redis stores no queue, function, or argument: this is coordination, not a
distributed job queue (D-161).

```python
import asyncio

from redis.asyncio import Redis

import limitful
from limitful import RateController
from limitful.redis import RedisPyAdapter, RedisSynchronization


async def sync_account(account_id: str) -> None:
    await asyncio.sleep(0)


async def main() -> None:
    redis = Redis(host="localhost", port=6379)
    sync = RedisSynchronization(
        RedisPyAdapter(redis), key_prefix="crm:limitful", heartbeat_every=10.0, stale_after=45.0
    )
    try:
        async with (
            sync,
            RateController(25, max_queued=1_000, synchronization=sync.scope("crm")) as crm,
        ):
            synced = limitful.retry(attempts=3, delay=1.0, on=ConnectionError)(
                crm.wrap(sync_account)
            )
            await synced("acc-9")
    finally:
        await redis.aclose()


asyncio.run(main())
```

## Observability

```python
import asyncio

from redis.asyncio import Redis

from limitful import RateController
from limitful.redis import RedisPyAdapter, RedisSynchronization


async def main() -> None:
    redis = Redis(host="localhost", port=6379)
    sync = RedisSynchronization(
        RedisPyAdapter(redis), key_prefix="obs:limitful", heartbeat_every=10.0, stale_after=45.0
    )
    try:
        async with (
            sync,
            RateController(10, max_queued=10, synchronization=sync.scope("obs")) as controller,
        ):
            provider = sync.snapshot()
            print(provider.mode, provider.state, provider.live_instances, provider.scopes)
            status = controller.snapshot().synchronization
            print(status.state, status.local_share)  # the share this controller would enforce
    finally:
        await redis.aclose()


asyncio.run(main())
```

Events: `SynchronizationDegraded`, `SynchronizationRecovered`, `PeerEvicted`
(from the provider and the healthcheck). Snapshots expose the coordinated
member count and whether the provider is degraded.

`SynchronizationDegraded.reason` is a short fixed text, never the client's
message, which can name hosts: `backend-timeout`, `backend-error: <type>: the
Redis call failed`, `forgotten-by-backend`, `heartbeat-stopped` (the heartbeat
task was cancelled from outside; the next use starts it again) or
`healthcheck-closed`. Its `scope` is `"*"`, or the scope of one bad key.

## Testing

`limitful.testing.FakeRedisAdapter` is an in-memory Redis for these scripts,
driven by the same `ManualClock`, with switches to induce outages: `fail()`
makes calls raise, `stall()` makes them hang past `backend_timeout`,
`recover()` restores them. No real Redis in unit tests.

```python
import asyncio

from limitful import (
    LimitfulEvent,
    RateController,
    SynchronizationDegraded,
    SynchronizationRecovered,
)
from limitful.redis import RedisSynchronization
from limitful.testing import EventRecorder, FakeRedisAdapter, ManualClock, settle

HEARTBEAT_EVERY = 5.0


async def test_outage_degrades_to_the_local_share_and_recovers() -> None:
    clock = ManualClock()
    redis = FakeRedisAdapter(clock=clock)
    events = EventRecorder()

    async def job() -> None:
        await asyncio.sleep(0)

    sync = RedisSynchronization(
        redis,
        key_prefix="test:limitful",
        heartbeat_every=HEARTBEAT_EVERY,
        stale_after=20.0,
        clock=clock,
    )
    async with (
        sync,
        RateController(4, max_queued=10, synchronization=sync.scope("s"), clock=clock) as c,
    ):
        with sync.subscribe(events):
            await c.run(job)
            assert any(key.startswith("test:limitful") for key in redis.stored_keys())

            redis.stall()  # claim calls now hang
            running = asyncio.create_task(c.run(job))
            await settle()  # the claim call is in flight before time moves
            await clock.advance(0.5)  # backend_timeout: Redis is now "down"
            await running  # the job still runs, on the local share
            assert c.snapshot().synchronization.state == "degraded"

            redis.recover()
            await clock.advance(HEARTBEAT_EVERY)  # the next heartbeat reaches Redis
            assert c.snapshot().synchronization.state == "healthy"

    kinds: list[type[LimitfulEvent]] = [type(event) for event in events.events]
    assert kinds.index(SynchronizationDegraded) < kinds.index(SynchronizationRecovered)
```

`ManualClock.advance` settles before it moves time and wakes timers in
deadline order ([PY-024](./decisions.md#py-024-how-do-time-and-tests-plug-in)),
so the explicit `settle()` documents intent rather than papering over a race.

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Python | Decision |
| --- | --- | --- | --- | --- |
| Package | `@limitful/redis` | `Limitful.Redis` | `limitful[redis]` extra, module `limitful.redis` | [PY-023](./decisions.md#py-023-how-are-integrations-packaged) |
| Adapter | `execute(operation, { signal })` | script-only adapter | `evalsha_or_eval(...)` and `server_time()` Protocol; `RedisPyAdapter` | [PY-025](./decisions.md#py-025-how-are-injection-points-and-values-typed) |
| Construction | `createRedisSynchronization({ adapter, ... })` | `Create` | `RedisSynchronization(adapter, ...)` | [PY-006](./decisions.md#py-006-how-is-a-utility-constructed-and-configured) |
| Durations | Milliseconds | `TimeSpan` | Seconds or `timedelta` | [PY-006](./decisions.md#py-006-how-is-a-utility-constructed-and-configured) |
| Lifecycle | `close()` | `DisposeAsync` | `async with`, `aclose()`; the app closes its Redis client | [PY-013](./decisions.md#py-013-how-are-lifecycle-and-shutdown-expressed) |
