# SynchronizationProvider

By default every controller enforces its limits inside its own process and
talks to nothing ([D-207](../../decisions.md#d-207-no-synchronization-by-default)).
To share one limit across processes or machines, pass a
`synchronization=` scope from a provider. The provider coordinates
**permission** only: your functions, arguments, and queues stay in the process
that received them.

`RateController`, `ThroughputController`, and `GroupedRateController` take
`synchronization=` directly. A `DynamicGroupController` has no owner-level
scope: each group's scope belongs on its `GroupConfig`, because each child
needs the capabilities of its own policy. **That is not built yet**: a
`GroupConfig` with `synchronization=` raises `ValueError`
([per-tenant scopes](#per-tenant-scopes-without-leaking-tenant-ids)).

`SynchronizationProvider` and `SynchronizationScope` are `typing.Protocol`s;
any class with the right methods is a provider, no base class needed. Limitful
ships `InMemorySynchronization` and, in `limitful[redis]`, the
[Redis providers](./redis-synchronization.md).

## Quick start

```python
import asyncio

import httpx
from redis.asyncio import Redis

from limitful import RateController
from limitful.redis import RedisPyAdapter, RedisSynchronization


async def call_vendor(http: httpx.AsyncClient, path: str) -> int:
    return (await http.get(f"https://vendor.example.com{path}")).status_code


async def main() -> None:
    redis = Redis(host="localhost", port=6379)  # the application owns and closes it
    try:
        async with (
            RedisSynchronization(
                RedisPyAdapter(redis),
                key_prefix="billing:limitful",
                heartbeat_every=10.0,
                stale_after=45.0,
            ) as sync,
            httpx.AsyncClient() as http,
            RateController(
                50, max_queued=1_000, synchronization=sync.scope("vendor-api")
            ) as vendor,
        ):
            print(await vendor.run(call_vendor, http, "/v1/ping"))  # 50 in flight, all instances
    finally:
        await redis.aclose()  # after every Limitful resource, even on error


asyncio.run(main())
```

## How it behaves

- With a scope, every job asks the scope for permission before it starts and
  releases its claim when it ends (D-204). Denied jobs stay in the local
  bounded queue under the normal rules; waiting for a grant is queue time.
- Built so far: `RateController` takes any scope. `ThroughputController` takes
  a loose scope only, holds `limit` divided by the live instances with no per-job
  call, and refuses `quota`, `minimum_start_spacing` and `TokenBucket` with it
  (they cannot be divided); an accurate scope raises `ValueError`.
  `GroupConfig` does not take a scope yet.
- Exit order matters. In the quick start the controller exits first (its jobs
  still have the HTTP client), then the client, then the provider; the Redis
  client the application created closes last, in `finally`.
- **Accurate** providers (`RedisSynchronization`) ask the backend for every job
  and keep the limit exact while healthy. **Loose** providers
  (`LooseRedisSynchronization`) enforce `limit ÷ live instances` locally with no
  per-job backend call; totals may briefly exceed the limit while membership
  changes.
- A controller **requires** capabilities and the scope **declares** them; a
  mismatch raises `ValueError` at construction, naming the missing capability
  ([D-150](../../decisions.md#d-150-providers-declare-capabilities-and-insufficient-providers-fail-configuration)).
- Losing the backend never stops the application: controllers continue on a
  finite local share, and the provider emits `SynchronizationDegraded`
  ([D-199](../../decisions.md#d-199-losing-the-synchronization-backend-never-stops-the-application)).
  Backend calls time out after 500 ms by default (D-208).
- Counting is set-based: claims are ids added and removed, never `INCR`/`DECR`
  (INV-11).
- Give a scope to one kind of controller. An ungrouped claim is checked against
  every claim of the scope and a grouped one only against its group and global
  ceiling, so grouped jobs can fill a scope an ungrouped controller cannot then
  enter.
- Controllers sharing a scope should give the same limit. Each claim is checked
  against its own, so with different limits the total can exceed the lower one,
  and that controller is denied until the total drops below its own.
- A loose scope takes **one open `ThroughputController` per process**. Each would
  hold the process's whole share, so a second one on the same scope object raises
  `ValueError` at construction. Send all the work of that limit through one
  controller. The scope is free again once the first has closed. A provider of
  your own must return the same object each time for one name: two different
  objects of one name, and two providers over one backend, are not recognised.
- A scope does not queue its waiters: a release wakes all of them and the first
  to claim wins.

Full contract: [SynchronizationProvider](../../utilities/synchronization-provider.md).

## Recipes

### Several controllers, one connection, separate scopes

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


async def charge(payment_id: str) -> None:
    await asyncio.sleep(0)


async def refund(payment_id: str) -> None:
    await asyncio.sleep(0)


async def main() -> None:
    redis = Redis(host="localhost", port=6379)
    adapter = RedisPyAdapter(redis)
    health = RedisHealthcheck(
        adapter, key_prefix="payments:limitful", heartbeat_every=10.0, stale_after=45.0
    )
    try:
        async with (
            health,  # entered first, closed last: after the synchronizers
            RedisSynchronization(adapter, healthcheck=health) as accurate,
            LooseRedisSynchronization(healthcheck=health) as loose,
            RateController(
                40, max_queued=1_000, synchronization=accurate.scope("charge")
            ) as charges,
            ThroughputController(
                500,
                60.0,
                strategy=SlidingWindow(),
                max_queued=5_000,
                synchronization=loose.scope("refund"),  # a loose scope only
            ) as refunds,
        ):
            await charges.run(charge, "pay-1")
            await refunds.run(refund, "pay-2")
    finally:
        await redis.aclose()


asyncio.run(main())
```

Sharing a healthcheck never merges scopes: `"charge"` and `"refund"` are
separate limits.

**A throughput limit shared exactly is not built.** `ThroughputController` takes
a loose scope only, and an accurate one raises `ValueError` at construction. Each
process holds its part of `limit`, so the total can briefly exceed `limit` while
membership changes. When there are more Redis instances than `limit`, some of
them get no share and start nothing until the membership changes, as with
`RateController`. With a scope it also refuses `TokenBucket`, `quota` and
`minimum_start_spacing`.

A loose scope of your own may add three methods. `local_share(limit) -> int` says
which part of `limit` is this instance's, zero included. Without it a controller
takes `limit // live_instances`, and with more instances than `limit` starts one
job per `per * live / limit`; every instance may then start its first job at
once. `is_ready() -> bool` and `async ready()` are for a count that is not known
yet: nothing starts until `ready()` returns, and the scope bounds that wait.

### Per-tenant scopes without leaking tenant ids

> **Not built yet.** `GroupConfig` refuses `synchronization=` with `ValueError`,
> so the example below shows the decided surface and does not run.

Scope names end up in Redis keys and telemetry. Derive an opaque, stable segment
from the raw identifier.

```python
import asyncio
import hashlib
from collections.abc import Callable

from redis.asyncio import Redis

from limitful import DynamicGroupController, GroupConfig, SynchronizationProvider
from limitful.redis import RedisPyAdapter, RedisSynchronization


def opaque(tenant_id: str) -> str:
    return hashlib.blake2b(tenant_id.encode(), digest_size=10, key=b"scope-v1").hexdigest()


def tenant_policy(sync: SynchronizationProvider) -> Callable[[str], GroupConfig]:
    def configure(tenant_id: str) -> GroupConfig:
        return GroupConfig.rate(
            8, max_queued=200, synchronization=sync.scope(f"tenant:{opaque(tenant_id)}")
        )

    return configure


async def work(tenant_id: str) -> None:
    await asyncio.sleep(0)


async def main() -> None:
    redis = Redis(host="localhost", port=6379)
    sync = RedisSynchronization(
        RedisPyAdapter(redis), key_prefix="api:limitful", heartbeat_every=10.0, stale_after=45.0
    )
    try:
        async with (
            sync,
            DynamicGroupController(
                configure_group=tenant_policy(sync),  # the scope lives on each GroupConfig
                idle_time_to_live=600.0,
                max_active_groups=10_000,
                global_concurrency=500,
            ) as tenants,
        ):
            await tenants.run(work, "tenant-42", group="tenant-42")
    finally:
        await redis.aclose()


asyncio.run(main())
```

### Two controllers in one process sharing a limit (in memory)

`InMemorySynchronization` shares one scope between controllers in the same
process, which is also how you exercise synchronization in tests. It keeps a
scope while somebody holds it or it has claims, and forgets it otherwise, so
`snapshot().scopes` lists the scopes in use. After `aclose`, `status()` and
`snapshot()` still say `"healthy"`: a closed in-memory provider has nothing to be
unhealthy about.

```python
import asyncio

from limitful import InMemorySynchronization, RateController


async def resize(image_id: str) -> None:
    await asyncio.sleep(0.01)


async def main() -> None:
    async with InMemorySynchronization() as shared:
        gpu = shared.scope("gpu")
        async with (
            RateController(2, max_queued=100, synchronization=gpu, name="thumbnails") as thumbnails,
            RateController(2, max_queued=100, synchronization=gpu, name="previews") as previews,
        ):
            await asyncio.gather(
                *(thumbnails.run(resize, f"t-{n}") for n in range(5)),
                *(previews.run(resize, f"p-{n}") for n in range(5)),
            )  # never more than 2 resizes in total


asyncio.run(main())
```

### Write your own provider

Implement two Protocols; no base class. This provider sits on an internal HTTP
coordination service that stores claims by id (`PUT` to claim, `DELETE` to
release, `409` when the limit is full) and tracks instances by heartbeat. Names
are free text, so they are quoted before they go into a path.

```python
import asyncio
import contextlib
import uuid
from collections.abc import Callable
from types import TracebackType
from typing import Literal, Self
from urllib.parse import quote

import httpx

from limitful import (
    Capability,
    ClaimDecision,
    ClaimIdentity,
    DeniedClaim,
    GrantedClaim,
    LimitfulEvent,
    ProviderSnapshot,
    RateController,
    ScopeStatus,
    Subscription,
    SynchronizationClaim,
    SynchronizationDegraded,
    SynchronizationRecovered,
)

# Declare only what the service guarantees every time ("partial support is no support").
ACCURATE_CONCURRENCY: frozenset[Capability] = frozenset(
    {
        "membership",
        "atomic-concurrency-claim",
        "idempotent-identities",
        "leases",
        "health-and-degradation",
    }
)
HEARTBEAT_EVERY = 10.0


class CoordinationScope:
    def __init__(self, service: "CoordinationService", name: str) -> None:
        self._service = service
        self._name = name
        self._changed = asyncio.Event()

    @property
    def name(self) -> str:
        return self._name

    @property
    def capabilities(self) -> frozenset[Capability]:
        return ACCURATE_CONCURRENCY

    async def claim(self, request: SynchronizationClaim, /) -> ClaimDecision:
        # PUT by claim id is idempotent: repeating an uncertain claim returns the first answer.
        # Concurrency only: this scope declares no rate capability, so request.rate is None.
        url = self._url(request.identity)
        response = await self._service.call("PUT", url, {"limit": request.limit})
        if response.status_code == 409:  # full
            retry_after = response.headers.get("Retry-After")
            if retry_after is None:
                return DeniedClaim(retry="when-signalled")  # ask again after wait_changed()
            return DeniedClaim(retry="at", retry_in=float(retry_after))  # seconds, not an instant
        return GrantedClaim(identity=request.identity)

    async def release(self, claim: GrantedClaim, /) -> None:
        url = self._url(claim.identity)
        await self._service.call("DELETE", url, None)  # 404 counts as released: idempotent
        self.signal()

    async def wait_changed(self) -> None:
        # The event is read before the first suspension, as the contract requires.
        await self._changed.wait()

    def _url(self, identity: ClaimIdentity) -> str:
        # Job ids are free text: unquoted, "a?id=1" and "a?id=2" would be one claim.
        return f"/scopes/{quote(self._name, safe='')}/claims/{quote(identity.claim_id, safe='')}"

    def signal(self) -> None:
        self._changed.set()  # wake every waiter, then start a new generation
        self._changed = asyncio.Event()

    def status(self) -> ScopeStatus:
        return self._service.status()


class CoordinationService:
    def __init__(self, http: httpx.AsyncClient) -> None:
        self._http = http
        self._incarnation = str(uuid.uuid4())  # unique per process start; never a PID
        self._scopes: dict[str, CoordinationScope] = {}
        self._listeners: list[Callable[[LimitfulEvent], None]] = []
        self._degraded_since: float | None = None
        self._live_instances = 1
        self._heartbeat: asyncio.Task[None] | None = None

    def scope(self, name: str) -> CoordinationScope:
        return self._scopes.setdefault(name, CoordinationScope(self, name))

    def status(self) -> ScopeStatus:
        return ScopeStatus(
            mode="accurate",
            state="healthy" if self._degraded_since is None else "degraded",
            live_instances=self._live_instances,
        )

    def snapshot(self) -> ProviderSnapshot:
        status = self.status()
        return ProviderSnapshot(
            mode=status.mode,
            state=status.state,
            live_instances=status.live_instances,
            scopes=sorted(self._scopes),
        )

    def subscribe(self, listener: Callable[[LimitfulEvent], None]) -> Subscription:
        self._listeners.append(listener)
        return Subscription(lambda: self._listeners.remove(listener))

    async def call(self, method: str, url: str, body: object) -> httpx.Response:
        """Any exception here means "backend down": the controller uses its local share."""
        try:
            response = await self._http.request(method, url, json=body)
            if response.status_code not in (200, 204, 404, 409):
                response.raise_for_status()
        except httpx.HTTPError:
            self._health(ok=False)
            raise
        self._health(ok=True)
        return response

    def _health(self, *, ok: bool) -> None:
        now = asyncio.get_running_loop().time()
        if ok and self._degraded_since is not None:
            event: LimitfulEvent = SynchronizationRecovered(
                source="coordination", occurred_at=now, degraded_for=now - self._degraded_since
            )
            self._degraded_since = None
        elif not ok and self._degraded_since is None:
            self._degraded_since = now
            event = SynchronizationDegraded(
                source="coordination",
                occurred_at=now,
                scope="*",
                reason="backend-unreachable",
                live_instances=self._live_instances,  # last known membership
            )
        else:
            return
        for listener in list(self._listeners):
            try:
                listener(event)
            except Exception as error:  # a listener must not change what a claim does
                asyncio.get_running_loop().call_exception_handler(
                    {"message": "a coordination listener raised", "exception": error}
                )

    async def _beat(self) -> None:
        while True:
            try:
                response = await self.call("PUT", f"/instances/{self._incarnation}", {"ttl": 45})
                self._live_instances = int(response.json()["live"])
            except httpx.HTTPError:
                pass  # already reported as degraded by call()
            for scope in self._scopes.values():
                scope.signal()  # remote releases are learned on the heartbeat
            await asyncio.sleep(HEARTBEAT_EVERY)

    async def aclose(self, *, mode: Literal["drain", "cancel-pending"] = "drain") -> None:
        if self._heartbeat is not None:
            self._heartbeat.cancel()
            self._heartbeat = None
            # If the service is down, the instance expires by its ttl instead.
            with contextlib.suppress(httpx.HTTPError):
                await self.call("DELETE", f"/instances/{self._incarnation}", None)

    async def __aenter__(self) -> Self:
        self._heartbeat = asyncio.create_task(self._beat())
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.aclose()


async def export_report(report_id: str) -> None:
    await asyncio.sleep(0)


async def main() -> None:
    async with (
        httpx.AsyncClient(base_url="https://coordination.internal") as http,
        CoordinationService(http) as coordination,
        RateController(
            10, max_queued=200, synchronization=coordination.scope("exports")
        ) as exports,
    ):
        await exports.run(export_report, "r-1")  # at most 10 exports across every instance


asyncio.run(main())
```

#### The contract, as Python types

```pyi
class SynchronizationProvider(Protocol):
    def scope(self, name: str) -> SynchronizationScope: ...
    def snapshot(self) -> ProviderSnapshot: ...
    def subscribe(self, listener: Callable[[LimitfulEvent], None]) -> Subscription: ...
    async def aclose(self, *, mode: Literal["drain", "cancel-pending"] = "drain") -> None: ...
    async def __aenter__(self) -> Self: ...
    async def __aexit__(self, exc_type, exc, tb) -> None: ...

class SynchronizationScope(Protocol):
    @property
    def name(self) -> str: ...
    @property
    def capabilities(self) -> frozenset[Capability]: ...
    async def claim(self, request: SynchronizationClaim, /) -> GrantedClaim | DeniedClaim: ...
    async def release(self, claim: GrantedClaim, /) -> None: ...
    async def wait_changed(self) -> None: ...  # registers before it first suspends
    def status(self) -> ScopeStatus: ...

@dataclass(frozen=True, kw_only=True)
class ClaimIdentity:  # stable across retries of one claim, unique across processes
    scope: str
    instance_incarnation: str  # new for every process start; never a PID
    controller: str  # the controller's name
    job_id: str
    reservation: int  # new for every new request, also after a denial
    @property
    def claim_id(self) -> str: ...  # one string, the backend key; not URL-safe

@dataclass(frozen=True, kw_only=True)
class SynchronizationClaim:  # permission only: never the function or its arguments
    identity: ClaimIdentity
    limit: int  # N for concurrency; credits per period for throughput
    cost: int = 1
    group: str | None = None  # grouped controllers
    global_limit: int | None = None  # grouped: checked in the same atomic claim
    rate: ThroughputRule | None = None  # None means a concurrency claim

@dataclass(frozen=True, kw_only=True)
class ThroughputRule:  # how a rate limit refills; `limit` and `cost` stay on the claim
    period: float  # seconds
    strategy: FixedWindow | SlidingWindow | TokenBucket
    minimum_start_spacing: float | None = None  # seconds
    smooth: bool = False
    quota: ManualQuota | RefillQuota | ResetQuota | None = None
    epoch: int = 1  # rises with every update() of one controller object

@dataclass(frozen=True, kw_only=True)
class GrantedClaim:
    identity: ClaimIdentity

@dataclass(frozen=True, kw_only=True)
class DeniedClaim:
    retry: Literal["when-signalled", "at"]
    retry_in: float | None = None  # seconds from now, when retry == "at"

@dataclass(frozen=True)
class ScopeStatus:
    mode: Literal["local", "accurate", "loose"]
    state: Literal["healthy", "degraded", "recovering"]
    live_instances: int  # last known membership

@dataclass(frozen=True)
class ProviderSnapshot(ScopeStatus):
    scopes: Sequence[str]
```

What a provider must guarantee, and what the controller does with it:

| Rule | Provider | Controller |
| --- | --- | --- |
| Claim | Atomic check-and-commit; idempotent by `identity.claim_id`. A repeated id gets the first answer back, and its cost is not re-read | Claims for the head job only, with a new `reservation` each time it asks again; reuses an identity only to retry a claim whose answer never arrived |
| Rate claim (`rate` set) | Spends `cost` of `limit` credits per `rate.period`, under every option of the rule | Never releases it for a job that ran |
| Epoch | Decides a claim with an older `epoch` by the newest rule seen for that controller identity; a changed rule never makes credit available at once; two controllers that disagree get the stricter outcome | Raises `epoch` with every `update()` |
| Release | Idempotent; releasing an unknown id is a no-op. For a rate claim it refunds exactly what the claim spent | Releases exactly once per grant, even when the caller was cancelled; for a rate claim only if the job never started |
| `wait_changed()` | Registers its interest before its first suspension | Keeps one waiter task per scope, re-armed when it fires, and gives a new one a loop turn before claiming |
| Denial `"when-signalled"` | `wait_changed()` returns when a release or membership change may make room | Keeps the job queued, waits on its waiter, asks again |
| Denial `"at"` | `retry_in` seconds; coordination time stays inside the backend | Waits `retry_in` on **its own** `clock`, asks again |
| Failure | Raises (or exceeds `backend_timeout`); reports `"degraded"` in `status()`, `snapshot()`, and `SynchronizationDegraded` | Never raises the backend error to a job's caller; continues on a finite local share from `status().live_instances` |
| Capabilities | Declares per scope only what always holds | Checks at construction; a missing one raises `ValueError` naming it |

The values refuse nonsense when they are built: `limit`, `cost` and
`global_limit` are whole numbers from 1; a `cost` that could never fit raises
`ValueError` (above `limit` or `global_limit`; for a rate, above the token
bucket's capacity or the window's `limit`, or the quota's capacity); a rate claim
takes no `group` or `global_limit`; `DeniedClaim(retry="at")` needs `retry_in`
of zero or more, and `"when-signalled"` takes none.

v1 does not define how epochs order rules across deployments: change a shared
rule by deploying the same rule everywhere. v1's `InMemorySynchronization` does
not yet grant throughput claims: it does not declare
`"atomic-throughput-reservation"`, so a `ThroughputController` rejects its
scopes, and a claim with `rate` set raises `ValueError`.

Time is never shared as an instant: monotonic clocks on two machines are not
comparable ([authoritative coordination time](../../utilities/synchronization-provider.md#core-concepts)).
A denial says how long to wait, and the controller waits on the `clock` you
gave it, which is how a `ManualClock` test drives it ([Testing](#testing)).

Required capabilities, per controller, for an accurate scope
([requirement matrix](../../utilities/synchronization-provider.md#requirement-matrix)).
A loose scope (`status().mode == "loose"`) needs only `"membership"` and
`"health-and-degradation"`.

| Controller | Accurate scope must declare |
| --- | --- |
| `RateController` | `"atomic-concurrency-claim"`, `"idempotent-identities"`, `"leases"`, `"membership"`, `"health-and-degradation"` |
| `ThroughputController` | `"atomic-throughput-reservation"`, `"authoritative-time"`, `"idempotent-identities"`, `"configuration-epoch"`, `"membership"`, `"health-and-degradation"` |
| `GroupedRateController` | `"atomic-grouped-claim"`, `"idempotent-identities"`, `"leases"`, `"membership"`, `"health-and-degradation"` |
| `DynamicGroupController` | Per group, on its `GroupConfig`: the set of that child's policy |

## Options and defaults

| Name | Where | Type | Default | Meaning |
| --- | --- | --- | --- | --- |
| `synchronization` | `RateController`, `ThroughputController`, `GroupedRateController`, `GroupConfig` (not the dynamic owner) | `SynchronizationScope \| None` | `None`: no synchronization, no calls ([D-207](../../decisions.md#d-207-no-synchronization-by-default)) | The shared limit to join |
| scope name | `provider.scope(name)` | `str` | **required** | Identifies one shared limit; never a hash of arbitrary objects |
| backend timeout | each backend provider | `float \| timedelta` | `0.5` s ([D-208](../../decisions.md#d-208-backend-calls-time-out-after-500-ms-and-a-timeout-means-the-backend-is-down)) | A slower answer means the backend is down |
| How `N` divides across instances, including remainders | — | — | `Undecided` ([open item](../../utilities/rate-controller.md#open-items)) | — |

Capabilities (`Capability` literals): `"membership"`,
`"atomic-concurrency-claim"`, `"atomic-grouped-claim"`,
`"atomic-throughput-reservation"`, `"leases"`, `"idempotent-identities"`,
`"authoritative-time"`, `"configuration-epoch"`, `"health-and-degradation"`.
Required per utility: see the
[requirement matrix](../../utilities/synchronization-provider.md#requirement-matrix).

## Errors and outcomes

A scope that lacks a capability fails configuration, loudly, at construction,
naming what is missing. Here a backend that can only claim concurrency slots is
offered to a `ThroughputController`, which needs atomic reservations against
authoritative time:

```python
from limitful import (
    Capability,
    ClaimDecision,
    GrantedClaim,
    InMemorySynchronization,
    ScopeStatus,
    SlidingWindow,
    SynchronizationClaim,
    SynchronizationScope,
    ThroughputController,
)


class ConcurrencyOnlyScope:
    """A backend (say, database advisory locks) that can only hold concurrency slots."""

    def __init__(self, inner: SynchronizationScope) -> None:
        self._inner = inner

    @property
    def name(self) -> str:
        return self._inner.name

    @property
    def capabilities(self) -> frozenset[Capability]:
        return frozenset(
            {
                "membership",
                "atomic-concurrency-claim",
                "idempotent-identities",
                "leases",
                "health-and-degradation",
            }
        )

    async def claim(self, request: SynchronizationClaim, /) -> ClaimDecision:
        return await self._inner.claim(request)

    async def release(self, claim: GrantedClaim, /) -> None:
        await self._inner.release(claim)

    async def wait_changed(self) -> None:
        await self._inner.wait_changed()

    def status(self) -> ScopeStatus:
        return ScopeStatus(mode="accurate", state="healthy", live_instances=1)


def build(memory: InMemorySynchronization) -> ThroughputController | None:
    try:
        return ThroughputController(
            100,
            1.0,
            strategy=SlidingWindow(),
            max_queued=1_000,
            synchronization=ConcurrencyOnlyScope(memory.scope("partner-api")),
        )
    except ValueError as exc:
        # "ThroughputController requires 'atomic-throughput-reservation',
        #  'authoritative-time', 'configuration-epoch' from scope 'partner-api'"
        print("configuration rejected:", exc)
        return None
```

A backend failure is never raised to a job's caller: the controller degrades
to its local share and the provider emits `SynchronizationDegraded`. A job whose
claim call timed out proceeds under the local share and is reconciled after
recovery.

## Cancellation and deadlines

- Cancelling a queued job that is waiting for a grant withdraws its request; a
  granted claim is always released, even when the job's caller is cancelled.
- Release is idempotent, so a release retried after an uncertain result never
  frees capacity twice.
- Waiting for a grant counts as queue time: `queue_wait_timeout` and `deadline`
  apply to it.

The [Testing](#testing) section shows a grant denied by another controller,
the queue-wait timeout that ends the wait, and the grant that follows the
release, all on a `ManualClock`.

## Composition

- Controllers **borrow** scopes. Closing a controller releases its claims but
  never closes the provider. Close controllers first, providers after, shared
  healthchecks last, and the Redis client you created after all of them: list
  them in that order in one `async with`, inside `try`/`finally`.
- A provider coordinates permission, not payloads: an `AsyncAccumulator` never
  ships items between processes.
- Retry composes outside as usual; each attempt makes a fresh claim.

```python
import asyncio

from redis.asyncio import Redis

import limitful
from limitful import RateController
from limitful.redis import RedisPyAdapter, RedisSynchronization


async def fetch(order_id: str) -> str:
    await asyncio.sleep(0)
    return order_id


async def main() -> None:
    redis = Redis(host="localhost", port=6379)
    sync = RedisSynchronization(
        RedisPyAdapter(redis), key_prefix="orders:limitful", heartbeat_every=10.0, stale_after=45.0
    )
    try:
        async with (
            sync,
            RateController(20, max_queued=500, synchronization=sync.scope("orders-api")) as orders,
        ):
            resilient = limitful.retry(attempts=3, delay=0.2, on=ConnectionError)(
                orders.wrap(fetch)
            )
            print(await resilient("ord-1"))  # every attempt makes its own claim
    finally:
        await redis.aclose()


asyncio.run(main())
```

After a provider is closed, `provider.scope(...)` raises
`ControllerClosedError`. There is no controller here: the class name is the
contract's `controller-closed` category, and on every Limitful resource it
means "this resource is closed" (a probe's `refresh()` after close raises the
same class).

## Observability

```python
import asyncio

from limitful import (
    InMemorySynchronization,
    LimitfulEvent,
    RateController,
    SynchronizationDegraded,
    SynchronizationRecovered,
)


def coordination(event: LimitfulEvent) -> None:
    match event:
        case SynchronizationDegraded(scope=scope, reason=reason, live_instances=live):
            print(f"degraded ({reason}) on {scope}; last known membership: {live}")
        case SynchronizationRecovered(degraded_for=seconds):
            print(f"recovered after {seconds:.1f}s")
        case _:
            pass


async def main() -> None:
    async with InMemorySynchronization() as memory:
        with memory.subscribe(coordination):
            async with RateController(
                4, max_queued=10, synchronization=memory.scope("x")
            ) as controller:
                status = controller.snapshot().synchronization
                print(status.mode, status.state, status.live_instances, status.local_share)
        print(memory.snapshot())


asyncio.run(main())
```

The provider reports the state and the last known membership; each
controller's `snapshot().synchronization.local_share` is the share **it**
enforces, derived from its own limit (how `N` divides, remainders included, is
`Undecided`). A snapshot never labels a degraded local share as an exact global
guarantee: `synchronization.state` says `"degraded"` while it lasts.

## Testing

`InMemorySynchronization(clock=...)` is a real provider in one process, so two
controllers sharing one scope behave like two instances.

```python
import asyncio

import pytest

from limitful import InMemorySynchronization, RateController, TimedOutError
from limitful.testing import ManualClock, settle


async def test_two_controllers_never_exceed_the_shared_limit() -> None:
    gate = asyncio.Event()
    running = peak = 0

    async def job() -> None:
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        await gate.wait()
        running -= 1

    async with InMemorySynchronization() as memory:
        scope = memory.scope("shared")
        async with (
            RateController(3, max_queued=10, synchronization=scope) as a,
            RateController(3, max_queued=10, synchronization=scope) as b,
        ):
            tasks = [asyncio.create_task(c.run(job)) for c in (a, b) for _ in range(4)]
            try:
                await settle()
                assert peak == 3  # one limit, two "instances"
            finally:
                gate.set()
            await asyncio.gather(*tasks)


async def test_a_job_waits_for_a_claim_another_controller_holds() -> None:
    clock = ManualClock()
    gate = asyncio.Event()
    started: list[str] = []

    async def job(name: str) -> None:
        started.append(name)
        await gate.wait()

    async with InMemorySynchronization(clock=clock) as memory:
        scope = memory.scope("exports")  # both controllers agree on the limit: 1
        async with (
            RateController(1, max_queued=5, synchronization=scope, clock=clock, name="a") as a,
            RateController(
                1,
                max_queued=5,
                synchronization=scope,
                clock=clock,
                queue_wait_timeout=5.0,
                name="b",
            ) as b,
        ):
            holder = asyncio.create_task(a.run(job, "a-1"))
            await settle()  # a-1 holds the scope's only grant
            denied = asyncio.create_task(b.run(job, "b-1"))
            await settle()  # b has a free local slot, but the scope denies its claim
            try:
                assert started == ["a-1"]
                await clock.advance(5.0)  # waiting for a grant is queue time
                with pytest.raises(TimedOutError) as timed_out:
                    await denied
                assert timed_out.value.stage == "queue-wait"
            finally:
                gate.set()  # a-1 ends and releases its claim
            await holder
            await b.run(job, "b-2")  # the released grant goes to b at once
    assert started == ["a-1", "b-2"]  # b-1 never ran (INV-7)
```

For backend behavior (outages, stale peers), see
[redis-synchronization.md](./redis-synchronization.md#testing).

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Python | Decision |
| --- | --- | --- | --- | --- |
| Contract | Structural interface | Interfaces | `typing.Protocol` | [PY-025](./decisions.md#py-025-how-are-injection-points-and-values-typed) |
| Claim calls | `Outcome` with `AbortSignal` | `Result`, token | Coroutines; cancellation by task | [PY-012](./decisions.md#py-012-how-do-cancellation-and-deadlines-map-to-asyncio) |
| Claim values | `SynchronizationClaim`, `GrantedClaim`, `{ type: "denied" }` | — | `SynchronizationClaim`, `GrantedClaim`, `DeniedClaim` (a class per union case) | [PY-025](./decisions.md#py-025-how-are-injection-points-and-values-typed) |
| Denial time | `retryAt`, a coordination instant | — | `retry_in`, seconds, waited on the controller's `clock` | [PY-024](./decisions.md#py-024-how-do-time-and-tests-plug-in) |
| "Changed" signal | Provider-specific | — | `await scope.wait_changed()` | [PY-024](./decisions.md#py-024-how-do-time-and-tests-plug-in) |
| Degraded event | A `degraded` transition | — | `SynchronizationDegraded(scope, reason, live_instances)`; the share is on each controller's snapshot | [PY-016](./decisions.md#py-016-how-are-events-delivered) |
| Capability mismatch | Throws at creation | Throws at `Create` | `ValueError` in `__init__` | [PY-006](./decisions.md#py-006-how-is-a-utility-constructed-and-configured) |
| Lifecycle | `close()` | `DisposeAsync` | `async with`, `aclose()` | [PY-013](./decisions.md#py-013-how-are-lifecycle-and-shutdown-expressed) |
| `ParallelWorkers` integration | None | Yes | None (omitted) | [PY-017](./decisions.md#py-017-is-parallelworkers-exposed) |
