# DynamicGroupController

`DynamicGroupController` creates one child controller per group name discovered
at runtime (a tenant id, an API key, a client IP), expires idle ones, and caps
how many exist. Each child is a `RateController` (`GroupConfig.rate(...)`, D-230's
`per` is `None`) or a `ThroughputController` (`GroupConfig.throughput(...)`, `per`
set) ([D-230](../../decisions.md#d-230-per-selects-each-dynamic-groups-controller-policy)).

## Quick start

```python
import asyncio
from dataclasses import dataclass

from limitful import DynamicGroupController, GroupConfig


@dataclass(frozen=True, slots=True)
class TenantRequest:
    tenant_id: str
    path: str


async def process(request: TenantRequest) -> int:
    await asyncio.sleep(0.01)
    return 200


async def main() -> None:
    async with DynamicGroupController(
        configure_group=lambda tenant_id: GroupConfig.rate(8, max_queued=100),
        idle_time_to_live=600.0,
        max_active_groups=5_000,
        global_concurrency=200,
    ) as tenants:
        handle = tenants.wrap(process, group_by=lambda request: request.tenant_id)
        print(await handle(TenantRequest("tenant-42", "/v1/orders")))


asyncio.run(main())
```

`idle_time_to_live` and `max_active_groups` are required because group names
often come from untrusted input ([D-121](../../decisions.md#d-121-idle-ttl-and-maximum-active-groups-are-mandatory)).
`global_concurrency` is strongly recommended: without it, 5,000 tenants × 8
is 40,000 calls in flight.

## How it behaves

- The first call for a name runs `configure_group(name)` once and creates the
  child; simultaneous first calls share one child. Later calls reuse it. A name
  that was evicted and returns is configured again.
- A group is **idle** when its child has nothing queued and nothing running. It
  becomes **evictable** only once it has been idle for `idle_time_to_live`, or
  longer for a throughput group that has not recovered by then (see below).
  Whether that time counts from the last submission or from the moment the
  child became empty is `Undecided` ([open item](../../utilities/dynamic-group-controller-draft.md#open-items));
  the two differ only for long-running work. A group with live work is never
  evicted ([D-122](../../decisions.md#d-122-eviction-never-discards-live-work)).
- When a new name arrives at `max_active_groups`, evictable groups are evicted
  to make room. If none is evictable, including when some are idle but younger
  than the TTL, the **new** call raises `GroupCapacityReachedError` before
  `configure_group` runs, distinct from a full queue
  ([D-123](../../decisions.md#d-123-at-capacity-refusal-is-distinct-from-queue-overflow)).
  Which evictable groups go first when several qualify is `Undecided`.
- Eviction disposes the child **and its state**. For a throughput child that
  includes credits spent and any quota balance: a returning name starts fresh.
  So that this never lets a name exceed its limit, a throughput group is kept
  idle for `idle_time_to_live` or for the time its limits take to recover from
  empty, whichever is longer. The one shortcut: a group that starts full and
  never started a job (for example one whose only call was refused for its
  `cost`) has nothing to recover and is kept for `idle_time_to_live` only. A
  group told to start below full (`TokenBucket(initial_tokens=...)` or
  `RefillQuota(initial_credits=...)` under the capacity) is kept the longer time
  even before its first job, so that it can earn its first credits. Calls spaced
  further apart than that time meet a new group, which starts below full again.
  You do not have to size the TTL for the recovery:

  | Limit | Time to recover |
  | --- | --- |
  | `FixedWindow`, `SlidingWindow` | `per`; with `adaptive=` and `smooth=True`, `limit * per`, the longest gap at one credit per period |
  | `TokenBucket` | `capacity * per / limit`; with `adaptive=`, `capacity * per`, the refill at one credit per period |
  | `minimum_start_spacing` | the spacing |
  | `RefillQuota` | `ceil(capacity / credits) * every` |
  | `ResetQuota` | `every` |

  The longest of these applies. Until it has passed, the group still counts
  toward `max_active_groups` and is not evicted to make room, so long periods or
  large capacities need a larger limit. Every eviction is announced as
  `GroupEvicted`.
- Each child owns its own queue, timeouts, and cancellation; the owner adds no
  stage of its own. `global_concurrency` caps the total across children with the
  grouped controller's longest-waiting-first rule.
- Closing the owner closes every child with the same mode (D-124). One
  `graceful_shutdown_period`, set on the owner, covers them all and counts from
  the owner's first `aclose` ([D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped)).
- No background work before the first call; eviction is lazy plus one timer.

Full contract: [DynamicGroupController](../../utilities/dynamic-group-controller-draft.md)
(draft).

## Recipes

### Per-tenant concurrency in a FastAPI app

```python
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from typing import Annotated

import httpx
from fastapi import Depends, FastAPI, Header, HTTPException, Request

from limitful import (
    DynamicGroupController,
    GroupCapacityReachedError,
    GroupConfig,
    RejectedError,
    TimedOutError,
)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    async with (
        httpx.AsyncClient(base_url="https://search.internal") as http,
        DynamicGroupController(
            configure_group=lambda tenant: GroupConfig.rate(
                4, max_queued=50, queue_wait_timeout=2.0
            ),
            idle_time_to_live=300.0,
            max_active_groups=10_000,
            global_concurrency=256,
            name="tenant-search",
        ) as tenants,
    ):
        app.state.http = http
        app.state.tenants = tenants
        yield


app = FastAPI(lifespan=lifespan)


def tenant_limits(request: Request) -> DynamicGroupController:
    controller: DynamicGroupController = request.app.state.tenants
    return controller


@app.get("/search")
async def search(
    q: str,
    request: Request,
    tenants: Annotated[DynamicGroupController, Depends(tenant_limits)],
    x_tenant_id: Annotated[str, Header()],
) -> dict[str, object]:
    http: httpx.AsyncClient = request.app.state.http

    async def query_index(text: str) -> dict[str, object]:
        response = await http.get("/query", params={"q": text, "tenant": x_tenant_id})
        response.raise_for_status()
        result: dict[str, object] = response.json()
        return result

    # No advisory pre-check here: submission is the only reservation, so map its outcomes.
    try:
        return await tenants.run(query_index, q, group=x_tenant_id)
    except GroupCapacityReachedError:
        raise HTTPException(503, "too many active tenants", headers={"Retry-After": "5"}) from None
    except RejectedError:  # this tenant's queue is full, or the app is shutting down
        raise HTTPException(429, "tenant is over its limit", headers={"Retry-After": "1"}) from None
    except TimedOutError as exc:
        if exc.stage == "execution":  # the search started and ran too long
            raise HTTPException(504, "search timed out") from None
        raise HTTPException(429, "tenant is over its limit", headers={"Retry-After": "1"}) from None
```

### Per-API-key throughput from a cached policy table

`configure_group` must be pure, cheap, and synchronous. Fetch policy into a
cache outside the controller; read it here.

```python
import asyncio
from dataclasses import dataclass

from limitful import DynamicGroupController, GroupConfig, SlidingWindow, TokenBucket


@dataclass(frozen=True, slots=True)
class KeyPolicy:
    per_second: int
    burst: int | None


POLICIES: dict[str, KeyPolicy] = {
    "key-enterprise": KeyPolicy(500, 1_000),
    "key-hobby": KeyPolicy(5, None),
}
DEFAULT_POLICY = KeyPolicy(10, None)


def configure_key(api_key: str) -> GroupConfig:
    policy = POLICIES.get(api_key, DEFAULT_POLICY)
    strategy = TokenBucket(capacity=policy.burst) if policy.burst else SlidingWindow()
    return GroupConfig.throughput(
        policy.per_second, per=1.0, strategy=strategy, max_queued=policy.per_second * 2
    )


async def lookup(sku: str) -> str:
    await asyncio.sleep(0)
    return sku


async def main() -> None:
    async with DynamicGroupController(
        configure_group=configure_key,
        idle_time_to_live=120.0,
        max_active_groups=50_000,
        global_concurrency=500,
    ) as keys:
        print(await keys.run(lookup, "SKU-1", group="key-hobby", cost=1))


asyncio.run(main())
```

### Throttle by client IP, grouping IPv6 by /64

Normalize the raw value before it becomes a group name so one attacker cannot
mint millions of groups.

```python
import asyncio
import ipaddress

from limitful import DynamicGroupController, GroupConfig, SlidingWindow


def client_group(ip: str) -> str:
    address = ipaddress.ip_address(ip)
    if address.version == 6:
        return str(ipaddress.ip_network(f"{ip}/64", strict=False))
    return str(address)


async def login(ip: str, username: str) -> bool:
    await asyncio.sleep(0)
    return username == "ana"


async def main() -> None:
    async with DynamicGroupController(
        configure_group=lambda group: GroupConfig.throughput(
            5, per=60.0, strategy=SlidingWindow(), max_queued=5
        ),
        idle_time_to_live=900.0,
        max_active_groups=100_000,
        global_concurrency=64,
    ) as attempts:
        guarded_login = attempts.wrap(login, group_by=lambda ip, username: client_group(ip))
        print(await guarded_login("2001:db8::1", "ana"))


asyncio.run(main())
```

### Different policies for different customers

```python
import asyncio

from limitful import DynamicGroupController, GroupConfig, SlidingWindow

ENTERPRISE = {"acme", "globex"}


def configure_tenant(tenant: str) -> GroupConfig:
    if tenant in ENTERPRISE:
        return GroupConfig.rate(32, max_queued=2_000, execution_timeout=30.0)  # 32 in flight
    return GroupConfig.throughput(60, per=60.0, strategy=SlidingWindow(), max_queued=60)  # 60/min


async def export(tenant: str, table: str) -> int:
    await asyncio.sleep(0)
    return len(table)


async def main() -> None:
    async with DynamicGroupController(
        configure_group=configure_tenant,
        idle_time_to_live=600.0,
        max_active_groups=20_000,
        global_concurrency=400,
    ) as tenants:
        run_export = tenants.wrap(export, group_by=lambda tenant, table: tenant)
        print(await asyncio.gather(run_export("acme", "orders"), run_export("tiny-co", "orders")))
        print(tenants.snapshot().aggregate_exposure)  # 400: bounded by the global ceiling


asyncio.run(main())
```

## Options and defaults

| Name | Type | Default | Meaning |
| --- | --- | --- | --- |
| `configure_group` | `Callable[[str], GroupConfig]` | **required** | Pure, cheap, synchronous; runs once per child creation |
| `idle_time_to_live` | `float \| timedelta` | **required**; no "never" value | Idle time before a group may be evicted; a throughput group is kept longer if its limits need longer to recover |
| `max_active_groups` | `int` | **required**, finite | Cap on live children |
| `global_concurrency` | `int \| None` | `None` — strongly recommended; whether it becomes mandatory is an [open item](../../utilities/dynamic-group-controller-draft.md#open-items) | Ceiling across all children |
| `graceful_shutdown_period` | `float \| timedelta \| None` | `None` | On shutdown, how long running jobs get before they are cancelled; their callers hear at once and `aclose` waits for the jobs to end; must be positive ([controller.md](./controller.md#lifecycle)) |
| `clock` | `Clock \| None` | loop clock | Owner lifecycle timing and the children's default clock |
| `name` | `str \| None` | generated | Labels events |

`wrap(fn, *, group_by, name=None, deduplicate_by=None, share_job_by=None)` and
`run(fn, *args, group, **job_options)`. `deduplicate_by` and `share_job_by`
are exclusive ([call coalescing](./controller.md#call-coalescing)).
`share_job_by` keys are per wrapper, not per group. Put the group in the key
(`lambda tenant, sku: (tenant, sku)`), or one tenant can receive another
tenant's result.

There is no `default_group` and no `UnmatchedGroupError` here: those belong to
the static [GroupedRateController](./grouped-rate-controller.md). Every name
gets its own child, bounded by `max_active_groups`. There is no owner-level
`synchronization=` either: each group's scope is set on its `GroupConfig`.

A `GroupConfig` is D-230's `limit` plus a nullable `per`
([D-230](../../decisions.md#d-230-per-selects-each-dynamic-groups-controller-policy)).
You build it with the constructor that names the policy, so a reader never has
to scan the keywords to learn what `limit` means
([PY-021](./decisions.md#py-021-how-is-a-dynamic-groups-policy-configured)):

| Argument | `GroupConfig.rate(limit, ...)` (`per` is `None`) | `GroupConfig.throughput(limit, per, ...)` |
| --- | --- | --- |
| `limit` (positional) | In-flight ceiling | Credits per `per` |
| `per` (positional or keyword) | Not accepted | **Required**: the period, seconds or `timedelta` |
| `max_queued` | **Required**, no default ([D-246](../../decisions.md#d-246-a-dynamic-groups-child-states-its-own-queue-bound)) | **Required**, no default (D-246) |
| `strategy` | Not accepted | **Required**: `FixedWindow()`, `SlidingWindow()`, or `TokenBucket(...)` |
| `minimum_start_spacing`, `smooth` | Not accepted | Optional, as on `ThroughputController` |
| `quota` | Not accepted | Optional `RefillQuota` or `ResetQuota`. `ManualQuota` raises `ValueError`: a dynamic group has no `adjust_quota` to top it up, so its jobs would queue for ever and `aclose` would not finish |
| `overflow`, `pre_admission_timeout`, `queue_wait_timeout`, `execution_timeout` | As on `RateController` | As on `ThroughputController` |
| `adaptive`, `classify` | Optional; `classify` feeds this child's adaptive samples | Same |
| `synchronization` | **Not built**: raises `ValueError`. Decided: this group's scope, with the rate capabilities | **Not built**: raises `ValueError`. Decided: this group's scope, with the throughput capabilities |
| `clock` | Overrides the owner's `clock` for this child only | Same |

- **Adaptation is per group.** With `adaptive=`, each live group has its own
  policy state and effective limit, its own `limit` is the ceiling, and the
  policy's warnings are reported when the group is created. An evicted group
  forgets its state: the next one of that key starts again at nominal. Adaptive
  events name the controller in `source` and do not yet name the group.
- **Not wired yet.** `GroupConfig` refuses `synchronization=` with `ValueError`.
  A child `clock` other than the owner's is refused with `ValueError` when the
  group is first used.
- `GroupConfig(...)` itself is not a public constructor. A throughput-only
  argument on `GroupConfig.rate`, `GroupConfig.throughput` without `strategy`,
  or either constructor without `max_queued`, is a type error, and a
  `TypeError` for an untyped caller. A child has no default bound because it is
  multiplied by `max_active_groups`.
- The built value exposes `limit`, `per` (`None` for a rate child), and the
  rest as read-only fields, so code that inspects a policy still reads D-230's
  vocabulary.
- Per-call `cost` is accepted by `run` and `slot` because a group may be a
  throughput child. A rate child rejects it at submission with
  `InvalidJobOptionsError`, exactly like a `RateController` (D-116).
- The owner's `clock` drives idle expiry and is every child's default. Python's
  `Clock` is also the scheduler (`now()` plus `sleep_until()`), so there is no
  separate scheduler argument.
- Per-job `priority=` works on every child. Priority *scheduling*
  configuration (band count, aging) is `Undecided`
  ([D-112](../../decisions.md#d-112-priority-is-optional-banded-and-protected-by-aging)),
  so neither the owner nor `GroupConfig` has a priority option yet.

## Errors and outcomes

```python
import asyncio

from limitful import (
    DynamicGroupController,
    GroupCapacityReachedError,
    GroupConfig,
    GroupResolutionError,
    InvalidJobOptionsError,
    QueueFullError,
)

LIMITS = {"t-1": 4, "t-2": 8}


async def work(tenant: str) -> None:
    await asyncio.sleep(0)


async def submit(tenants: DynamicGroupController, tenant: str) -> str:
    try:
        await tenants.run(work, tenant, group=tenant)
        return "ok"
    except GroupCapacityReachedError:
        return "too many active tenants (distinct from a full queue)"
    except GroupResolutionError as exc:
        return f"configure_group failed for {exc.group!r}: {exc.__cause__!r}"
    except QueueFullError:
        return "this tenant's queue is full"
    except InvalidJobOptionsError as exc:
        return f"bad options: {exc.reason}"


async def main() -> None:
    async with DynamicGroupController(
        configure_group=lambda tenant: GroupConfig.rate(LIMITS[tenant], max_queued=10),
        idle_time_to_live=60.0,
        max_active_groups=2,  # room for "unknown", so its resolver actually runs
    ) as tenants:
        print(await submit(tenants, "t-1"))
        print(await submit(tenants, "unknown"))  # KeyError inside configure_group


asyncio.run(main())
```

Group names are often credentials, such as API keys. The name is in
`error.group` and never in the library's message, but your own exception,
chained as `__cause__`, may still show it.

## Cancellation and deadlines

Cancellation, timeouts, and deadlines belong to the child and behave exactly as
on [RateController](./rate-controller.md#cancellation-and-deadlines) or
[ThroughputController](./throughput-controller.md#cancellation-and-deadlines):
a cancelled caller's running job is cancelled (D-248).
Refusals at capacity, a failing `group_by`, and a failing `configure_group` all
happen at submission, before any child queue is involved.

```python
import asyncio

from limitful import DynamicGroupController, GroupConfig, TimedOutError


async def generate(tenant: str) -> None:
    await asyncio.sleep(0)


async def main() -> None:
    async with DynamicGroupController(
        configure_group=lambda tenant: GroupConfig.rate(1, max_queued=10, queue_wait_timeout=1.0),
        idle_time_to_live=60.0,
        max_active_groups=100,
    ) as tenants:
        try:
            # Our own end-to-end budget; the child's timeouts still apply inside it.
            async with asyncio.timeout(5.0):
                await tenants.run(generate, "t-9", group="t-9", deadline=0.5)
        except TimedOutError as exc:  # check first: it is also a TimeoutError
            print("child timeout during", exc.stage)
        except TimeoutError:
            print("our 5 s budget ran out")


asyncio.run(main())
```

## Composition

```python
import asyncio

import httpx

import limitful
from limitful import DynamicGroupController, GroupConfig


async def main() -> None:
    async with (
        httpx.AsyncClient(base_url="https://crm.example.com") as http,
        DynamicGroupController(
            configure_group=lambda tenant: GroupConfig.rate(4, max_queued=100),
            idle_time_to_live=300.0,
            max_active_groups=5_000,
            global_concurrency=100,
        ) as tenants,
    ):

        async def sync_contact(tenant: str, contact_id: str) -> None:
            (await http.post(f"/{tenant}/contacts/{contact_id}/sync")).raise_for_status()

        limited = tenants.wrap(sync_contact, group_by=lambda tenant, contact_id: tenant)
        resilient = limitful.retry(attempts=3, delay=0.5, on=httpx.TransportError)(limited)
        await resilient("acme", "c-1")


asyncio.run(main())
```

Retry stays outermost, so each attempt re-resolves its group and re-enters that
group's admission; the backoff holds no slot. Grouped `wrap` takes the function
first (there is no decorator-factory form), because `group_by` is typed from the
function's own parameters.

## Observability

```python
import asyncio

from limitful import (
    DynamicGroupController,
    GroupCapacityReached,
    GroupConfig,
    GroupCreated,
    GroupEvicted,
    LimitfulEvent,
)


def lifecycle(event: LimitfulEvent) -> None:
    match event:
        case GroupCreated(active_groups=active):
            print("groups:", active)
        case GroupEvicted(idle_for=idle):
            print(f"evicted after {idle:.0f}s idle")
        case GroupCapacityReached():
            print("refused a new group at capacity")
        case _:
            pass


async def noop() -> None:
    await asyncio.sleep(0)


async def main() -> None:
    async with DynamicGroupController(
        configure_group=lambda tenant: GroupConfig.rate(2, max_queued=10),
        idle_time_to_live=60.0,
        max_active_groups=1_000,
        global_concurrency=50,
    ) as tenants:
        with tenants.subscribe(lifecycle):
            await tenants.run(noop, group="t-1")
        snapshot = tenants.snapshot()
        print(
            snapshot.active_groups,
            snapshot.rate_groups,
            snapshot.throughput_groups,
            snapshot.high_water_mark,
            snapshot.evictions,
            snapshot.refusals,
            snapshot.aggregate_exposure,
        )
        print(tenants.group_snapshot("t-1"))


asyncio.run(main())
```

Raw events carry the group name; never use arbitrary group names as metric
labels (the Prometheus and OTel adapters use an allowlist).
`aggregate_exposure` is the global ceiling, the computed worst case for
rate-only children, or `"unbounded"` when a throughput child exists without a
global ceiling.

## Testing

Capacity is decided by how long a group is kept, not by "idle": a throughput
group whose window outlasts the TTL is kept until the window has recovered.
Check both sides of that boundary.

```python
import asyncio

import pytest

from limitful import (
    DynamicGroupController,
    FixedWindow,
    GroupCapacityReached,
    GroupCapacityReachedError,
    GroupConfig,
    GroupEvicted,
)
from limitful.testing import EventRecorder, ManualClock, settle


def configure(tenant: str) -> GroupConfig:
    if tenant == "metered":  # 2 credits per 5 minutes
        return GroupConfig.throughput(2, per=300.0, strategy=FixedWindow(), max_queued=5)
    return GroupConfig.rate(1, max_queued=1)


async def test_only_groups_idle_for_the_full_ttl_make_room() -> None:
    clock = ManualClock()
    events = EventRecorder()
    gate = asyncio.Event()
    calls: list[str] = []

    async def hold() -> None:
        await gate.wait()

    async def call(tenant: str) -> None:
        calls.append(tenant)

    async with DynamicGroupController(
        configure_group=configure, idle_time_to_live=60.0, max_active_groups=2, clock=clock
    ) as tenants:
        with tenants.subscribe(events):
            busy = asyncio.create_task(tenants.run(hold, group="busy"))
            await settle()  # "busy" is live for the whole test
            # Spends both of the window's credits; "metered" is idle from t=0
            # (last submission and becoming empty coincide here).
            await tenants.run(call, "metered", group="metered", cost=2)
            try:
                await clock.advance(299.999)  # past the TTL; the window is not over
                with pytest.raises(GroupCapacityReachedError):
                    await tenants.run(call, "newcomer", group="newcomer")

                await clock.advance(0.001)  # now evictable; "busy" never is
                await tenants.run(call, "newcomer", group="newcomer")
            finally:
                gate.set()  # a failed assertion must not leave drain waiting forever
            await busy

    assert calls == ["metered", "newcomer"]
    assert [event.group for event in events.of_type(GroupCapacityReached)] == ["newcomer"]
    # The child was discarded once its window was over, and that was announced.
    assert [event.group for event in events.of_type(GroupEvicted)] == ["metered"]
    snapshot = tenants.snapshot()
    assert (snapshot.evictions, snapshot.refusals) == (1, 1)
```

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Python | Decision |
| --- | --- | --- | --- | --- |
| Group policy | `configureGroup` → `{ limit, per: null }` union | `ConfigureGroup` | `configure_group` → `GroupConfig.rate(limit, ...)` or `GroupConfig.throughput(limit, per, strategy=...)`; the value still holds D-230's `limit` and nullable `per` | [PY-021](./decisions.md#py-021-how-is-a-dynamic-groups-policy-configured) (deviation: the policy is named at the call site) |
| Table of known groups | Array accepted | — | A callable; use `dict.get` inside it | [PY-021](./decisions.md#py-021-how-is-a-dynamic-groups-policy-configured) |
| Routing | Controller-level `groupBy` | `GroupBy` | `group_by` per `wrap`; `group=` on `run` | [PY-020](./decisions.md#py-020-how-do-grouped-controllers-route-work) |
| Resolver failure | `group-resolution-failed` outcome | error value | `GroupResolutionError` with `__cause__` | [PY-008](./decisions.md#py-008-how-are-exceptions-named-and-how-do-they-relate-to-builtins) |
| At capacity | `group-capacity-reached` error and event | error value | `GroupCapacityReachedError`; event `GroupCapacityReached` | [PY-008](./decisions.md#py-008-how-are-exceptions-named-and-how-do-they-relate-to-builtins) |
| Durations | Milliseconds | `TimeSpan` | Seconds or `timedelta` | [PY-006](./decisions.md#py-006-how-is-a-utility-constructed-and-configured) |
