# GroupedRateController

`GroupedRateController` gives each of a few **known** groups its own concurrency
limit and queue, with an optional global ceiling across all of them. Use it for
plan tiers, traffic classes, or endpoint families. For tenants, API keys, or
IPs discovered at runtime, use [DynamicGroupController](./dynamic-group-controller.md).

## Quick start

```python
import asyncio
from dataclasses import dataclass

from limitful import Group, GroupedRateController


@dataclass(frozen=True, slots=True)
class Request:
    tenant: str
    plan: str


async def handle(request: Request) -> str:
    await asyncio.sleep(0.01)
    return f"handled {request.tenant}"


async def main() -> None:
    async with GroupedRateController(
        groups={
            "premium": Group(concurrency=20, max_queued=500),
            "free": Group(concurrency=4, max_queued=100),
        },
        default_group="free",
    ) as plans:
        handle_request = plans.wrap(handle, group_by=lambda request: request.plan)
        print(await handle_request(Request("acme", "premium")))
        print(await handle_request(Request("solo", "trial")))  # unknown plan → "free"


asyncio.run(main())
```

## How it behaves

- Groups are fixed at construction (D-060). Each has its own `concurrency`,
  `max_queued`, overflow, and stage timeouts.
- Each job needs a slot in its group; with `global_concurrency` it also needs a
  global slot, and both are taken at one commit point.
- When groups contend for the global ceiling, the **longest-waiting eligible**
  job goes next, regardless of group; a job whose own group is full is skipped
  until that group has room ([D-186](../../decisions.md#d-186-grouped-global-ceiling-is-optional-with-global-fcfs-contention)).
- A job's `priority` orders it among the jobs of its own group. It does not move
  the group ahead of or behind the others: groups take their turns by how long
  their work has been queued.
- Without `global_concurrency`, total concurrency can reach the sum of group
  limits.
- A name that is not a group goes to `default_group`, or raises
  `UnmatchedGroupError` when there is none (D-061).
- Routing is per wrapper: `group_by` receives the wrapped function's own
  arguments; `run` takes `group=` ([PY-020](./decisions.md#py-020-how-do-grouped-controllers-route-work)).

Full contract: [GroupedRateController](../../utilities/grouped-rate-controller.md).

## Recipes

### Plan tiers under one global ceiling

```python
import asyncio
from dataclasses import dataclass

import httpx

from limitful import Group, GroupedRateController


@dataclass(frozen=True, slots=True)
class ReportRequest:
    account_id: str
    plan: str
    report: str


def plan_group(request: ReportRequest) -> str:
    return "enterprise" if request.plan in {"enterprise", "business"} else "self-serve"


async def main() -> None:
    async with (
        httpx.AsyncClient(base_url="https://warehouse.example.com") as http,
        GroupedRateController(
            groups={
                "enterprise": Group(concurrency=24, max_queued=1_000, queue_wait_timeout=10.0),
                "self-serve": Group(concurrency=8, max_queued=200, queue_wait_timeout=2.0),
            },
            global_concurrency=28,  # the warehouse's real connection budget
            name="reports",
        ) as reports,
    ):

        async def run_report(request: ReportRequest) -> int:
            response = await http.post(f"/accounts/{request.account_id}/reports/{request.report}")
            response.raise_for_status()
            return int(response.json()["rows"])

        report = reports.wrap(run_report, group_by=plan_group)
        rows = await asyncio.gather(
            report(ReportRequest("a-1", "enterprise", "revenue")),
            report(ReportRequest("a-2", "starter", "usage")),
        )
        print(rows)


asyncio.run(main())
```

### Interactive versus batch traffic with different timeouts

```python
import asyncio

import httpx

from limitful import Group, GroupedRateController


async def resize(http: httpx.AsyncClient, image_url: str, width: int) -> bytes:
    response = await http.get(
        "https://img.example.com/resize", params={"url": image_url, "w": width}
    )
    response.raise_for_status()
    return response.content


async def main() -> None:
    images = GroupedRateController(
        groups={
            "interactive": Group(
                concurrency=16, max_queued=64, queue_wait_timeout=0.5, execution_timeout=3.0
            ),
            "batch": Group(
                concurrency=4, max_queued=10_000, queue_wait_timeout=600.0, execution_timeout=60.0
            ),
        },
        global_concurrency=18,
    )
    async with httpx.AsyncClient() as http, images:
        thumbnail = await images.run(
            resize, http, "https://cdn.example.com/a.jpg", 200, group="interactive"
        )
        archive = await images.run(
            resize, http, "https://cdn.example.com/a.jpg", 4_000, group="batch"
        )
        print(len(thumbnail), len(archive))


asyncio.run(main())
```

### Endpoint families on one outbound API

Writes are expensive for the vendor; reads are cheap. Two wrappers route by
their own arguments.

```python
import asyncio

import httpx

from limitful import Group, GroupedRateController


class InventoryApi:
    def __init__(self, http: httpx.AsyncClient, limits: GroupedRateController) -> None:
        self._http = http
        self.get_item = limits.wrap(self._get_item, group_by=lambda sku: "reads")
        self.put_item = limits.wrap(self._put_item, group_by=lambda sku, quantity: "writes")

    async def _get_item(self, sku: str) -> int:
        response = await self._http.get(f"/items/{sku}")
        response.raise_for_status()
        return int(response.json()["quantity"])

    async def _put_item(self, sku: str, quantity: int) -> None:
        (await self._http.put(f"/items/{sku}", json={"quantity": quantity})).raise_for_status()


async def main() -> None:
    limits = GroupedRateController(
        groups={
            "reads": Group(concurrency=30, max_queued=500),
            "writes": Group(concurrency=3, max_queued=500),
        }
    )
    async with httpx.AsyncClient(base_url="https://inventory.example.com") as http, limits:
        api = InventoryApi(http, limits)
        await api.put_item("SKU-1", await api.get_item("SKU-1") - 1)


asyncio.run(main())
```

### Shed one group's load without touching the others

The early check is advisory and reserves nothing, so the handler also maps
what the submission itself can raise.

```python
import asyncio

from limitful import Group, GroupedRateController, RejectedError, TimedOutError


async def search(query: str) -> list[str]:
    await asyncio.sleep(0)
    return [query]


async def endpoint(limits: GroupedRateController, plan: str, query: str) -> tuple[int, list[str]]:
    if not limits.can_start_now(plan) and limits.snapshot().groups[plan].queued > 50:
        return 429, []  # shed this plan's load early; other plans are untouched
    try:
        return 200, await limits.run(search, query, group=plan)
    except RejectedError:  # this plan's queue is full, or shutting down
        return 429, []
    except TimedOutError as exc:
        return (504 if exc.stage == "execution" else 429), []


async def main() -> None:
    async with GroupedRateController(
        groups={
            "paid": Group(concurrency=10, max_queued=200),
            "free": Group(concurrency=2, max_queued=60),
        }
    ) as limits:
        print(await endpoint(limits, "free", "pricing"))


asyncio.run(main())
```

## Options and defaults

| Name | Type | Default | Meaning |
| --- | --- | --- | --- |
| `groups` | `Mapping[str, Group]` | **required**, non-empty | The static groups |
| `Group.concurrency` | `int` | **required** | Group ceiling |
| `Group.max_queued` | `int` | `1024` per group ([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)) | Group queue capacity |
| `Group.overflow` | `Reject \| Wait \| UnboundedWait` | `Reject()` | Per-group full-queue behavior |
| `Group.pre_admission_timeout`, `queue_wait_timeout` | `float \| timedelta \| None` | `None` | Per-group stage timeouts |
| `Group.execution_timeout` | `float \| timedelta \| None` | `None`: no execution timeout (D-240) | Cancels the running job |
| `default_group` | `str \| None` | `None`: unknown names raise `UnmatchedGroupError` | Fallback group |
| `global_concurrency` | `int \| None` | `None` (off) | Shared ceiling across groups |
| `graceful_shutdown_period` | `float \| timedelta \| None` | `None` | On shutdown, how long running jobs get before they are cancelled; their callers hear at once and `aclose` waits for the jobs to end; must be positive ([controller.md](./controller.md#lifecycle)) |
| `synchronization` | `SynchronizationScope \| None` | `None` | Needs an atomic grouped claim when accurate |
| `clock` | `Clock \| None` | loop clock | Time source |
| `name` | `str \| None` | generated | Labels events |
| Queue scope (one queue per group or a partitioned shared queue) | — | `Undecided` ([open item](../../utilities/grouped-rate-controller.md#open-items)) | Internal |
| Reserved shares | — | Deferred ([D-132](../../decisions.md#d-132-reserved-group-shares-are-accepted-in-direction-and-deferred-in-scope)) | Not available |

With `synchronization=`, every controller given the scope shares each group's
limit and the global ceiling. A job waits in its group's queue until the scope
grants its claim, and a group the scope refuses does not stall the others. An
accurate scope must declare the atomic grouped claim, or construction raises
`ValueError`. While the backend fails, this instance runs on its share of each
group limit and of the ceiling, never below one per group (D-199).

`wrap(fn, *, group_by, name=None, deduplicate_by=None, share_job_by=None)` and
`run(fn, *args, group, **job_options)`. `cost` is rejected as on `RateController`.
`deduplicate_by` and `share_job_by` are exclusive
([call coalescing](./controller.md#call-coalescing)). `share_job_by` keys are per wrapper, not per group. Put the group in the key
(`lambda tenant, sku: (tenant, sku)`), or one tenant can receive another
tenant's result.

## Errors and outcomes

```python
import asyncio

from limitful import (
    Group,
    GroupedRateController,
    QueueFullError,
    TimedOutError,
    UnmatchedGroupError,
)


async def transcode(video_id: str) -> None:
    await asyncio.sleep(0)


async def submit(limits: GroupedRateController, video_id: str, tier: str) -> str:
    try:
        await limits.run(transcode, video_id, group=tier)
        return "done"
    except UnmatchedGroupError as exc:
        return f"no group named {exc.group!r} and no default group"
    except QueueFullError:
        return f"the {tier} queue is full"
    except TimedOutError as exc:
        return f"timed out during {exc.stage}"


async def main() -> None:
    async with GroupedRateController(groups={"hd": Group(concurrency=2, max_queued=10)}) as limits:
        print(await submit(limits, "v-1", "hd"))
        print(await submit(limits, "v-2", "4k"))


asyncio.run(main())
```

A `group_by` that raises is a bug in the caller's routing; its exception
propagates unchanged, before anything is queued.

## Cancellation and deadlines

Identical to [RateController](./rate-controller.md#cancellation-and-deadlines),
applied in the job's group: a cancelled queued job leaves its group's queue and
never runs; a cancelled caller's running job has its task cancelled and holds
its slot until it ends ([D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped)).
Shutdown applies to every group at once, with one `graceful_shutdown_period`
for the controller ([controller.md](./controller.md#lifecycle)). Whether one group can be drained alone is an
[open item](../../utilities/grouped-rate-controller.md#open-items).

```python
import asyncio

from limitful import Group, GroupedRateController, TimedOutError


async def backfill(day: str) -> None:
    await asyncio.sleep(0.5)


async def main() -> None:
    async with GroupedRateController(
        groups={"batch": Group(concurrency=1, max_queued=10)}
    ) as limits:
        first = asyncio.create_task(limits.run(backfill, "2026-12-01", group="batch"))
        await asyncio.sleep(0)  # a new task has not run yet: let it take the only slot
        try:
            # The only slot is busy for 0.5 s, so a 0.1 s latest start expires in the queue.
            await limits.run(backfill, "2026-12-02", group="batch", deadline=0.1)
        except TimedOutError as exc:
            if exc.stage != "queue-wait":
                raise  # anything else is a real failure; never swallow it
            print("2026-12-02 never started; re-plan it")
        await first  # the started backfill's own outcome still reaches us


asyncio.run(main())
```

## Composition

```python
import asyncio

import httpx

import limitful
from limitful import Group, GroupedRateController


async def main() -> None:
    limits = GroupedRateController(
        groups={
            "gold": Group(concurrency=8, max_queued=100),
            "standard": Group(concurrency=2, max_queued=100),
        },
        global_concurrency=9,
    )
    async with httpx.AsyncClient(base_url="https://ml.example.com") as http, limits:

        async def score(customer_tier: str, features: list[float]) -> float:
            response = await http.post("/score", json={"features": features})
            response.raise_for_status()
            return float(response.json()["score"])

        # Retry outside: each attempt re-resolves its group and re-enters admission.
        scored = limitful.retry(attempts=3, delay=0.2, on=httpx.TransportError)(
            limits.wrap(score, group_by=lambda customer_tier, features: customer_tier)
        )
        print(await scored("gold", [0.1, 0.7]))


asyncio.run(main())
```

Keep `group_by` pure and cheap; it runs on every call.

### Per-group batching under one ceiling

Give each group its own accumulator and pass the grouped wrapper, bound to its
group, **directly as the batch function**. `limits.wrap(...)` returns an
ordinary async function, not a controller, so it is never an accumulator's
`controller=`. To retry batches, put the policy outside the wrapper:
`policy(partial(limited_write, "eu"))`, so backoff holds no slot.

```python
import asyncio
from collections.abc import Sequence
from dataclasses import dataclass
from functools import partial

from limitful import AsyncAccumulator, Group, GroupedRateController


@dataclass(frozen=True, slots=True)
class Reading:
    sensor_id: str
    celsius: float


async def write_readings(region: str, readings: Sequence[Reading]) -> list[None | Exception]:
    await asyncio.sleep(0)  # one bulk INSERT into this region's shard
    return [None for _ in readings]


async def main() -> None:
    shards = GroupedRateController(
        groups={
            "eu": Group(concurrency=2, max_queued=50),
            "us": Group(concurrency=4, max_queued=50),
        },
        global_concurrency=5,  # the database cluster's connection budget
    )
    limited_write = shards.wrap(write_readings, group_by=lambda region, readings: region)
    async with (
        shards,  # entered first, closed last: the accumulators flush through it
        AsyncAccumulator(
            partial(limited_write, "eu"),
            max_batch_size=500,
            accumulation_interval=0.05,
            max_queued=5_000,
        ) as eu,
        AsyncAccumulator(
            partial(limited_write, "us"),
            max_batch_size=500,
            accumulation_interval=0.05,
            max_queued=5_000,
        ) as us,
    ):
        await asyncio.gather(eu.submit(Reading("s-1", 20.5)), us.submit(Reading("s-9", 18.0)))


asyncio.run(main())
```

## Observability

```python
import asyncio

from limitful import Group, GroupedRateController, JobRejected, LimitfulEvent


def per_group(event: LimitfulEvent) -> None:
    if isinstance(event, JobRejected):
        print(f"{event.group}: rejected ({event.reason})")


async def ping() -> None:
    await asyncio.sleep(0)


async def main() -> None:
    async with GroupedRateController(
        groups={"a": Group(concurrency=1, max_queued=1), "b": Group(concurrency=1, max_queued=1)},
        global_concurrency=1,
    ) as limits:
        with limits.subscribe(per_group):
            await asyncio.gather(limits.run(ping, group="a"), limits.run(ping, group="b"))
        snapshot = limits.snapshot()
        for name, group in snapshot.groups.items():
            print(name, group.in_flight, group.queued, group.concurrency)
        print("global", snapshot.in_flight, "/", snapshot.global_concurrency)


asyncio.run(main())
```

Every job event carries `group`. Group names are static, so they are safe metric
labels.

## Testing

```python
import asyncio

from limitful import Group, GroupedRateController
from limitful.testing import ManualClock, settle


async def test_global_ceiling_serves_the_longest_waiting_job() -> None:
    clock = ManualClock()
    gate = asyncio.Event()
    order: list[str] = []

    async def job(label: str) -> None:
        order.append(label)
        await gate.wait()

    async with GroupedRateController(
        groups={"a": Group(concurrency=2, max_queued=5), "b": Group(concurrency=2, max_queued=5)},
        global_concurrency=1,
        clock=clock,
    ) as limits:
        holder = asyncio.create_task(limits.run(job, "a1", group="a"))
        await settle()  # a1 holds the only global slot
        waiting_b = asyncio.create_task(limits.run(job, "b1", group="b"))
        await settle()  # b1 is queued at t=0 before time moves
        await clock.advance(1.0)
        waiting_a = asyncio.create_task(limits.run(job, "a2", group="a"))
        await settle()  # a2 is queued at t=1
        try:
            assert order == ["a1"]
        finally:
            gate.set()  # a failed assertion must not leave drain waiting forever
        await asyncio.gather(holder, waiting_b, waiting_a)
    assert order == ["a1", "b1", "a2"]  # b1 waited longer, so it went first
```

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Python | Decision |
| --- | --- | --- | --- | --- |
| Groups | Typed record | Ordered list with `Matches` predicates | `groups={"name": Group(...)}` | [PY-020](./decisions.md#py-020-how-do-grouped-controllers-route-work) |
| Routing | Controller-level `groupBy(input)` | Predicates | `group_by` per `wrap`; `group=` on `run` | [PY-020](./decisions.md#py-020-how-do-grouped-controllers-route-work) |
| Unmatched | `unmatched: { type: "use-group" }` | Default group or `UnmatchedGroupError` | `default_group=` or `UnmatchedGroupError` | [PY-020](./decisions.md#py-020-how-do-grouped-controllers-route-work) |
| Admission queries | `canStartNowFor(group)` | `CanStartNowFor(group)` | `can_start_now(group)` | Contract names |
| Group names | String-literal union | Enum | `str` keys | [PY-025](./decisions.md#py-025-how-are-injection-points-and-values-typed) |
| Failures | `Outcome` | `Result` | Exceptions, `capture()` | [PY-007](./decisions.md#py-007-how-are-expected-outcomes-represented) |
