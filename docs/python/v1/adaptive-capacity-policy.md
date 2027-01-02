# AdaptiveCapacityPolicy

An adaptive policy lets a controller move its **effective** limit from observed
conditions: back off when a dependency says "slow down", or temporarily go
above a normal (nominal) value when demand is sustained. It is off unless you
pass one (D-142). The policy proposes; the controller validates, clamps, and
decides ([D-167](../../decisions.md#d-167-adaptivecapacitypolicy-proposes-controllers-validate-and-clamp)).
The number you give the controller is the **hard ceiling**: no policy goes
above it ([D-266](../../decisions.md#d-266-the-controllers-number-is-the-ceiling-and-policies-report-warnings)). A policy states only its
nominal value.

In Python a policy is a pure callable `(state, sample) -> (state, proposal)`
with an `initial_state()`, or the shipped `DefaultOverclockPolicy`.

## Quick start

```python
import asyncio

import httpx

from limitful import DefaultOverclockPolicy, SlidingWindow, ThroughputController


async def export_row(http: httpx.AsyncClient, row_id: int) -> None:
    (await http.post("https://warehouse.example.com/rows", json={"id": row_id})).raise_for_status()


async def main() -> None:
    exports = ThroughputController(
        150,  # the hard ceiling: never more than 150 starts per second
        1.0,
        strategy=SlidingWindow(),
        max_queued=50_000,
        adaptive=DefaultOverclockPolicy(
            nominal=100,  # the normal rate; going above it is the overclock
            enter_after=30.0,
            exit_after=5.0,
            max_duration=300.0,
            cooldown=600.0,
        ),
    )
    async with httpx.AsyncClient() as http, exports:
        rows = range(50_000)  # over eight minutes of work at the nominal 100/s
        await asyncio.gather(*(exports.run(export_row, http, n) for n in rows))


asyncio.run(main())
```

50,000 rows at a nominal 100/s keep the queue non-empty for minutes, so demand
is genuinely sustained. After 30 seconds of saturation with work still queued,
the rate jumps to the ceiling, 150/s, for at most five minutes, then cools down
for ten. A short burst (1,000 rows drain in 10 s) never qualifies.

## How it behaves

- **Sampling starts with work.** No sampler runs before the controller's first
  submission, and sampling stops while it is idle (nothing queued or running).
  While there is work, the controller samples every `evaluate_every`, builds an
  immutable `AdaptiveSample`, calls the policy outside its locks, and clamps
  the proposal to `[sample.minimum, sample.maximum]`.
- **The effective limit starts at the nominal value.** A policy's `nominal` of
  `None` means the ceiling. `sample.maximum` is the ceiling, the number given
  to the controller. A `nominal` above the ceiling is clamped to it, so
  `sample.nominal` is then the ceiling, and the `check` warning says so.
- **Hysteresis belongs to the policy.** A reduction applies at the sample that
  proposes it. In v1 the controller adds no dwell, hold time or cooldown of its
  own, so a custom policy's proposal applies as clamped: it can jump to the
  ceiling on its first sample and stay there. Only `DefaultOverclockPolicy`
  has dwell, expiry and cooldown. A minimum hold time between ordinary
  adjustments is `Undecided`
  ([open item](../../utilities/adaptive-capacity-policy.md#open-items)).
- **A live change of the limit does not overrule the policy.** The effective
  limit is what the policy last asked for, within the new ceiling, or the
  nominal value if it has asked for nothing since it last returned to nominal.
  So a ceiling that dips and comes back gives the policy's own value again, not
  the ceiling. After shutdown starts, a change never raises the limit.
- **A setup that can run but makes no sense is a warning, not an error.** The
  controller's constructor calls `policy.check(ceiling)` and reports each
  message it returns as a `LimitfulWarning`. A nominal value at or above the
  ceiling is one: it leaves no room to overclock, and the ceiling still holds.
  For a dynamic group's child the warnings are reported when the child is
  created, that is at the first submission for that group.
- A policy that raises or returns an invalid proposal ends any overclock at
  once, falls back toward nominal, and emits `AdaptivePolicyFailed`; jobs are
  never failed by it. The preset does this for an invalid `safety` reading, and
  for a signal that goes stale during an overclock. Falling back never jumps
  *upward*: a controller running below nominal holds its lower value until the
  policy next answers (the neutral
  [failure behavior](../../utilities/throughput-controller.md#adaptive-failure-behavior)
  leaves a grace period `Undecided`). `KeyboardInterrupt`, `SystemExit` and
  `GeneratorExit` also lower the limit, and then propagate.
- Outcome classes come from the controller's `classify` function; without one,
  every failure counts as `"transient-failure"`, which is neutral (D-140).
  Cancellation is never counted.
- Classification never changes what the caller receives.

Full contract: [AdaptiveCapacityPolicy](../../utilities/adaptive-capacity-policy.md).

## How the preset decides

These are provisional v1 defaults. The numbers are **not options**, and a later
release may change them.

| Question | `DefaultOverclockPolicy` in v1 |
| --- | --- |
| Is a sample saturated? | Work is queued and at least 0.9 of the limit is in use |
| Enter | Saturated for `enter_after`, over at least two samples; jumps to the ceiling |
| Exit on demand | The use has stayed at or below the nominal value for `exit_after` |
| Safety veto | A `safety` reading above 0.8 |
| Dependency pressure | A `throttled` or `overloaded` outcome ends or blocks the overclock; the preset never goes below nominal |
| Missed samples | Samples more than 1.5 intervals apart restart the dwell |
| Longest overclock | Ends at the last sample that fits in `max_duration`: it can end up to one interval early, and overrun at most by the lateness of one sample. A `max_duration` under one interval lasts one interval, with a warning |
| Cooldown | `cooldown`, counted from when the overclock ended |

An overclock also ends when the controller is found idle at a sampling tick.

## Recipes

### Back off when a dependency returns 429, within the ceiling

```python
import asyncio
from dataclasses import dataclass

import httpx

from limitful import (
    AdaptiveSample,
    CapacityProposal,
    Nominal,
    OutcomeClass,
    RateController,
    SetCapacity,
    adaptive_policy,
)


def classify(error: Exception) -> OutcomeClass:
    if isinstance(error, httpx.HTTPStatusError):
        if error.response.status_code == 429:
            return "throttled"
        if error.response.status_code in {502, 503}:
            return "overloaded"
        return "caller-error"  # a bad request must never shrink capacity
    return "transient-failure"


@dataclass(frozen=True)
class Backoff:
    target: int | None = None  # the reduced limit held; None: the configured one
    calm: int = 0


def back_off(state: Backoff, sample: AdaptiveSample) -> tuple[Backoff, CapacityProposal]:
    pressure = sample.outcomes.get("throttled", 0) + sample.outcomes.get("overloaded", 0)
    if pressure:
        target = max(sample.minimum, sample.effective // 2)
        return Backoff(target), SetCapacity(target, "downstream-throttled")
    if state.target is None:
        return state, Nominal("steady")
    if state.target >= sample.nominal:
        # A ceiling holds the limit down: calm here says nothing about more.
        return Backoff(state.target), SetCapacity(state.target, "held-by-ceiling")
    if state.calm < 9:
        return Backoff(state.target, state.calm + 1), SetCapacity(state.target, "waiting-for-calm")
    if state.target + 1 >= sample.nominal:
        return Backoff(), Nominal("recovered")
    return Backoff(state.target + 1), SetCapacity(state.target + 1, "recovering")


async def main() -> None:
    search = RateController(
        32,  # the ceiling; with no nominal value the controller also starts here
        max_queued=1_000,
        adaptive=adaptive_policy(back_off, initial=Backoff(), evaluate_every=1.0),
        classify=classify,
    )
    async with httpx.AsyncClient() as http, search:

        async def query(text: str) -> int:
            response = await http.get("https://search.example.com", params={"q": text})
            response.raise_for_status()
            return len(response.json()["hits"])

        print(await search.run(query, "limitful"))


asyncio.run(main())
```

Halve quickly, recover by one per ten calm samples: fast down, slow up. The
policy remembers its own reduced target, so a lowered ceiling that meets it does
not look like recovery.

### Overclock with a safety veto from a Probe

The safety signal is read from a [Probe](./probe.md)'s cached value, never
measured on the scheduler path.

```python
import asyncio

import httpx

from limitful import DefaultOverclockPolicy, Probe, ThroughputController, TokenBucket


async def main() -> None:
    async with httpx.AsyncClient() as http:

        async def replica_lag_seconds() -> float:
            response = await http.get("https://db-metrics.example.com/replica-lag")
            response.raise_for_status()
            return float(response.json()["seconds"])

        async with Probe(replica_lag_seconds, every=5.0, fresh_for=15.0) as lag:

            def safety() -> float | None:
                current = lag.current()
                if current is None or not current.is_fresh:
                    return None  # no fresh signal: nominal, reported if it ends an overclock
                return min(1.0, current.value / 10.0)  # 1.0 = maximum pressure

            writes = ThroughputController(
                300,
                1.0,
                strategy=TokenBucket(capacity=200),
                max_queued=20_000,
                adaptive=DefaultOverclockPolicy(
                    nominal=200,
                    enter_after=20.0,
                    exit_after=5.0,
                    max_duration=120.0,
                    cooldown=300.0,
                    safety=safety,
                ),
            )
            async with writes:
                print(writes.snapshot().effective_limit)  # 200, the nominal value


asyncio.run(main())
```

### A custom throughput policy that follows a partner's published quota

```python
import asyncio

from limitful import (
    AdaptiveSample,
    CapacityProposal,
    Nominal,
    SetCapacity,
    SlidingWindow,
    ThroughputController,
    adaptive_policy,
)

PUBLISHED_QUOTA = {"value": 80}  # refreshed elsewhere, e.g. by a Probe or a webhook


def follow_quota(state: None, sample: AdaptiveSample) -> tuple[None, CapacityProposal]:
    quota = PUBLISHED_QUOTA["value"]
    if quota >= sample.nominal:
        return None, Nominal("quota-at-or-above-nominal")
    return None, SetCapacity(quota, "partner-quota")


async def main() -> None:
    async with ThroughputController(
        100,
        1.0,
        strategy=SlidingWindow(),
        max_queued=1_000,
        adaptive=adaptive_policy(follow_quota, initial=None),
    ) as partner:
        print(partner.snapshot().effective_limit)


asyncio.run(main())
```

## Options and defaults

| Name | Where | Type | Default | Meaning |
| --- | --- | --- | --- | --- |
| `adaptive` | `RateController`, `ThroughputController`, `GroupConfig` | `AdaptiveCapacityPolicy \| None` | `None` (off) | The policy. The controller's `concurrency` or `limit` is then the hard ceiling |
| `classify` | `RateController`, `ThroughputController`, `GroupConfig` | `Callable[[Exception], OutcomeClass] \| None` | `None`: failures are `"transient-failure"` | A plain function (an async one is a `TypeError`, as for `fn` below). Feeds `sample.outcomes`. On a dynamic group, set it on the same `GroupConfig` as `adaptive`: each child samples and classifies only its own outcomes |
| `adaptive_policy(fn, *, initial, nominal=None, evaluate_every=1.0)` | helper | — | `nominal=None`: the ceiling | Builds a policy from a pure function |
| `DefaultOverclockPolicy.nominal` | preset | `int` | **required** | The normal value, where the controller starts; it may overclock from here to the ceiling |
| `enter_after`, `exit_after` | preset | `float \| timedelta` | **required** | Distinct entry and exit dwell (hysteresis) |
| `max_duration`, `cooldown` | preset | `float \| timedelta` | **required** | Longest overclock, checked at each sample, then rest |
| `safety` | preset | `Callable[[], float \| None] \| None` | `None` | A plain function returning 0..1 pressure, or `None` when stale. Above 0.8 vetoes; `None` during an overclock, or any other value, is a policy failure |
| `evaluate_every` | both | `float \| timedelta` | `1.0` (mirrors D-174; the adaptive interval is not specified) | Sampling interval |
| Gradual ramps, step schedules | — | — | Deferred | Jump-to-maximum only |
| Congestion preset | — | — | Later ([D-142](../../decisions.md#d-142-adaptive-presets-are-opt-in-and-the-congestion-preset-comes-later)) | Write it as a custom policy today |

`AdaptiveSample` fields: `nominal`, `effective`, `minimum`, `maximum`,
`utilization` (0..1), `queued`, `outcomes` (counts per class since the last
sample), `at`. Proposals: `Keep(reason)`, `Nominal(reason)`,
`SetCapacity(capacity, reason)`. Reasons are short fixed strings, safe as
metric labels.

A policy satisfies the `AdaptiveCapacityPolicy` protocol with five members:

| Member | Meaning |
| --- | --- |
| `nominal: int \| None` | The starting effective limit; `None` means the ceiling |
| `check(ceiling: int) -> Sequence[str]` | Warnings for a setup that runs but makes no sense under this ceiling |
| `evaluate_every` | Sampling interval |
| `initial_state()` | The first state |
| `__call__(state, sample)` | Returns `(state, proposal)` |

When you write one: `Nominal` means "the configured limit is right", so do not
return it only because the current limit equals the ceiling.

## Errors and outcomes

A setup that runs but makes no sense builds, and warns. `LimitfulWarning` is a
`UserWarning`, so the usual `warnings` filters apply; turn it into an error in
tests if you want construction to fail:

```python
import warnings

from limitful import (
    AdaptiveSample,
    CapacityProposal,
    Keep,
    LimitfulWarning,
    RateController,
    adaptive_policy,
)


def steady(state: None, sample: AdaptiveSample) -> tuple[None, CapacityProposal]:
    return None, Keep("steady")


def build_search() -> RateController:
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", LimitfulWarning)
        policy = adaptive_policy(steady, initial=None, nominal=12)
        search = RateController(8, max_queued=10, adaptive=policy)  # the ceiling stays 8
    for warning in caught:
        print("adaptive setup:", warning.message)  # no room to overclock: 12 is above 8
    return search
```

A policy that fails at runtime never fails a job. This test keeps a job
running so the sampler is active, lets the policy reduce capacity, then raise:

```python
import asyncio

from limitful import (
    AdaptivePolicyFailed,
    AdaptiveSample,
    CapacityProposal,
    EffectiveLimitChanged,
    RateController,
    SetCapacity,
    adaptive_policy,
)
from limitful.testing import EventRecorder, ManualClock, settle


def reduce_then_crash(evaluations: int, sample: AdaptiveSample) -> tuple[int, CapacityProposal]:
    if evaluations >= 1:
        raise RuntimeError("policy bug")
    return evaluations + 1, SetCapacity(sample.effective - 2, "probe-lower")


async def test_a_failing_policy_never_fails_jobs_or_jumps_upward() -> None:
    clock = ManualClock()
    events = EventRecorder()
    gate = asyncio.Event()

    async def long_import() -> str:
        await gate.wait()
        return "imported"

    async with RateController(
        8,
        max_queued=10,
        clock=clock,
        adaptive=adaptive_policy(reduce_then_crash, initial=0, evaluate_every=1.0),
    ) as controller:
        with controller.subscribe(events):
            job = asyncio.create_task(controller.run(long_import))
            await settle()  # the first submission starts the sampler
            try:
                await clock.advance(1.0)  # evaluation 1: 8 -> 6, applied at once (downward)
                assert controller.snapshot().effective_concurrency == 6

                await clock.advance(1.0)  # evaluation 2 raises
                assert [e.error.args for e in events.of_type(AdaptivePolicyFailed)] == [
                    ("policy bug",)
                ]
                assert controller.snapshot().effective_concurrency <= 6  # never upward
            finally:
                gate.set()
            assert await job == "imported"  # the job was not failed by the policy
    changes = events.of_type(EffectiveLimitChanged)
    assert (changes[0].previous, changes[0].current, changes[0].reason) == (8, 6, "probe-lower")
```

## Cancellation and deadlines

Cancellation carries no information about a dependency, so a cancelled job never
reaches `classify` and never appears in `sample.outcomes` (INV-5). The
`TimedOutError` of an execution timeout does reach `classify`: return
`"overloaded"` for it if a slow dependency should shrink capacity. A job that
timed out before it started never ran, so it is not counted.

```python
import httpx

from limitful import OutcomeClass, TimedOutError


def classify(error: Exception) -> OutcomeClass:
    if isinstance(error, TimedOutError) and error.stage == "execution":
        return "overloaded"  # the dependency is too slow under this load
    if isinstance(error, httpx.HTTPStatusError) and error.response.status_code == 429:
        return "throttled"
    return "transient-failure"
```

## Composition

Use one classifier for both retry and capacity, so "what this failure means" is
decided once (D-141):

```python
import asyncio

import httpx

import limitful
from limitful import (
    OutcomeClass,
    RateController,
    RejectedError,
    RetryContext,
    TimedOutError,
)


def meaning(error: Exception) -> OutcomeClass:
    if isinstance(error, httpx.HTTPStatusError):
        status = error.response.status_code
        return "throttled" if status == 429 else "overloaded" if status >= 500 else "caller-error"
    return "transient-failure"


def retry_meaning(error: Exception, context: RetryContext) -> OutcomeClass:
    if isinstance(error, RejectedError | TimedOutError):
        return "ignore"  # keep retry's default: do not add load to a full queue
    return meaning(error)


async def main() -> None:
    async with (
        httpx.AsyncClient() as http,
        RateController(16, max_queued=500, classify=meaning) as api,
    ):

        async def call(path: str) -> int:
            response = await http.get(f"https://api.example.com{path}")
            response.raise_for_status()
            return response.status_code

        resilient = limitful.retry(attempts=3, delay=0.5, classify=retry_meaning)(api.wrap(call))
        print(await resilient("/health"))


asyncio.run(main())
```

Retry decides whether *this call* tries again; the adaptive policy decides how
much *everyone* may run. They are separate decisions with one vocabulary.

## Observability

```python
import asyncio

from limitful import EffectiveLimitChanged, LimitfulEvent, RateController


def capacity(event: LimitfulEvent) -> None:
    match event:
        case EffectiveLimitChanged(
            nominal=nominal, previous=previous, current=current, reason=reason
        ):
            print(f"capacity {previous} -> {current} of {nominal}: {reason}")
        case _:
            pass


async def main() -> None:
    async with RateController(10, max_queued=100) as controller:
        with controller.subscribe(capacity):
            snapshot = controller.snapshot()
            print(snapshot.concurrency, snapshot.effective_concurrency)


asyncio.run(main())
```

Every accepted change emits `EffectiveLimitChanged`; snapshots expose
`effective_concurrency` (rate) or `effective_limit` (throughput). In v1 a
refusal that changes nothing (a proposal clamped to the current limit, or a veto
or cooldown while already at nominal) emits no event.

## Testing

A proposal outside the envelope is clamped, not trusted. Keep a job running so
the sampler is active, and record the sample the policy saw:

```python
import asyncio

from limitful import (
    AdaptiveSample,
    CapacityProposal,
    EffectiveLimitChanged,
    RateController,
    SetCapacity,
    adaptive_policy,
)
from limitful.testing import EventRecorder, ManualClock, settle


async def test_an_out_of_range_proposal_is_clamped_on_the_interval() -> None:
    clock = ManualClock()
    events = EventRecorder()
    gate = asyncio.Event()
    seen: list[AdaptiveSample] = []

    def far_below(state: None, sample: AdaptiveSample) -> tuple[None, CapacityProposal]:
        seen.append(sample)
        return None, SetCapacity(sample.minimum - 100, "test-floor")

    async with RateController(
        8,
        max_queued=10,
        clock=clock,
        adaptive=adaptive_policy(far_below, initial=None, evaluate_every=5.0),
    ) as controller:
        with controller.subscribe(events):
            job = asyncio.create_task(controller.run(gate.wait))
            await settle()
            try:
                await clock.advance(4.999)
                assert seen == []  # not before the interval
                assert controller.snapshot().effective_concurrency == 8

                await clock.advance(0.001)
                assert len(seen) == 1
                assert controller.snapshot().effective_concurrency == seen[0].minimum  # clamped
            finally:
                gate.set()
            await job
    [change] = events.of_type(EffectiveLimitChanged)
    assert (change.previous, change.current) == (8, seen[0].minimum)
```

Overclock needs sustained demand: queue more work than the nominal rate can
start and advance through `enter_after`.

```python
import asyncio

from limitful import DefaultOverclockPolicy, SlidingWindow, ThroughputController
from limitful.testing import ManualClock, settle


async def test_overclock_waits_for_the_dwell_then_jumps_to_the_ceiling() -> None:
    clock = ManualClock()

    async def ping() -> None:
        await asyncio.sleep(0)

    async with ThroughputController(
        4,  # the ceiling
        1.0,
        strategy=SlidingWindow(),
        max_queued=100,
        clock=clock,
        adaptive=DefaultOverclockPolicy(
            nominal=2, enter_after=3.0, exit_after=1.0, max_duration=10.0, cooldown=30.0
        ),
    ) as api:
        backlog = [asyncio.create_task(api.run(ping)) for _ in range(60)]
        await settle()
        await clock.advance(2.0)  # saturated and queued, but not yet for 3 s
        assert api.snapshot().effective_limit == 2

        await clock.advance(2.0)  # past enter_after and the next evaluation
        assert api.snapshot().effective_limit == 4  # jumps to the ceiling
        await clock.advance(60.0)  # the backlog drains
        await asyncio.gather(*backlog)
```

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Python | Decision |
| --- | --- | --- | --- | --- |
| Policy shape | Pure reducer `(previous, sample) => { state, proposal }` | Delegate | Protocol: `initial_state()`, `__call__(state, sample) -> (state, proposal)`; `adaptive_policy(fn, initial=...)` | [PY-025](./decisions.md#py-025-how-are-injection-points-and-values-typed) |
| Proposals | `{ type: "keep" \| "nominal" \| "set" }` | — | `Keep`, `Nominal`, `SetCapacity` dataclasses | [PY-025](./decisions.md#py-025-how-are-injection-points-and-values-typed) |
| Outcome classes | `{ type: "throttled" }` objects | enum | `Literal` strings, `"throttled"` | [PY-025](./decisions.md#py-025-how-are-injection-points-and-values-typed) |
| Preset | `createDefaultOverclockPolicy({ ... })` | preset | `DefaultOverclockPolicy(...)` | Contract name |
| Room to overclock | The controller's number is the ceiling (D-266) | The same (D-266) | The controller's number is the ceiling; the policy states `nominal` | D-266 |
| Policy failure | Returns to nominal | — | `AdaptivePolicyFailed` event; never an upward jump | Neutral [adaptive failure behavior](../../utilities/throughput-controller.md#adaptive-failure-behavior) |
