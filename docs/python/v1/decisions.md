# Python decisions (PY-nnn)

These are the Python binding's decision records. Each one records a choice
that "could be done several ways": every option is shown as code, the options
are compared, and one is picked. A record here is not a project decision by
itself: accepted language-neutral decisions live in
[docs/decisions.md](../../decisions.md) and win any conflict. Where a later
D-record settled or changed a question, the record says so at its top, and its
options and reasoning are kept as they were written.

## Owner decisions

The questions this guide once left to the project owner are all decided. Each
row keeps the options and the recommendation as they stood, and the last
column says what now holds.

| ID | The question, in plain words | Options | Recommendation at the time | Would supersede | Decided |
| --- | --- | --- | --- | --- | --- |
| [PY-001](#py-001-where-does-a-submitted-job-run-and-what-does-caller-cancellation-stop) | A caller stops waiting (a timeout, a failing `TaskGroup` sibling, a server cancelling its handler) after its job has **started**. Does the job keep running? | **A** the job runs in a task the controller owns and finishes; the caller is released at once. **B** the job runs inline in the caller's task and is interrupted. **C** a per-controller switch. **D** inline by default, plus `run_detached` with A's semantics | **A** (the round-2 reviewer leans **D**) | A supersedes nothing (keeps [D-182](../../decisions.md#d-182-queued-cancellation-wins-the-caller-outcome-without-stopping-running-work) and QA-021). B and D would supersede D-182 for Python's default. C conflicts with INV-13 | [D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped). **Not option A as recommended:** the job still runs in a controller-owned task, but its caller's cancellation now cancels it. D-248 supersedes D-182 in part |
| [PY-007](#py-007-how-are-expected-outcomes-represented) | Does `await controller.run(...)` return the value and raise on failure, or return an `Ok`/`Err` value? | **A** raise by default; `capture(...)` returns `Ok \| Err` on request. **B** `Ok \| Err` by default, as D-185 says. **C** two method families, `run` raises and `try_run` returns. **D** exceptions only | **A** (the round-2 reviewer agrees; consider trio's `Value`/`Error` names) | A would supersede [D-185](../../decisions.md#d-185-expected-outcomes-use-semantic-library-errors-and-result-values)'s "Result by default" for Python (ER-001, ER-002, ER-004 met through `capture`). B supersedes nothing | [D-247](../../decisions.md#d-247-python-raises-by-default-and-offers-an-ok-or-err-form): **A**, raise by default, with `capture()`. Amends D-185 for Python |
| **Decided:** `max_queued` default ([PY-006](#py-006-how-is-a-utility-constructed-and-configured)) | How many jobs may wait when the caller does not say? Every queue is bounded (INV-3), but no portable default existed | **A** keep `max_queued` required in every binding until a number is chosen. **B** one portable number for all bindings. **C** a rule derived from the limit (for example a multiple of `concurrency`) | Was **A** now, then **B** or **C** for every language. **Decided: B** ([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)): 1024 on every queue owner and 32 for a dynamic group's child, so Python makes the keyword optional with those defaults | Closed the open item "Default `maxQueued` value" ([rate-controller open items](../../utilities/rate-controller.md#open-items), [queue-and-admission open items](../../subsystems/queue-and-admission.md#open-items)) | [D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child): **B**, 1024; amended by [D-246](../../decisions.md#d-246-a-dynamic-groups-child-states-its-own-queue-bound): a dynamic group's child has no default and states its bound |
| Retry delay default ([PY-010](#py-010-what-is-the-retry-surface-and-how-does-it-compose)) | How long does a retry wait between attempts when the caller does not say? The portable default ([S-002](../../decisions.md#s-002-100-ms-as-the-default-retry-delay)) is `Undecided` | **A** require exactly one of `delay=` or `backoff=` in every binding until a default is chosen. **B** one portable fixed delay (S-002 proposes 100 ms). **C** a portable default backoff (for example exponential with jitter) | **A** now (Rust and Go already require it); then **B** or **C** decided once for every language, at which point Python makes both keywords optional | New: closes the retry-delay open item ([retry-decorator open items](../../utilities/retry-decorator.md#open-items)) | [D-249](../../decisions.md#d-249-retry-with-no-arguments-uses-a-fixed-default-delay): **B**, 3 attempts and a fixed 100 ms delay; [D-250](../../decisions.md#d-250-what-retry-treats-as-an-ordinary-failure) says what is retried |
| [PY-017](#py-017-is-parallelworkers-exposed) | Should Python ship `ParallelWorkers`, which Rust and Go keep and TypeScript omits? | **A** omit it, as TypeScript does, and teach `TaskGroup`, executors, and the `ScaledWorkers` recipe. **B** ship it as an asyncio service under the contract name. **C** executor-backed workers. **D** ship the asyncio service under an honest name such as `TaskWorkers`, so the `PW-*` cases apply | **A**, narrowly; the round-2 reviewer leans **D**, and both are defensible | A supersedes nothing (D-216's reasoning, applied to Python). B, C, and D supersede nothing either; they extend the Rust/Go parity to Python | [D-260](../../decisions.md#d-260-python-v1-does-not-ship-parallelworkers): **A**, omitted |
| [PY-027](#py-027-should-a-controller-refuse-a-retrying-function) | `controller.wrap(limitful.retry(...)(fn))` holds one slot through every retry and backoff. Should Python refuse that order at runtime? | **A** accept it, documented as the usually-wrong order with its one legitimate use (the neutral design). **B** raise `TypeError` from `wrap`, `run`, `map`, and an accumulator's `controller=` when given a `limitful.retry` function. **C** refuse by default, with an explicit opt-in for the legitimate case | **A** (the round-2 reviewer proposed **B**) | A supersedes nothing. B and C would supersede, for Python, the neutral composition guidance ([architecture § Retry inside the limiter](../../architecture.md#retry-inside-the-limiter--rarely-what-you-want), design-principles § Composability: order is the caller's decision) and would differ from Rust and Go (INV-13) | [D-261](../../decisions.md#d-261-a-controller-accepts-a-retrying-function-in-every-binding): **A**, accepted, in every binding |

## Index

| ID | Question | Pick |
| --- | --- | --- |
| [PY-001](#py-001-where-does-a-submitted-job-run-and-what-does-caller-cancellation-stop) | Where does a job run; what does caller cancellation stop? | A controller-owned task; the caller's cancellation cancels the job (D-248 overrules the pick's "keeps running") |
| [PY-002](#py-002-what-is-the-primary-entry-point) | Primary entry point | `run` first; `wrap` at a composition root; `slot()` and `map()` secondary |
| [PY-003](#py-003-one-controller-resource-or-a-controller-plus-a-shared-limiter) | One resource or controller plus limiter | One controller wraps one or many functions |
| [PY-004](#py-004-how-do-application-arguments-reach-the-job) | Application input shape | The function's own arguments; no object-input rule |
| [PY-005](#py-005-how-are-per-job-options-attached) | Per-job options | Keyword-only arguments typed as the `JobOptions` `TypedDict` |
| [PY-006](#py-006-how-is-a-utility-constructed-and-configured) | Construction | Keyword arguments, frozen value objects, validation in `__init__` |
| [PY-007](#py-007-how-are-expected-outcomes-represented) | Outcome representation | Raise by default; `capture()` returns `Ok \| Err` (D-247) |
| [PY-008](#py-008-how-are-exceptions-named-and-how-do-they-relate-to-builtins) | Exception names | `Error` suffix; builtin bases where meaning matches; `JobCancelledError` |
| [PY-009](#py-009-how-are-exhausted-attempts-aggregated) | Aggregated attempts | `RetryExhaustedError` is an `ExceptionGroup` |
| [PY-010](#py-010-what-is-the-retry-surface-and-how-does-it-compose) | Retry surface | `retry(...)` returns a `RetryPolicy` decorator; stacked above `wrap`; every argument has a default (D-249, D-250) |
| [PY-011](#py-011-how-is-the-deferred-retry-path-exposed) | Deferred retry | `DeferredRetryQueue` resource |
| [PY-012](#py-012-how-do-cancellation-and-deadlines-map-to-asyncio) | Cancellation and deadlines | Task cancellation; no `cancellation` field; `deadline` and stage timeouts stay distinct |
| [PY-013](#py-013-how-are-lifecycle-and-shutdown-expressed) | Lifecycle | `async with` plus `aclose(mode=...)`; `graceful_shutdown_period` on controllers (D-248) |
| [PY-014](#py-014-which-async-runtime-and-which-python-version) | Runtime and version | asyncio-native, zero dependencies, Python 3.11+ |
| [PY-015](#py-015-what-does-sync-code-do-on-day-one) | Sync users | Async-only core; ships `limitful.sync.LoopThread` as the bridge for Flask, Django, Celery, scripts |
| [PY-016](#py-016-how-are-events-delivered) | Events | Synchronous callbacks returning a `Subscription` |
| [PY-017](#py-017-is-parallelworkers-exposed) | ParallelWorkers | Omitted (D-260); `TaskGroup`, executors, and a `ScaledWorkers` recipe instead |
| [PY-018](#py-018-what-shape-do-the-accumulators-take) | Accumulators | DataLoader-shaped resource; values-or-exceptions results |
| [PY-019](#py-019-what-shape-does-probe-take) | Probe | Async context manager; `current()` returns `None` before the first value |
| [PY-020](#py-020-how-do-grouped-controllers-route-work) | Group routing | `group_by` on `wrap`, `group=` on `run` |
| [PY-021](#py-021-how-is-a-dynamic-groups-policy-configured) | Dynamic group policy | One `GroupConfig` built by `GroupConfig.rate(...)` or `GroupConfig.throughput(...)` (changed in round 2), each with a required `max_queued` (D-246) |
| [PY-022](#py-022-is-there-a-fan-out-helper) | Fan-out | `controller.map(...)`, input order, lazy feeding |
| [PY-023](#py-023-how-are-integrations-packaged) | Packaging | One distribution with extras; web glue as recipes |
| [PY-024](#py-024-how-do-time-and-tests-plug-in) | Time and tests | `Clock` Protocol plus `limitful.testing.ManualClock` |
| [PY-025](#py-025-how-are-injection-points-and-values-typed) | Typing | Protocols and callables; frozen slotted dataclasses; `py.typed` |
| [PY-026](#py-026-which-effect-ts-ideas-translate-to-python) | Effect-TS mapping | Translate scopes, schedules-as-callables, test clock; reject effect values |
| [PY-027](#py-027-should-a-controller-refuse-a-retrying-function) | Refuse a retrying function inside a controller? | No: accept it as the documented usually-wrong order, as every binding does (D-261) |

---

## PY-001 Where does a submitted job run, and what does caller cancellation stop?

> **Decided by [D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped)
> (2026-12-23). The owner did not take the recommended option A: D-248
> supersedes it.** What holds now: the job still runs in a task the controller
> owns, but when its caller is cancelled the controller cancels that task at
> once, with no grace period. The caller gets `asyncio.CancelledError` at once,
> without waiting for the job to unwind; the slot stays held until the task
> really ends; and the job is reported `JobFinished(outcome="cancelled")`. A
> queued job is removed at once. At shutdown, running jobs get the
> controller's `graceful_shutdown_period` first
> ([PY-013](#py-013-how-are-lifecycle-and-shutdown-expressed)). The rest of
> this record is kept as it was written.
>
> Options considered: **A** the job runs in a task the
> controller owns and finishes after its caller stops waiting; **B** the job
> runs inline in the caller's task and is interrupted; **C** a per-controller
> switch; **D** inline by default plus an explicit `run_detached` with A's
> semantics (the round-2 reviewer's lean). Recommendation then: **A.** A keeps D-182;
> B and D would supersede
> [D-182](../../decisions.md#d-182-queued-cancellation-wins-the-caller-outcome-without-stopping-running-work)
> for Python's default; C conflicts with INV-13.

**Status:** Decided by D-248, which supersedes the recommended option where it leaves a running job alone · **Affects:** [controller.md](./controller.md), every controller page, [observability.md](./observability.md) · **Option A keeps:** D-182, INV-13, test QA-021 · **Option B would supersede:** [D-182](../../decisions.md#d-182-queued-cancellation-wins-the-caller-outcome-without-stopping-running-work) for Python and diverge from C# [D-226](../../decisions.md#d-226-c-caller-cancellation-never-reaches-running-work)

### Context

D-182 says caller cancellation removes a queued job, but once the job runs the
library does not stop it: the caller gets cancellation immediately, the work
finishes, and its result is discarded. In Python a caller "cancels" by
cancelling the task that is awaiting: `task.cancel()`, `asyncio.timeout(...)`,
a failing sibling in a `TaskGroup`, or a server cancelling a handler task.
(Starlette and FastAPI do **not** cancel a handler when the client disconnects
unless you wire that up; see
[integrations.md](./integrations.md#client-disconnects).) Whether the job body
runs **in that task** decides whether
D-182 can hold. The research brief recommended running inline, the way
`asyncio.Semaphore` and `anyio.CapacityLimiter` do. That contradicts D-182.

### Options

#### Option A — The controller runs each started job in a task it owns

`run` waits in the caller's task until admission, then starts the job with
`asyncio.create_task(..., context=<caller's context>)` and awaits it. Cancelling
the caller stops the wait, not the job.

```python
import asyncio

import httpx

from limitful import RateController


async def capture_payment(http: httpx.AsyncClient, payment_id: str) -> str:
    response = await http.post(f"https://payments.example.com/payments/{payment_id}/capture")
    response.raise_for_status()
    return str(response.json()["status"])


async def checkout(controller: RateController, http: httpx.AsyncClient) -> None:
    try:
        async with asyncio.timeout(0.5):
            status = await controller.run(capture_payment, http, "pay-7")
            print("captured:", status)
    except TimeoutError:
        # The caller stopped waiting. If the capture had already started, it keeps
        # running in a task the controller owns and keeps its slot until it ends.
        # Its result is reported only by a JobFinished(outcome="cancelled") event.
        print("gave up waiting; the capture is not interrupted")
```

- Pro: D-182, QA-021 and INV-13 hold; C# behaves the same way.
- Pro: the in-flight count stays honest. A slot is held until the work really ends.
- Pro: there is stdlib precedent. Cancelling `await asyncio.to_thread(...)` or
  `await asyncio.shield(task)` also stops the wait and leaves the work running.
- Pro: contextvars (OpenTelemetry context, structlog bindings) are copied into
  the job task, so tracing still works.
- Con: a Python developer used to `asyncio.Semaphore` may expect cancellation to
  interrupt the work. The docs must say so on the first page.
- Con: one task per started job, owned by the controller until it ends.

The ownership boundary sits **after admission**. Shielding the whole `run`
would also keep queued work alive, which D-182 forbids; awaiting the job task
without a shield would let the caller's cancellation reach it:

<!-- dx: fragment -->
```python
async def run(self, fn, /, *args, **options):  # implementation sketch, not public API
    grant = await self._admit(options)  # cancelled here: the queued job is removed (INV-7)

    async def execute() -> T:  # a coroutine, so fn may return any awaitable (even a Future)
        try:
            return await fn(*args)
        finally:
            self._release(grant)

    job = asyncio.create_task(execute(), context=contextvars.copy_context())
    self._jobs.add(job)  # retained until it ends; a late result or failure is reported by event
    job.add_done_callback(self._finished)
    return await asyncio.shield(job)  # cancelled here: the caller leaves, the job keeps running
```

#### Option B — The job runs inline in the caller's task

`run` acquires admission and then awaits the job in the same task, exactly like
`async with semaphore: return await fn(*args)`:

<!-- dx: fragment -->
```python
async def run(self, fn, /, *args, **options):  # Option B sketch
    async with self._admission(options):  # one owner: the caller's task
        return await fn(*args)  # the caller's cancellation interrupts fn mid-flight
```

The same user code as Option A then means something else: the timeout
interrupts the capture request itself. A caller who needs D-182 semantics has
no correct public spelling: shielding the whole call also keeps a *queued*
capture alive after the caller left, and not shielding interrupts a started one.

```python
import asyncio

import httpx

from limitful import RateController


async def capture_payment(http: httpx.AsyncClient, payment_id: str) -> str:
    response = await http.post(f"https://payments.example.com/payments/{payment_id}/capture")
    response.raise_for_status()
    return str(response.json()["status"])


async def checkout(controller: RateController, http: httpx.AsyncClient) -> None:
    try:
        async with asyncio.timeout(0.5):
            print("captured:", await controller.run(capture_payment, http, "pay-7"))
    except TimeoutError:
        print("under Option B the capture request was interrupted, possibly half-done")
```

- Pro: matches `asyncio.Semaphore`, `anyio.CapacityLimiter`, `aiolimiter`.
- Pro: when a server does cancel a handler, its downstream slot frees at once.
- Pro: no task per job; tracebacks are one frame shorter.
- Con: breaks D-182 and QA-021, so INV-13 fails between C# and Python.
- Con: every caller who needs "do not interrupt a started payment" must remember
  `asyncio.shield`, and a forgotten shield is a silent partial side effect.

#### Option C — A per-controller switch

```python
from typing import Literal, Protocol


class SwitchableController(Protocol):
    """The constructor Option C would ship (not part of the proposal)."""

    def __init__(
        self,
        concurrency: int,
        *,
        max_queued: int,
        on_caller_cancel: Literal["finish-running-work", "cancel-running-work"],
    ) -> None: ...


def build_controllers(
    controller_class: type[SwitchableController],
) -> tuple[SwitchableController, SwitchableController]:
    # Two services, one library: the same `await run(...)` under a timeout now
    # finishes a payment capture but interrupts a search query.
    payments = controller_class(32, max_queued=2_000, on_caller_cancel="finish-running-work")
    search = controller_class(64, max_queued=500, on_caller_cancel="cancel-running-work")
    return payments, search
```

- Pro: lets each application choose.
- Con: one utility with two observable behaviors is exactly what INV-13 forbids;
  a mode is not a seam the library cannot default.

#### Option D — Inline by default, with an explicit detached form

The round-2 review's counter-proposal. `run` behaves like Option B, because
every `await` in asyncio is interruptible and a Python developer bets that
`asyncio.timeout(3)` around `await api.run(fetch, ...)` stops the request.
Work that must finish after its caller leaves says so at the call site with a
second, explicit entry point that has Option A's semantics:

```python
from collections.abc import Awaitable, Callable
from typing import Protocol, TypeVar, TypeVarTuple

T = TypeVar("T")
Ts = TypeVarTuple("Ts")


class DetachingController(Protocol):
    """Option D: `run` is inline; `run_detached` keeps D-182's guarantee."""

    async def run(self, fn: Callable[[*Ts], Awaitable[T]], /, *args: *Ts) -> T: ...
    async def run_detached(self, fn: Callable[[*Ts], Awaitable[T]], /, *args: *Ts) -> T: ...


async def search(query: str) -> list[str]:
    return [query]


async def capture_payment(payment_id: str) -> str:
    return "captured"


async def checkout(controller: DetachingController) -> None:
    hits = await controller.run(search, "boots")  # a timeout here interrupts the search
    status = await controller.run_detached(capture_payment, "pay-7")  # this one finishes
    print(hits, status)
```

- Pro: the default matches `Semaphore`, `CapacityLimiter`, `TaskGroup`, and
  every HTTP client: cancelling the awaiting task stops the work, and a server
  shutting down stops in-flight jobs without waiting for `execution_timeout`.
- Pro: D-182's guarantee is still available, and visible where it matters.
  The siblings are split too: in Rust dropping the future stops polling, while
  Go hands work a detached context; INV-13 could be met by documenting the
  cancellation model per language, as the Rust page does.
- Con: the same call means different things across languages unless the owner
  accepts that per-language model, which supersedes D-182 for Python's default.
- Con: a forgotten `run_detached` on a payment is a silent partial side effect,
  the failure mode Option A exists to prevent; the safety moves from the
  library to the caller's memory.

### Comparison

| Criterion | A — controller-owned task | B — inline | C — switch | D — inline + explicit detach |
| --- | --- | --- | --- | --- |
| Simple-path ergonomics | Same call; one sentence of documentation | Same call | Extra decision on day one | Same call; matches what asyncio users expect |
| Advanced power | `execution_timeout` stops work; `slot()` gives inline semantics for a block | `shield` gives D-182 semantics | Both | `run_detached` gives D-182 semantics by name |
| Type-system friction | None | None | None | None |
| Ecosystem fit | Like `to_thread`, `run_in_executor`, `shield` | Like `Semaphore`, `CapacityLimiter` | Unusual | Like `Semaphore` by default, `shield` on request |
| Testability | Same deterministic tests as C# (QA-021) | Python-only variant of QA-021 | Two suites | QA-021 against `run_detached`; a Python case for `run` |
| Invariant safety | INV-4 honest, INV-13 kept | INV-13 broken | INV-13 broken by configuration | INV-4 honest; INV-13 only under a per-language cancellation model |
| Safe for non-idempotent work by default | Yes | No | Depends on configuration | No: safety depends on choosing `run_detached` |

### Decision

*Superseded in part by D-248 (see the top of this record): the job keeps its
controller-owned task, but its caller's cancellation cancels that task.*

**Option A** for every submission path (`run`, functions returned by `wrap`,
`map`). `slot()` ([PY-002](#py-002-what-is-the-primary-entry-point)) is inline
by construction because its body is the caller's own code, not submitted work;
the library never stops that body except through `execution_timeout`. This is
marked as needing an owner decision because the research recommended Option B
and because `slot()` gives Python a second, explicitly different entry point.

### Why

- **The same code must mean the same thing in every language.** A checkout
  that times out while its payment capture is running must not interrupt that
  capture in Python while letting it finish in C#. D-182 says the work
  finishes and only the caller stops waiting; Option A keeps that promise.
- **It is already a Python pattern.** Cancelling `await asyncio.to_thread(...)`
  or `await asyncio.shield(task)` stops the wait and leaves the work running.
  Option A is that pattern, applied after admission.
- **The ceiling stays honest.** A slot is held until the work really ends, so
  "8 in flight" is true even when callers give up.
- **Python users who want interruption still have it**, explicitly:
  `execution_timeout` cancels running work, and `slot()` runs a block inline
  in the caller's task, exactly like `asyncio.Semaphore`.
- The cost is one sentence on the first page ("cancelling stops your wait, not
  a started job"), which the README and controller page carry.
- **Why not D, the strongest alternative.** D's default is what an asyncio
  developer expects, and that is a real cost of A. But D makes the *unsafe*
  outcome the one you get by forgetting: a payment capture written with plain
  `run` is interrupted half-way by a timeout. A puts the burden on the rarer
  case instead: work that should stop when the caller leaves uses `slot()` or
  an `execution_timeout`, and forgetting that costs a slot for a while, not a
  half-done write. If the owner prefers asyncio's expectation, D is the shape
  to adopt, not B, because D keeps a named D-182 path.

### Consequences

- `run` copies the caller's `contextvars.Context` into the job task, and awaits
  `fn(*args)` inside its own coroutine, so `fn` may return any awaitable,
  including the `Future` from `loop.run_in_executor`.
- A caller cancelled while its job runs gets `asyncio.CancelledError` at once.
  The job's eventual result or exception is discarded and reported in
  `JobFinished(outcome="cancelled", error=...)`, so it is never silently lost
  and never logged as "exception was never retrieved".
- `execution_timeout` cancels the job task, so it is the one library-driven way
  to stop running work, as D-035 requires.
- `aclose()` waits for these tasks; see [PY-013](#py-013-how-are-lifecycle-and-shutdown-expressed).

### What would change this decision

The owner choosing Option B. That would supersede D-182 for Python, require a
Python note on QA-021, and the C# D-226 open question about delivery timing
would become moot for Python. A move to anyio
([PY-014](#py-014-which-async-runtime-and-which-python-version)) would also
reopen it, because anyio has no free-floating tasks and Option A would then
require `async with` on every controller.

---

## PY-002 What is the primary entry point?

**Status:** Proposed · **Affects:** [README.md](./README.md), [controller.md](./controller.md), every controller page

### Context

Python offers five shapes for "limit this call": a direct call with the
function and its arguments, a higher-order `wrap`, the same `wrap` used as a
decorator, an `async with` block, and a fan-out helper. One must be taught
first, and the rest must not contradict it.

### Options

#### Option A — `await controller.run(fn, *args, **job_options)`

```python
import asyncio

import httpx

from limitful import RateController


async def fetch_invoice(http: httpx.AsyncClient, invoice_id: str) -> bytes:
    response = await http.get(f"https://billing.example.com/invoices/{invoice_id}.pdf")
    response.raise_for_status()
    return response.content


async def main() -> None:
    async with httpx.AsyncClient() as http, RateController(8, max_queued=200) as controller:
        pdf = await controller.run(fetch_invoice, http, "inv-1042", priority=1)
        print(len(pdf), "bytes")


asyncio.run(main())
```

- Pro: explicit, typed end to end (`TypeVarTuple`), and the only
  **function-submission** shape with room for per-call `JobOptions` (`slot()`
  takes them too, for a block).
- Pro: positional forwarding like `loop.run_in_executor(pool, fn, *args)` and
  `anyio.start_soon(fn, *args)`.
- Con: keyword arguments of the job go through `functools.partial` or a lambda.

#### Option B — `controller.wrap(fn)` bound at a composition root

```python
import asyncio

import httpx

from limitful import RateController


class BillingClient:
    def __init__(self, http: httpx.AsyncClient, controller: RateController) -> None:
        self._http = http
        self.fetch_invoice = controller.wrap(self._fetch_invoice)
        self.fetch_receipt = controller.wrap(self._fetch_receipt)

    async def _fetch_invoice(self, invoice_id: str) -> bytes:
        response = await self._http.get(f"https://billing.example.com/invoices/{invoice_id}.pdf")
        response.raise_for_status()
        return response.content

    async def _fetch_receipt(self, receipt_id: str) -> bytes:
        response = await self._http.get(f"https://billing.example.com/receipts/{receipt_id}")
        response.raise_for_status()
        return response.content


async def main() -> None:
    async with httpx.AsyncClient() as http, RateController(8, max_queued=200) as controller:
        billing = BillingClient(http, controller)
        invoice, receipt = await asyncio.gather(
            billing.fetch_invoice("inv-1042"), billing.fetch_receipt("rcp-77")
        )
        print(len(invoice), len(receipt))


asyncio.run(main())
```

- Pro: callers keep calling an ordinary async function with its own signature
  (`ParamSpec`), and two methods share one budget.
- Pro: binding a bound method removes `self`, so methods need no descriptor tricks.
- Con: no room for per-call options; use `run` for those.

#### Option C — `@controller.wrap` on a module-level controller

```python
import asyncio

import httpx

from limitful import RateController

controller = RateController(8, max_queued=200)  # created at import time


@controller.wrap
async def fetch_invoice(invoice_id: str) -> bytes:
    async with httpx.AsyncClient() as http:
        response = await http.get(f"https://billing.example.com/invoices/{invoice_id}.pdf")
        response.raise_for_status()
        return response.content


async def main() -> None:
    print(len(await fetch_invoice("inv-1042")))


asyncio.run(main())
```

- Pro: the shortest code, and the shape every Python retry library uses.
- Con: the controller is a hidden module singleton. Its asyncio state binds to
  the first event loop that uses it; a second loop (the next pytest-asyncio
  test, a second `asyncio.run`) gets `RuntimeError: ... bound to a different
  event loop`. Tests cannot inject a `ManualClock`. Nothing closes it.

#### Option D — `async with controller.slot():`

```python
import asyncio

import httpx

from limitful import RateController


async def export_report(controller: RateController, http: httpx.AsyncClient, report_id: str) -> int:
    async with controller.slot(priority=2) as job:
        response = await http.get(f"https://reports.example.com/{report_id}.csv")
        response.raise_for_status()
        print("job", job.id, "exported", report_id)
        return len(response.content)


async def main() -> None:
    async with httpx.AsyncClient() as http, RateController(4, max_queued=50) as controller:
        print(await export_report(controller, http, "q3-revenue"))


asyncio.run(main())
```

- Pro: limits an arbitrary block, like `async with semaphore:`.
- Con: the block runs in the caller's task, so caller cancellation reaches it
  ([PY-001](#py-001-where-does-a-submitted-job-run-and-what-does-caller-cancellation-stop)).
  It cannot be retried as a unit or deduplicated.

#### Option E — A standalone `@limit(concurrency=...)` decorator factory

```python
from collections.abc import Awaitable, Callable, Coroutine
from typing import Any, ParamSpec, TypeVar

P = ParamSpec("P")
T = TypeVar("T")


def limit(
    *, concurrency: int, max_queued: int
) -> Callable[[Callable[P, Awaitable[T]]], Callable[P, Coroutine[Any, Any, T]]]:
    """The decorator Option E would ship: each use owns a private limiter."""
    raise NotImplementedError
```

- Pro: one line per function.
- Con: every decorated function gets its own private budget, so two functions
  cannot share a limit, nothing can close it, and events have no owner.

### Decorator versus explicit composition, in depth

**Stacking order.** Decorators apply bottom-up, so the decorator on top is the
outermost wrapper. Retry belongs **outside** the limiter so each attempt
re-enters admission and the backoff holds no slot (INV-6, D-015):

```python
import asyncio

import httpx

import limitful
from limitful import RateController


async def main() -> None:
    async with httpx.AsyncClient() as http, RateController(8, max_queued=200) as controller:

        @limitful.retry(attempts=3, delay=0.2, on=httpx.TransportError)  # outer: waits hold no slot
        @controller.wrap  # inner: every attempt takes its own slot
        async def fetch_rates(currency: str) -> dict[str, float]:
            response = await http.get(f"https://fx.example.com/rates/{currency}")
            response.raise_for_status()
            rates: dict[str, float] = response.json()
            return rates

        print(await fetch_rates("EUR"))


asyncio.run(main())
```

Writing the two decorators the other way round compiles too, and then one slot
is held across every attempt and every backoff. The
[retry page](./retry-decorator.md#composition) shows both orders.

**Methods and `self`.** `wrap` returns a plain function, so it also works as a
decorator inside a class body. That needs the controller at class-definition
time, which is the module-singleton problem again. Bind in `__init__` instead,
as Option B does.

**Reuse.** One controller wrapping many functions is the point: the ceiling is
shared. A `@limit` factory (Option E) cannot express that.

**Testability.** A controller created inside the test, with an injected
`ManualClock`, is deterministic and closes with the test's event loop:

```python
import asyncio

from limitful import RateController
from limitful.testing import ManualClock


async def fetch_quote(symbol: str) -> float:
    await asyncio.sleep(0)
    return 101.5


async def test_quote_is_limited() -> None:
    clock = ManualClock()
    async with RateController(1, max_queued=1, clock=clock) as controller:
        fetch = controller.wrap(fetch_quote)
        assert await fetch("ACME") == 101.5
        assert controller.snapshot().totals.succeeded == 1
```

**The event-loop trap.** A module-level controller is created before any loop
runs and binds to the first loop that uses it. Limitful checks this on every
call and raises a clear `RuntimeError` naming the fix (create it in `main()`,
a FastAPI lifespan, or a fixture), rather than misbehaving.

### Comparison

| Criterion | A — `run` | B — `wrap` at a root | C — module `@wrap` | D — `slot()` | E — `@limit` |
| --- | --- | --- | --- | --- | --- |
| Simple-path ergonomics | One line | One line per function | Shortest | One block | Shortest |
| Advanced power | Per-call `JobOptions` | Shared budget, dedup, names | Same as B | Arbitrary blocks | None |
| Type-system friction | `TypeVarTuple`; kwargs via `partial` | `ParamSpec`, none | None | None | None |
| Ecosystem fit | anyio, executors | stamina `RetryingCaller` | tenacity, stamina | `Semaphore` | pyrate-limiter |
| Testability | Inject per test | Inject per test | Loop-bound singleton | Inject per test | Untestable |
| Invariant safety | All | All | Leaks lifecycle | Inline cancellation | No shared ceiling |

### Decision

Teach **`run` first**, then **`wrap` at a composition root** as the "same
thing, bound once" shortcut. `@controller.wrap` is documented as the same
method used as a decorator, and only where the controller lives as long as the
program (a script's `main`, a lifespan, a test). `slot()` is a secondary,
explicitly inline entry point. `map()` is covered by
[PY-022](#py-022-is-there-a-fan-out-helper). No `@limit` factory.

### Why

Most Python code calls a function and awaits the result, so the first thing a
newcomer learns should be exactly that: `await controller.run(fn, *args)`. It
is also the only way to submit a function **with per-call options**
(`priority=`, `deadline=`), because a wrapped function keeps its own signature
and has nowhere to put them. `wrap` is the second step: bind once where the
controller is created and call sites stay unchanged, which is how the advanced
path is reached without rewriting the simple one. Teaching `wrap` at a
composition root rather than as a module-level decorator avoids the classic
asyncio trap of an object bound to the wrong event loop.

### Consequences

- `wrap(fn)` returns `Callable[P, Coroutine[Any, Any, T]]` and preserves
  `__name__`, `__doc__`, and `__wrapped__`.
- `wrap(name="...")` with no function is a decorator factory. It takes `name=`
  only: `deduplicate_by` is typed from the function's parameters, which the
  factory has not seen yet, so deduplication uses the method form
  `wrap(fn, deduplicate_by=...)`. A factory accepting an untyped
  `Callable[..., Hashable]` was rejected: it would check the selector only at
  runtime.
- Each call validates that the function returned an awaitable and raises a
  `TypeError` naming the fix when it did not (for example a sync function).
- A module-level controller works in a one-loop production process; what
  breaks is several loops in one process (pytest-asyncio's default
  function-scoped loops) and clock injection. `controller.md` says so
  precisely and gives the test-side remedy (a session-scoped loop), instead of
  a blanket "avoid".

### What would change this decision

Python gaining a way to attach keyword-only metadata to a `ParamSpec` call
(there is no PEP for it), which would let wrapped functions take `JobOptions`.

---

## PY-003 One controller resource, or a controller plus a shared limiter?

**Status:** Proposed · **Affects:** [controller.md](./controller.md), every controller page

### Context

TypeScript has one `*Controller` that wraps one or many functions
([D-237](../../decisions.md#d-237-typescript-controllers-are-reusable-function-wrappers)).
C# has a one-function `*Controller` and a shared `*Limiter`
([D-220](../../decisions.md#d-220-c-separates-one-operation-controllers-from-shared-limiters)).

### Options

#### Option A — One controller that owns the budget and wraps any number of functions

```python
import asyncio

import httpx

from limitful import RateController


async def charge(http: httpx.AsyncClient, payment_id: str) -> None:
    (await http.post(f"https://psp.example.com/charges/{payment_id}")).raise_for_status()


async def refund(http: httpx.AsyncClient, payment_id: str) -> None:
    (await http.post(f"https://psp.example.com/refunds/{payment_id}")).raise_for_status()


async def main() -> None:
    async with httpx.AsyncClient() as http, RateController(32, max_queued=2_000) as psp:
        await asyncio.gather(
            psp.run(charge, http, "pay-1"),
            psp.run(refund, http, "pay-2"),
        )
        print(psp.snapshot().totals.succeeded)  # both calls share one ceiling of 32


asyncio.run(main())
```

- Pro: one name to learn; snapshot, events, and shutdown cover everything wrapped.
- Pro: identical to the TypeScript surface.

#### Option B — A one-function controller plus a separate shared limiter

```python
from collections.abc import Awaitable, Callable
from typing import Generic, ParamSpec, Protocol, TypeVar

P = ParamSpec("P")
T = TypeVar("T")
T_co = TypeVar("T_co", covariant=True)


class BoundController(Protocol, Generic[P, T_co]):
    """Option B's one-function controller: created around exactly one function."""

    async def run(self, *args: P.args, **kwargs: P.kwargs) -> T_co: ...


class RateLimiter(Protocol):
    """Option B's shared limiter: owns a budget and only wraps."""

    def wrap(self, fn: Callable[P, Awaitable[T]], /) -> BoundController[P, T]: ...


async def refund_duplicate_charge(
    psp: RateLimiter,
    charge: Callable[[str, int], Awaitable[str]],
    refund: Callable[[str], Awaitable[None]],
) -> None:
    charges = psp.wrap(charge)  # one controller object per function...
    refunds = psp.wrap(refund)  # ...both drawing on the limiter's budget
    charge_id = await charges.run("pay-7", 4_200)
    await refunds.run(charge_id)
```

- Pro: mirrors C#; the controller's type carries its function's type.
- Con: two names for one concept; Python's `ParamSpec` already keeps a wrapped
  function fully typed, so the extra type buys nothing.

### Comparison

| Criterion | A — one controller | B — controller plus limiter |
| --- | --- | --- |
| Simple-path ergonomics | One import | Choose a class first |
| Advanced power | Same | Same |
| Type-system friction | None (`ParamSpec`) | Generic protocol per function |
| Ecosystem fit | Like `httpx.AsyncClient` serving many requests | No Python precedent |
| Testability | One fake | Two fakes |
| Invariant safety | Same | Same |

### Decision

**Option A.** One `RateController` (and one of each other controller) owns a
queue, budget, events, snapshot, and lifecycle, and runs or wraps any number of
functions.

### Why

C# splits a one-function controller from a shared limiter because C# needs a
typed object per operation to type its input. Python gets that typing for free:
`controller.wrap(fn)` returns a function with `fn`'s own signature
(`ParamSpec`). So one controller object can own the budget and bind as many
functions as you like, and there is one name to learn instead of two. This is
also exactly the TypeScript shape (D-237).

### Consequences

The README naming table maps C# `RateLimiter` to Python `RateController`.

### What would change this decision

A need to give each wrapped function its own queue under a shared ceiling,
which is `GroupedRateController`'s job, not a second class's.

---

## PY-004 How do application arguments reach the job?

**Status:** Proposed · **Affects:** [controller.md](./controller.md), every controller page

### Context

TypeScript requires exactly one readonly object input
([D-217](../../decisions.md#d-217-typescript-controlled-tasks-use-one-object-input));
C# requires one reference-type input ([D-211](../../decisions.md#d-211-c-worker-inputs-and-expected-failures-are-reference-types)).
Both exist to keep job metadata out of application input.

### Options

#### Option A — The function's own positional arguments; metadata is keyword-only

```python
import asyncio
from functools import partial

import httpx

from limitful import RateController


async def send_email(
    http: httpx.AsyncClient, to: str, template: str, *, locale: str = "en"
) -> None:
    response = await http.post(
        "https://mail.example.com/send", json={"to": to, "template": template, "locale": locale}
    )
    response.raise_for_status()


async def main() -> None:
    async with httpx.AsyncClient() as http, RateController(10, max_queued=500) as mail:
        await mail.run(send_email, http, "ana@example.com", "welcome", priority=1)
        await mail.run(partial(send_email, http, "li@example.com", "welcome", locale="zh"))


asyncio.run(main())
```

- Pro: existing functions work unchanged; `TypeVarTuple` checks every argument.
- Con: the job's own keyword arguments need `functools.partial` or a lambda,
  as with `loop.run_in_executor` and `anyio.start_soon`.

#### Option B — Full `ParamSpec` pass-through, with metadata on a separate view

```python
from collections.abc import Awaitable, Callable
from typing import ParamSpec, Protocol, TypeVar

P = ParamSpec("P")
T = TypeVar("T")


class JobView(Protocol):
    """What `controller.job(priority=2)` would return under Option B."""

    async def run(
        self, fn: Callable[P, Awaitable[T]], /, *args: P.args, **kwargs: P.kwargs
    ) -> T: ...


class OptionBController(Protocol):
    def job(self, *, priority: int = 0, deadline: float | None = None) -> JobView: ...


async def send_email(to: str, template: str, *, locale: str = "en") -> None:
    print("POST https://mail.example.com/send", to, template, locale)


async def welcome(mail: OptionBController) -> None:
    await mail.job(priority=1).run(send_email, "li@example.com", "welcome", locale="zh")
```

- Pro: job keyword arguments pass straight through.
- Con: a second object on every advanced call; PEP 612 forbids library keywords
  between `*args: P.args` and `**kwargs: P.kwargs`, which is why it needs one.

#### Option C — One object input, as in TypeScript and C#

```python
import asyncio
from dataclasses import dataclass

from limitful import RateController


@dataclass(frozen=True, slots=True)
class SendEmail:
    to: str
    template: str
    locale: str = "en"


async def send_email(command: SendEmail) -> None:
    await asyncio.sleep(0)
    print("sent", command.template, "to", command.to)


async def main() -> None:
    async with RateController(10, max_queued=500) as mail:
        await mail.run(send_email, SendEmail("ana@example.com", "welcome"))


asyncio.run(main())
```

- Pro: a stable value for deduplication keys and logging.
- Con: as a *rule* it forces a dataclass around every two-argument function;
  Python developers do not do this. It stays available as a style.

### Comparison

| Criterion | A — positional args | B — `ParamSpec` + view | C — one object rule |
| --- | --- | --- | --- |
| Simple-path ergonomics | Existing functions as they are | Same, plus a view for options | Wrapper type per function |
| Advanced power | Per-call options on `run` | Same | Same |
| Type-system friction | `TypeVarTuple`; kwargs via `partial` | None | None |
| Ecosystem fit | anyio, `asyncio` executors | No precedent | Port of TS/C# |
| Testability | Same | Same | Same |
| Invariant safety | Metadata never mixes with input | Same | Same |

### Decision

**Option A** for `run`; `wrap` keeps the whole signature through `ParamSpec`.
One-object inputs remain a good style for deduplication, never a rule.

### Why

TypeScript requires one object input so that Limitful's per-call metadata can
never be confused with the application's arguments. Python already separates
them: the job's arguments are positional and type-checked against the function
(`TypeVarTuple`), and Limitful's options are keyword-only. Existing functions
therefore work unchanged; nobody has to wrap `fetch_user(http, user_id)` in a
`FetchUserInput` class just to limit it.

### Consequences

`deduplicate_by` on `wrap` receives the same arguments as the function,
fully typed ([controller.md](./controller.md#deduplication)).

### What would change this decision

A future PEP allowing keyword-only parameters next to `ParamSpec` would let
`run` forward job keyword arguments too.

---

## PY-005 How are per-job options attached?

**Status:** Proposed · **Affects:** [controller.md](./controller.md), [throughput-controller.md](./throughput-controller.md)

### Context

The contract's `JobOptions` envelope has `id`, `priority`, `cost`, `deadline`,
and the language's cancellation primitive ([D-111](../../decisions.md#d-111-joboptions-is-one-shared-envelope-with-per-controller-cost-semantics)).
`RateController` must reject `cost` ([D-116](../../decisions.md#d-116-weighted-concurrency-cost-for-ratecontroller-is-deferred)).

### Options

#### Option A — Keyword-only arguments typed by a `JobOptions` `TypedDict`

```python
import asyncio

from limitful import JobOptions, SlidingWindow, ThroughputController


async def embed(text: str) -> list[float]:
    await asyncio.sleep(0)
    return [float(len(text))]


async def main() -> None:
    async with ThroughputController(
        1_000, 60.0, strategy=SlidingWindow(), max_queued=5_000
    ) as tokens:
        vector = await tokens.run(embed, "hello", cost=5, priority=2, deadline=1.5)
        urgent: JobOptions = {"priority": 9, "deadline": 0.25}
        print(vector, await tokens.run(embed, "now", **urgent))


asyncio.run(main())
```

- Pro: reads like every Python API; pyright and mypy check names and types
  through PEP 692 `Unpack`.
- Pro: `RateController.run` is typed with `RateJobOptions`, which has no `cost`,
  so passing `cost=` to it is a type error as well as a runtime
  `InvalidJobOptionsError`.
- Con: one `TypedDict` per controller family.

#### Option B — A frozen `JobOptions` dataclass passed as one argument

```python
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Protocol, TypeVar

T = TypeVar("T")


@dataclass(frozen=True, slots=True, kw_only=True)
class JobOptionsValue:
    id: str | None = None
    priority: int = 0
    cost: int = 1
    deadline: float | None = None


class OptionBController(Protocol):
    async def run(self, fn: Callable[[], Awaitable[T]], /, *, options: JobOptionsValue) -> T: ...


async def reserve_stock(sku: str) -> int:
    print("POST https://inventory.example.com/reservations", sku)
    return 1


async def checkout(inventory: OptionBController) -> int:
    interactive = JobOptionsValue(priority=8, deadline=0.2)
    return await inventory.run(lambda: reserve_stock("SKU-1"), options=interactive)
```

- Pro: one reusable value.
- Con: an import and a constructor for what is two keywords elsewhere; a
  `TypedDict` is already reusable with `**options`.

#### Option C — A context variable (`with limitful.job_options(priority=2):`)

```python
import asyncio
import contextvars
from collections.abc import Awaitable, Callable, Generator
from contextlib import contextmanager
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class AmbientOptions:
    priority: int | None = None
    deadline: float | None = None


_AMBIENT: contextvars.ContextVar[AmbientOptions | None] = contextvars.ContextVar(
    "limitful_job_options", default=None
)


@contextmanager
def job_options(*, priority: int | None = None, deadline: float | None = None) -> Generator[None]:
    """What Option C would ship: every submission inside the block reads these."""
    token = _AMBIENT.set(AmbientOptions(priority=priority, deadline=deadline))
    try:
        yield
    finally:
        _AMBIENT.reset(token)


async def checkout(load_cart: Callable[[str], Awaitable[list[str]]], user_id: str) -> None:
    with job_options(priority=9, deadline=0.2):  # an interactive request
        cart = await load_cart(user_id)  # a wrapped function picks the options up...
        print(len(cart))  # ...and so would every nested controller call inside it


async def load_cart(user_id: str) -> list[str]:
    await asyncio.sleep(0)
    return ["SKU-1"]


asyncio.run(checkout(load_cart, "u-1"))
```

- Pro: works with `wrap`ped functions.
- Con: hidden behavior. An outer request's priority would leak into every
  nested controller it reaches.

### Comparison

| Criterion | A — kwargs `TypedDict` | B — dataclass | C — contextvar |
| --- | --- | --- | --- |
| Simple-path ergonomics | `priority=2` | Constructor | Block |
| Advanced power | Reusable `**opts` | Reusable value | Reaches wrapped functions |
| Type-system friction | PEP 692 `**kwargs: Unpack[...]` (`typing.Unpack` exists on 3.11) | None | None |
| Ecosystem fit | Native | httpx `Timeout` style | Unusual for scheduling |
| Testability | Same | Same | Ambient state |
| Invariant safety | `cost` excluded on rate by type | Runtime only | Leaks across controllers |

### Decision

**Option A.** `JobOptions` is a `TypedDict` with `id`, `priority`, `cost`, and
`deadline`; `RateJobOptions` is the same without `cost`. There is no
cancellation key ([PY-012](#py-012-how-do-cancellation-and-deadlines-map-to-asyncio)).

### Why

Python spells optional per-call metadata as keyword arguments
(`priority=2, deadline=0.5`); that is what a newcomer will try first, and it
costs nothing on the simple path because every key is optional. Typing the
keywords with a `TypedDict` named `JobOptions` keeps the contract name visible
in signatures and lets a caller reuse a set of options with `**interactive`.
A separate options object adds a constructor call to every advanced call, and
a context variable would leak an outer request's priority into every nested
controller.

### Consequences

Values are evaluated once at submission (D-111). `deadline` accepts seconds or
`timedelta`, relative to submission on the controller's clock.

### What would change this decision

Wrapped functions needing per-call options often enough that Option C's
leakage is worth containing behind an explicit scope. Or the opposite pressure
the round-2 review raised: if users keep needing the job's **own** keyword
arguments on `run` (`expand=True`), Option B's frozen options value would free
`**kwargs` for the job, and this record should be revisited together with
[PY-004](#py-004-how-do-application-arguments-reach-the-job).

---

## PY-006 How is a utility constructed and configured?

> **Owner decision made (2026-12-22).** The portable `max_queued` default is
> 1024, and 32 for a dynamic group's child ([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)).
> `max_queued` is therefore an **optional** keyword on every utility that
> queues. Until then this record kept it required; that history stays below,
> marked where it changed. The rest of this record needed no owner decision.
>
> **Amended again by [D-246](../../decisions.md#d-246-a-dynamic-groups-child-states-its-own-queue-bound):**
> a dynamic group's child has no default, so `GroupConfig.rate` and
> `GroupConfig.throughput` require `max_queued`. Every other queue owner keeps
> 1024.

**Status:** Proposed (amended after D-240: `max_queued` is optional; after D-246: not for a dynamic group's child) · **Affects:** every utility page

### Context

Options include required defining values, optional knobs with defaults, values
the portable spec leaves `Undecided` (for example the retry delay until D-249,
and the default `max_queued` until D-240), and parameterised choices (overflow,
throughput strategy, quota).

### Options

#### Option A — Keyword arguments, the defining limit positional, small frozen values for choices

```python
from datetime import timedelta

from limitful import RateController, Wait

simple = RateController(8, max_queued=100)
advanced = RateController(
    concurrency=32,
    max_queued=2_000,
    overflow=Wait(max_waiting=500),
    queue_wait_timeout=2.0,
    execution_timeout=timedelta(seconds=15),
    name="payments",
)
print(simple.options, advanced.options.overflow)
```

- Pro: IDE completion and type checking for every name; defaults visible in the
  signature; the same shape as `httpx.AsyncClient(timeout=httpx.Timeout(...))`.
- Pro: invalid values raise `ValueError` or `TypeError` in `__init__`, naming
  the argument: `ValueError("concurrency must be >= 1, got 0")`.

#### Option B — An options object, as in C#

```python
from dataclasses import dataclass


@dataclass(frozen=True, slots=True, kw_only=True)
class RateControllerSettings:
    concurrency: int
    max_queued: int
    queue_wait_timeout: float | None = None


class SettingsRateController:
    """Option B's constructor: one settings value, nothing else."""

    def __init__(self, settings: RateControllerSettings, /) -> None:
        self.settings = settings


payments = SettingsRateController(RateControllerSettings(concurrency=8, max_queued=100))
print(payments.settings.concurrency)
```

- Pro: a reusable, diffable value.
- Con: two names per utility; `RateController(**shared_kwargs)` already reuses
  configuration.

#### Option C — A fluent builder

```python
from typing import Self


class RateControllerBuilder:
    """The builder Option C would ship."""

    def __init__(self, concurrency: int) -> None:
        self.concurrency = concurrency
        self.max_queued = 0

    def with_max_queued(self, max_queued: int) -> Self:
        self.max_queued = max_queued
        return self


builder = RateControllerBuilder(8).with_max_queued(100)
print(builder.max_queued)
```

- Pro: discoverable by dot-completion.
- Con: not a Python idiom; mutable until `build()`.

### Comparison

| Criterion | A — kwargs | B — options object | C — builder |
| --- | --- | --- | --- |
| Simple-path ergonomics | One call | Two names | Chain |
| Advanced power | Same | Same | Same |
| Type-system friction | None | None | `Self` |
| Ecosystem fit | httpx, stamina, anyio | C# accent | Java accent |
| Testability | Same | Same | Same |
| Invariant safety | Validated at construction | Same | Validated late |

### Decision

**Option A.** The defining limit may be positional (`RateController(8, ...)`),
like `asyncio.Semaphore(8)`. Every other argument is keyword-only. Parameterised
choices are small frozen dataclasses: `Reject()`, `Wait(max_waiting=500)`,
`UnboundedWait()`, `SlidingWindow()`, `TokenBucket(capacity=200)`,
`RefillQuota(...)`. Durations are `float` seconds or `timedelta`. The validated
configuration is readable as a frozen `options` value.

**`max_queued` is optional.** It defaults to 1024 on every queue owner (rate
and throughput controllers, each static group, both accumulators, the deferred
retry queue) and to 32 for a dynamic group's child, whose bound is multiplied
by the active-group cap
([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)).
An unset `execution_timeout` means no execution timeout (the same record).
*Amended after D-246: a dynamic group's child no longer defaults to 32; it
must state `max_queued`.*

*Amended after D-240.* This record first made `max_queued` required while the
portable default was `Undecided`, and noted that making it optional once a
default was decided would not be a breaking change. That is the change made
here: explicit values keep working.

### Why

Keyword arguments with the defining limit positional (`RateController(8,
max_queued=100)`) is how `asyncio.Semaphore`, httpx, and anyio are configured,
so it reads like the rest of a Python codebase. Choices that carry their own
parameters become small frozen values (`Wait(max_waiting=500)`,
`TokenBucket(capacity=200)`), which makes an invalid combination impossible to
write and easy to reuse. Every queue must be bounded, and a documented finite
default does that without asking a newcomer to size a queue they cannot size
yet. Until D-240 chose the number, requiring `max_queued` was the only way to
be safe without inventing one (see
[Owner decisions](#owner-decisions)).

### Consequences

The simple path is `RateController(8)`: the defining limit alone, with up to
1024 jobs waiting. Pass `max_queued=` when that bound does not fit; the
validated value is readable in `options` and in every snapshot. Every binding
uses the same defaults (D-240). Before D-240 the simple path was
`RateController(8, max_queued=100)`, and TypeScript made the same choice for
`maxQueued`.

### What would change this decision

The portable `max_queued` default being decided, which drops one required
argument from every example. **This happened** (D-240); the Decision and
Consequences above are amended. Examples that still pass `max_queued=` stay
valid.

---

## PY-007 How are expected outcomes represented?

> **Decided by [D-247](../../decisions.md#d-247-python-raises-by-default-and-offers-an-ok-or-err-form)
> (2026-12-23): option A.** What holds now: `await controller.run(...)` returns
> the value or raises; `capture(awaitable)` returns `Ok | Err` on request, and
> `Err.error` is always a `LimitfulError`. D-247 amends D-185 for Python.
>
> Options considered: **A** raise by default, with
> `capture(...)` returning `Ok | Err` on request; **B** return `Ok | Err` by
> default; **C** `run` raises and a second family (`try_run`, ...) returns;
> **D** exceptions only, no value form. The carrier names (`Ok`/`Err`, or
> trio's `Value`/`Error`) are a smaller choice inside A.
> Recommendation then: **A.** A would supersede
> [D-185](../../decisions.md#d-185-expected-outcomes-use-semantic-library-errors-and-result-values)'s
> "Result by default" for Python (ER-001, ER-002, ER-004 are met through
> `capture`); B keeps D-185 as written.

**Status:** Decided by D-247 (option A) · **Affects:** every page · **Option B keeps:** D-185, ER-001, ER-002, ER-004 · **Option A would supersede:** [D-185](../../decisions.md#d-185-expected-outcomes-use-semantic-library-errors-and-result-values)'s "Result by default" for Python, and change ER-001, ER-002, and ER-004 for Python

### Context

D-185 says operations return a Result by default and throwing is opt-in, with
user failures wrapped in a task-failed error. TypeScript ([D-238](../../decisions.md#d-238-typescript-core-uses-structural-outcome-values))
and C# ([D-209](../../decisions.md#d-209-c-results-use-csharpfunctionalextensions))
follow it. Python precedent is unanimous the other way: the stdlib, tenacity,
stamina, anyio, httpx, and FastAPI all raise, and values-for-errors exist only
as opt-ins (`asyncio.gather(return_exceptions=True)`, trio's `outcome`).

### Options

#### Option A — Raise by default; `capture()` returns `Ok | Err` on request

```python
import asyncio

import httpx

from limitful import (
    Err,
    Ok,
    QueueFullError,
    RateController,
    TaskFailedError,
    TimedOutError,
    capture,
)


async def load_user(http: httpx.AsyncClient, user_id: str) -> str:
    response = await http.get(f"https://users.example.com/{user_id}")
    response.raise_for_status()
    return str(response.json()["name"])


async def main() -> None:
    async with httpx.AsyncClient() as http, RateController(8, max_queued=100) as users:
        try:  # default: the job's own exceptions propagate unchanged
            print(await users.run(load_user, http, "u-1"))
        except QueueFullError:
            print("busy, try later")
        except httpx.HTTPStatusError as exc:
            print("user service said", exc.response.status_code)

        match await capture(users.run(load_user, http, "u-2")):  # opt-in values
            case Ok(value=name):
                print(name)
            case Err(error=TimedOutError(stage=stage)):
                print("timed out while", stage)
            case Err(error=TaskFailedError(cause=cause)):
                print("load_user failed:", cause)
            case Err(error=error):
                print("rejected:", error)


asyncio.run(main())
```

- Pro: `await fetch(x)` returns the value, so a wrapped function is transparent
  and every existing `except` keeps working.
- Pro: fits stamina, tenacity, FastAPI exception handlers, and `TaskGroup`.
- Pro: `capture` gives D-185's categories exactly, including `TaskFailedError`
  with the original exception as `cause` and `__cause__`.
- Con: diverges from D-185's default and from ER-001, ER-002, and ER-004.

#### Option B — Result by default (literal D-185)

```python
from collections.abc import Awaitable, Callable
from typing import Protocol, TypeVar

from limitful import Err, Ok

T = TypeVar("T")


class ResultFirstController(Protocol):
    """Option B: `run` returns a value-or-error; `.unwrap()` raises on request."""

    async def run(self, fn: Callable[[str], Awaitable[T]], user_id: str, /) -> Ok[T] | Err: ...


async def handler(users: ResultFirstController, load_user: Callable[[str], Awaitable[str]]) -> str:
    outcome = await users.run(load_user, "u-1")
    return outcome.unwrap()  # throwing is the explicit opt-in
```

- Pro: keeps D-185 and INV-13 literally.
- Con: `await fetch(x)` from `wrap` would return `Ok[User] | Err` instead of a
  `User`, changing every wrapped function's type, defeating every existing
  `except`, and fighting stamina and tenacity, which retry on exceptions.

#### Option C — Two method families (`run` raises, `try_run` returns)

```python
from collections.abc import Awaitable, Callable
from typing import Protocol, TypeVar

from limitful import Err, Ok

T = TypeVar("T")


class DualController(Protocol):
    async def run(self, fn: Callable[[], Awaitable[T]], /) -> T: ...
    async def try_run(self, fn: Callable[[], Awaitable[T]], /) -> Ok[T] | Err: ...


async def load_profile() -> str:
    return "Ana"


async def profile_page(users: DualController) -> str:
    match await users.try_run(load_profile):  # the value form needs its own method...
        case Ok(value=name):
            return name
        case Err(error=error):
            return f"profile unavailable: {error}"


async def greeting(users: DualController) -> str:
    return "Hello, " + await users.run(load_profile)  # ...and so would wrap, map, submit
```

- Pro: the contract diagram names a `tryRun`.
- Con: doubles every entry point (`try_wrap`, `try_map`, `try_submit`...),
  whereas one `capture()` covers every awaitable Limitful returns.

#### Option D — Exceptions only, no value form

The round-2 review's strongest objection to A: `Ok | Err` with nested `match`
patterns such as `Err(error=TaskFailedError(cause=httpx.HTTPStatusError() as
refused))` is a Rust accent in Python, and a second vocabulary for something
`except` already does. Option D drops `capture` and keeps only exceptions,
with provenance on every `LimitfulError`:

```python
import asyncio

import httpx

from limitful import QueueFullError, RateController, TimedOutError


async def price(http: httpx.AsyncClient, sku: str) -> float:
    response = await http.get(f"https://pricing.example.com/{sku}")
    response.raise_for_status()
    return float(response.json()["price"])


async def main() -> None:
    async with httpx.AsyncClient() as http, RateController(8, max_queued=100) as pricing:
        try:
            print(await pricing.run(price, http, "SKU-1"))
        except QueueFullError as exc:
            print("saturated:", exc.source)  # whose queue: provenance, not a wrapper
        except TimedOutError as exc:
            print("timed out while", exc.stage)
        except httpx.HTTPStatusError as exc:
            print("pricing said", exc.response.status_code)


asyncio.run(main())
```

- Pro: one way to handle failure, the way every Python library does it; no
  `Ok`/`Err` names to learn (or to rename to trio's `Value`/`Error`).
- Con: D-185's categories are then only reachable through `except` order and
  `exc.source`; "this call's rejection" versus "a nested controller's" needs
  the reader to compare names instead of matching a `TaskFailedError` wrapper.
- Con: `map(..., capture=True)` and `RetryFinished.outcome` need a per-item
  value form anyway, so the carrier types exist even without `capture`.

### Comparison

| Criterion | A — raise + `capture` | B — Result default | C — `run` + `try_run` | D — exceptions only |
| --- | --- | --- | --- | --- |
| Simple-path ergonomics | Value returned | `.unwrap()` everywhere | Value returned | Value returned |
| Advanced power | `match` on `capture(...)` | `match` everywhere | `match` on `try_*` | `except` chains and `exc.source` |
| Type-system friction | None | Every wrapped type changes | Twice the surface | None |
| Ecosystem fit | stdlib, stamina, FastAPI; `Ok`/`Err` names are a Rust accent | No Python precedent | Some (`dict.get`) | Pure stdlib style |
| Testability | `pytest.raises` or `match` | `match` | Both | `pytest.raises` |
| Invariant safety | Categories identical in `capture`; default differs | Literal D-185 | Same as A | D-185's value form absent; categories by class only |

### Decision

**Option A** (decided by D-247). Limitful's own rejections raise
`LimitfulError` subclasses; a job's own exception propagates unchanged.
Provenance stays visible even when a job itself calls another Limitful
utility: every `LimitfulError` carries `source` (the name of the utility that
raised it) and `job_id`, and `capture()` wraps **anything** the job raised,
including a nested `QueueFullError`, in `TaskFailedError`, so `Err(QueueFullError)`
always means *this* call was rejected. `limitful.capture(awaitable)` returns
`Ok[T] | Err`, where `Err.error` is always a `LimitfulError`. `Err.unwrap()`
re-raises what the plain `await` would have raised.

### Why

- **What a Python developer writes first should be correct.** Python code
  expects `await fetch(x)` to return the value and failures to raise; the
  stdlib, httpx, tenacity, stamina, anyio, and FastAPI all work that way. If
  `run` returned `Ok | Err` by default, every wrapped function would change its
  return type and every existing `except` would silently stop matching.
- **D-185's purpose is still met.** D-185 wants semantic, visible error
  categories. `capture(...)` returns exactly those categories as values, one
  call away, and `TaskFailedError` keeps the job's own failure separate from
  Limitful's, as TypeScript's own carrier does (D-238).
- **Retry libraries keep working.** stamina and tenacity retry on exceptions;
  a Result default would need adapters for both.
- **Why not D (exceptions only).** It is the most Pythonic spelling, and A
  keeps it as the default. But per-item outcomes (`map(..., capture=True)`,
  `RetryFinished.outcome`, a batch's results) need a value form anyway, and
  "was *this* call rejected, or a controller inside the job?" is one `match`
  arm with `capture` instead of a name comparison. The `Ok`/`Err` names are a
  separate, smaller choice: trio's `Value`/`Error` would read less like Rust,
  and the owner may prefer them.

### Consequences

- *D-247 is that approval.* It records a Python carrier decision for D-185 (as D-238
  did for TypeScript) and mark ER-001, ER-002, and ER-004 as "via `capture`" for
  Python. ER-003, ER-005, and ER-006 hold as written.
- Configuration mistakes raise `ValueError` or `TypeError` at construction in
  either option.

### What would change this decision

The owner keeping D-185 literally. Option B would then ship, and `wrap` would
document that wrapped functions return `Outcome[T]`.

---

## PY-008 How are exceptions named, and how do they relate to builtins?

**Status:** Proposed · **Affects:** [controller.md](./controller.md#errors-and-outcomes), every utility page

### Context

The naming contract fixes category stems (`QueueFull`, `TimedOut`,
`Cancelled`...) and requires an `Error` suffix in Python (ruff N818 is enabled).
Python must never shadow `asyncio.CancelledError` or the builtin `TimeoutError`.
Python code catches errors by class, so the class tree *is* the error API:
which `except` clauses keep working through a controller is the question.

### Options

#### Option A — `Error`-suffixed classes under `LimitfulError`, builtin bases where the meaning matches

```python
import asyncio

from limitful import (
    InvalidJobOptionsError,
    JobCancelledError,
    LimitfulError,
    RateController,
    RejectedError,
    TimedOutError,
)


async def reindex(document_id: str) -> None:
    await asyncio.sleep(0)  # rebuild one document's search index entry


async def main() -> None:
    controller = RateController(2, max_queued=10, queue_wait_timeout=1.0)
    try:
        await controller.run(reindex, "doc-9")
    except TimeoutError as exc:  # TimedOutError is a TimeoutError
        assert isinstance(exc, TimedOutError)
        print("stage:", exc.stage)
    except RejectedError as exc:  # queue full, waiting room full, closed, ...
        print("rejected:", type(exc).__name__)
    except JobCancelledError as exc:  # cancel-pending shutdown, never CancelledError
        print("cancelled while", exc.stage)
    except InvalidJobOptionsError as exc:  # also a ValueError
        print("bad options:", exc.reason)
    except LimitfulError as exc:
        print("other Limitful outcome:", exc)
    finally:
        await controller.aclose()


asyncio.run(main())
```

- Pro: `except TimeoutError` (the idiom around `asyncio.timeout`) catches stage
  timeouts too; `except ValueError` catches invalid options.
- Pro: `RejectedError` groups everything that maps to HTTP 429/503.
- Con: the cancellation stem becomes `JobCancelledError`, a naming-contract
  deviation recorded in the README table.

#### Option B — Contract stems without suffix, and a library `CancelledError`

Under Option B, `from limitful import CancelledError, QueueFull` would give an
application these classes, and a handler written for asyncio silently changes
meaning:

```python
from collections.abc import Awaitable, Callable


class LimitfulError(Exception):
    """Option B's root, as `from limitful import ...` would provide it."""


class QueueFull(LimitfulError):  # noqa: N818 - the repository's lint rule rejects this name
    """Option B: the bare contract stem."""


class CancelledError(LimitfulError):
    """Option B: library cancellation under the asyncio name."""


async def charge_with_cleanup(
    charge: Callable[[], Awaitable[str]], release_hold: Callable[[], Awaitable[None]]
) -> str:
    try:
        return await charge()
    except QueueFull:
        await release_hold()
        raise
    except CancelledError:  # meant asyncio's; with Option B's import it is Limitful's,
        await release_hold()  # so this never runs when the request task is cancelled
        raise
```

- Pro: identical stems to other languages.
- Con: fails the repository's lint rule, and `from limitful import
  CancelledError` silently changes what `except CancelledError` catches.

#### Option C — Raise `asyncio.CancelledError` for library cancellation

```python
import asyncio

from limitful import RateController


async def export_report(report_id: str) -> None:
    await asyncio.sleep(0)  # write the report to object storage


async def nightly_export(reports: RateController) -> None:
    try:
        await reports.run(export_report, "q3-revenue")
    except asyncio.CancelledError:
        # Option C raises this for cancel-pending shutdown too: a cancellation
        # nobody requested of this task. task.cancelling() is 0, so code that
        # must re-raise only its own cancellation cannot tell the two apart, and
        # an enclosing asyncio.timeout or TaskGroup misreads it.
        print("stopped: by our caller, or by Limitful's shutdown?")
        raise
```

- Pro: no new name.
- Con: raising `CancelledError` in a task nobody cancelled corrupts
  `Task.cancelling()` accounting, so `asyncio.timeout` and `TaskGroup` misbehave.
  `asyncio.QueueShutDown` exists for the same reason.

### Comparison

| Criterion | A — suffixed, builtin bases | B — bare stems | C — reuse `CancelledError` |
| --- | --- | --- | --- |
| Simple-path ergonomics | `except TimeoutError` works | Same | Same |
| Advanced power | `RejectedError` group | None | None |
| Type-system friction | Multiple inheritance (verified) | None | None |
| Ecosystem fit | PEP 8, N818 | Fails lint | Breaks asyncio |
| Testability | `pytest.raises(QueueFullError)` | Same | Ambiguous |
| Invariant safety | Library and caller cancellation distinct | Shadowing | Corrupts cancellation |

### Decision

**Option A.** `LimitfulError(Exception)` is the root. `RejectedError` groups
`QueueFullError`, `WaitingRoomFullError`, `DeadlineUnreachableError`,
`AlreadyQueuedError`, `ControllerClosedError`, `UnmatchedGroupError`,
`GroupCapacityReachedError`, and `OverweightItemError`. `TimedOutError` also
subclasses `TimeoutError` and carries `stage`. `InvalidJobOptionsError` also
subclasses `ValueError`. Library-initiated cancellation is `JobCancelledError`
with `stage`. A caller's own cancellation is always the caller's
`asyncio.CancelledError`, untouched.

Outside the rejection group:

- `GroupResolutionError(LimitfulError)`, TypeScript's `group-resolution-failed`:
  a dynamic group's `group_by` or `configure_group` raised. It carries `group`,
  and the resolver's own exception is its `__cause__`. It is not a
  `RejectedError`, because it signals a bug in your resolver, not a full
  controller: map it to a 500, not a 429.
- `ContractViolationError`: a batch function returned the wrong shape.
- `TaskFailedError`: inside `capture()` only.
- `RetryExhaustedError` ([PY-009](#py-009-how-are-exhausted-attempts-aggregated)).

Every `LimitfulError` carries `source` (the raising utility's `name`) and
`job_id`.

**Cancellation, three ways, all terminal.** INV-10 says submissions after
shutdown "fail with cancellation"; Python spells that `ControllerClosedError`,
because raising `CancelledError` in a task nobody cancelled corrupts asyncio
(Option C). `JobCancelledError` (cancel-pending shutdown of queued work) and
`ControllerClosedError` are ordinary `Exception`s, so every Limitful consumer
treats them as cancellation explicitly: retry never retries them, never
classifies them, and calls no hook for them (INV-5,
[PY-010](#py-010-what-is-the-retry-surface-and-how-does-it-compose)).

### Why

In Python the class tree is how callers handle errors, so it should reuse the
words they already write. A stage timeout *is* a timeout, so `TimedOutError`
subclasses `TimeoutError` and the `except TimeoutError` that already surrounds
`asyncio.timeout` keeps catching it. Invalid options *are* a bad value, so
`except ValueError` works. Web handlers get one class, `RejectedError`, to map
"not admitted" to 429 or 503. Every name ends in `Error`, which is what PEP 8
and the repository's lint rule expect. Library cancellation gets its own name,
`JobCancelledError`, because both alternatives make Limitful's shutdown look
exactly like the caller's own cancellation: Option B by reusing the name,
Option C by raising the real `asyncio.CancelledError`. asyncio's `timeout` and
`TaskGroup` depend on telling those apart.

### Consequences

The README naming table lists `Cancelled` → `JobCancelledError`,
`TimedOut` → `TimedOutError(TimeoutError)`, the Python-only `RejectedError`
group, and the TypeScript-derived `GroupResolutionError`
(`group-resolution-failed`), `GroupCapacityReachedError`, and
`OverweightItemError`.

### What would change this decision

None expected; renaming exceptions after release is a breaking change.

---

## PY-009 How are exhausted attempts aggregated?

**Status:** Proposed · **Affects:** [retry-decorator.md](./retry-decorator.md)

### Context

D-017 requires an aggregated error over **all** attempts. Python 3.11 added
`ExceptionGroup` and `except*`, which `TaskGroup` made familiar.

### Options

#### Option A — `RetryExhaustedError` is an `ExceptionGroup` and a `LimitfulError`

```python
import asyncio

import httpx

import limitful
from limitful import RetryExhaustedError


@limitful.retry(attempts=3, delay=0.1, on=(httpx.ConnectError, httpx.ReadTimeout))
async def ping(http: httpx.AsyncClient) -> int:
    return (await http.get("https://status.example.com/ping")).status_code


async def main() -> None:
    async with httpx.AsyncClient() as http:
        try:
            print(await ping(http))
        except* httpx.ConnectError as group:  # matches inside the aggregate
            print("could not connect", len(group.exceptions), "times")
        except* httpx.ReadTimeout as group:
            print("timed out", len(group.exceptions), "times")


async def main_without_star() -> None:
    async with httpx.AsyncClient() as http:
        try:
            print(await ping(http))
        except RetryExhaustedError as exc:  # also a LimitfulError
            print(exc.attempts, "attempts; last:", repr(exc.last))


asyncio.run(main())
```

- Pro: every attempt's exception is kept, each with an `add_note()` naming its
  attempt number; `except*` and plain `except` both work (verified on 3.11).
- Con: `except*` is unfamiliar to some readers; `except RetryExhaustedError`
  is shown first in the docs.

#### Option B — Re-raise the last exception with earlier ones as notes

What a caller would write if exhaustion re-raised the last attempt's
exception, as stamina and `tenacity(reraise=True)` do:

```python
import asyncio

import httpx

import limitful


@limitful.retry(attempts=3, delay=0.1, on=httpx.ConnectError)
async def ping(http: httpx.AsyncClient) -> int:
    return (await http.get("https://status.example.com/ping")).status_code


async def main() -> None:
    async with httpx.AsyncClient() as http:
        try:
            print(await ping(http))
        except httpx.ConnectError as exc:  # Option B: only the last attempt's exception
            for note in getattr(exc, "__notes__", []):  # earlier attempts survive as text
                print(note)


asyncio.run(main())
```

- Pro: `except httpx.ConnectError` keeps working unchanged.
- Con: earlier exceptions survive only as text, which fails D-017.

#### Option C — A custom error with an `errors` list

```python
from collections.abc import Awaitable, Callable

from limitful import LimitfulError


class AttemptsFailedError(LimitfulError):
    """Option C: a library-specific aggregate with an `errors` list."""

    def __init__(self, errors: list[Exception]) -> None:
        super().__init__(f"{len(errors)} attempts failed")
        self.errors = errors


async def check_status(ping: Callable[[], Awaitable[int]]) -> int | None:
    try:
        return await ping()
    except AttemptsFailedError as exc:  # no except*, no .subgroup(); tracebacks show the wrapper
        for error in exc.errors:
            print("attempt failed:", repr(error))
        return None
```

- Pro: simple.
- Con: invents what `ExceptionGroup` already standardizes; tracebacks show only
  the wrapper.

### Comparison

| Criterion | A — `ExceptionGroup` | B — last + notes | C — custom list |
| --- | --- | --- | --- |
| Simple-path ergonomics | `except RetryExhaustedError` | `except ConnectError` | `except AttemptsFailedError` |
| Advanced power | `except*`, `.subgroup()`, `.last` | Text only | List |
| Type-system friction | Multiple inheritance | None | None |
| Ecosystem fit | `TaskGroup`, trio, anyio | stamina | None |
| Testability | `pytest.raises` + `.exceptions` | Same | Same |
| Invariant safety | D-017 kept | D-017 lost | D-017 kept |

### Decision

**Option A.** `RetryExhaustedError(ExceptionGroup[Exception], LimitfulError)`
with `attempts`, `last`, and a `derive()` that keeps the type through
`.subgroup()` and `except*`. The name follows TypeScript's `RetryExhaustedError`.

### Why

D-017 asks for every attempt's error, not just the last, and Python 3.11
already has the standard container for "several exceptions at once":
`ExceptionGroup`, the type `TaskGroup` raises. Making the retry error one means
tracebacks print every attempt, `except*` can pick out one kind of failure, and
tools that understand task groups understand it too. Because it is also a
`LimitfulError`, a plain `except RetryExhaustedError` (or `except
LimitfulError`) still works for readers who never use `except*`. Option B
keeps only text for the earlier attempts, and Option C reinvents the standard
type without its tooling.

### Consequences

A non-retryable failure (rejected by `on=` or `classify`) propagates unchanged
after any earlier attempts; whether it joins the aggregate is
`Undecided` in the spec ([retry open items](../../utilities/retry-decorator.md#open-items)),
so Python v1 raises it unchanged and records earlier attempts as notes.

### What would change this decision

The spec deciding that declined failures must be aggregated too, which would
make Python raise the group in that case as well.

---

## PY-010 What is the retry surface, and how does it compose?

> **Decided by [D-249](../../decisions.md#d-249-retry-with-no-arguments-uses-a-fixed-default-delay)
> and [D-250](../../decisions.md#d-250-what-retry-treats-as-an-ordinary-failure)
> (2026-12-23).** What holds now: every argument is optional, and
> `limitful.retry()` makes 3 attempts in total with a fixed 0.1 s delay and no
> jitter. Passing both `delay=` and `backoff=` is a `ValueError`. With no
> `on=` or `classify=`, any `Exception` the function raises is retried, except
> that `RejectedError`, `TimedOutError`, and a nested `RetryExhaustedError` are
> retried only when `classify` opts them in. `asyncio.CancelledError`,
> `JobCancelledError`, `ControllerClosedError`, `InvalidJobOptionsError`, and
> anything that is not an `Exception` are never retried. This replaces every
> statement below that `attempts` or a delay is required.

**Status:** Proposed; amended by D-249 and D-250 · **Affects:** [retry-decorator.md](./retry-decorator.md), [integrations.md](./integrations.md#stamina-and-tenacity)

### Context

The naming contract leaves the retry name to each language. TypeScript ships
`withRetry(fn, options)`. Python already has two dominant retry libraries
(stamina and tenacity), both decorator-first. Limitful's retry must still keep
D-010 (`attempts` counts the first call), D-011 (retry every ordinary failure
by default), D-012 (cancellation is terminal), D-017 (aggregate), and the
shared classification vocabulary (D-141).

### Options

#### Option A — `limitful.retry(...)` returns a frozen `RetryPolicy` that decorates

```python
import asyncio

import httpx

import limitful
from limitful import OutcomeClass, RateController, RetryContext, exponential_backoff

RETRYABLE_STATUSES = frozenset({408, 429, 500, 502, 503, 504})


def http_outcome(error: Exception, context: RetryContext) -> OutcomeClass:
    if isinstance(error, httpx.HTTPStatusError):
        status = error.response.status_code
        if status == 429:
            return "throttled"
        if status in RETRYABLE_STATUSES:
            return "transient-failure"
        return "caller-error"  # 400, 404, 422, ...: the same request fails the same way
    return "transient-failure"  # only httpx.TransportError reaches here, because of `on`


TRANSIENT = limitful.retry(
    attempts=4,
    backoff=exponential_backoff(base=0.2, maximum=5.0),
    on=(httpx.TransportError, httpx.HTTPStatusError),  # never retry programming errors
    classify=http_outcome,
)


async def fetch_quote(http: httpx.AsyncClient, symbol: str) -> float:
    response = await http.get(f"https://quotes.example.com/{symbol}")
    response.raise_for_status()
    return float(response.json()["price"])


async def main() -> None:
    async with httpx.AsyncClient() as http, RateController(8, max_queued=100) as quotes:
        fetch = TRANSIENT(quotes.wrap(fetch_quote))  # retry outside the limit
        async with asyncio.timeout(10.0):  # the caller's budget across attempts and backoff
            print(await fetch(http, "ACME"))
            print(await TRANSIENT.run(quotes.wrap(fetch_quote), http, "INIT"))


asyncio.run(main())
```

- Pro: one value works as a decorator, a wrapper, and a one-shot runner; it is
  reusable across functions like a stamina or tenacity policy.
- Pro: frozen, so `dataclasses.replace(TRANSIENT, attempts=2)` derives variants.

#### Option B — `with_retry(fn, **options)` as in TypeScript

```python
import asyncio
from collections.abc import Awaitable, Callable, Coroutine
from typing import Any, ParamSpec, TypeVar

import httpx

from limitful import RateController

P = ParamSpec("P")
T = TypeVar("T")


def with_retry(
    fn: Callable[P, Awaitable[T]], /, *, attempts: int, delay: float | None = None
) -> Callable[P, Coroutine[Any, Any, T]]:
    """Option B's shape: a higher-order function, no reusable policy value."""
    raise NotImplementedError


async def fetch_quote(http: httpx.AsyncClient, symbol: str) -> float:
    response = await http.get(f"https://quotes.example.com/{symbol}")
    response.raise_for_status()
    return float(response.json()["price"])


async def fetch_fx_rate(http: httpx.AsyncClient, pair: str) -> float:
    response = await http.get(f"https://fx.example.com/{pair}")
    response.raise_for_status()
    return float(response.json()["rate"])


async def main() -> None:
    async with httpx.AsyncClient() as http, RateController(8, max_queued=100) as market:
        quote = with_retry(market.wrap(fetch_quote), attempts=4, delay=0.2)
        fx_rate = with_retry(market.wrap(fetch_fx_rate), attempts=4, delay=0.2)  # repeated
        print(await quote(http, "ACME"), await fx_rate(http, "EURUSD"))


asyncio.run(main())
```

- Pro: the TypeScript name.
- Con: `@with_retry(...)` cannot be a decorator without a second overload, and
  the policy cannot be shared without repeating its options.

#### Option C — No Limitful retry; document stamina or tenacity only

```python
import asyncio

import httpx
import stamina

from limitful import RateController


async def main() -> None:
    async with httpx.AsyncClient() as http, RateController(8, max_queued=100) as status:

        @stamina.retry(on=httpx.TransportError, attempts=3)  # above the wrap, as with Option A
        @status.wrap
        async def fetch_status() -> int:
            return (await http.get("https://status.example.com/")).status_code

        print(await fetch_status())


asyncio.run(main())
```

- Pro: no new surface; both libraries are excellent.
- Con: neither aggregates every attempt (D-017), neither has the deferred path
  (D-014) or the shared classification vocabulary (D-141), and stamina's test
  switch is process-global instead of an injected clock (D-103).

### Comparison

| Criterion | A — `retry()` policy | B — `with_retry` | C — ecosystem only |
| --- | --- | --- | --- |
| Simple-path ergonomics | `@retry(attempts=3, delay=0.2)` | Wrapper call | `@stamina.retry(on=..., attempts=3)` |
| Advanced power | `classify`, `backoff`, `on_event`, clock, random | Same | Library-specific |
| Type-system friction | `ParamSpec`, none | Same | Same |
| Ecosystem fit | Same shape as stamina | TS accent | Native |
| Testability | `clock=ManualClock()` | Same | Global switches |
| Invariant safety | D-010/011/012/017 by construction | Same | D-017 and D-014 missing |

### Decision

**Option A**, with **Option C documented as first-class interop**: a function
returned by `controller.wrap` is a plain async function, so stamina and
tenacity decorate it like any other. Retry is stacked **above** `wrap`.
`RetryPolicy` takes `attempts` (required while the portable default is
`Undecided`), **exactly one of `delay` or `backoff`** (required for the same
reason: the default delay, S-002, is `Undecided`; neither or both raises
`ValueError` at construction, as Rust's `ConfigError::Missing` and Go's
`ErrInvalidConfig` do), `on` (exception types eligible for retry, default
`Exception`, which is D-011's "every ordinary failure"), `classify` (D-141
vocabulary), `on_event`, `random`, and `clock`. The missing delay default is
listed in [Owner decisions](#owner-decisions).

*Amended by D-249 and D-250:* `attempts` defaults to 3 and the delay to a
fixed 0.1 s, so neither is required, and the default classification is the one
at the top of this record.

### Why

Python developers already know retries as decorators: `@stamina.retry(...)`
and `@tenacity.retry(...)` sit on top of an async function, and the same policy
is reused across many functions. Option A has exactly that shape, so it needs
no new habits. What it adds is what those libraries lack and Limitful needs:
every attempt's error in one `ExceptionGroup` (D-017), the shared outcome
vocabulary (`classify`, D-141), an injectable clock for tests, and the
cancellation rule below. Option B would make every function repeat its retry
options, and Option C would lose the aggregate and the deferred path. Option C
still works, so the docs show it as interop rather than forbid it.

### Consequences

- Cancellation is checked **before** `on`, `classify`, hooks, and backoff, and
  is never retried (INV-5): the caller's `asyncio.CancelledError` (a
  `BaseException`, so it could not match `on=` anyway) and Limitful's own
  `JobCancelledError` and `ControllerClosedError`, which are ordinary
  `Exception`s and would otherwise match the default `on=Exception`. The same
  rule holds for `DeferredRetryQueue` jobs. A test pins it: a broad `on=` and
  an always-transient `classify` are never consulted, and exactly one attempt
  runs ([retry-decorator.md](./retry-decorator.md#testing)).
- *Superseded by D-249: it builds, with the 0.1 s delay.* `retry(attempts=3)`
  without a delay does not build. Accepting it would force
  the implementation to invent the `Undecided` delay: 0 s is a hot loop against
  the dependency that just failed, and any other number is a hidden policy.
- A controller around a retrying function (`controller.wrap(policy(fn))`,
  `run`, `map`, or an accumulator's `controller=` with a `policy(...)` batch)
  is accepted, as the neutral composition guidance says: composition order is
  the caller's decision. It is documented as the usually-wrong order (one slot
  held across every attempt and backoff) with its one legitimate use, a slot
  that stands for the whole logical operation. D-261 decided that no binding
  refuses it ([PY-027](#py-027-should-a-controller-refuse-a-retrying-function)).
- Retry scheduling priority (D-016) has no Python attachment in v1: a wrapped
  function takes no per-call options, and whether the three modes collapse into
  `JobOptions.priority` is an open item
  ([controller-contract open items](../../subsystems/controller-contract.md#open-items)).
  The option is `Undecided`, not silently ignored.

### What would change this decision

The contract open item on retry priority being resolved, which would add a
`priority` option that applies when the policy wraps a controller's `run`.

---

## PY-011 How is the deferred retry path exposed?

**Status:** Proposed · **Affects:** [retry-decorator.md](./retry-decorator.md#deferred-retries)

### Context

D-014's deferred path hands failed work to a delayed queue and reports the
ultimate outcome through an event, never silence. Webhook delivery is the
typical case: the request handler must answer now, and delivery may take hours
of retries.

### Options

#### Option A — A `DeferredRetryQueue` resource

```python
import asyncio

import httpx

import limitful
from limitful import DeferredRetryQueue, Err, Ok, RetryFinished


async def deliver_webhook(http: httpx.AsyncClient, url: str, body: bytes) -> None:
    (await http.post(url, content=body)).raise_for_status()


DEAD_LETTERS: list[tuple[str, str]] = []  # stand-in for a durable dead-letter table


def audit(event: object) -> None:
    match event:
        case RetryFinished(job_id=job_id, outcome=Ok()):
            print("delivered", job_id)
        case RetryFinished(job_id=job_id, outcome=Err(error=error)):
            DEAD_LETTERS.append((job_id, repr(error)))
        case _:
            pass


async def main() -> None:
    policy = limitful.retry(attempts=8, delay=30.0, on=httpx.HTTPError)
    async with (
        httpx.AsyncClient() as http,
        DeferredRetryQueue(deliver_webhook, policy=policy, max_queued=10_000) as webhooks,
    ):
        with webhooks.subscribe(audit):  # subscribed until the queue has drained
            try:
                job_id = await webhooks.submit(http, "https://hooks.example.com/orders", b"{}")
                print("accepted", job_id)
            finally:
                await webhooks.aclose()  # drain while still subscribed; the client is still open


asyncio.run(main())
```

- Pro: bounded (`max_queued`), owns its timers, closes with `async with`, and
  reports every terminal outcome through exactly one `RetryFinished`.

#### Option B — A `deferred=True` flag on `retry`

```python
from collections.abc import Awaitable, Callable
from typing import Protocol

import httpx


class DeferredDecorator(Protocol):
    def __call__(
        self, fn: Callable[[httpx.AsyncClient, str, bytes], Awaitable[None]], /
    ) -> Callable[[httpx.AsyncClient, str, bytes], None]: ...


def retry(*, attempts: int, delay: float, deferred: bool) -> DeferredDecorator:
    """Option B's signature: `deferred=True` makes every call fire-and-forget."""
    raise NotImplementedError


@retry(attempts=8, delay=30.0, deferred=True)
async def deliver_webhook(http: httpx.AsyncClient, url: str, body: bytes) -> None:
    (await http.post(url, content=body)).raise_for_status()


async def on_order_paid(http: httpx.AsyncClient, order_id: str) -> None:
    deliver_webhook(http, "https://hooks.example.com/orders", order_id.encode())
    # Returns at once. Where is the queue bound, who drains it at shutdown, and
    # where does a delivery that failed for good get reported?
```

- Pro: one concept.
- Con: a background queue hidden behind a flag has no bound, no lifecycle, and
  no place to subscribe; the decorated function's return type silently changes.

#### Option C — The user spawns background tasks

```python
import asyncio

import httpx

import limitful


async def deliver_webhook(http: httpx.AsyncClient, url: str, body: bytes) -> None:
    (await http.post(url, content=body)).raise_for_status()


async def main() -> None:
    policy = limitful.retry(attempts=8, delay=30.0, on=httpx.HTTPError)
    async with httpx.AsyncClient() as http, asyncio.TaskGroup() as deliveries:
        for order_id in ("o-1", "o-2"):  # one task per webhook, however many arrive
            deliveries.create_task(
                policy.run(
                    deliver_webhook, http, "https://hooks.example.com/orders", order_id.encode()
                )
            )


asyncio.run(main())
```

- Pro: no new type.
- Con: unbounded, blocks the `TaskGroup` until every retry ends, and the
  ultimate failure surfaces only as the group's exception, which also cancels
  every other delivery.

### Comparison

| Criterion | A — resource | B — flag | C — user tasks |
| --- | --- | --- | --- |
| Simple-path ergonomics | `await queue.submit(...)` | Plain call | `create_task` |
| Advanced power | Snapshot, events, drain | None | Whatever the user builds |
| Type-system friction | `Generic[*Ts]` | Return type changes | None |
| Ecosystem fit | Like `asyncio.Queue` | None | Native |
| Testability | Injected clock | Hidden timers | Clock via policy |
| Invariant safety | Bounded, announced | Unbounded | Unbounded |

### Decision

**Option A**, named `DeferredRetryQueue` as in TypeScript. `submit` returns the
accepted job id before any attempt can finish; ownership is the only thing it
reports. `max_queued` bounds accepted, unfinished jobs; it defaults to 1024
([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child);
this record first made it required while the default was `Undecided`). It is
in-memory and non-durable (INV-14).

### Why

"Fire and forget" still needs someone to own the work after the caller has
moved on: something must bound how many deliveries are waiting, wait for them
at shutdown, and report each final success or failure exactly once. In Python
that owner is an object with a lifetime, used with `async with`, like
`asyncio.Queue` or an HTTP client. Option B hides that owner behind a flag, so
there is nothing to bound, drain, or subscribe to. Option C leaves the user to
rebuild all of it, and a plain `TaskGroup` cancels every other delivery when
one finally fails.

### Consequences

The boundary between the delayed queue and terminal dead-letter storage stays
`Undecided` ([retry open items](../../utilities/retry-decorator.md#open-items));
until it is decided, `RetryFinished` with `Err` is where the application takes
over.

### What would change this decision

The spec defining dead-letter storage, which may add a second terminal event.

---

## PY-012 How do cancellation and deadlines map to asyncio?

> **Amended by D-248:** task cancellation stays the caller's cancellation, and
> it now reaches a running job, whose task is cancelled, as well as a queued
> one, which is removed.

**Status:** Proposed; amended by D-248 · **Affects:** [controller.md](./controller.md#cancellation-and-deadlines), every utility page

### Context

`JobOptions` names "the language's cancellation primitive". In asyncio that
primitive is task cancellation; there is no token object. Python callers also
already express deadlines with `asyncio.timeout(...)`.

### Options

#### Option A — Task cancellation is the primitive; no `cancellation` field

```python
import asyncio

import httpx

from limitful import RateController, TimedOutError


async def render_pdf(http: httpx.AsyncClient, order_id: str) -> bytes:
    response = await http.post(f"https://render.example.com/orders/{order_id}.pdf")
    response.raise_for_status()
    return response.content


async def handle_request(controller: RateController, http: httpx.AsyncClient) -> bytes | None:
    try:
        async with asyncio.timeout(3.0):  # the caller's own end-to-end budget
            return await controller.run(
                render_pdf,
                http,
                "ord-81",
                deadline=0.5,  # must *start* within 0.5 s or be rejected/removed
            )
    except TimedOutError as exc:  # a Limitful stage timeout, with its stage
        print("Limitful gave up during", exc.stage)
    except TimeoutError:  # the caller's own asyncio.timeout
        print("the request budget ran out")
    return None
```

- Pro: nothing new to learn; `TaskGroup`, `asyncio.timeout`, and a server that
  cancels a handler task all cancel through the same mechanism. (A client
  disconnect is not a cancellation by itself; frameworks must turn it into
  one, see [integrations.md](./integrations.md#client-disconnects).)
- Pro: `TimedOutError` subclasses `TimeoutError`, so a caller who does not care
  which one fired writes one `except TimeoutError`.

#### Option B — An explicit token in `JobOptions`

```python
import asyncio
from collections.abc import Awaitable, Callable
from typing import Protocol, TypeVar

T = TypeVar("T")


class TokenController(Protocol):
    async def run(
        self, fn: Callable[[], Awaitable[T]], /, *, cancellation: asyncio.Event | None = None
    ) -> T: ...


async def render_pdf(order_id: str) -> bytes:
    return f"%PDF {order_id}".encode()


async def handle_request(controller: TokenController, shutdown: asyncio.Event) -> bytes:
    # Two ways to cancel the same call: the token, and the timeout around it.
    async with asyncio.timeout(3.0):
        return await controller.run(lambda: render_pdf("ord-81"), cancellation=shutdown)
```

- Pro: mirrors C#'s `CancellationToken`.
- Con: two cancellation systems; an `asyncio.timeout` around the call would
  still cancel, so the token adds nothing but ambiguity.

### Comparison

| Criterion | A — task cancellation | B — token field |
| --- | --- | --- |
| Simple-path ergonomics | Nothing to pass | A token to create |
| Advanced power | `timeout`, `TaskGroup`, `deadline`, stage timeouts | Same plus a token |
| Type-system friction | None | None |
| Ecosystem fit | asyncio, anyio, Starlette | C# accent |
| Testability | `task.cancel()` | `event.set()` |
| Invariant safety | INV-5, INV-7 via `CancelledError` | Two paths to keep consistent |

### Decision

**Option A.** `JobOptions` has no cancellation key. Cancelling the awaiting task
is the caller's cancellation (D-248 applies, in place of D-182; see
[PY-001](#py-001-where-does-a-submitted-job-run-and-what-does-caller-cancellation-stop)).
Fire-and-forget is "spawn the call in your own `TaskGroup`": the same scheduling
path, the handle simply not awaited by anyone else.

### Why

In asyncio, "cancel" already has one meaning: cancel the task that is waiting.
`asyncio.timeout`, `TaskGroup`, and servers all cancel that way, so a token
argument would be a second, competing mechanism that an `asyncio.timeout`
around the call would bypass anyway. Keeping `deadline=` (latest start) and the
three stage timeouts distinct from the caller's own `asyncio.timeout` lets each
answer a different question: how long will I wait in total, how late may this
start, and how long may each stage take.

### Consequences

Three time limits stay distinct and are all shown on
[controller.md](./controller.md#cancellation-and-deadlines): the caller's
`asyncio.timeout` (whole call), `deadline` (latest start), and the three stage
timeouts (pre-admission, queue-wait, execution).

### What would change this decision

A move to anyio, whose cancel scopes would be the primitive instead (same shape).

---

## PY-013 How are lifecycle and shutdown expressed?

> **Amended by [D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped):**
> `RateController`, `ThroughputController`, `GroupedRateController`, and
> `DynamicGroupController` take `graceful_shutdown_period`, counted from the
> first `aclose`. A drain without one waits without limit; when a set period
> ends, queued jobs fail and running jobs are cancelled. Cancel-pending fails
> queued jobs at once and gives running jobs the period, or cancels them at
> once when there is none. Callers of cancelled jobs hear at once, while
> `aclose` returns only when every job has really ended.
> A `slot()` block cannot be cancelled by the controller, so shutdown waits
> for it. Accumulators, `DeferredRetryQueue`, and `Probe` have no such option.

**Status:** Proposed (amended after D-241: a later cancel-pending escalates a drain; after D-248: running work is cancelled after a grace period) · **Affects:** every utility page

### Context

The contract verb is `close` with `Drain` and `CancelPending` modes, idempotent.
Python spells resource lifetimes with `async with`, and async closing with
`aclose()` (async generators, httpx, redis-py).

### Options

#### Option A — `async with` drains; `await aclose(mode=...)` is explicit

```python
import asyncio

from limitful import RateController


async def resize(image_id: str) -> None:
    await asyncio.sleep(0)


async def main() -> None:
    async with RateController(4, max_queued=1_000) as images:  # __aexit__ drains
        await images.run(resize, "img-1")

    images = RateController(4, max_queued=1_000)
    await images.run(resize, "img-2")
    try:
        async with asyncio.timeout(30):  # bound the wait, not the work
            await images.aclose(mode="cancel-pending")
    except TimeoutError:
        print("still running after 30 s; the controller is closed anyway")


asyncio.run(main())
```

- Pro: `async with` makes cleanup structural; `aclose` is the name Python
  readers already know.
- Con: the contract verb `close` becomes `aclose`, a recorded deviation.

#### Option B — An awaitable `close(mode=...)`

```python
from typing import Literal, Protocol


class CloseController(Protocol):
    async def close(self, *, mode: Literal["drain", "cancel-pending"] = "drain") -> None: ...


async def stop_image_workers(images: CloseController) -> None:
    # Correct as written; dropping the `await` would silently skip shutdown,
    # because files, sockets, and asyncio.Server all have a synchronous close().
    await images.close(mode="cancel-pending")
```

- Pro: the contract name.
- Con: `close()` is synchronous on files, sockets, and `asyncio.Server`, so an
  awaitable `close()` is easy to call without `await`.

#### Option C — `close()` then `await wait_closed()`, like `asyncio.Server`

```python
from typing import Protocol


class ServerStyleController(Protocol):
    def close(self) -> None: ...
    async def wait_closed(self) -> None: ...


async def stop_image_workers(images: ServerStyleController) -> None:
    images.close()  # begins shutdown, but where would mode="cancel-pending" go?
    await images.wait_closed()
```

- Pro: stdlib precedent.
- Con: two calls, and the mode needs a third place to live.

### Comparison

| Criterion | A — `async with` + `aclose` | B — async `close` | C — `close` + `wait_closed` |
| --- | --- | --- | --- |
| Simple-path ergonomics | `async with` | One call | Two calls |
| Advanced power | Mode, idempotent | Same | Mode awkward |
| Type-system friction | None | Unawaited-coroutine risk | None |
| Ecosystem fit | httpx, redis-py, async generators | Unusual | `asyncio.Server` |
| Testability | Same | Same | Same |
| Invariant safety | INV-10 at once | Same | Same |

### Decision

**Option A.** Every stateful utility is an async context manager whose exit
drains; repeating `aclose(mode="drain" | "cancel-pending")` with the same mode
is harmless, and a repeated call awaits the same shutdown. A drain may
escalate, never relax: an `aclose(mode="cancel-pending")` made while a drain is
in progress does what cancel-pending does, exactly as if it had been chosen
first, and an `aclose()` (drain) after cancel-pending changes nothing
([D-241](../../decisions.md#d-241-a-drain-may-escalate-to-cancel-pending-never-the-reverse)).
Controllers and accumulators **may** be used without `async with`, because
they start no background work before first use.
`Probe`, `ProbeScheduler`, `DeferredRetryQueue`, and the Redis healthcheck
**must** be entered (or closed explicitly) because background work is their
purpose. What each mode does differs per resource, as the neutral spec says
(accumulator cancel-pending cancels running batches, D-187; closing a probe
cancels its in-flight read); the
[shutdown matrix](./controller.md#shutdown-by-resource) lists every case.

### Why

Python already has a word for "this object owns something that must be
cleaned up asynchronously": `async with`, and `aclose()` when you need to do it
by hand (httpx clients, redis-py clients, and async generators all use it).
Leaving the block drains, the safe default, and `aclose(mode="cancel-pending")`
is the explicit, less safe alternative. The contract verb `close` becomes
`aclose` because a coroutine named `close()` is easy to call without `await`,
which would silently skip shutdown.

### Consequences

- *Amended by D-248: cancelling `aclose()` still stops only the wait, but the
  shutdown goes on and cancels running jobs as above. The rest of this bullet
  describes the earlier rule.* Cancelling `aclose()` (for example with
  `asyncio.timeout`) stops *waiting*;
  the controller stays closed and running jobs are not cancelled. Whether a
  shutdown timeout should go further and cancel *running* work (C#
  [D-227](../../decisions.md#d-227-c-shutdown-waits-for-running-work-only-up-to-a-timeout))
  is `Undecided` across languages, so Python v1 never does that. It is a
  different question from escalating a drain to cancel-pending, which D-241
  decided (below) and which never touches a running controller job.
- What happens to callers already waiting to enter a full queue (`Wait`
  overflow) when shutdown begins is `Undecided` across languages
  ([queue-and-admission open items](../../subsystems/queue-and-admission.md#open-items));
  Python documents it as such and tests must not rely on either disposition.
- A repeated `aclose()` awaits the shutdown already in progress. A later
  `aclose(mode="cancel-pending")` during a drain escalates it: on a controller,
  every job still queued raises `JobCancelledError(stage="queued")` and is
  announced as cancelled by shutdown, while running jobs get the rest of the
  period, or are cancelled at once without one (LC-010, as D-248 changes it). On
  other resources it has the cancel-pending effect in the
  [shutdown matrix](./controller.md#shutdown-by-resource). A drain after
  cancel-pending changes nothing: cancelled jobs are never restored (LC-011).
  Repeating the same mode is harmless. Escalation uses the existing call; there
  is no new argument ([D-241](../../decisions.md#d-241-a-drain-may-escalate-to-cancel-pending-never-the-reverse)).
  *Amended after D-241:* this bullet first said the first call's mode stands
  and a later call neither relaxes nor escalates it, because the neutral
  contract then defined close as idempotent and nothing more.
- INV-10's "fail with cancellation" is the `controller-closed` category:
  `ControllerClosedError`, a `RejectedError`, never `asyncio.CancelledError`
  ([PY-008](#py-008-how-are-exceptions-named-and-how-do-they-relate-to-builtins)).

### What would change this decision

A cross-language decision that shutdown may stop waiting for running work, or
cancel it, after a deadline (C# D-227; still open), which could add a deadline
argument to `aclose`. *D-248 has since decided cancellation after a period, as
a constructor option rather than an `aclose` argument; shutdown still waits for
the work to end.* *Amended after D-241:* this section first expected an
`escalate_after=` argument for any escalation; escalating a drain to
cancel-pending needed no new argument, so that name is not part of the API.

---

## PY-014 Which async runtime, and which Python version?

**Status:** Proposed · **Affects:** [README.md](./README.md#runtime-model), [sync.md](./sync.md)

### Context

asyncio is the standard runtime; anyio adds Trio support and level-triggered
cancel scopes but is a dependency and forbids free-floating tasks. The scaffold
declares `requires-python = ">=3.11"`.

### Options

#### Option A — asyncio-native, zero dependencies, Python 3.11+

```python
import asyncio

from limitful import RateController


async def main() -> None:
    async with RateController(8, max_queued=100) as controller:
        print(await controller.run(asyncio.sleep, 0.1, "slept"))


asyncio.run(main())
```

- Pro: no dependency; works under FastAPI and Starlette (anyio on asyncio)
  because both use asyncio's `CancelledError`.
- Con: no Trio.

#### Option B — Built on anyio

```python
import anyio


async def main() -> None:
    limiter = anyio.CapacityLimiter(8)
    async with limiter:
        await anyio.sleep(0.1)


anyio.run(main)
```

- Pro: Trio support, `current_effective_deadline()` for deadline-aware admission.
- Con: a required dependency pinned below 5.x; no free-floating tasks, which
  conflicts with [PY-001](#py-001-where-does-a-submitted-job-run-and-what-does-caller-cancellation-stop).

#### Option C — Floor 3.12 to use PEP 695 generics in the API and docs

<!-- dx: fragment -->
```python
async def run_twice[T](fn: "Callable[[], Awaitable[T]]") -> list[T]:  # 3.12 syntax
    return [await fn(), await fn()]
```

- Pro: shorter generic signatures, and PEP 692 `**kwargs: Unpack[...]` in the
  language version that specifies it.
- Con: drops 3.11, which is supported until 2027-10.

### Comparison

| Criterion | A — asyncio, 3.11 | B — anyio | C — 3.12 floor |
| --- | --- | --- | --- |
| Simple-path ergonomics | Same | Same | Same |
| Advanced power | asyncio only | Trio, deadlines | Nicer signatures |
| Type-system friction | PEP 692 `Unpack` on 3.11 (checker-supported) | Same | Less |
| Ecosystem fit | stdlib | httpx, Starlette | Same as A |
| Testability | `ManualClock`, looptime | anyio pytest plugin | Same as A |
| Invariant safety | Same | Same | Same |

### Decision

**Option A.** asyncio-native, no runtime dependency, `requires-python >= 3.11`.
Each controller binds to the event loop that first uses it and raises a clear
`RuntimeError` from any other loop. Instances are not thread-safe; calls from
other threads go through `limitful.sync.LoopThread` ([sync.md](./sync.md)). Trio is
not supported in v1, and Limitful fails fast with a clear message when no
asyncio loop is running.

### Why

- **asyncio is where Python async code runs.** FastAPI, Starlette, httpx,
  aiohttp, and redis-py all run on it, and anyio-based code runs on it too.
- **Zero runtime dependencies** keeps the core as small as the TypeScript
  core ("language facilities only") and avoids version conflicts in
  applications that pin anyio or typing-extensions differently.
- **3.11 is the oldest version with everything the API needs**:
  `TaskGroup`, `asyncio.timeout`, `ExceptionGroup`/`except*`, `Self`,
  `TypeVarTuple`, and `Unpack`. Requiring 3.12 would cut off users for
  syntax sugar only (PEP 695 generics).

### Consequences

No runtime dependency at all: `Self`, `TypeVarTuple`, and `Unpack` are in
`typing` on 3.11. (`**kwargs: Unpack[TypedDict]` is PEP 692, specified for 3.12;
pyright and mypy accept it when checking 3.11 code.)

### What would change this decision

Trio users asking for support, or 3.11 reaching end of life (2027-10), which
would let the floor rise to 3.12.

---

## PY-015 What does sync code do on day one?

> **Amended by D-248:** a sync timeout is a caller cancel, so it cancels a
> running job too. "Cancel only the wait" and "the same D-182 rule" below
> describe the earlier rule; the bridge itself is unchanged.

**Status:** Proposed (amended in DX round 2: the bridge now ships; D-248) · **Affects:** [sync.md](./sync.md), [README.md](./README.md)

### Context

Django, Flask, Celery, and scripts are a large part of Python, and most of them
are synchronous. A stateful scheduler is a different product in a threaded
world (threads, `threading.Condition`, free-threading). Round 1 picked an
async-only core plus a bridge **recipe** (Option D below); the round-2 review
showed that the recipe cost every sync user 60 to 75 lines per framework,
including Gunicorn `--preload` and shutdown-order traps, so the bridge itself
now ships (Option A).

### Options

#### Option A — Async-only core that ships the bridge: `limitful.sync.LoopThread`

```python
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass

import httpx
from flask import Flask, jsonify
from flask.typing import ResponseReturnValue

from limitful import RateController, RejectedError
from limitful.sync import LoopThread


@dataclass(frozen=True, slots=True)
class Fx:
    http: httpx.AsyncClient
    rates: RateController


@asynccontextmanager
async def fx_lifespan() -> AsyncGenerator[Fx]:
    async with (
        httpx.AsyncClient(base_url="https://fx.example.com") as http,
        RateController(8, max_queued=200, name="fx") as rates,  # drains before http closes
    ):
        yield Fx(http, rates)


async def fetch_rate(http: httpx.AsyncClient, currency: str) -> float:
    response = await http.get(f"/rates/{currency}")
    response.raise_for_status()
    return float(response.json()["rate"])


def create_app() -> Flask:
    app = Flask(__name__)
    bridge = LoopThread(fx_lifespan)  # starts nothing; each worker starts it on first use

    @app.get("/rates/<currency>")
    def rate(currency: str) -> ResponseReturnValue:
        fx = bridge.resources
        try:
            value = bridge.call(fx.rates.run, fetch_rate, fx.http, currency)  # blocks this thread
        except RejectedError:
            return jsonify(error="busy"), 503
        return jsonify(currency=currency, rate=value)

    return app
```

- Pro: every sync thread shares one real limit, with no second scheduler.
- Pro: the hard parts are written once, in the library: lazy start (safe at
  import and under Gunicorn `--preload`), a fresh loop after a fork, shutdown
  in the lifespan's own `async with` order, sync timeouts that cancel only the
  wait.
- Con: one background thread running an event loop per process, and one more
  public class to keep.

#### Option B — A threaded twin (`limitful.sync.RateController`)

```python
from collections.abc import Callable
from functools import partial
from typing import Protocol, TypeVar

T = TypeVar("T")


class SyncRateController(Protocol):
    """Option B: the same contract implemented with threads and Condition."""

    def run(self, fn: Callable[[], T], /) -> T: ...
    def close(self) -> None: ...


def resize(image_id: str) -> str:
    return f"thumbnails/{image_id}.webp"


def resize_uploads(images: SyncRateController, image_ids: list[str]) -> list[str]:
    # A Flask view or Celery task calls it directly, with no event loop.
    return [images.run(partial(resize, image_id)) for image_id in image_ids]
```

- Pro: no event loop in sight for sync users.
- Con: a second scheduler with its own races and test suite, and it still
  would not share a budget with async code in the same process.

#### Option C — `asyncio.run()` around each call

```python
import asyncio

from limitful import RateController


async def resize(image_id: str) -> None:
    await asyncio.sleep(0)


def resize_sync(image_id: str) -> None:
    async def once() -> None:
        async with RateController(4, max_queued=10) as controller:  # a new limit every call
            await controller.run(resize, image_id)

    asyncio.run(once())


resize_sync("img-1")
```

- Pro: one line for scripts.
- Con: each call gets its own loop and its own controller, so nothing is
  limited across calls; fails inside a running loop.

#### Option D — Async-only core; the bridge is a documented recipe (round 1)

```python
from collections.abc import Generator
from contextlib import contextmanager

import httpx
from anyio.from_thread import BlockingPortal, start_blocking_portal

from limitful import RateController


async def fetch_rate(http: httpx.AsyncClient, currency: str) -> float:
    response = await http.get(f"https://fx.example.com/rates/{currency}")
    response.raise_for_status()
    return float(response.json()["rate"])


@contextmanager
def rates_service() -> Generator[tuple[BlockingPortal, RateController, httpx.AsyncClient]]:
    with start_blocking_portal(backend="asyncio") as portal:
        controller = portal.call(lambda: RateController(4, max_queued=100))
        http = portal.call(httpx.AsyncClient)
        try:
            yield portal, controller, http
        finally:
            portal.call(controller.aclose)  # drain first: running jobs may still use the client
            portal.call(http.aclose)


with rates_service() as (portal, controller, http):  # e.g. created once per Flask/Django process
    eur = portal.call(controller.run, fetch_rate, http, "EUR")  # blocks this thread only
    print(eur)
```

- Pro: nothing extra in the library; anyio users already have a portal.
- Con: every application re-writes lazy start, fork handling, and drain order,
  and gets one of them wrong (round 1 of the review found a portal started at
  import, which Gunicorn `--preload` breaks).

### Comparison

| Criterion | A — shipped bridge | B — threaded twin | C — `asyncio.run` per call | D — bridge recipe |
| --- | --- | --- | --- | --- |
| Simple-path ergonomics | A lifespan and `bridge.call(...)` | Native sync | One line, wrong | 60 to 75 lines per framework |
| Advanced power | Full async surface | Duplicated | None | Full async surface |
| Type-system friction | None (`TypeVarTuple` like `run`) | None | None | None |
| Ecosystem fit | Like anyio's portal, plus lifespans | httpx-style twins | Scripts only | anyio portal, `run_coroutine_threadsafe` |
| Testability | Same tests; `submit` plus `ManualClock` from sync code | Second suite | — | Same tests, no sync example |
| Invariant safety | One shared ceiling; drain order owned by the lifespan | Same ceiling | No shared ceiling | One ceiling; drain order left to each app |

### Decision

**Option A.** The core stays async-only, and `limitful.sync.LoopThread` ships
with it: `LoopThread(lifespan, /, *, name=...)` starts nothing; `resources`,
`call(fn, /, *args, timeout=None)`, and `submit(fn, /, *args)` start one daemon
loop thread per process on first use and enter the lifespan there (a forked
child starts its own); `close()` exits the lifespan on the loop, stops it, and
joins the thread, idempotently. [sync.md](./sync.md) shows a script, Flask,
Django, Celery, an anyio-portal alternative, and a sync test. Option C is shown
only as the thing not to do.

### Why

A sync user's day one should not be a page of threading code. The bridge is
small, but it is easy to get wrong in exactly the ways that hurt in
production: starting the loop at import breaks Gunicorn `--preload`, closing
the HTTP client before the controller drains breaks running jobs, and a sync
timeout must cancel only the wait, not a started payment. Writing that once in
the library makes the Flask recipe "describe your resources, then
`bridge.call(...)`". A threaded twin (Option B) is still rejected: it would be
a second scheduler with its own locks and bugs, and it would not share a budget
with async code in the same process. The bridge keeps exactly the async
behavior (same queue, same errors, same D-182 rule), because it *is* the async
code.

### Consequences

- `limitful.sync` contains only `LoopThread`. A threaded twin of the
  controllers is not part of v1; the bridge is.
- `LoopThread` registers no `atexit` hook or signal handler (no hidden
  behavior): applications close it from a worker-exit hook, Celery's
  `worker_process_shutdown`, or `with`.
- `call` from code already running on the bridge's loop raises `RuntimeError`
  instead of deadlocking; async code awaits controllers directly.
- After `close()`, `call` and `resources` raise `ControllerClosedError`.
- Limitful never calls `asyncio.run()` itself.

### What would change this decision

Repeated demand from sync-only users for a loop-free API, or free-threaded
Python becoming the default build, which would justify Option B as a separate
design.

---

## PY-016 How are events delivered?

**Status:** Proposed · **Affects:** [observability.md](./observability.md), every utility page

### Context

Events must be raw, immutable, isolated from handler failure, and never logged
on the user's behalf ([observability](../../subsystems/observability.md)).

### Options

#### Option A — Synchronous callbacks returning a `Subscription`

```python
import asyncio

from limitful import JobFinished, JobRejected, LimitfulEvent, RateController


def on_event(event: LimitfulEvent) -> None:
    match event:
        case JobRejected(reason=reason, task_name=task):
            print("rejected", task, reason)
        case JobFinished(outcome="failed", error=error, duration=duration):
            print(f"failed after {duration:.3f}s: {error!r}")
        case _:
            pass


async def work() -> None:
    await asyncio.sleep(0)


async def main() -> None:
    async with RateController(2, max_queued=10) as controller:
        with controller.subscribe(on_event):  # also callable: unsubscribe()
            await controller.run(work)


asyncio.run(main())
```

- Pro: zero cost with no listeners; frozen dataclass payloads work with `match`.
- Pro: a listener that raises is reported to `loop.call_exception_handler`, so it
  is neither swallowed nor allowed to break the controller.

#### Option B — An async iterator stream

```python
from collections.abc import AsyncIterator
from contextlib import AbstractAsyncContextManager
from typing import Protocol

from limitful import JobRejected, LimitfulEvent


class StreamingController(Protocol):
    def events(
        self, *, buffer: int
    ) -> AbstractAsyncContextManager[AsyncIterator[LimitfulEvent]]: ...


async def alert_on_rejections(controller: StreamingController) -> None:
    # A task must keep reading; when it falls behind, the buffer fills and the
    # library must either drop events or stall the scheduler.
    async with controller.events(buffer=1_000) as events:
        async for event in events:
            if isinstance(event, JobRejected):
                print("rejected", event.task_name, event.reason)
```

- Pro: `async for` reads nicely.
- Con: needs a consumer task and a bounded buffer that must drop or block the
  scheduler; yielding inside cancel scopes is PEP 789's hazard.

#### Option C — Log every event to `logging.getLogger("limitful")`

```python
import logging

logger = logging.getLogger("limitful")
logger.addHandler(logging.NullHandler())
logger.info("job finished", extra={"job_id": "job-1", "outcome": "succeeded"})
```

- Pro: zero setup.
- Con: logging on the user's behalf is banned, and logs are not metrics.

### Comparison

| Criterion | A — callbacks | B — async iterator | C — logging |
| --- | --- | --- | --- |
| Simple-path ergonomics | One function | A task | None |
| Advanced power | `match`, adapters | Backpressure options | Log processors |
| Type-system friction | Event union | Same | `extra` dicts |
| Ecosystem fit | Registration like httpx `event_hooks`, but synchronous | Rare | stdlib |
| Testability | `EventRecorder` | Drain the stream | caplog |
| Invariant safety | Isolated; runs after the commit, but a slow listener delays the loop | Drop or block | Hidden behavior |

### Decision

**Option A.** `subscribe(listener)` returns a `Subscription` that is both
callable (unsubscribe) and a context manager. Payloads are frozen slotted
dataclasses deriving from `LimitfulEvent`, delivered after the state change is
committed, in commit order per utility. Listener exceptions go to
`loop.call_exception_handler`. Listeners run on the event loop, so they must be
fast; a slow sink belongs behind a queue (for logging,
`logging.handlers.QueueHandler`).

### Why

- **Cheapest correct shape.** A plain function you register costs nothing
  when nobody listens, and frozen dataclass events work with `match`.
- **Familiar registration.** Registering a function on a resource is what
  httpx `event_hooks` and aiohttp `TraceConfig` users already do. Unlike those
  async hooks, Limitful's listeners are synchronous, because they run right
  after a state change is committed and must not suspend the scheduler.
- **Nothing hidden.** Limitful never logs on your behalf; logging, structlog,
  OpenTelemetry, and Prometheus are thin listeners or snapshot readers you add
  ([observability.md](./observability.md)).
- **An async stream would need a buffer** that either drops events or blocks
  the scheduler when the consumer is slow; a callback makes the listener's
  duty (stay fast) explicit instead.

### Consequences

- Durations in events and snapshots are float seconds (TypeScript uses
  milliseconds, so `queuedForMs` and `durationMs` become `queued_for` and
  `duration`); field names are snake_case.
- Event names follow TypeScript where a Python class name can carry them
  (`JobQueued`, `JobStarted`, `JobFinished`, `JobRejected`, `CreditsSpent`,
  `GroupCreated`, `GroupEvicted`, `GroupCapacityReached`, `RetryFinished`,
  `PeerEvicted`). Deviations, all in the README naming table: `controllerId` →
  `source` (the utility's `name`, which you choose and which need not be
  unique, so it is not called an id); `controller-state-changed` → `StateChanged`
  with `previous`/`current` (Python's `from` is a keyword, and accumulators and
  probes emit it too); `effective-concurrency-changed` → `EffectiveLimitChanged`
  (one event for rate and throughput); the provider's `degraded`/`recovered` →
  `SynchronizationDegraded`/`SynchronizationRecovered` (a bare `Degraded` class
  says too little in a `match`).
- `JobRejected.reason` uses the error-category strings, so a rejection after
  shutdown is `"controller-closed"` (not `"closed"`), and a failing
  `configure_group` is `"group-resolution-failed"`.
- Listeners run synchronously on the event loop. Raising is isolated, but a
  slow listener delays the loop; this is a documented duty of the listener, not
  a guarantee the library can make.

### What would change this decision

The spec deciding that delivery must be queued rather than synchronous
([observability open items](../../subsystems/observability.md#open-items)).

---

## PY-017 Is `ParallelWorkers` exposed?

> **Decided by [D-260](../../decisions.md#d-260-python-v1-does-not-ship-parallelworkers)
> (2026-12-30): option A.** What holds now: Python v1 exposes no
> `ParallelWorkers` and no renamed equivalent; the docs show `TaskGroup`,
> executors, and a tested recipe, and the `PW-*` cases do not apply. Rust has
> since omitted it too ([D-245](../../decisions.md#d-245-rust-v1-ships-a-smaller-set-of-utilities)),
> so "Rust and Go keep it" below is true only of Go.
>
> Options considered: **A** omit it as TypeScript does and
> teach `TaskGroup`, executors, and a tested `ScaledWorkers` recipe; **B** ship
> it under the contract name as an asyncio service; **C** executor-backed
> workers; **D** ship the asyncio service under an honest name such as
> `TaskWorkers`, so the `PW-*` cases apply (the round-2 reviewer's lean).
> Recommendation then: **A, narrowly.** A supersedes nothing (it applies D-216's
> reasoning to Python); B, C, and D supersede nothing either, they extend the
> Rust/Go parity to Python.

**Status:** Decided by D-260 (option A) · **Affects:** [parallel-workers.md](./parallel-workers.md)

### Context

`ParallelWorkers` runs a recurring function across a sampled number of workers.
TypeScript omits it because event-loop concurrency is not parallelism
([D-216](../../decisions.md#d-216-typescript-does-not-expose-parallelworkers)).
The Rust and Go v1 proposals keep it (their records RS-011 "Does Rust keep
ParallelWorkers?" and GO-011 "Does Go need ParallelWorkers?"): tokio's multi-threaded runtime and Go's scheduler run workers on several OS
threads at once. Python sits between the two: asyncio has TypeScript's
single-threaded event loop, and separately Python has threads, processes, and
(3.14) subinterpreters and free-threading.

### Options

#### Option A — Omit it; use `TaskGroup` and executors

```python
import asyncio
import hashlib
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from limitful import RateController


def checksum(path: str) -> str:  # CPU-bound: runs in another process
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


async def poll_queue(stop: asyncio.Event) -> None:
    while not stop.is_set():
        await asyncio.sleep(1.0)  # receive and handle one message batch here


async def main() -> None:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    with ProcessPoolExecutor(max_workers=4) as pool:
        async with RateController(4, max_queued=100) as cpu, asyncio.TaskGroup() as pollers:
            for _ in range(8):  # I/O pollers: concurrency on one loop
                pollers.create_task(poll_queue(stop))
            digest = await cpu.run(lambda: loop.run_in_executor(pool, checksum, "backup.tar"))
            print(digest)  # CPU work: parallelism from the process pool, bounded by `cpu`
            stop.set()


if __name__ == "__main__":
    asyncio.run(main())
```

- Pro: honest about where parallelism comes from; no new concept.
- Con: no sampled worker count; a user who wants a dynamic poller count copies
  the `ScaledWorkers` class from [parallel-workers.md](./parallel-workers.md).

#### Option B — An asyncio service object

```python
import asyncio
import signal
from collections.abc import Awaitable, Callable
from types import TracebackType
from typing import Self


class ParallelWorkers:
    """Option B's shape: recurring `work` across a sampled number of asyncio tasks."""

    def __init__(
        self,
        work: Callable[[], Awaitable[None]],
        *,
        max_workers: int,
        min_workers: int = 1,
        sample: Callable[[], Awaitable[int]] | None = None,
        sample_interval: float = 1.0,
    ) -> None:
        raise NotImplementedError

    async def __aenter__(self) -> Self:
        raise NotImplementedError

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        raise NotImplementedError


async def receive_orders() -> None:
    await asyncio.sleep(0)  # long-poll the order queue and handle what arrives


async def order_backlog() -> int:
    await asyncio.sleep(0)
    return 12  # queue depth / 100


async def main() -> None:
    stop = asyncio.Event()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)
    async with ParallelWorkers(
        receive_orders, max_workers=16, sample=order_backlog, sample_interval=5.0
    ):
        await stop.wait()  # "parallel" workers that all share this one thread


if __name__ == "__main__":
    asyncio.run(main())
```

- Pro: dynamic poller pools (SQS, Kafka) with drain and events, in one class.
- Con: the name promises parallelism asyncio does not provide; one CPU-heavy
  `work` call stalls every "parallel" worker and the event loop.

#### Option C — Executor-backed workers (threads, processes, subinterpreters)

```python
from collections.abc import Callable
from concurrent.futures import Executor, ProcessPoolExecutor


class ParallelWorkers:
    """Option C's shape: recurring `work` on an executor's threads or processes."""

    def __init__(self, work: Callable[[], None], *, executor: Executor, max_workers: int) -> None:
        raise NotImplementedError

    def start(self) -> None:
        raise NotImplementedError

    def stop(self) -> None:
        raise NotImplementedError


def transcode_next_video() -> None:
    """Runs in a worker process: it must be picklable and shares no memory."""


def main() -> None:
    with ProcessPoolExecutor(max_workers=4) as pool:
        workers = ParallelWorkers(transcode_next_video, executor=pool, max_workers=4)
        workers.start()
        try:
            input("transcoding; press Enter to stop\n")
        finally:
            workers.stop()  # how are events, errors, and drain carried back across processes?


if __name__ == "__main__":
    main()
```

- Pro: real parallelism.
- Con: a separate environment and transport design (pickling, process
  lifetimes, results and events crossing processes), as D-216 says for worker
  threads in JavaScript.

#### Option D — Ship the asyncio service under an honest name

The round-2 review's strongest argument against A: Rust and Go keep the
utility, the `PW-*` cases are part of the shared matrix, and the Python page
already ships an 80-line `ScaledWorkers` class that users must copy and
maintain (round 1 found a real bug in its first version). The only thing
asyncio makes untrue is the *name*, and a name is cheap to change:

```python
import asyncio
import signal
from collections.abc import Awaitable, Callable
from types import TracebackType
from typing import Self


class TaskWorkers:
    """Option D: ParallelWorkers' behavior on one event loop, honestly named."""

    def __init__(
        self,
        work: Callable[[], Awaitable[None]],
        *,
        max_workers: int,
        min_workers: int = 1,
        sample: Callable[[], Awaitable[int]] | None = None,
        sample_every: float = 1.0,
    ) -> None:
        raise NotImplementedError

    async def __aenter__(self) -> Self:
        raise NotImplementedError

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        raise NotImplementedError


async def receive_orders() -> None:
    await asyncio.sleep(0)  # long-poll the order queue and handle what arrives


async def order_backlog() -> int:
    await asyncio.sleep(0)
    return 12  # queue depth / 100


async def main() -> None:
    stop = asyncio.Event()
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, stop.set)
    async with TaskWorkers(receive_orders, max_workers=16, sample=order_backlog, sample_every=5.0):
        await stop.wait()  # sixteen I/O pollers on one loop, and the name says so


if __name__ == "__main__":
    asyncio.run(main())
```

- Pro: the retirement, reaping, sampling and failure-isolation rules are
  library code with the shared `PW-*` tests, not a recipe each user re-owns.
- Pro: the name no longer promises CPU parallelism.
- Con: a concept name that differs from every other binding (naming contract
  rule 1), and a CPU-heavy `work` still stalls the loop whatever the class is
  called.
- Con: the pool of I/O pollers is the only case it serves, and that case is a
  few lines of `TaskGroup` when the count is fixed.

### Comparison

| Criterion | A — omit | B — asyncio service | C — executor-backed | D — honestly named service |
| --- | --- | --- | --- | --- |
| Simple-path ergonomics | stdlib | One class | One class plus an executor | One class |
| Advanced power | Copyable `ScaledWorkers` | Sampling, drain, events | Real parallelism | Sampling, drain, events |
| Type-system friction | None | None | Picklability unchecked | None |
| Ecosystem fit | `TaskGroup`, executors | Misleading name | New design | Honest, but a new name |
| Testability | stdlib, `ManualClock` | Clock-driven | Processes | Clock-driven; shared `PW-*` cases |
| Invariant safety | User-owned (a tested recipe) | INV-8 | INV-8 across processes | INV-8, enforced by the library |
| Cross-language parity | Matches TypeScript | Matches Rust and Go by name | New design | Matches Rust and Go by behavior, not by name |

### Decision

**Option A** (decided by D-260), mirroring D-216 and deliberately diverging
from Rust and Go. Option D was the alternative put to the owner.
`RateController` owns "bound concurrent calls" (no worker-count sampler: on one
event loop a worker count below the ceiling is just a lower ceiling, which an
adaptive policy can express). The page
[parallel-workers.md](./parallel-workers.md) shows the native replacements,
including a complete, tested `ScaledWorkers` class for resizable poller pools,
and the invariants the user then owns.

### Why

- **Rust and Go keep it because it is true there.** On tokio's multi-threaded
  runtime and under Go's scheduler, sixteen workers really run on several OS
  threads at the same time, so a utility named `ParallelWorkers` delivers what
  its name says, for CPU work and I/O alike.
- **In asyncio it would not be true.** Every task runs on the one event-loop
  thread. The same class in Python would run sixteen loops that take turns:
  fine for I/O pollers, and a trap for the CPU-bound work people reach for
  "parallel workers" to speed up, because one heavy call stalls every worker
  and the whole application.
- **Python's real parallelism is a different design.** Processes and
  subinterpreters need picklable work, separate memory, and a way to carry
  events and errors back. Free-threaded CPython is not yet the default. Hiding
  that behind the familiar name (Option C) is a separate decision, not a port.
- **What is left is small and is shown in full.** A resizable pool of I/O
  pollers is a loop over `asyncio.TaskGroup`. The Rust and Go records are right
  that a hand-written loop must re-implement retirement, reaping, and failure
  isolation, and round 1 of this review found exactly such a bug in our first
  sketch. So the page ships it as a complete class with a fake-clock test, not
  a sketch.
- **Why A over D, narrowly.** D is the strongest alternative: it turns the
  recipe into library code with shared tests. A still wins by a little
  because the one case D serves (a resizable pool of I/O pollers) is rare in
  asyncio services, a new concept name breaks the naming contract, and the
  tested recipe keeps every invariant visible to the reader. If the owner
  values `PW-*` parity over that, D is the shape to ship, and the recipe on
  [parallel-workers.md](./parallel-workers.md) becomes its implementation.

### Consequences

The `PW-*` test cases do not apply to Python. `AsyncAccumulator` and `Probe` use
private scheduling, as in TypeScript. The README naming table records the
divergence from the Rust and Go bindings.

### What would change this decision

Users copying `ScaledWorkers` widely, which would justify shipping it as an
asyncio utility under a name that does not promise parallelism; or
free-threaded Python becoming the default, which would make Option C honest.

---

## PY-018 What shape do the accumulators take?

**Status:** Proposed · **Affects:** [async-accumulator.md](./async-accumulator.md), [weighted-async-accumulator.md](./weighted-async-accumulator.md)

### Context

Python already has a batching shape that callers know: the DataLoader
(`aiodataloader`, Strawberry), where `await loader.load(key)` is batched and the
batch function returns values **or `Exception` instances** in input order.

### Options

#### Option A — A resource with `submit`; the batch returns values or exceptions

```python
import asyncio
from collections.abc import Sequence

from limitful import AsyncAccumulator


async def lookup_prices(skus: Sequence[str]) -> list[float | Exception]:
    await asyncio.sleep(0)  # one round trip for the whole batch
    return [9.99 if sku.startswith("SKU") else KeyError(sku) for sku in skus]


async def main() -> None:
    async with AsyncAccumulator(
        lookup_prices, max_batch_size=100, accumulation_interval=0.02, max_queued=10_000
    ) as prices:
        price = await prices.submit("SKU-1")
        print(price)


asyncio.run(main())
```

- Pro: each caller awaits its own value or exception; per-item failures need no
  wrapper type; keyed correlation is "return a `Mapping`".

#### Option B — A decorator that turns a batch function into a per-item function

```python
import asyncio
from collections.abc import Awaitable, Callable, Sequence
from typing import Protocol, TypeVar

ItemT = TypeVar("ItemT")
ValueT = TypeVar("ValueT")


class AccumulateDecorator(Protocol):
    def __call__(
        self, batch: Callable[[Sequence[ItemT]], Awaitable[Sequence[ValueT | Exception]]], /
    ) -> Callable[[ItemT], Awaitable[ValueT]]: ...


def accumulate(
    *, max_batch_size: int, accumulation_interval: float, max_queued: int
) -> AccumulateDecorator:
    """Option B's shape: the accumulator hides behind the decorated function."""
    raise NotImplementedError


@accumulate(max_batch_size=100, accumulation_interval=0.02, max_queued=10_000)
async def price_of(skus: Sequence[str]) -> list[float | Exception]:
    await asyncio.sleep(0)  # one round trip for the whole batch
    return [9.99 for _ in skus]


async def checkout_total(skus: list[str]) -> float:
    prices = await asyncio.gather(*(price_of(sku) for sku in skus))
    return sum(prices)  # reads nicely; but where are flush(), snapshot(), and shutdown?
```

- Pro: `await price_of("SKU-1")` reads nicely.
- Con: the resource (flush, snapshot, close, its event loop) hides behind a
  module-level function, so tests cannot inject a clock and nothing drains it.

#### Option C — Batch an async iterator

```python
import asyncio
from collections.abc import AsyncIterator


def batched(
    source: AsyncIterator[str], *, max_batch_size: int, accumulation_interval: float
) -> AsyncIterator[list[str]]:
    """Option C's shape: Limitful would group one consumer's stream into batches."""
    raise NotImplementedError


async def click_stream() -> AsyncIterator[str]:
    for n in range(500):
        await asyncio.sleep(0)
        yield f"/page/{n}"


async def main() -> None:
    async for urls in batched(click_stream(), max_batch_size=100, accumulation_interval=0.25):
        print("insert", len(urls), "clicks in one statement")  # one consumer, no per-caller results


asyncio.run(main())
```

- Pro: idiomatic for one consumer reading one stream.
- Con: no per-caller outcomes, so many concurrent request handlers cannot share
  it; no bound, timeouts, or compensation.

### Comparison

| Criterion | A — resource with `submit` | B — decorator | C — async iterator |
| --- | --- | --- | --- |
| Simple-path ergonomics | `await acc.submit(x)` | `await fn(x)` | `async for` |
| Advanced power | Flush, keyed, compensate, controller | Hidden | None |
| Type-system friction | Overloaded `__init__` for keyed mode | None | None |
| Ecosystem fit | DataLoader | Unusual | `itertools.batched` |
| Testability | Clock-driven windows | Module-level state | Trivial |
| Invariant safety | Bounded, announced | Same as A, nothing drains it | Single consumer only |

### Decision

**Option A.** Positional mode: the batch returns a sequence of values or
`Exception` instances, same length and order. Keyed mode: pass `key=` and
return a `Mapping` from key to value or exception. `submit` is the contract verb.

### Why

The problem an accumulator solves is many independent callers (request
handlers, resolvers) each wanting one item, while the backend prefers one bulk
call. Python already has a well-known answer to exactly that: the DataLoader,
where each caller awaits its own item and the batch function returns a value or
an `Exception` per item. Option A keeps that shape and adds what Limitful
promises: a bounded queue, timeouts, compensation, and an `async with`
lifetime that drains the last batch. Option B hides that lifetime behind a
function, and Option C serves one consumer reading one stream, not many
callers.

### Consequences

A value that is itself an `Exception` instance cannot be returned as a success;
the docs say so. Keyed mode answers the TypeScript review's concern that
`outputKey` only saw successes. The key must identify the whole request (for
example `(sku, currency)`), which the docs show and test.

### What would change this decision

A real need for success values that are exceptions, which would move results to
`Ok | Err` values.

---

## PY-019 What shape does `Probe` take?

**Status:** Proposed · **Affects:** [probe.md](./probe.md), [adaptive-capacity-policy.md](./adaptive-capacity-policy.md)

### Context

A probe reads a value periodically and retains the latest good one. It is
background work by definition.

### Options

#### Option A — An async context manager; `current()` returns `None` before the first value

```python
import asyncio

import httpx

from limitful import Probe


async def main() -> None:
    async with httpx.AsyncClient() as http:

        async def read_queue_depth() -> int:
            response = await http.get("https://broker.example.com/queues/orders/depth")
            response.raise_for_status()
            return int(response.json()["depth"])

        async with Probe(read_queue_depth, every=5.0, fresh_for=15.0) as depth:
            await depth.refresh()  # optional: wait for the first value
            current = depth.current()
            if current is not None and current.is_fresh:
                print("queue depth", current.value)


asyncio.run(main())
```

- Pro: the refresh task has an owner and stops with the block.

#### Option B — Start refreshing on construction

The same `Probe` class, but constructing it schedules the first refresh, and
the caller stops it explicitly:

```python
import asyncio

import httpx

from limitful import Probe


async def main() -> None:
    async with httpx.AsyncClient() as http:

        async def read_queue_depth() -> int:
            response = await http.get("https://broker.example.com/queues/orders/depth")
            response.raise_for_status()
            return int(response.json()["depth"])

        # Option B: refreshing starts here, so this line needs a running event loop.
        depth = Probe(read_queue_depth, every=5.0, fresh_for=15.0)
        try:
            await depth.refresh()
            current = depth.current()
            if current is not None and current.is_fresh:
                print("queue depth", current.value)
        finally:
            await depth.aclose()  # forget this and the task outlives the HTTP client


asyncio.run(main())
```

- Pro: matches the neutral text literally ("the first refresh begins on
  creation"); starting is one line.
- Con: `Probe(...)` at import time, or in synchronous code, raises
  `RuntimeError` (no running loop); a module-level probe binds to the first loop.
- Con: stopping is a convention. A forgotten `aclose()` leaves a task reading
  through a closed client and an "exception was never retrieved" warning.

### Comparison

| Criterion | A — `async with` | B — eager |
| --- | --- | --- |
| Simple-path ergonomics | One block | One line |
| Advanced power | Shared `ProbeScheduler` | Same |
| Type-system friction | None | None |
| Ecosystem fit | anyio-style ownership | Rare |
| Testability | Clock-driven | Same |
| Invariant safety | No orphaned tasks | Orphans on drop |

### Decision

**Option A.** Entering starts the first refresh at once (the neutral "on
creation" moment for Python). `current()` returns `ProbeValue[T] | None`.
The refresh timeout is named `refresh_timeout` (TypeScript: `timeout`) to
honor "never a bare `timeout`".

### Why

A probe is background work: a task that calls your read function for as long
as the probe lives. In Python, background work needs an owner that stops it
and awaits it; otherwise it outlives the resources it reads through (the HTTP
client above) and its failures are never retrieved. `async with` makes that
ownership the only way to start a probe, the same rule `asyncio.TaskGroup`
follows. Nothing is lost against the neutral contract: entering the block is
the Python moment of "creation", and the first refresh starts right then.

### Consequences

- `ProbeScheduler` (TypeScript's name for the shared due-time owner) is also an
  async context manager.
- Leaving the block cancels an in-flight read; awaiting `refresh()` is the way
  to wait for a value first.

### What would change this decision

None expected.

---

## PY-020 How do grouped controllers route work?

**Status:** Proposed · **Affects:** [grouped-rate-controller.md](./grouped-rate-controller.md), [dynamic-group-controller.md](./dynamic-group-controller.md)

### Context

TypeScript routes with a controller-level `groupBy(input)` because every wrapped
function takes one object input. Python functions take their own arguments
([PY-004](#py-004-how-do-application-arguments-reach-the-job)), which differ
between functions.

### Options

#### Option A — `group_by` on each `wrap`, typed with the function's own parameters; `group=` on `run`

```python
import asyncio
from dataclasses import dataclass

from limitful import Group, GroupedRateController


@dataclass(frozen=True, slots=True)
class ApiRequest:
    tenant: str
    tier: str
    path: str


async def handle(request: ApiRequest) -> int:
    await asyncio.sleep(0)
    return 200


async def main() -> None:
    async with GroupedRateController(
        groups={
            "premium": Group(concurrency=20, max_queued=500),
            "free": Group(concurrency=4, max_queued=100),
        },
        default_group="free",
    ) as tiers:
        routed = tiers.wrap(handle, group_by=lambda request: request.tier)
        print(await routed(ApiRequest("acme", "premium", "/v1/orders")))
        print(await tiers.run(handle, ApiRequest("solo", "free", "/v1/me"), group="free"))


asyncio.run(main())
```

- Pro: the selector sees exactly the wrapped function's arguments, checked by
  `ParamSpec`; `run` names the group explicitly.

#### Option B — Controller-level `group_by` over a routing input passed first

One selector on the controller, and a routing value on every call. Option B's
surface is sketched here over today's controller so the example runs; Option B
would build it in:

```python
import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Generic, TypeVar, TypeVarTuple

from limitful import Group, GroupedRateController

R = TypeVar("R")
T = TypeVar("T")
Ts = TypeVarTuple("Ts")


class RoutedGroups(Generic[R]):
    """Option B: `group_by` on the controller, over a route passed to every call."""

    def __init__(self, controller: GroupedRateController, group_by: Callable[[R], str]) -> None:
        self._controller = controller
        self._group_by = group_by

    async def run(self, route: R, fn: Callable[[*Ts], Awaitable[T]], /, *args: *Ts) -> T:
        return await self._controller.run(fn, *args, group=self._group_by(route))


@dataclass(frozen=True, slots=True)
class ApiRequest:
    tenant: str
    tier: str
    path: str


async def handle(request: ApiRequest) -> int:
    await asyncio.sleep(0)
    return 200


async def export_table(tenant: str, table: str) -> int:
    await asyncio.sleep(0)
    return len(table)


async def main() -> None:
    async with GroupedRateController(
        groups={
            "premium": Group(concurrency=20, max_queued=500),
            "free": Group(concurrency=4, max_queued=100),
        },
        default_group="free",
    ) as tiers:
        routed = RoutedGroups[ApiRequest](tiers, group_by=lambda request: request.tier)
        request = ApiRequest("acme", "premium", "/v1/orders")
        print(await routed.run(request, handle, request))  # the request travels twice
        # A function with other parameters still needs the whole request as its route.
        print(await routed.run(request, export_table, "acme", "orders"))


asyncio.run(main())
```

- Pro: one routing function for every call on the controller.
- Con: the routing value travels separately from the arguments, twice for a
  function that takes it, and every caller must have one even when the function
  does not.

#### Option C — Ordered predicates, as in the neutral sketch

```python
from collections.abc import Callable
from dataclasses import dataclass

from limitful import Group


@dataclass(frozen=True, slots=True)
class PredicateGroup:
    """Option C's group: a name, its limits, and a predicate over any input."""

    name: str
    limits: Group
    matches: Callable[[object], bool]


def tier_is(tier: str) -> Callable[[object], bool]:
    return lambda request: getattr(request, "tier", None) == tier  # untyped attribute lookup


ROUTES = [
    PredicateGroup("premium", Group(concurrency=20, max_queued=500), tier_is("premium")),
    PredicateGroup(
        "eu-data-residency",
        Group(concurrency=8, max_queued=200),
        lambda request: getattr(request, "region", None) == "eu",
    ),
]
# A premium request from the EU matches both. Which group wins is an open item.
print([route.name for route in ROUTES])
```

- Pro: closest to the neutral text.
- Con: overlap order is an open item, and `object`-typed predicates lose typing:
  a misspelled attribute silently matches nothing.

### Comparison

| Criterion | A — per-wrapper `group_by` | B — controller-level | C — predicates |
| --- | --- | --- | --- |
| Simple-path ergonomics | One lambda per wrapper | Route passed twice | List of predicates |
| Advanced power | Explicit `group=` on `run` | Central routing | Multi-match |
| Type-system friction | None (`ParamSpec`) | Generic over route | Untyped |
| Ecosystem fit | Like `key=` in `sorted` | TS port | Neutral sketch |
| Testability | Same | Same | Same |
| Invariant safety | Same | Same | Overlap undefined |

### Decision

**Option A** for both `GroupedRateController` and `DynamicGroupController`.
For the **static** `GroupedRateController` only, `default_group` names the
group unmatched names go to; without it an unknown name raises
`UnmatchedGroupError` (D-061). A dynamic controller has no "unmatched" case:
every name gets its own child, bounded by `max_active_groups`. Applications that
want one central mapping write it once as a function and call it from each
`group_by`.

### Why

In Python a wrapped function keeps its own signature
([PY-004](#py-004-how-do-application-arguments-reach-the-job)), so the
functions sharing one grouped controller take different arguments:
`handle(request)`, `export_table(tenant, table)`. A selector on each `wrap`
receives exactly that function's arguments, and `ParamSpec` checks it, so a
route can never be written against the wrong shape. A controller-level selector
needs one routing type for every call, which in Python means passing the
routing value beside the arguments (Option B's double `request`). When the
caller already knows the group, `run(..., group="premium")` says so outright,
which is the most readable form of all.

### Consequences

- Grouped admission queries take the group first: `can_start_now("premium")`.
- One central mapping is still one function: define `plan_group(request)` once
  and pass it as every wrapper's `group_by`.

### What would change this decision

Many wrapped functions per controller sharing one routing object, which would
make a controller-level selector worth adding beside Option A.

---

## PY-021 How is a dynamic group's policy configured?

> **Amended by [D-246](../../decisions.md#d-246-a-dynamic-groups-child-states-its-own-queue-bound):**
> `max_queued` is a required keyword on `GroupConfig.rate` and
> `GroupConfig.throughput`, with no default.

**Status:** Proposed (pick changed in round 2: Option C replaces Option A; amended by D-246) · **Affects:** [dynamic-group-controller.md](./dynamic-group-controller.md), [synchronization-provider.md](./synchronization-provider.md), [README.md](./README.md#naming)

### Context

D-230: each dynamic group has a positive `limit` and a nullable `per`. With
`per` set, the group is a `ThroughputController` (`limit` credits per `per`,
and a strategy is required); with `per` absent, it is a `RateController`
(`limit` is the in-flight ceiling). The question is how a Python
`configure_group` function *spells* that choice. The first proposal used one
constructor whose `per` keyword switched the meaning of `limit` (Option A).
Round 2 of the DX review (S1, DA-PY-021) showed why that reads badly, and the
pick moved to Option C.

### Options

#### Option A — One constructor whose `per` keyword selects the policy

The first proposal: `GroupConfig(limit, ...)` with two overloaded `__init__`
signatures. Shown here as the shape it would have had:

```python
from typing import Protocol, overload

from limitful import FixedWindow, SlidingWindow, TokenBucket


class OptionAGroupConfig(Protocol):
    """Option A: one constructor; whether `per` is present changes what `limit` means."""

    @overload
    def __call__(self, limit: int, *, max_queued: int, per: None = None) -> object: ...
    @overload
    def __call__(
        self,
        limit: int,
        *,
        max_queued: int,
        per: float,
        strategy: FixedWindow | SlidingWindow | TokenBucket,
    ) -> object: ...


def configure(group_config: OptionAGroupConfig, tenant: str) -> object:
    if tenant.startswith("batch-"):  # nightly importers: 100 starts per second
        return group_config(100, per=1.0, strategy=SlidingWindow(), max_queued=1_000)
    return group_config(8, max_queued=100)  # interactive tenants: 8 in flight
```

- Pro: D-230's sentence, literally: every group has a `limit`, and `per`
  decides what it means.
- Con: the same first argument means "8 in flight" or "100 per second"
  depending on a keyword further along the line, for a safety-critical number.
  A reader must scan the keywords; the type checker helps only through
  overloads on an `init=False` dataclass, a shape no other value in the API has.

#### Option B — Two classes

`configure_group` would return one of two classes, and the class, not `per`,
would say what `limit` means:

```python
from dataclasses import dataclass

from limitful import FixedWindow, SlidingWindow, TokenBucket


@dataclass(frozen=True, slots=True, kw_only=True)
class RateGroup:
    """Option B: `limit` is an in-flight ceiling."""

    limit: int
    max_queued: int


@dataclass(frozen=True, slots=True, kw_only=True)
class ThroughputGroup:
    """Option B: `limit` is credits per `per`."""

    limit: int
    per: float
    strategy: FixedWindow | SlidingWindow | TokenBucket
    max_queued: int


def configure(tenant: str) -> RateGroup | ThroughputGroup:
    if tenant.startswith("batch-"):  # nightly importers: paced, not capped
        return ThroughputGroup(limit=100, per=1.0, strategy=SlidingWindow(), max_queued=1_000)
    return RateGroup(limit=8, max_queued=100)  # interactive tenants: 8 at a time


print(configure("acme"), configure("batch-7"))
```

- Pro: each class lists only its own fields; plain dataclasses, no overloads.
- Con: two public names for one concept, a union return type on every
  `configure_group`, and code that inspects a policy must `match` on the class
  instead of reading `per`.

#### Option C — One `GroupConfig`, built by a named constructor per policy

```python
from limitful import GroupConfig, SlidingWindow


def configure(tenant: str) -> GroupConfig:
    if tenant.startswith("batch-"):  # nightly importers: paced, not capped
        return GroupConfig.throughput(100, per=1.0, strategy=SlidingWindow(), max_queued=1_000)
    return GroupConfig.rate(8, max_queued=100)  # interactive tenants: 8 at a time


print(configure("acme").per, configure("batch-7").per)  # None 1.0: D-230's model, unchanged
```

- Pro: the policy is named where the number is written, as Rust
  (`GroupPolicy::rate` / `GroupPolicy::throughput`) and Go
  (`ConcurrencyGroup` / `ThroughputGroup`) do; each constructor accepts only
  its own keywords.
- Pro: one type, so `configure_group` returns `GroupConfig` and the value still
  reads as D-230's `limit` plus nullable `per`.
- Con: `GroupConfig(...)` itself is not public, which a reader may try first;
  the type checker and a `TypeError` point to the two constructors.

### Comparison

| Criterion | A — `per` keyword selects | B — two classes | C — named constructors |
| --- | --- | --- | --- |
| Simple-path ergonomics | `GroupConfig(8, max_queued=100)`; meaning depends on later keywords | Pick a class | `GroupConfig.rate(8, max_queued=100)`: the policy is the first word |
| Advanced power | Same | Same | Same |
| Type-system friction | Overloaded `__init__` on a dataclass | None; union return type | Two classmethods returning `Self` |
| Ecosystem fit | `open()`-style overloading | Plain dataclasses | `datetime.fromtimestamp`, `Path.home`-style named constructors |
| Cross-language parity | Matches TypeScript's union literally | New names | Matches Rust and Go call sites |
| Testability | Same | Same | Same |
| Invariant safety | Throughput options rejected on rate groups by overload | Same | Same, with no keyword-dependent meaning |

### Decision

**Option C.** `GroupConfig.rate(limit, *, max_queued, ...)` builds a
concurrency child: `limit` is its in-flight ceiling, `per` is `None`, and it
rejects `cost` with `InvalidJobOptionsError`, exactly like a `RateController`
(D-116). `GroupConfig.throughput(limit, per, *, strategy, max_queued, ...)`
builds a throughput child; `per` may be passed positionally or by keyword, and
`strategy` is required. Both accept `overflow`, the stage timeouts, `adaptive`,
`classify`, `synchronization`, and `clock`; only `throughput` accepts
`minimum_start_spacing`, `smooth`, and `quota`. `GroupConfig(...)` has no
public constructor. `max_queued` is required on both, because the active-group
cap multiplies it
([D-246](../../decisions.md#d-246-a-dynamic-groups-child-states-its-own-queue-bound)).
*Amended after D-246:* from D-240 until that record it defaulted to 32 per
child.

### Why

A dynamic group's limit is the number that protects a tenant's backend, so the
line that sets it should say what kind of limit it is. With Option A,
`GroupConfig(8, ...)` is "eight at a time" or "eight per period" depending on
whether a `per=` appears later on the line, and a reviewer has to read to the
end to know. `GroupConfig.rate(8, ...)` and `GroupConfig.throughput(8, per=...)`
say it in the first word, which is how the Rust and Go proposals spell the same
choice. Keeping one class (rather than Option B's two) keeps D-230 intact where
it matters: every built value still has a `limit` and a nullable `per`, so
code that logs or inspects a policy reads the spec's vocabulary, and
`configure_group` still returns one type.

### Consequences

- `configure_group` is a callable returning `GroupConfig`; a dict-backed table
  is written as `lambda tenant: TABLE.get(tenant, DEFAULT)` with prebuilt
  `GroupConfig.rate(...)` values.
- The README naming row "Dynamic group policy" records the deviation from
  TypeScript's `{ limit, per }` object literal.
- D-230 lists a clock **and** a scheduler as owner defaults that a group may
  override. Python's `Clock` Protocol is both (`now()` plus `sleep_until()`), so
  the owner's `clock=` is the child default and `clock=` on either constructor
  overrides it; there is no separate scheduler argument.
- Priority **scheduling** configuration (aging versus strict bands) is not in
  v1: per-job `priority` works, but the band count and the aging rule are
  `Undecided` in the shared contract (D-112), so there is nothing to configure
  yet.

### What would change this decision

The spec adding a third child policy (it would become a third constructor), or
the TypeScript and C# surfaces converging on one spelling that Python should
match instead.

---

## PY-022 Is there a fan-out helper?

**Status:** Proposed · **Affects:** [controller.md](./controller.md#fan-out-with-map), [rate-controller.md](./rate-controller.md)

### Context

With reject-on-full (D-030), the naive `TaskGroup` over 10,000 items gets
`QueueFullError` from the first submission past `concurrency + max_queued`.

### Options

#### Option A — `async with controller.map(fn, items) as results:`, input order, lazy

```python
import asyncio

import httpx

from limitful import RateController


async def main() -> None:
    urls = [f"https://cdn.example.com/assets/{n}.png" for n in range(10_000)]
    async with httpx.AsyncClient() as http, RateController(16, max_queued=64) as downloads:

        async def size_of(url: str) -> int:
            response = await http.get(url)
            response.raise_for_status()
            return len(response.content)

        total = 0
        async with downloads.map(size_of, urls) as sizes:  # at most 16 of its own outstanding
            async for size in sizes:
                total += size
        print(total)


asyncio.run(main())
```

- Pro: feeds lazily, so a 10,000-item list does not overflow the queue by
  itself; results come back in input order like `map()` and `Executor.map`.
- Con: it bounds only its own load. Other producers sharing the controller can
  still fill the queue, so a rejection remains a possible item outcome.
- Pro: `capture=True` yields `Ok | Err` per item so one failure does not stop
  the rest.

#### Option B — `TaskGroup` over everything

```python
import asyncio

from limitful import QueueFullError, RateController


async def size_of(url: str) -> int:
    await asyncio.sleep(0)
    return len(url)


async def main() -> None:
    urls = [f"https://cdn.example.com/assets/{n}.png" for n in range(10_000)]
    async with RateController(16, max_queued=64) as downloads:
        try:
            async with asyncio.TaskGroup() as group:
                tasks = [group.create_task(downloads.run(size_of, url)) for url in urls]
            print(sum(task.result() for task in tasks))
        except* QueueFullError as rejected:
            print(len(rejected.exceptions), "submissions were rejected")


asyncio.run(main())
```

- Pro: plain asyncio.
- Con: correct behavior (rejection) that looks like a bug to newcomers.

#### Option C — `await controller.gather(fn, items)` returning a list

```python
from collections.abc import Awaitable, Callable, Iterable
from typing import Protocol, TypeVar

ItemT = TypeVar("ItemT")
T = TypeVar("T")


class GatherController(Protocol):
    async def gather(
        self, fn: Callable[[ItemT], Awaitable[T]], items: Iterable[ItemT], /
    ) -> list[T]: ...


async def total_size(downloads: GatherController, size_of: Callable[[str], Awaitable[int]]) -> int:
    urls = [f"https://cdn.example.com/assets/{n}.png" for n in range(10_000)]
    sizes = await downloads.gather(size_of, urls)  # all 10,000 results held at once
    return sum(sizes)
```

- Pro: one line.
- Con: holds every result in memory; no streaming, no early exit.

### Comparison

| Criterion | A — `map` | B — `TaskGroup` | C — `gather` |
| --- | --- | --- | --- |
| Simple-path ergonomics | One block | Surprising rejections | One line |
| Advanced power | Streaming, `capture`, early exit | Full control | None |
| Type-system friction | Single-argument function | None | Same as A |
| Ecosystem fit | aiometer `amap`, `Executor.map` | stdlib | `asyncio.gather` |
| Testability | Same | Same | Same |
| Invariant safety | Bounded submissions | Bounded by rejection | Unbounded results |

### Decision

**Option A.** `map(fn, items, *, max_pending, capture=False)` keeps at most
`max_pending` of **its own** submissions outstanding. On `RateController` it
defaults to the controller's concurrency; on `ThroughputController` it is
required, because starts per period say nothing about how many calls may be
outstanding. A `max_pending` above what the queue can hold (`max_queued` for
throughput, `concurrency + max_queued` for rate) raises `ValueError`, so `map`
cannot overflow the queue by itself. `map` does not reserve queue space: if
other producers fill the queue, a submission is rejected like any other, raised
at that item's position (or yielded as `Err(QueueFullError)` with
`capture=True`); with `Wait` overflow it waits for room instead. Leaving the block
early stops feeding, removes this call's queued submissions, and cancels its
running ones (D-248; *this record first let them finish, under D-182*). The
TypeScript review proposed the same `controller.map` name.

### Why

Submitting 10,000 calls at once and getting thousands of `QueueFullError`s is
correct behavior that looks like a bug. `map` makes the obvious code the
correct code: it feeds work in as room frees up, so on its own it never
overflows the queue it feeds, and results stream back in input order. It does
not pretend to reserve capacity it cannot reserve, so a rejection caused by
someone else's load is still reported, never hidden.

### Consequences

`map` exists on `RateController` and `ThroughputController`; grouped controllers
use `run` in a loop because each item needs a group.

### What would change this decision

None expected; the helper is surface-only and changes no scheduling rule.

---

## PY-023 How are integrations packaged?

**Status:** Proposed · **Affects:** [integrations.md](./integrations.md), [observability.md](./observability.md), [redis-synchronization.md](./redis-synchronization.md)

### Context

D-091 asks for an opt-in OTel package; Redis needs a client; the core must have
no observability or Redis dependency.

### Options

#### Option A — One distribution with extras and import-guarded submodules

```python
from prometheus_client import REGISTRY

from limitful import RateController
from limitful.prometheus import LimitfulCollector  # needs `pip install "limitful[prometheus]"`

controller = RateController(8, max_queued=100, name="payments")
REGISTRY.register(LimitfulCollector([controller]))
```

- Pro: one version to pin; `import limitful.redis` without the extra raises
  `ImportError("install limitful[redis]")`.

#### Option B — Separate distributions

```python
import importlib.util

# Option B: `pip install limitful-redis` would provide a separate top-level package,
# because a regular `limitful` package cannot be extended by another distribution.
print(importlib.util.find_spec("limitful_redis") is not None)
```

- Pro: literally "a separate package" per D-091.
- Con: `limitful_redis` import names and a version matrix.

#### Option C — No shipped integrations, recipes only

```python
import logging

from limitful import JobRejected, LimitfulEvent

log = logging.getLogger("payments.limits")


def log_rejections(event: LimitfulEvent) -> None:
    if isinstance(event, JobRejected):
        log.warning("job rejected", extra={"reason": event.reason, "job_id": event.job_id})
```

- Pro: zero maintenance.
- Con: everyone re-implements the Redis scripts and the OTel conventions.

### Comparison

| Criterion | A — extras | B — distributions | C — recipes |
| --- | --- | --- | --- |
| Simple-path ergonomics | `pip install "limitful[redis]"` | Second package | Copy code |
| Advanced power | Same | Same | Full control |
| Type-system friction | None | None | None |
| Ecosystem fit | `httpx[http2]`, `limits[redis]` | `opentelemetry-instrumentation-*` | Small integrations |
| Testability | One CI | Matrix | User-owned |
| Invariant safety | Core stays dependency-free | Same | Same |

### Decision

**Option A** for integrations with real logic: `limitful[redis]`,
`limitful[otel]`, `limitful[prometheus]`. **Option C** for thin glue: httpx
transport, aiohttp middleware, FastAPI, Starlette, logging, structlog, stamina,
and tenacity are complete recipes in [integrations.md](./integrations.md).

### Why

Python's way to make a dependency optional is an extra: `pip install
"limitful[redis]"`. One distribution with extras keeps one version number and
one changelog, and still keeps the core free of Redis, OpenTelemetry, and
Prometheus dependencies (D-091's intent). Integrations that are only a few
lines of glue (httpx, aiohttp, FastAPI, Starlette, stamina, tenacity) are shown
as complete recipes instead: you own them, and they never pin the version of a
web framework you already depend on.

### Consequences

The core wheel has no dependencies.

### What would change this decision

The owner reading D-091 as "a separate distribution", which moves the OTel
module to `limitful-opentelemetry` with import name `limitful_opentelemetry`.

---

## PY-024 How do time and tests plug in?

**Status:** Proposed · **Affects:** [testing.md](./testing.md), every utility page

### Context

D-103 makes the clock public API. In Python, freezegun breaks asyncio,
time-machine does not move `time.monotonic()`, and looptime fakes the loop's
time for whole tests.

### Options

#### Option A — A `Clock` Protocol plus `limitful.testing.ManualClock`

```python
import asyncio

import pytest

from limitful import RateController, TimedOutError
from limitful.testing import ManualClock, settle


async def test_queue_wait_timeout_removes_the_job() -> None:
    clock = ManualClock()
    release = asyncio.Event()
    ran: list[str] = []

    async def hold() -> None:
        await release.wait()

    async def record(name: str) -> None:
        ran.append(name)

    async with RateController(1, max_queued=1, queue_wait_timeout=2.0, clock=clock) as controller:
        holder = asyncio.create_task(controller.run(hold))
        waiter = asyncio.create_task(controller.run(record, "late"))
        await settle()  # both submissions reached the controller; the timeout is armed
        try:
            await clock.advance(2.0)
            with pytest.raises(TimedOutError) as info:
                await waiter
            assert info.value.stage == "queue-wait"
        finally:
            release.set()
        await holder
    assert ran == []  # INV-7: it never ran later
```

- Pro: deterministic per controller; no global patching.

#### Option B — looptime for the whole test

The same queue-wait test with no `clock=`: the plugin fakes the event loop's
time for the whole test, so Limitful's timers and every other sleep move
together.

```python
import asyncio

import pytest

from limitful import RateController, TimedOutError


@pytest.mark.looptime
async def test_queue_wait_timeout_removes_the_job() -> None:
    release = asyncio.Event()
    ran: list[str] = []

    async def hold() -> None:
        await release.wait()

    async def record(name: str) -> None:
        ran.append(name)

    async with RateController(1, max_queued=1, queue_wait_timeout=2.0) as controller:
        holder = asyncio.create_task(controller.run(hold))
        try:
            with pytest.raises(TimedOutError) as info:
                await controller.run(record, "late")  # looptime skips the 2 s at once
            assert info.value.stage == "queue-wait"
        finally:
            release.set()
        await holder
    assert ran == []
```

- Pro: also fakes the user's own `asyncio.sleep`; no argument to thread through.
- Con: a third-party plugin that fakes everything in the test, not one seam;
  the test cannot stop time at 1.999 s to look, because time only jumps when
  every task is blocked.

#### Option C — freezegun or time-machine

```python
import asyncio
import time

import time_machine

from limitful import RateController


async def queue_wait_expired_after_travel() -> bool:
    release = asyncio.Event()

    async def hold() -> None:
        await release.wait()

    async with RateController(1, max_queued=1, queue_wait_timeout=2.0) as controller:
        holder = asyncio.create_task(controller.run(hold))
        waiter = asyncio.create_task(controller.run(hold))
        await asyncio.sleep(0)
        with time_machine.travel(time.time() + 3, tick=False):
            await asyncio.sleep(0)
            expired = waiter.done()  # False: wall time moved, loop.time() did not
        release.set()
        await asyncio.gather(holder, waiter)
    return expired
```

- Pro: familiar from wall-clock code.
- Con: neither drives `loop.time()` or `time.monotonic()`, which every asyncio
  timer uses, so a timeout never fires; freezegun also breaks asyncio's sleeps.

### Comparison

| Criterion | A — `ManualClock` | B — looptime | C — freezegun / time-machine |
| --- | --- | --- | --- |
| Simple-path ergonomics | Pass `clock=` | One marker | Patch |
| Advanced power | Per-utility time | Whole-loop time | Wall clock only |
| Type-system friction | Protocol | None | None |
| Ecosystem fit | trio `MockClock` precedent | pytest plugin | Common, wrong here |
| Testability | Deterministic | Deterministic | Broken |
| Invariant safety | D-103 | D-103 for user code | — |

### Decision

**Option A** as the documented seam: `Clock` has `now()` (monotonic seconds) and
`async sleep_until(deadline)`; every Limitful timer goes through it. looptime is
documented as compatible for code that also sleeps on its own. The test helpers
are defined exactly:

- `ManualClock(start=0.0)`: `now()` never moves by itself.
- `await settle()` runs every ready task and callback until the event loop is
  idle. It never moves time, and it cannot wait for real I/O.
- `await clock.advance(seconds)` first settles, so tasks created just before
  it have reached their first `await` and armed their timers. Then it steps
  time to each due deadline up to the target, in deadline order (ties in the
  order they were armed), and settles after each step. A timer armed during
  one of those wake-ups, such as the next probe refresh or a retry's backoff,
  fires in the same call if it falls inside the window, and every sleeper sees
  `now()` equal to its own deadline. Finally `now()` becomes the target and the
  loop settles once more.
- `clock.pending_timers` is the number of sleepers not yet woken, used to
  assert that nothing left a timer armed.

### Why

D-103 makes the clock public API so a user can test their own code that uses
Limitful, not only so Limitful can test itself. A `clock=` argument is a seam
the user owns: it moves only the controllers it is given, never the rest of the
process, and a test can stop at 4.999 s to look before stepping to 5.000 s.
Patching global time is not a seam: freezegun and time-machine move the wrong
clock for asyncio, and looptime moves the right clock for everything at once.
Defining `advance` to settle first and to step through intermediate deadlines
is what makes the tests on every page deterministic without sleeps.

### Consequences

- `limitful.testing` also ships `EventRecorder`, `settle()`, and
  `FakeRedisAdapter`, all public.
- Time never crosses a process boundary as an instant: a synchronization
  denial says `retry_in` seconds, and the controller waits on its own `clock`;
  a scope's "something changed" signal is `await scope.wait_changed()`
  ([synchronization-provider.md](./synchronization-provider.md#the-contract-as-python-types)).

### What would change this decision

None expected.

---

## PY-025 How are injection points and values typed?

**Status:** Proposed · **Affects:** every page

### Context

Limitful bans base-class inheritance for extension (D-104) and requires
immutable values at the boundary.

### Options

#### Option A — `typing.Protocol` for seams, plain callables for policies, frozen slotted dataclasses for values

```python
import time

from limitful import Clock, RateController


class WallMonotonicClock:  # satisfies limitful.Clock structurally, no base class
    def now(self) -> float:
        return time.monotonic()

    async def sleep_until(self, deadline: float, /) -> None:
        import asyncio

        await asyncio.sleep(max(0.0, deadline - self.now()))


clock: Clock = WallMonotonicClock()
controller = RateController(4, max_queued=10, clock=clock)
print(controller.options.concurrency)
```

- Pro: no import needed to implement a seam; pyright and mypy check it.

#### Option B — Abstract base classes

```python
from abc import ABC, abstractmethod


class ClockBase(ABC):
    @abstractmethod
    def now(self) -> float: ...


class FixedClock(ClockBase):
    def now(self) -> float:
        return 0.0


print(FixedClock().now())
```

- Pro: runtime `isinstance` checks.
- Con: inheritance as the extension mechanism, which D-104 rules out.

#### Option C — pydantic models for options and events

```python
from pydantic import BaseModel, ConfigDict, Field


class JobStartedModel(BaseModel):
    """Option C: events and options as validated pydantic models."""

    model_config = ConfigDict(frozen=True)

    job_id: str
    queued_for: float = Field(ge=0)


event = JobStartedModel(job_id="job-1", queued_for=0.02)  # validates on every construction
print(event.model_dump_json())
```

- Pro: validation and JSON for free.
- Con: a heavy dependency and per-event validation cost on the hot path.

### Comparison

| Criterion | A — Protocols + dataclasses | B — ABCs | C — pydantic |
| --- | --- | --- | --- |
| Simple-path ergonomics | Nothing to import | Subclass | Dependency |
| Advanced power | `match` on dataclasses | `isinstance` | Serialization |
| Type-system friction | None | None | Plugin for mypy |
| Ecosystem fit | Modern typed libraries | Older libraries | Web frameworks |
| Testability | Fakes are plain classes | Subclass fakes | Same |
| Invariant safety | Frozen values | Mutable | Frozen by config |

### Decision

**Option A.** The package ships `py.typed` and is checked with pyright strict
and mypy strict. Examples stay valid on 3.11 (no PEP 695 syntax).

### Why

Python's way to say "anything with these methods" is a `typing.Protocol`: you
implement a `Clock` or a `SynchronizationProvider` by writing a class with the
right methods, with no Limitful base class to import or inherit (D-104 bans
inheritance as the extension mechanism). Plain callables are the natural shape
for policies (backoff, classification, routing). Frozen, slotted dataclasses
make values immutable at the boundary, cheap to create, and matchable with
`match`, without pulling in pydantic on the hot path.

### Consequences

- `Clock`, `SynchronizationProvider`, `SynchronizationScope`, `RedisAdapter`,
  `AdaptiveCapacityPolicy`, and `Controller` are Protocols.
- Value types keep their TypeScript names where TypeScript has one
  (`SynchronizationClaim`, `GrantedClaim`, `ClaimDecision`, `StartEstimate`,
  `CapacityProposal`); Python adds `DeniedClaim` for TypeScript's
  `{ type: "denied" }` variant, because a Python union needs a class per case.

### What would change this decision

None expected.

---

## PY-026 Which Effect-TS ideas translate to Python?

**Status:** Proposed · **Affects:** [README.md](./README.md), [controller.md](./controller.md)

### Context

The owner's mental model is Effect-TS: typed errors, composable policies,
scoped resources, testable time, dependencies supplied from outside. The goal is
the feel, not the vocabulary.

### Options

#### Option A — Translate each idea to the Python construct that already owns it

```python
import asyncio

import httpx

import limitful
from limitful import RateController, capture, exponential_backoff
from limitful.testing import ManualClock

RESILIENT = limitful.retry(  # Schedule -> a frozen policy whose backoff is a plain callable
    attempts=4, backoff=exponential_backoff(base=0.1, maximum=2.0), on=httpx.TransportError
)


async def fetch_balance(http: httpx.AsyncClient, account: str) -> int:
    response = await http.get(f"https://ledger.example.com/accounts/{account}")
    response.raise_for_status()
    return int(response.json()["balance"])


async def main(clock: ManualClock | None = None) -> None:
    async with (
        httpx.AsyncClient() as http,
        RateController(  # Scope -> async with
            8,
            max_queued=100,
            clock=clock,  # Layer / TestClock -> constructor injection
        ) as ledger,
    ):
        balance = RESILIENT(ledger.wrap(fetch_balance))  # pipe -> decorators, read outside-in
        print(await capture(balance(http, "acc-1")))  # typed error channel -> capture + match


asyncio.run(main())
```

- Pro: nothing new to learn; every piece is ordinary Python.

#### Option B — An effect value with `pipe`

```python
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Generic, TypeVar

A = TypeVar("A")


@dataclass(frozen=True)
class Effect(Generic[A]):
    """A lazy description of a computation; nothing runs until interpreted."""

    thunk: Callable[[], Awaitable[A]]

    def pipe(self, *steps: Callable[["Effect[A]"], "Effect[A]"]) -> "Effect[A]":
        result = self
        for step in steps:
            result = step(result)
        return result
```

- Pro: closest to Effect's API.
- Con: users re-wrap every coroutine in effect values; tracebacks, `except`,
  and type checkers lose the plot. Python libraries in this style (returns,
  Expression) need plugins or newer Python.

### Comparison

| Effect idea | Python expression in Limitful | Verdict |
| --- | --- | --- |
| Typed error channel `E` | `LimitfulError` hierarchy, `capture()` → `Ok \| Err`, `match` | Translates; a mandatory Result would be forced ([PY-007](#py-007-how-are-expected-outcomes-represented)) |
| Fail / Die / Interrupt causes | `Exception` / other `BaseException` / `CancelledError` | Native already |
| `Schedule` | `RetryPolicy` with `backoff` callables and `exponential_backoff` | Translates; a full schedule algebra would be forced |
| `Scope`, `acquireRelease` | `async with`, `AsyncExitStack`, FastAPI lifespan | Native |
| Fibers, structured concurrency | `TaskGroup`, controller-owned job tasks | Native |
| `Layer`, `Context.Tag`, requirement `R` | Constructor injection, FastAPI `Depends` | Injection translates; type-level requirement tracking is forced |
| `TestClock` | `Clock` Protocol, `ManualClock` | Native |
| `Semaphore`, `withConcurrency` | `RateController.run`, `slot()`, `map()` | Native |
| `pipe`, `Effect.gen` | Decorators and `await` | Forced; rejected |
| Built-in metrics and tracing | Events, snapshots, `limitful[otel]` | Translates as an extra |

| Criterion | A — translate | B — effect values |
| --- | --- | --- |
| Simple-path ergonomics | Ordinary functions | Wrap everything |
| Advanced power | Same policies | Combinators |
| Type-system friction | None | High |
| Ecosystem fit | Native | Niche |
| Testability | Injected clock | Interpreter |
| Invariant safety | Same | Same |

### Decision

**Option A.**

### Why

The parts of Effect-TS that matter to Limitful users are its *properties*:
errors you can see, policies that compose, resources that always clean up,
time you can control in tests, and dependencies passed in from outside. Python
already has a construct for each of them (exception classes and `capture`,
decorators, `async with`, an injected `Clock`, constructor arguments). Building
an effect value with `pipe` on top would add a second way to write every
program, fight type checkers, and look like nothing else in a Python codebase.
So Limitful supplies the policies and resources, not a second language.

### Consequences

- Docs show composition as decorators read outside-in, with the order
  explained, including which order is usually wrong and why
  (design-principles § Composability).
- The round-2 reviewer's alternative to a combinator algebra, refusing the
  usually-wrong order at runtime, is recorded separately as [PY-027](#py-027-should-a-controller-refuse-a-retrying-function); D-261
  decided against it, leaving the order to the caller as the neutral design
  does.

### What would change this decision

None expected.

---

## PY-027 Should a controller refuse a retrying function?

> **Decided by [D-261](../../decisions.md#d-261-a-controller-accepts-a-retrying-function-in-every-binding)
> (2026-12-30): option A, in every binding.** What holds now: a controller
> accepts a function made by `limitful.retry`, with no refusal, warning, or
> opt-in. One slot is held across every attempt and backoff, and a start-rate
> limit does not see the later attempts.
>
> Options considered: **A** accept `controller.wrap(policy(fn))`
> and its relatives, documented as the usually-wrong order with its one
> legitimate use, as the neutral design says; **B** raise `TypeError` when a
> controller is given a `limitful.retry` function; **C** refuse by default
> with an explicit opt-in. Recommendation then: **A.** A supersedes nothing; B and
> C would supersede the neutral composition guidance for Python and differ
> from Rust and Go.

**Status:** Decided by D-261 (option A) · **Affects:** [retry-decorator.md](./retry-decorator.md#composition), [controller.md](./controller.md#composition-rules), the accumulator pages · **Would supersede (B, C):** [architecture.md § Retry inside the limiter](../../architecture.md#retry-inside-the-limiter--rarely-what-you-want) and [design-principles.md § Composability](../../design-principles.md#composability) for Python

### Context

Retry belongs above a controller's `wrap`, so every attempt is re-admitted and
the backoff holds no slot (INV-6, D-015). The inverse,
`controller.wrap(policy(fn))`, makes one job hold one slot across every
attempt and every backoff sleep, because the controller cannot see inside the
function. The neutral design calls that order "rarely what you want" and
allows it: "Use it only when a slot must represent a whole logical
operation", and "composition order is the caller's decision and is
documented". The round-2 DX reviewer (DA-PY-026) proposed that Python detect
the order and refuse it, since a `limitful.retry` function can carry a marker.

### Options

#### Option A — Accept it; document it as the usually-wrong order

```python
import asyncio

import httpx

import limitful
from limitful import RateController


async def main() -> None:
    device = RateController(1, max_queued=20, name="switch-12-config")
    async with httpx.AsyncClient(base_url="https://switch-12.example.net") as http, device:

        async def apply_config(revision: str) -> None:
            response = await http.put("/config", json={"revision": revision})
            response.raise_for_status()

        policy = limitful.retry(attempts=3, delay=2.0, on=httpx.TransportError)
        # Accepted: the single slot is the device's change window, held on purpose
        # across the backoff so no other change interleaves with a retry.
        apply = device.wrap(policy(apply_config))
        await apply("r-481")


asyncio.run(main())
```

- Pro: the same composition rule as every binding (INV-13); the legitimate
  case (one slot per whole logical operation) needs no escape hatch.
- Con: the usually-wrong order is one line away, and only the docs say so.

#### Option B — Refuse it with a `TypeError`

```python
import asyncio
from collections.abc import Awaitable, Callable
from typing import ParamSpec, TypeVar

import httpx

import limitful
from limitful import RateController

P = ParamSpec("P")
T = TypeVar("T")


def wrap_refusing_retry(
    controller: RateController, fn: Callable[P, Awaitable[T]]
) -> Callable[P, Awaitable[T]]:
    """What Option B's `wrap` would do: a `limitful.retry` function carries a marker."""
    if getattr(fn, "__limitful_retry__", False):
        raise TypeError("apply retry outside the controller: retry(controller.wrap(fn))")
    return controller.wrap(fn)


async def main() -> None:
    inventory = RateController(10, max_queued=100)
    async with httpx.AsyncClient(base_url="https://inventory.example.com") as http, inventory:

        async def stock_level(sku: str) -> int:
            response = await http.get(f"/stock/{sku}")
            response.raise_for_status()
            return int(response.json()["available"])

        policy = limitful.retry(attempts=3, delay=0.5, on=httpx.TransportError)
        stock = policy(wrap_refusing_retry(inventory, stock_level))  # the right order passes
        print(await stock("SKU-1"))


asyncio.run(main())
```

- Pro: the usually-wrong order cannot be written with `limitful.retry`.
- Con: Python alone would reject a composition the neutral design allows, so
  the same program behaves differently across bindings (INV-13), and the one
  legitimate use has no spelling.
- Con: a third-party retry decorator (stamina, tenacity) carries no marker, so
  the protection is partial and may give false confidence.

#### Option C — Refuse by default, with an explicit opt-in

```python
from collections.abc import Awaitable, Callable, Coroutine
from typing import Any, ParamSpec, Protocol, TypeVar

P = ParamSpec("P")
T = TypeVar("T")


class OptInController(Protocol):
    """Option C's `wrap`: a retrying function needs `hold_slot_across_retries=True`."""

    def wrap(
        self,
        fn: Callable[P, Awaitable[T]],
        /,
        *,
        hold_slot_across_retries: bool = False,
    ) -> Callable[P, Coroutine[Any, Any, T]]: ...


async def apply_config(revision: str) -> None:
    print("PUT https://switch-12.example.net/config", revision)


def device_change(device: OptInController) -> Callable[[str], Coroutine[Any, Any, None]]:
    return device.wrap(apply_config, hold_slot_across_retries=True)  # the legitimate case
```

- Pro: the safe order is the default and the legitimate case is spelled out.
- Con: a new option no other binding has, and the same INV-13 difference as B
  for every caller who does not opt in.

### Comparison

| Criterion | A — accept, document | B — refuse | C — refuse unless opted in |
| --- | --- | --- | --- |
| Simple-path ergonomics | Correct order taught first; wrong order possible | Wrong order fails at once | Wrong order fails at once |
| Advanced power | Legitimate use works unchanged | Legitimate use impossible with `limitful.retry` | Legitimate use behind a flag |
| Type-system friction | None | None (runtime check) | One more keyword |
| Ecosystem fit | Like every decorator library: order is yours | Unusual for Python decorators | Unusual |
| Testability | Same | One more error path | One more option |
| Invariant safety | INV-13 kept; INV-6 documented as covering retry outside | INV-13 broken; INV-6 enforced for `limitful.retry` only | INV-13 broken by default |

### Decision

**Option A** (decided by D-261). `wrap`, `run`, `map`, and an accumulator's
`controller=` accept a `limitful.retry` function. The docs teach retry above
`wrap` first and label the inverse "usually wrong", with the INV-6
explanation and an example of its one legitimate use.

### Why

The neutral design already made this choice on purpose: composition order is
the caller's decision, and the docs say which order is usually wrong and why.
A Python-only refusal would make the same composition work in Rust and Go and
fail in Python, which INV-13 forbids without an owner decision, and it would
leave the legitimate case (a slot that stands for a whole operation, such as a
device's change window) with no spelling. The protection would also be
partial, because third-party retry decorators carry no marker. If the owner
wants enforcement, it should be a cross-language contract change, and Option C
is the shape that keeps the legitimate case.

### Consequences

- `retry-decorator.md` § Composition shows both orders, each with an example,
  and `controller.md` § Composition rules labels the inverse "usually wrong".
- The stub and the negative controls accept `controller.wrap(policy(fn))`; no
  control expects a refusal.

### What would change this decision

The owner choosing B or C for every binding, recorded as a cross-language
decision that amends the neutral composition guidance.

