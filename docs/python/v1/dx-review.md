# DX review: Limitful Python v1

> **A historical record.** These rounds were written before D-240 to D-266.
> Where a finding or an answer differs from a page or a D-record (cancellation
> and shutdown, retry defaults, a dynamic child's queue bound, adaptive
> ceilings, the questions then open), the page and the D-record are right.

Independent developer-experience reviews of the Python v1 docs. The reviewer
(`limitful-dx-tester`) builds a type-check harness in
[`_dx-harness/`](./_dx-harness/), compiles every example, writes newcomer
programs, and appends one `## Round N` section per round. The author answers
each round under `### Author response`, finding by finding.

## Round 1 — 2026-12-19, tester model unknown

Harness: `docs/python/v1/_dx-harness/check.sh` -> checked=228 passed=227 failed=1 skipped=1

CPython 3.11.15, Pyright 1.1.414 strict, real integration wheels. Exit 1.
All 228 compiled; B1 is the sole type failure. The skip is the marked 3.12
syntax in `decisions.md` § PY-014 C. The stub, checker and three newcomer
programs pass separately. This tests the proposal, not an implementation:
the behavioral findings below follow from the specified ordering, Python
semantics and targeted checks of the installed libraries.

### Blocking (must fix before v1)

- [B1] `weighted-async-accumulator.md` § Composition (fence 283, line 311);
  `controller.md` § The shared surface as a type — `reportArgumentType`:
  `Argument of type "ThroughputController" cannot be assigned to parameter
  "controller" of type "Controller | None" in function "__init__"`. Both
  advisory methods are incompatible. **Assumption:** the protocol's
  `AdmissionOptions` is never defined; I used the common keys (`RateJobOptions`).
  Concrete throughput queries unpack `JobOptions`, including `cost`. Reproduced
  with just `gate: Controller = throughput`. A `run`-only batch protocol passes,
  as do explicit optional common query keywords instead of the two different
  `Unpack`s. Publish the actual types, use the smaller protocol for borrowed
  gates, and check assignments from both controllers. Don't cast the example.
- [B2] `async-accumulator.md` § Composition — `controller=db` **and**
  `db.wrap(lookups.submit)` can deadlock. Four concurrent submitters can hold
  all four slots awaiting a batch that needs a fifth. The sequential demo hides
  it. Remove `limited_submit`; show submission limiting separately with a
  different controller. Test with concurrency one and a full single-item batch.
- [B3] `async-accumulator.md` and `weighted-async-accumulator.md` § Composition;
  `retry-decorator.md` § Composition; `controller.md` § Composition rules —
  `controller=gate` around `policy(batch)` holds the DB slot over backoff or
  charges only one RPM credit for up to three HTTP calls. `slot_holding` even
  executes the forbidden order (INV-6). Pass `policy(gate.wrap(batch))` as
  the batch function **without** `controller=`, and label the inverse an
  anti-example, not a supported exception. Use an idempotent read instead of
  retrying an unkeyed reservation POST. In § Retry a whole batch, or one
  caller's item, separate the two examples: today the second path stacks
  policies, and exhaustion changes what the outer `on=ConnectionError` sees.
- [B4] `retry-decorator.md` § How it behaves / Cancellation and deadlines;
  `decisions.md` § PY-008 and PY-010 — `CancelledError` being a `BaseException`
  protects only caller cancellation. `JobCancelledError` **is an Exception**,
  so the documented default retries cancel-pending shutdown, potentially
  replacing the cancellation with a closed-controller error. Check both
  cancellations before `on`, classification, hooks and backoff (INV-5), also
  for deferred jobs. Test that neither a broad predicate nor an always-transient
  classifier is called and that exactly one attempt ran.
- [B5] `retry-decorator.md` § Deferred retries and `decisions.md` § PY-011 A —
  `submit` acknowledges acceptance, then `with webhooks.subscribe(...)` exits
  **before** the queue drains. The only terminal notification can be lost,
  including permanent failure. Inside the subscription use `try: ... finally:
  await webhooks.aclose()`; let the outer context close idempotently. Keep
  the HTTP client alive through drain. Show a delayed failure producing exactly
  one observed `RetryFinished`; printing a failure is not dead-letter storage.
- [B6] `README.md` § Advanced: the same controller, shared and observed — the
  receipt for `pay-7` is sent even after rejection or PSP failure. An execution
  timeout is also misreported as “not run”; the PSP may already have charged.
  Send the receipt only in `Ok`, distinguish uncertain execution from failed
  admission, and reconcile by idempotency key. Put `aclose` in `finally` inside
  the HTTP lifetime so exceptions/cancellation cannot bypass cleanup.
- [B7] `parallel-workers.md` § A poller count that follows the backlog —
  `retiring.pop().set()` loses track of a still-working task. At cap 2, targets
  2→1→2 can run three workers; repeated oscillation accumulates retirees.
  Track task plus retirement flag until actual exit, count retirees toward
  `max_workers`, reap completed tasks and isolate item errors inside the loop
  (`TaskGroup` otherwise cancels siblings). Test that sequence with blocked
  items and assert peak ≤ 2, including during shutdown.
- [B8] `async-accumulator.md` § Keyed results from a bulk API that reorders or
  omits items — the input is `(sku, currency)` but both dictionaries and `key`
  use only `sku`. Concurrent EUR and USD requests can silently get the same
  price. Return `Mapping[tuple[str, str], float | Exception]`, use the pair
  for lookup, missing entries and `key=`, and test one SKU in two currencies
  with reversed results.
- [B9] `integrations.md` § FastAPI / Starlette and ASGI; `decisions.md`
  § PY-001 and PY-012 — disconnect does **not** generally cancel a handler.
  With installed Starlette's ordinary `request_response`, an immediately
  available `http.disconnect` went unread and the handler completed. Neither
  `run` nor `slot` observes a socket. State the guarantee conditional on actual
  task cancellation; show an explicit disconnect watcher for a body-free
  endpoint or a single receive owner that forwards body messages and cancels
  the work. Test disconnect while queued and after launch separately.

### Should fix

- [S1] `controller.md` § Values on request: `capture`; `decisions.md` § PY-007
  — I agree with raising by default, not the claim that failures are disjoint
  by type. A job calling another controller can itself raise `QueueFullError`.
  An outer `capture(awaitable)` cannot tell whose queue failed from that
  exception alone. Specify whether nested `LimitfulError`s pass through or
  carry submission provenance, and show both `capture` and `unwrap` for it.
- [S2] `controller.md` § Fan-out with `map`; `decisions.md` § PY-022 —
  throughput has no concurrency from which to derive `max_pending`. Even on
  rate, another producer can fill the queue, or an explicit large window
  can exceed it. I disagree with the unconditional “never trips” promise.
  Require a finite throughput window or define its default; specify whether
  shared-load rejection propagates, is captured or is prevented by admission
  backpressure. State up front that grouped controllers lack `map` and give
  their actual `slot` and query signatures instead of “same surface”.
- [S3] `controller.md` § Deduplication; `grouped-rate-controller.md`
  § Composition — the first task hasn't necessarily submitted when the second
  call starts, and the free slot means the first key need not be queued.
  Occupy the slot with a gate, wait for `JobQueued`, then submit the duplicate
  and release in `finally`. A group wrapper is a function, not an object with
  `.run`; use `limits.wrap(batch, group_by=...)` directly as the batch callback.
- [S4] `dynamic-group-controller.md` § How it behaves / Errors and outcomes —
  “idle” and “TTL expired” aren't interchangeable. At cap 1 a just-finished
  `t-1` has not aged 60 seconds; `unknown` may be refused before its resolver
  runs. Follow the neutral lifecycle: evict only eligible groups, refuse the
  rest. Give the resolver demo two slots. Test capacity at TTL−ε and TTL,
  including a throughput child with spent credits so churn cannot reset a live
  window unnoticed.
- [S5] `testing.md` § Assert what caller cancellation does — `release.set()`
  wakes the job but does not run it inline. The subscription is removed
  before `__aexit__` waits, so the asserted `JobFinished` can be missing.
  Drain while subscribed or await a completion event. In § Assert ceilings
  by their peak, `rate-controller.md` § Testing and the grouped gate tests,
  release gates in `finally`: an assertion failure must not hang drain.
- [S6] `decisions.md` § PY-024 A; `redis-synchronization.md` and
  `dynamic-group-controller.md` § Testing — `create_task` schedules work;
  it hasn't necessarily armed its timeout when `advance` moves time. Call
  `await settle()` or await the relevant start/claim event first. Define
  whether `advance` settles before moving and how intermediate wakeups run.
  Specify a recovery interval rather than assuming 10 s. In `retry-decorator.md`
  § Testing replace `asyncio.sleep(3600)` with an event.
- [S7] `async-accumulator.md` § Cancellation and deadlines / Compensate a
  batch whose callers gave up — the 10 ms window normally closes **before**
  the 50 ms caller timeout. This is running, not queued, cancellation.
  Gate the other batch to demonstrate removal. Publish `Compensation` fields
  and result alignment: for one cancelled seat in a mixed batch, releasing
  every returned hold could undo successes. Show affected IDs only, the
  failed-batch case and compensation completion before close.
- [S8] `integrations.md` § httpx / aiohttp; `decisions.md` § PY-015 A;
  `synchronization-provider.md` § Quick start / Recipes / Composition —
  clients close before their controller-owned jobs on exceptional exit, or
  Redis cleanup is skipped on error. Construct the controller first but
  enter the client first, controller second; drain before `http.aclose` in
  the portal. Use `try/finally` for app-owned Redis as on the Redis page.
  Give § Starlette and ASGI a lifespan owner for the middleware controller.
- [S9] `observability.md` § Prometheus vs `README.md` § Runtime model —
  `start_http_server` starts a thread (verified in the installed client);
  scrape-time `snapshot()` would cross the loop-only boundary. Publish a
  thread-safe immutable snapshot cache updated on-loop or document and test
  a thread-safe snapshot exception. Unregister the collector and shut down
  the server before disposing its targets.
- [S10] `observability.md` § Snapshots / Delivery contract; `probe.md`
  § Errors and outcomes — “no … exceptions” and “safe to export” don't follow
  for `ProbeSnapshot.current` (arbitrary values) or `last_failure`. Define
  its type and show a counts-only export. A synchronous listener can also
  block the loop; correct PY-016's “never blocks” and `research.md` § Idioms
  adopted (async HTTPX hooks and aiohttp tracing are not this sync callback
  contract). Recommend a nonblocking logging handler for slow sinks.
- [S11] `redis-synchronization.md` § Quick start / Options and defaults —
  the private healthcheck has no source for the **required** `heartbeat_every`
  and `stale_after`. Either require a configured healthcheck or specify how
  the owning constructor supplies these values. In § One healthcheck, an
  accurate and a loose synchronizer, omit the hostname/PID override or use
  a fresh incarnation UUID; PIDs are reused. In § Errors and outcomes, show
  a real invalid threshold, not an expected-success loose scope inside `try`.
- [S12] `synchronization-provider.md` § Write your own provider / Options and
  defaults / Testing — a forwarding **scope** isn't a provider specification.
  Supply Python listings for provider, request, grant, denial/retry time,
  capability checks, claim identity, health and snapshot. Show the actual
  time source and a `ManualClock` denial→timeout→release test with two
  controllers; a single saturated local controller doesn't demonstrate
  waiting for a remote claim. Clarify “every controller”: dynamic groups
  configure synchronization on `GroupConfig`, not the owner.
- [S13] `throughput-controller.md` § A daily quota on top of the pace /
  Options and defaults — `available_credits` is described as window credits
  elsewhere, not an independent daily balance. A relative 86,400 s reset
  isn't necessarily the vendor's calendar day. Name the anchor and separate
  balances; give `ManualQuota`, `RefillQuota`, `update` and `adjust_quota`
  signatures (including whether to await them) and a boundary example.
- [S14] `weighted-async-accumulator.md` § Stay under an embeddings API's
  tokens-per-request limit / Upload files in bundles of at most 5 MB;
  `throughput-controller.md` § Respect an LLM tokens-per-minute budget with
  `cost` — `len(text)//4` is not a safe upper bound. File size at enqueue
  is not the later multipart wire size, and `read_bytes()` blocks the loop.
  Label estimates as such or use the vendor tokenizer and immutable, pre-read
  payloads with overhead accounted for. Bound producer fan-out instead of
  `gather` over the entire outbox.
- [S15] `retry-decorator.md` § Exponential backoff with jitter for transient
  HTTP failures / Honor `Retry-After` and never retry caller errors —
  `HTTPStatusError` alone includes permanent 4xx, `float(header)` rejects
  HTTP dates, and the fallback classifies unrelated programming errors as
  transient. Narrow `on`, classify specific statuses, handle date/malformed
  headers and respect an overall caller budget. Apply the same fix to
  `decisions.md` § PY-010 A.
- [S16] `rate-controller.md` § Shed load in a web handler before it queues;
  `throughput-controller.md` § Tell clients when to come back;
  `dynamic-group-controller.md` § Per-tenant concurrency in a FastAPI app —
  the advisory check isn't a reservation. A real rejection or queue timeout
  can become a 500. Catch `RejectedError` **and** `TimedOutError` around
  submission, mapping admission to 429/503 and execution separately. Don't
  silently discard `gather(return_exceptions=True)` in `grouped-rate-controller.md`
  § Cancellation and deadlines; assert the expected stage and propagate others.
- [S17] `adaptive-capacity-policy.md` § Quick start / Errors and outcomes /
  Testing vs `controller.md` § Lifecycle — 1,000 jobs at 100/s don't sustain
  30 s of queued demand in the fast case. No job starts the timer in the
  tests, and `sleep(0)` can't trigger the fourth evaluation. State when
  sampling begins, keep a job active, advance the clock through dwell,
  exception and fallback, and actually propose an out-of-range value in
  the clamp test. Distinguish custom reductions from one-sample overclock.
- [S18] `README.md` § Conventions; `decisions.md` § PY-013 — the universal
  drain/cancel-pending description hides exceptions: closing `Probe` cancels
  its in-flight read and accumulator cancel-pending signals running batches,
  unlike controllers. Document a per-resource shutdown matrix including
  pre-admission waiters, what repeated close awaits and how `ControllerClosedError`
  as a rejection maps to neutral INV-10's cancellation.
- [S19] `decisions.md` § PY-001 A/B and PY-017 A — a plain `await task`
  propagates cancellation; conversely shielding the **whole** `run` keeps
  queued work alive too. Show the ownership boundary after admission, retain
  the task, shield only the running wait and collect late failures. Wrap
  `await fn(*args)` in an async runner: `create_task` rejects a bare Future
  such as `run_in_executor` returns (reproduced on 3.11), despite the promised
  `Awaitable` input.
- [S20] `README.md` § Runtime model; `decisions.md` § PY-014 / PY-023;
  `research.md` § Python facts the docs rely on — “no runtime dependencies”
  conflicts with “depends only on `typing_extensions`”. I imported `Self`,
  `TypeVarTuple` and `Unpack` from `typing` on 3.11 and checked the package
  that way. Distinguish the 3.12 PEP 692 specification from symbol
  availability; use stdlib here or declare the dependency consistently.
- [S21] `decisions.md` § PY-025 C shows **A's** dataclass, not Pydantic.
  Use a real `BaseModel` with `ConfigDict(frozen=True)`. In PY-006 B, PY-011 B,
  PY-019 B and PY-020 B, show the options constructor, `deferred=True`,
  eager start and controller-level selector respectively, not just a comment
  or a protocol omitting the differentiating argument. All 26 DRs do have
  comparison, pick and rationale; these are gaps in demonstrating the choice.
- [S22] `README.md` § Naming; `observability.md` § Events / Differences from
  TypeScript and C# — record `controllerId` → `source` (a name, not necessarily
  an ID), `controller-state-changed` → `StateChanged`, `from/to` →
  `previous/current`, and dropped `Ms` suffixes alongside PY-016. Reconcile
  `JobRejected.reason="closed"` with `controller-closed`; name the reason for
  resolver failure. `dynamic-group-controller.md` § Differences cites PY-008
  for `GroupResolutionError`, but that DR omits it: add the base and cause.
  Map `GrantedClaim` → `Granted`, `SynchronizationClaim` → `ClaimRequest`,
  and `degraded/recovered` → `SynchronizationDegraded/Recovered` in PY-025
  and the naming table, or retain the original stems.
- [S23] `dynamic-group-controller.md` § Options and defaults; `decisions.md`
  § PY-020/021 — limit `default_group`/`UnmatchedGroupError` to **static**
  groups. Explain `per=None` explicitly, how `cost` behaves on a rate child,
  and the missing owner/child scheduler and priority configuration from
  ADR-0012 and the neutral group contract. If intentionally absent, record
  that decision. `adaptive-capacity-policy.md` § Options and defaults should
  say how to classify outcomes on adaptive children.
- [S24] `sync.md` § Flask / Celery — a portal started by `app = create_app()`
  at import is not a per-worker loop under Gunicorn preload. Start lazily
  after fork as in Django, register worker shutdown hooks rather than relying
  on `atexit` alone, and correct the Celery arithmetic: four prefork processes
  each blocking on one `portal.call` in this task issue four calls, not 40.
  Use `RateController(10, max_queued=...)` even in prose.

### Nice to have

- [N1] `README.md` § Quick start / Simple: limit one function — **yes**,
  assuming an existing async function, import + `async with` + `await api.run`
  is three lines. Show those three lines first as an explicitly marked
  fragment. Sharing, events and options extend `run` unchanged; adding
  per-call metadata to the `wrap` path requires switching back to the original
  function plus `run`, not `run(wrapped_fn, ...)`. Qualify “does not change”.
- [N2] `decisions.md` § Python decisions (index), `README.md` § Naming,
  `dynamic-group-controller.md` and `weighted-async-accumulator.md` § Differences,
  `sync.md` § Using Limitful from synchronous code / What the bridge changes,
  `research.md` § Idioms rejected — fix the 11 links targeting stale PY-008
  and PY-015 headings. Actual fragments are
  `#py-008-how-are-exceptions-named-and-how-do-they-relate-to-builtins` and
  `#py-015-what-does-sync-code-do-on-day-one`.
- [N3] `retry-decorator.md` § Deferred retries; `parallel-workers.md`
  § What to use instead — give the queue its own small defaults table,
  `QueueFullError` example, clock-driven drain/cancel test and composition
  with a limited function. For the deliberately omitted worker utility,
  list the replacement loop's required parameters and show a fake-clock
  resize test, not fictitious library defaults. The main implemented-in-design
  utility pages otherwise have starts, recipes, errors, composition, defaults
  and tests; the provider's fake-time gap is S12.
- [N4] `controller.md` § Fan-out with `map`; `rate-controller.md` § Keep
  blocking database writes off the event loop — the two map variants upload
  every path twice when pasted together. Present alternatives, not sequential
  side effects. Use `asyncio.to_thread` for blocking reads and `contextlib.closing`
  around `sqlite3.connect` (transaction exit doesn't close a connection).
  Note that cancelling `to_thread` cannot stop a running thread.
- [N5] `controller.md` § Four ways to submit work / `decisions.md` § PY-002 —
  “only `run`” conflicts with `slot(**options)` in the table. Say “only
  **function submission** with per-call options”. Compare positional forwarding
  to `loop.run_in_executor`, not `TaskGroup.create_task`, which takes a
  coroutine. Keep the Python spelling `aclose`, not a second `close` alias.

### Newcomer friction log

- **HTTP** (`_dx-harness/newcomer/http_api.py`): `README.md` § Runtime model
  stopped me from assuming `asyncio.timeout` around `run` kills the GET.
  I needed `controller.md` § Cancellation and deadlines plus `retry-decorator.md`
  § Composition to put `slot(deadline=...)` *inside* an attempt and a single
  `asyncio.timeout` outside retry. The deadline resets per attempt. I selected
  explicit retryable exceptions/statuses rather than retrying every 4xx.
- **SQLite** (`newcomer/inserts.py`): `async-accumulator.md` § Batch database
  inserts from many producers was close. I had to infer that awaiting each
  submission leaves no partial batch for normal exit to flush: the interval
  makes the last producers progress. I chose one writer explicitly, 24
  producers with one outstanding row each, 32 queue positions, and an inner
  `TaskGroup` so producers finish before drain even on failure. Used a
  transaction plus explicit close; independently smoke-tested two committed
  rows. No casts needed for per-item results.
- **Tenants** (`newcomer/tenants.py`): I moved from the concurrency quick
  start to `dynamic-group-controller.md` § Per-API-key throughput, then to
  § Observability and `observability.md` § Events for actual field names.
  Chose a sliding window, explicit TTL, group cap and global ceiling. I kept
  tenant IDs out of logs, subscribed through drain, and added `case _: pass`
  after strict Pyright's `reportMatchNotExhaustive` on a partial event match.
- **Typing** (`controller.md` § The shared surface as a type): the missing
  `AdmissionOptions` definition took longer than any program. The harness
  README records inferred shapes, including quota and denial values. Negative
  controls rejected rate `cost`, wrong arguments to both `run` and `wrap`,
  and `GroupConfig` with just one of `per`/`strategy`. These checks are not
  runtime guarantees.

### What already works well (keep it)

- `README.md` § Which controller do I need? makes starts versus in-flight
  immediately understandable. No unbounded queue default found: `max_queued`
  is explicit, `Reject` is the default, and `UnboundedWait` is an opt-in
  loss of the waiting-room bound.
- `decisions.md` § PY-001/002/004/007/009 — keep explicit task ownership,
  the inline block escape hatch, normal function arguments, exceptions with
  opt-in `capture`, and `ExceptionGroup`. No TS object-input rule, C# token,
  second limiter class or custom effect runtime needed.
- `README.md` § Naming maps the deliberate `aclose`, `JobCancelledError`,
  `retry`, `refresh_timeout`, routing, keyed results and worker omission.
  The required filenames, PY IDs, core category stems, stage literals and
  `attempts` including the first call are consistent.
- `testing.md` § Assert ceilings by their peak and `throughput-controller.md`
  § Composition teach two valuable habits: measure actual work, and don't
  promise atomic two-gate admission from stacked wrappers.

### Author response

Round 1 fixes were started by the first author (98a7cfc, interrupted when its
quota ran out) and finished by the second author. Every finding was re-checked
against the current text. `check.sh` now also runs `ruff format --check` and
`ruff check` with the repository's `python/main/pyproject.toml` rules.

**Blocking**

- B1 — fixed. `Controller` is now the borrowed-gate protocol: `name` and `run`
  only (job options, queries and closing are not shared shapes). Both peers
  satisfy it; `controller.md` § The shared surface as a type shows an
  assignment from each. `AdmissionOptions` is gone.
- B2 — fixed. `limited_submit` removed; submission limiting uses a separate
  controller, and the deadlock is explained.
- B3 — fixed. Retried batches are `policy(gate.wrap(batch))` without
  `controller=` on both accumulator pages and the retry page; the retried call
  is an idempotent read; `wrap` above `retry` is labelled an anti-example
  (INV-6) in `controller.md` § Composition rules and never executed.
- B4 — fixed. `asyncio.CancelledError`, `JobCancelledError` and
  `ControllerClosedError` are terminal: checked before `on`, `classify`, hooks
  and backoff, deferred jobs included; a test asserts one attempt and no
  classifier call. PY-008 and PY-010 updated.
- B5 — fixed. The deferred queue is closed inside the subscription and the
  client lifetime; failures go to dead-letter storage; a clock test observes
  exactly one `RetryFinished`.
- B6 — fixed. The receipt is sent only on `Ok`; rejection, queue-stage
  timeouts and cancel-pending mean "never sent"; an execution timeout or a
  transport failure is "outcome unknown" and is reconciled by idempotency key;
  `aclose` runs in `finally` inside the HTTP client's lifetime.
- B7 — fixed. A complete `ScaledWorkers` recipe keeps retirees until they
  exit, takes no sample while one retires (D-171), isolates step errors, and
  has a 2→1→2 fake-clock test asserting peak ≤ 2 through shutdown.
- B8 — fixed. The key is `(sku, currency)` everywhere, with a test of one SKU
  in two currencies and reversed results.
- B9 — fixed. `integrations.md` § Client disconnects states that a disconnect
  is not a cancellation, shows a body-free disconnect watcher (and when a single
  receive owner is needed), and tests disconnect-while-queued and
  disconnect-after-start separately. README § Runtime model, PY-001 and PY-012
  make the guarantee conditional on actual task cancellation.

**Should fix**

- S1 — fixed. Every `LimitfulError` carries `source` and `job_id`. Plain
  `await` lets a nested controller's error propagate unchanged (compare
  `exc.source`); `capture` wraps everything raised inside the job, including a
  nested `QueueFullError`, in `TaskFailedError`; `unwrap()` re-raises the inner
  error. `controller.md` § Whose error is it? shows both; PY-007 records it.
- S2 — fixed. `map` bounds only its own submissions: `max_pending` defaults to
  `concurrency` on `RateController`, is **required** on `ThroughputController`,
  and is validated against the queue capacity. No "never trips" promise:
  shared-load rejection is raised at the item's position or captured, and
  `Wait` overflow gives backpressure. `controller.md` now opens with the
  grouped controllers' actual `run`/`wrap`/`slot`/query signatures and says
  they have no `map`. PY-022 updated.
- S3 — fixed. `controller.md` § Deduplication holds the only slot with
  `slot()`, waits for `JobQueued`, then submits the duplicate; leaving the block
  releases the slot even on failure. `grouped-rate-controller.md` § Per-group
  batching passes the group wrapper as the batch function, never as `controller=`.
- S4 — fixed. "Idle" and "evictable after the TTL" are separate; at capacity a
  newcomer is refused before `configure_group` runs; the resolver demo has two
  slots; the test checks TTL−ε and TTL with a throughput child that spent credits.
- S5 — fixed. Every gate is released in `finally` (testing, rate, grouped,
  dynamic, provider and adaptive tests); the caller-cancellation test drains
  while still subscribed.
- S6 — fixed. PY-024 defines `settle()` and `advance()` (settle first, step
  through each due deadline in order, settle after each); tests settle or await
  a start event before advancing; Redis recovery is "the first heartbeat that
  answers", advanced by exactly `heartbeat_every`; an event replaces
  `sleep(3600)` in the retry test. `testing.md` uses the same definitions.
- S7 — fixed. A gated example separates queued removal from running
  settlement; `Compensation` and `AffectedItem` are published with tables;
  compensation releases affected items only, covers the failed batch, and
  completes before close.
- S8 — fixed. Every recipe constructs the controller first when the client
  needs it but enters the client first and the controller second, so drain
  finishes before the client closes; the portal recipes register the
  controller's `aclose` last so it runs first; app-owned Redis uses
  `try/finally`; the Starlette middleware's controller is owned by the app
  lifespan through a `create_app()` factory.
- S9 — fixed. `LimitfulCollector` is an async context manager that copies
  frozen snapshots on the event loop every `every` seconds; scrapes read the
  cached tuple. The example stops the HTTP server and unregisters the collector
  before the targets close.
- S10 — fixed. Only controller and accumulator snapshots are export-safe;
  `ProbeSnapshot` field types are tabled with a counts-only `export_counts()`;
  the delivery contract says listeners run on the loop and can delay it, with a
  `QueueHandler` example; PY-016 and `research.md` no longer equate Limitful's
  synchronous listeners with httpx/aiohttp's async hooks.
- S11 — fixed. Without `healthcheck=`, `RedisSynchronization` requires
  `heartbeat_every` and `stale_after` and forwards them; the hostname/PID
  `instance_id` override is gone; the errors example shows a real invalid
  `stale_after`.
- S12 — fixed. `synchronization-provider.md` publishes the provider contract
  (claim identity, claim, granted, denied with `retry_in`, `wait_changed`,
  `status`, snapshot), a duties table, a capability matrix, a complete custom
  provider, and a `ManualClock` denial → queue-wait timeout → release test
  with two controllers. Dynamic groups configure synchronization per
  `GroupConfig`, not on the owner.
- S13 — fixed. The quota reset anchor is `Undecided` (open item); the calendar
  day recipe uses `ManualQuota` plus `adjust_quota`; `snapshot().quota` is
  separate from `available_credits`; signatures (all awaited) are tabled, with
  a boundary test.
- S14 — fixed. Token `cost` and accumulator weights are labelled upper bounds
  (UTF-8 bytes plus framing and `max_tokens`; a tokenizer for exact counts);
  uploads are pre-read with `asyncio.to_thread`, count multipart overhead, and
  use bounded producers instead of `gather` over the outbox.
- S15 — fixed. `on` is narrowed, statuses are classified explicitly,
  `Retry-After` handles seconds, HTTP dates and malformed values with a cap, and
  an overall `asyncio.timeout` bounds the caller; PY-010 A matches.
- S16 — fixed. Handlers map `RejectedError` and `TimedOutError` by stage
  (admission → 429/503, execution separately) around the submission itself;
  the grouped cancellation example asserts the expected stage and re-raises
  everything else.
- S17 — fixed. Sampling starts with the first submission; the quick start has
  sustained demand; tests keep a job running through dwell, a failing policy
  (`AdaptivePolicyFailed`), fallback, and a real out-of-range proposal that is
  clamped; custom reductions are distinguished from one-sample overclock.
- S18 — fixed. `controller.md` § Shutdown by resource is a per-resource matrix
  (controllers, accumulators, deferred retry, probes, providers), including
  waiters at a full queue (`Undecided`, linked) and what a repeated `aclose`
  awaits; it explains that INV-10's "fail with cancellation" is the
  `controller-closed` category (`ControllerClosedError`). README and PY-013 link it.
- S19 — fixed. PY-001 A's sketch puts the ownership boundary after admission,
  retains the task, shields only the running wait, reports late failures, and
  runs `await fn(*args)` in its own coroutine so a bare `Future` works; PY-017 A
  uses that through `cpu.run(lambda: loop.run_in_executor(...))`.
- S20 — fixed. No runtime dependency anywhere: `Self`, `TypeVarTuple` and
  `Unpack` come from `typing` on 3.11; `research.md` and PY-014 distinguish
  PEP 692's 3.12 specification from symbol availability.
- S21 — fixed. PY-025 C is a real pydantic `BaseModel` with
  `ConfigDict(frozen=True)`; PY-006 B shows the options constructor; PY-011 B a
  working `deferred=True` call; PY-019 B eager start plus `aclose`; PY-020 B a
  controller-level selector built on the real API.
- S22 — fixed. The README naming table and PY-016 record `controllerId` →
  `source`, `controller-state-changed` → `StateChanged`, `from/to` →
  `previous/current`, and the dropped `Ms` suffixes; `JobRejected.reason` uses
  `controller-closed` and `group-resolution-failed`; PY-008 covers
  `GroupResolutionError` (a `LimitfulError`, resolver exception as
  `__cause__`); claims keep the TypeScript stems (`SynchronizationClaim`,
  `GrantedClaim`, `DeniedClaim`) and provider events are
  `SynchronizationDegraded`/`SynchronizationRecovered`, both in the table.
- S23 — fixed. `default_group`/`UnmatchedGroupError` are static-only; the
  `GroupConfig` table explains `per=None`, `cost` on a rate child, the clock as
  scheduler, `classify`, and priority/scheduler configuration as `Undecided`
  (linked); `adaptive-capacity-policy.md` explains classification on adaptive
  children.
- S24 — fixed. Flask starts its bridge lazily after the fork and closes it from
  Gunicorn's `worker_exit` (with `atexit` only as fallback); Celery closes on
  `worker_process_shutdown`; the arithmetic now says four prefork processes
  issue at most four geocodes; prose uses `RateController(10, max_queued=1_000)`.

**Nice to have**

- N1 — fixed. The quick start opens with the three-line fragment; the advanced
  section says the simple code keeps working and that per-call options for a
  wrapped function mean calling `run` with the original function.
- N2 — fixed. All stale PY-008/PY-015 anchors corrected; every internal link
  and anchor is checked.
- N3 — fixed. The deferred queue has a defaults table, a `QueueFullError`
  example, drain and cancel-pending clock tests, and composition with a
  limited function; `ScaledWorkers` lists its required arguments and has a
  fake-clock resize test (a fragment only because it imports the class block).
- N4 — fixed. The two `map` variants are separate, alternative programs and
  read files with `asyncio.to_thread`; the SQLite recipe uses
  `contextlib.closing` and notes that cancelling `to_thread` cannot stop a
  running thread.
- N5 — fixed. "Only `run` takes per-call options among the ways to submit a
  **function**"; positional forwarding is compared to
  `loop.run_in_executor`; `aclose` is the only spelling.

Harness after these fixes: `check.sh` → checked=238 passed=238 failed=0
skipped=6 (two implementation sketches and the 3.12-only option in
`decisions.md`, plus three genuine fragments: the three-line quick start, a
`gunicorn.conf.py` hook, and the `ScaledWorkers` test that imports the class).

## Round 2 — 2026-12-19, tester model Claude Fable 5.1

Harness: `docs/python/v1/_dx-harness/check.sh` -> checked=238 passed=238 failed=0 skipped=6

Also printed by the same command: `negative-controls=27 rejected=27 accepted=0
stray=0`. Exit 0. CPython 3.11, Pyright 1.1.414 strict, ruff 0.15.9 with the
repository's rules, real integration wheels. Run from `/`, not the worktree.

What this round verified, without trusting round 1:

- **Stub re-read against every page.** The stub follows the docs: every
  signature, option, event field, error and snapshot a page shows is present
  with the documented shape, and nothing a page forbids is accepted (see the
  controls below). No drift found, so the stub is unchanged. One permissive
  shape *is* what the docs say, and it is the Blocking finding: `RetryPolicy`
  accepts `delay=None, backoff=None`.
- **Negative controls added** (`_dx-harness/negative/controls.py`, run by
  `check.py`). Compiling the published examples proves acceptance only; 27
  marked lines now prove rejection of what the docs say cannot be written: a
  controller without `max_queued`, a throughput controller without `strategy`,
  a dynamic controller without `idle_time_to_live`, `GroupConfig` with `per`
  but no `strategy` (and the reverse), `Wait(500)` positional, a weighted
  accumulator without `over_max`, `retry()` without `attempts`, a coroutine
  object or a sync function passed to `run`, job kwargs on `run`, `cost` on a
  rate controller (also through `RateJobOptions` and a grouped controller),
  `run` without `group=` on both grouped controllers, throughput `map` without
  `max_pending`, `map` on a grouped controller, `wrap(deduplicate_by=...)` as a
  factory, a grouped controller as an accumulator's `controller=`, a bad
  `aclose` mode, a bad `stage`, `Err(error=ValueError())`, `capture(fn)`, and
  unchecked `None` from `estimated_start_at()` and `probe.current()`. Every one
  is rejected; no unmarked line is.
- **Ruff gate proven.** A badly formatted block appended to `testing.md` made
  the run report `not ruff-format clean [ruff format]` and `I001`, count
  `checked=239 passed=238 failed=1`, and exit 1; the page was reverted
  byte-identical (verified with `cmp`). Details in `_dx-harness/README.md`.
- **Four newcomer programs** written from the docs alone in
  `_dx-harness/newcomer/round2/`: `http_api.py`, `inserts.py`, `tenants.py`,
  and `sync_day_one.py` (a non-async script, from `sync.md`). All four passed
  strict Pyright on the first run.
- **Cross-language tables compared** against the Rust and Go READMEs
  (read-only). The README § Siblings Rust column matches the Rust README cell
  for cell. The Go column matches except two wording slips (N4). The one
  substantive gap is the retry delay (B1): Rust and Go refuse to build a retry
  without one; Python's `delay` defaults to `None`.

### Blocking (must fix before v1)

- [B1] `retry-decorator.md` § Options and defaults; `README.md` § Utility map,
  § Naming ("Awaited retry"), § Siblings ("Retry"); `decisions.md` § PY-010 —
  `delay` defaults to `None` and `backoff` defaults to `None`, so
  `@limitful.retry(attempts=3)` builds a policy whose wait between attempts is
  undefined. The table itself says the default delay is `Undecided` (S-002),
  yet the constructor returns normally, which means the implementation must
  invent one: either 0 s (a hot loop against the dependency that just failed,
  the opposite of what a throttled service needs) or a hidden number. The
  author brief forbids inventing an `Undecided` default; Rust
  (`ConfigError::Missing`) and Go (`ErrInvalidConfig`) both require a delay,
  so `retry(attempts=3)` builds in Python and fails in the two sibling
  bindings. The Go README's Python column already shows the delay-less form
  while the Rust README's shows `attempts=3, delay=0.2`. **Fix:** require
  exactly one of `delay=` or `backoff=` at construction (`ValueError("retry
  needs delay= or backoff= while the portable default is Undecided")`), mark
  the `delay`/`backoff` rows **required (one of)**, change the README utility
  map and Siblings cells to `@limitful.retry(attempts=3, delay=0.2)`, say so
  in PY-010 § Decision, and tell the Go author to update their Python column.
  The harness stub will follow the docs once they change (today it mirrors
  the permissive signature, and `negative/controls.py` can then gain
  `limitful.retry(attempts=3)  # expect-error`).

### Should fix

- [S1] `dynamic-group-controller.md` § Options and defaults; `decisions.md`
  § PY-021 — I disagree with the pick. `GroupConfig(limit, ...)` changes what
  its first positional argument *means* based on whether `per` is present:
  `GroupConfig(8, max_queued=100)` is eight in flight, `GroupConfig(8,
  per=1.0, strategy=..., max_queued=100)` is eight starts per second. A reader
  of `configure_group` must scan the keyword list to know which limit a line
  sets, and the type checker only helps through a two-overload `__init__` on
  a dataclass with `init=False`, a shape no other value object in this API
  uses. Rust (`GroupPolicy::rate` / `GroupPolicy::throughput`) and Go
  (`ConcurrencyGroup` / `ThroughputGroup`) both name the policy at the call
  site. **Fix:** two named constructors on the same class,
  `GroupConfig.rate(8, max_queued=100)` and `GroupConfig.throughput(60,
  per=60.0, strategy=SlidingWindow(), max_queued=60)` (or two frozen classes),
  each with only its own keywords; keep D-230's vocabulary in the docstrings.
  Record it in PY-021 and update the README naming row "Dynamic group policy".
- [S2] `controller.md` § `run`: submit one job — the page says a coroutine
  object raises `TypeError` naming the fix, but not what happens when a
  newcomer writes `await orders.run(fetch_order, http, "ord-3", expand=True)`,
  the first thing anyone used to `asyncio.to_thread(fn, *args, **kwargs)`
  will try. Pyright rejects it (negative control), but an untyped caller gets
  an undocumented runtime outcome, and the page has two different answers for
  "bad keyword": a *known* key with a bad value is `InvalidJobOptionsError`
  (`cost` on a rate controller), an *unknown* key is unspecified. **Fix:**
  one sentence in the `run` bullets and one row in § Exceptions by default:
  an unknown keyword raises `TypeError("run() got an unexpected keyword
  'expand'; bind the job's keyword arguments with functools.partial")`, and a
  known `JobOptions` key with an invalid value raises `InvalidJobOptionsError`.
- [S3] `sync.md` § Flask / § Django / § Celery; `decisions.md` § PY-015 — the
  day-one path for a synchronous user is 60–75 lines of bridge code per
  framework (`LazyBridge`, `ExitStack`, LIFO callbacks, Gunicorn preload
  caveats). PY-015 rightly rejects a threaded *twin*, but its consequence
  ("a native sync API is not part of v1") also rules out shipping the bridge
  itself, which is Option A's own 30 lines. **Fix:** ship
  `limitful.sync.LoopThread` (or `Bridge`): `call(fn, *args, timeout=None)`,
  lazy start on first call (so Gunicorn `--preload` is handled once, by the
  library), `close()`, and `async with`-style drain order documented; the
  Flask recipe shrinks to the view plus `bridge = LoopThread()` and
  `bridge.call(rates.run, fetch_rate, http, currency)`. Record the amendment
  in PY-015 § Decision. Also add `## Testing` to `sync.md`: a sync test that
  drives a `ManualClock` through the portal (`portal.call(clock.advance,
  1.0)`), since today a sync user has no deterministic test example at all.
- [S4] `retry-decorator.md` § How it behaves / § Cancellation and deadlines —
  with the default `on=Exception`, `TimedOutError(stage="execution")` is
  retried. An execution timeout means the call *may have happened* (the
  README's own advanced example treats it as "outcome unknown" and
  reconciles), so the default retries a possibly-completed write. D-011 fixes
  the default, so Python cannot change it alone, but the page should say the
  hazard out loud where it says stage timeouts "are retried unless `on` or
  `classify` excludes it". **Fix:** add the sentence "an execution-stage
  timeout is retried by default; for a non-idempotent call exclude it with
  `classify` returning `"caller-error"` for `TimedOutError(stage="execution")`",
  and make the § Exponential backoff recipe's `http_outcome` do exactly that.
- [S5] `controller.md` § `wrap`: bind once, call many times; `decisions.md`
  § PY-002 § Consequences — the decorator-factory form accepts `name=` only:
  `@controller.wrap(deduplicate_by=lambda ...)` is a type error (negative
  control) while `controller.wrap(fn, deduplicate_by=...)` works. The page
  shows `@exports.wrap(name="export-csv")` and never says `deduplicate_by` is
  unavailable in that form, so a newcomer who starts with the decorator and
  later adds deduplication must switch forms and does not know why. **Fix:**
  either state it on the page ("the decorator form takes `name=` only, because
  `deduplicate_by` is typed from the function's parameters, which a factory
  has not seen yet") or accept `deduplicate_by: Callable[..., Hashable]` in
  the factory overload and say it is checked at runtime only.
- [S6] `README.md` § Siblings; `decisions.md` § PY-013 — the Python "Close"
  cell is the only one of the three that shows two spellings (`async with c:`
  or `await c.aclose(mode="cancel-pending")`) while the contract verb is
  `close`, and `aclose` is a recorded deviation. Fine. But the `mode=`
  argument takes string literals (`"drain" | "cancel-pending"`) while every
  other closed choice in the API is a frozen value (`Reject()`, `Wait(...)`,
  `SlidingWindow()`), and the accumulator and weighted pages use strings again
  (`mismatch="fail-batch"`, `over_max="run-alone"`). README § Conventions
  explains only "choices *with parameters* are frozen values". **Fix:** write
  the full rule once in § Conventions ("parameterless closed choices are
  string literals; choices with parameters are frozen values"), and add
  the `mode`, `mismatch`, and `over_max` literals to the naming table so the
  Rust/Go enum names (`Drain`/`CancelPending`, `Strict`/`Flexible`) map to
  them explicitly.
- [S7] `README.md` § Advanced: the same controller, shared and observed —
  `aclose(mode="cancel-pending")` runs in `finally` *outside*
  `with controller.subscribe(report):`, so the `JobRejected` events that
  cancel-pending shutdown produces are never reported, which is the exact
  pattern round 1's B5 fixed on the retry page ("close inside the
  subscription"). The advanced example is the one page every reader sees.
  **Fix:** move `await controller.aclose(mode="cancel-pending")` inside the
  `with` block's `finally`, as `retry-decorator.md` § Deferred retries does,
  and say why in the bullet list below the example.

### Nice to have

- [N1] `README.md` § Quick start — add one bullet: "pass the function and its
  arguments, never a coroutine: `api.run(fetch_user, http, "u-1")`, not
  `api.run(fetch_user(http, "u-1"))`". It is the first mistake a newcomer
  makes, and today it is explained only on `controller.md`.
- [N2] `throughput-controller.md` § Respect an LLM tokens-per-minute budget
  with `cost` — a prompt whose `token_budget` exceeds `TokenBucket(capacity=
  20_000)` fails at submission with `InvalidJobOptionsError`, and the recipe
  neither bounds the prompt nor handles it. Catch it and say "chunk the
  prompt", or validate `token_budget(prompt) <= capacity` before `run`.
- [N3] `throughput-controller.md` § A daily quota on top of the pace —
  `refill_at_vendor_midnight` uses `asyncio.sleep` and `datetime.now(UTC)`,
  so the one recipe about a time boundary is the one that cannot be driven by
  `ManualClock`. Take a `clock` and sleep through `clock.sleep_until`, or say
  explicitly that this loop is wall-clock by design and test it with looptime.
- [N4] `README.md` § Siblings — Go column: "Run one job" says
  `limitful.Call(ctx, c, read)` where the Go README spells it `fn`; "Fan-out"
  says "a bounded channel worker pool or a lazy `iter.Seq2` recipe", while the
  Go README describes a `Map` recipe over `iter.Seq` (`for r := range
  Map(ctx, c, 16, inputs, fn)`) with `iter.Seq2` for lazy reads. Copy the Go
  cells as written.
- [N5] `README.md` § Conventions § Time — mentions `ManualClock` only;
  `settle()` is used in every test on every page and is the thing a newcomer
  cannot guess. Name `limitful.testing` (`ManualClock`, `settle`,
  `EventRecorder`) here and link `testing.md`.
- [N6] Interval naming across pages — `every` (Probe), `evaluate_every`,
  `heartbeat_every`, `resample_every`, `sample_every` versus
  `accumulation_interval` (accumulators). The accumulator name is the
  TypeScript one, so it stays; add a one-line note in the accumulator options
  table ("the window; other utilities call this `every`") so the inconsistency
  reads as inherited rather than accidental.
- [N7] `controller.md` § The shared surface as a type and `probe.md`,
  `synchronization-provider.md` — `ControllerClosedError` is raised by
  `Probe.refresh()` and `provider.scope()` after close, where there is no
  controller. The contract fixes the stem, so keep the class, but say on
  those two pages that the name is the contract's and means "this resource is
  closed", or propose `ClosedError` as an alias in a contract change.
- [N8] `decisions.md` § PY-002 — the page warns against `@controller.wrap` on a
  module-level controller, yet the runtime model says a controller "binds to
  the event loop that first uses it", so in any production server (one loop)
  the module-level form works; only multi-loop test runs break it. Say that
  precisely, and give the test-side remedy (a fixture that replaces the module
  attribute, or a documented `limitful.testing` reset) instead of a blanket
  "avoid". Python users will write the module-level form regardless.

### Devil's advocate

One entry per decision record: the strongest case *against* the pick, then a
verdict. Where the verdict says the pick should change, the concrete fix is a
finding above.

- [DA-PY-001] Every `await` in asyncio is interruptible: `asyncio.timeout(3)`
  around `await api.run(fetch, ...)` is the one thing a Python developer will
  bet stops the request, and Option A makes that bet lose silently (the
  request runs on, holding a pooled connection, and only `JobFinished(
  outcome="cancelled")` says so). `Semaphore`, `CapacityLimiter`, `TaskGroup`
  and every HTTP client propagate cancellation; a controller that detaches
  work into its own task is the odd one out, and a server shutting down has
  no way to stop hundreds of such tasks except `execution_timeout`. Option B
  plus an explicit `asyncio.shield` for the few writes that must finish is the
  idiomatic default, and the siblings are split (Rust: dropping the future
  stops polling; Go: the work keeps a detached context). INV-13 would be met
  by documenting the cancellation *model* per language, as the Rust page
  already does. — Verdict: needs owner decision (already flagged); my lean is
  B for Python, with `run(..., detach=True)` or `controller.spawn` as the
  explicit D-182 form.
- [DA-PY-002] Python's limiter and retry libraries are decorator-first and
  module-level (`@stamina.retry`, `@limits.limit`, `@tenacity.retry`); the pick
  makes the decorator a second-class form that needs a controller to exist
  first, which pushes users into class-based composition roots that most
  Flask/FastAPI code does not have. A controller that binds lazily to the
  first loop already works at module level in production; the prohibition
  protects tests, and a `limitful.testing` reset would protect them too. The
  cost of the pick is that the shortest correct program is not the one the
  docs teach first. — Verdict: pick holds (`run` first, `wrap` at a root), but
  the module-level warning should be made precise (N8).
- [DA-PY-003] C# splits controller from limiter so a one-function controller
  can be typed on its input and closed independently; one Python controller
  that wraps many functions means `snapshot().totals` and events blend every
  function's traffic, and `name=` on each `wrap` is the only way to tell them
  apart. A per-function `Controlled` object (as Rust's `wrap` returns) would
  carry its own counters. — Verdict: pick holds; per-function statistics can
  be added to `JobFinished` consumers without a second class.
- [DA-PY-004] `run(fn, *args)` with no job kwargs forbids the most common
  Python call shape (`fetch(http, user_id, expand=True)`) forever, because the
  keyword namespace is spent on `JobOptions`; `functools.partial` on every
  such call is ceremony `asyncio.to_thread` never asks for. Option B (a
  separate options view, `controller.options(priority=2).run(fn, *args,
  **kwargs)`) would keep the whole signature. — Verdict: pick holds
  (`run_in_executor` and `anyio.start_soon` set the same precedent, and
  `wrap` keeps full signatures), provided S2 documents the runtime error.
- [DA-PY-005] A `TypedDict` for keyword options is the least discoverable
  option shape in Python: nothing in `RateJobOptions` is visible at the call
  site, `**interactive` reuse needs an annotation, and PEP 692 is a 3.12
  specification being used on a 3.11 floor. A frozen `JobOptions` dataclass
  passed as `options=JobOptions(priority=2)` is one name, visible in
  signatures, identical to Rust's `run_with(JobOptions, fut)` and Go's
  `DoWith(ctx, JobOptions{...}, fn)`, and would leave `**kwargs` free for the
  job (DA-PY-004). — Verdict: pick holds narrowly: `priority=2, deadline=0.5`
  is what a newcomer types first and the type checker does catch `cost` on a
  rate controller (negative control); revisit together with PY-004 if job
  kwargs become a recurring request.
- [DA-PY-006] Requiring `max_queued` on every constructor puts an undecided
  project question in front of every newcomer on line one, and the number
  they type (100, 1_000) is as invented as any default would be, only now by
  people who know less. A derived rule (`4 × concurrency`) with a loud note
  would be safer than forcing a guess. — Verdict: pick holds as a parity
  decision (Rust and Go do the same) and because the owner item is open; the
  cost is real and the README says so.
- [DA-PY-007] D-185 is an accepted owner decision, and the pick asks to
  supersede it for one language. `Ok | Err` with `match` is the one place the
  Python surface reads like Rust: nested patterns such as
  `Err(error=TaskFailedError(cause=httpx.HTTPStatusError() as refused))` are
  three levels deep, and trio's `outcome` names (`Value`/`Error`) were
  rejected for Rust's. A Result default would make every wrapped function
  return `Ok[T] | Err`, which the docs rightly call unacceptable; but Option C
  (`try_run`) or dropping `capture` entirely in favour of plain `except` are
  both more Pythonic than a second vocabulary. — Verdict: needs owner decision
  (already flagged); I agree with A, and would keep `capture` but consider
  trio's `Value`/`Error` names or `Outcome` to avoid the Rust accent.
- [DA-PY-008] `JobCancelledError` and `ControllerClosedError` are ordinary
  `Exception`s, so a plain `except Exception: log and continue` swallows a
  library cancellation, which asyncio deliberately makes impossible for its
  own `CancelledError` (a `BaseException`). Every consumer (retry, adaptive
  classification, user code) must special-case them, and the retry page
  needed a round-1 blocking fix precisely because one forgot. A
  `BaseException` subclass would make the terminal nature structural. —
  Verdict: pick holds: a `BaseException` would escape `TaskGroup` and
  `except Exception` handlers in ways that break servers, which is worse than
  asking consumers to name two classes.
- [DA-PY-009] `ExceptionGroup` makes the common case harder: `except
  httpx.ConnectError` no longer catches an exhausted retry of connect errors,
  `except*` is unfamiliar and cannot be mixed with `except` in one `try`, and
  tracebacks print every attempt. stamina and tenacity re-raise the last
  exception and users have not complained. — Verdict: pick holds: D-017
  requires every attempt, and `RetryExhaustedError.last` plus `except*`
  recover both ergonomics.
- [DA-PY-010] A decorator that is also a frozen value, a wrapper and a runner
  is three APIs under one name, and `policy(fn)` versus `policy.run(fn, *a)`
  will be confused. `with_retry(fn, **options)` (TypeScript's shape) is one
  function. More seriously, the pick's signature lets `retry(attempts=3)`
  build with no delay (B1). — Verdict: pick holds for the policy shape;
  pick should change for the delay default: require one of `delay`/`backoff`
  (B1).
- [DA-PY-011] `DeferredRetryQueue` is a second queue with its own `max_queued`,
  snapshot and events for a case (`fire and forget`) that asyncio users
  already express as `tg.create_task(policy(fn)(...))`; the resource exists
  only because the spec names it (D-014). Shipping it means two ways to retry
  and a dead-letter boundary that is still `Undecided`. — Verdict: pick holds:
  a `TaskGroup` cancels siblings on the first terminal failure and bounds
  nothing, so the resource earns its place; keep it small.
- [DA-PY-012] No cancellation field means the only way to cancel one queued
  job is to hold its task, which `wrap` callers and `map` consumers never see;
  Rust and Go both offer an explicit signal. A `cancellation: asyncio.Event`
  key in `JobOptions` would give grouped shutdown of a subset of jobs. —
  Verdict: pick holds: an event-based second path would be bypassed by every
  `asyncio.timeout` anyway, and subset cancellation is a `TaskGroup` per
  subset.
- [DA-PY-013] `aclose` deviates from the contract verb and from Rust/Go's
  `close`; `asyncio.Server`'s `close()` + `await wait_closed()` is the stdlib
  precedent for a stateful async resource and lets a signal handler (sync)
  begin shutdown. — Verdict: pick holds: `aclose` is what httpx, redis-py and
  async generators use, and an un-awaited `close()` coroutine is a silent
  no-op bug; `loop.create_task(c.aclose())` serves the signal-handler case.
- [DA-PY-014] anyio is already installed in every FastAPI, Starlette and httpx
  application, gives Trio support and cancel scopes for free, and would make
  PY-001 Option A impossible (no free-floating tasks), which some would call a
  feature. A 3.11 floor forces `TypeVar` boilerplate the docs apologise for.
  — Verdict: pick holds: zero dependencies for a library that bounds things
  is the right trade, and 3.11 is the oldest version with `TaskGroup` and
  `except*`; revisit the floor at 3.11's end of life.
- [DA-PY-015] Half of Python's deployed web code is synchronous, and the pick
  hands those users 75 lines of bridge boilerplate with Gunicorn caveats as
  their day one, while a sync-first user of `limits` or `pyrate-limiter`
  writes one decorator. A threaded twin is expensive, but the bridge itself is
  not. — Verdict: pick holds (async-only core); pick should change in one
  consequence: ship the bridge (S3).
- [DA-PY-016] Synchronous callbacks on the event loop are the oldest footgun
  in asyncio observability: one slow listener delays every job, and the page
  must teach `QueueHandler` to make logging safe. `async for event in
  controller.events(maxsize=1000)` with an explicit overflow policy is how
  aiohttp's tracing consumers and most channel-based designs (Go's
  `Subscribe(buffer)`) work. — Verdict: pick holds: a stream needs a buffer
  that drops or blocks, and the spec's delivery guarantee is "every event";
  the documented listener duty is the honest trade.
- [DA-PY-017] Rust and Go keep `ParallelWorkers`; INV-13 wants identical
  behaviour across bindings, and the `PW-*` cases are part of the matrix. The
  Python page replaces the utility with an 80-line `ScaledWorkers` class that
  users must copy and maintain, and round 1 found a real bug in the first
  version of that very class, which is the argument *for* shipping it. The
  name is the only thing asyncio makes untrue, and a name is cheap to change
  (`TaskWorkers`). — Verdict: needs owner decision: ship it as an asyncio
  utility under an honest name (so the `PW-*` cases apply) or keep the
  omission with TypeScript; the current middle ground, a tested recipe the
  docs disown, is the weakest of the three.
- [DA-PY-018] Returning `Exception` instances inside the result list makes
  `list[T | Exception]` the type of every batch function, forbids an exception
  as a legitimate value, and leans on the DataLoader convention that most
  Python users have never seen (it is a GraphQL idiom). A `Mapping[I, Ok[T] |
  Err]`, or raising a `BatchFailures` exception group, would be typed and
  explicit. — Verdict: pick holds: the per-item exception is the simplest
  thing that works, `key=` covers reordering, and the forbidden case is
  documented.
- [DA-PY-019] TypeScript and Go start a probe on creation, so `Probe(read,
  every=5)` in a FastAPI lifespan is one line there and an extra `async with`
  nesting level here; `ProbeScheduler` doubles that. Eager start plus
  `aclose()` is what `asyncio.create_task` users expect. — Verdict: pick
  holds: an orphaned background task reading through a closed HTTP client is
  exactly the bug `async with` prevents, and `AsyncExitStack` flattens the
  nesting.
- [DA-PY-020] Per-wrapper `group_by` scatters routing policy across every
  call site; TypeScript and Go centralise it on the controller, so a change in
  tiering is one edit. With several wrapped functions per controller, the
  Python user must write the same lambda shape repeatedly or build a helper. —
  Verdict: pick holds: `ParamSpec` typing of each selector is worth more than
  centralisation, and `run(..., group=...)` stays explicit.
- [DA-PY-021] One `GroupConfig` whose first positional argument means
  "concurrency" or "credits per period" depending on a later keyword is
  `open()`-style overloading applied to a safety-critical number, and it is
  the only overloaded `__init__` in the API. Both siblings name the policy at
  the call site. — Verdict: pick should change to two named constructors (S1).
- [DA-PY-022] `map` is API surface no other binding has, for a problem
  (`QueueFullError` from a naive `gather`) that is correct behaviour the docs
  could simply teach, as Rust (`buffer_unordered`) and Go (a recipe) do. It
  also hides a trap: a mapped function that itself calls `run` on the same
  controller nests a job inside a job, which `controller.md` warns about only
  in § Composition rules. — Verdict: pick holds: Python has no standard
  bounded fan-out combinator, and `map` makes the obvious code correct; add
  the nesting warning beside `map`.
- [DA-PY-023] Extras in one distribution tie the OTel and Prometheus adapters
  to the core's version and release cadence, which is why the OpenTelemetry
  ecosystem publishes `opentelemetry-instrumentation-*` separately; D-091 can
  be read as requiring a separate package. — Verdict: pick holds for v1 (one
  changelog, one CI); the DR already names the switch if the owner reads
  D-091 the other way.
- [DA-PY-024] A `Clock` seam on every constructor is a parameter users must
  thread through dependency injection, and `settle()`/`advance()` are a small
  virtual-time runtime whose exact semantics every test depends on; looptime
  (or a paused-loop fixture like tokio's `start_paused`) would test user code
  and library alike with no seam. — Verdict: pick holds: D-103 makes the
  clock public API on purpose, looptime is documented as compatible, and the
  defined `advance` semantics are what made every page's tests deterministic.
- [DA-PY-025] Protocols for every seam mean no shared base behaviour (a custom
  provider re-implements `Subscription` bookkeeping by hand, as
  `synchronization-provider.md` § Write your own provider shows), and frozen
  slotted dataclasses for exceptions are an unusual combination (`Exception`
  already has `args` and `__dict__`). ABCs with default method bodies would
  save provider authors code. — Verdict: pick holds: D-104 bans inheritance as
  the extension mechanism, and a small `limitful.providers.ListenerSet` helper
  can be offered without a base class.
- [DA-PY-026] The owner's mental model is Effect-TS; translating only its
  "properties" and rejecting `pipe` means a user cannot stack policies
  declaratively (`retry | throughput | concurrency`) as one value they can
  pass around, test, and reuse; decorators stacked in source order are the
  only composition, and the order is a correctness rule the docs must keep
  repeating (INV-6). A small `Policy` combinator (`RetryPolicy >> controller`)
  would make the right order the only writable one. — Verdict: pick holds:
  a combinator algebra would be a second language in a Python codebase; keep
  the decorator order as a documented rule, and consider a lint-style runtime
  check that `wrap` is never applied around a `RetryPolicy`-wrapped function
  (the anti-example), which the library can detect through `__wrapped__`.

### Newcomer friction log

- **HTTP** (`newcomer/round2/http_api.py`): my first instinct was
  `api.map(attempt, skus, capture=True)` with `attempt` retrying `api.run`
  inside, which nests a job inside a job on the same controller; the warning
  lives in `controller.md` § Composition rules, not next to `map`. To retry a
  missed start deadline I had to add `RejectedError` and `TimedOutError` to
  `on=`, because the recipes narrow `on=` to httpx errors and the retry page
  only says stage timeouts are retried "unless `on` excludes it". I ordered
  `except TimedOutError` before `except TimeoutError` because `controller.md`
  told me to; without that line I would have mislabelled Limitful's timeouts
  as my own budget. Per-request cancellation is `asyncio.timeout`, with the
  README's reminder that a started attempt is not stopped.
- **SQLite** (`newcomer/round2/inserts.py`): backpressure for producers is
  `overflow=Wait(max_waiting=...)`, found in the accumulator options table, not
  the quick start; `WaitingRoomFullError` is the outcome I then had to handle.
  Where to put `subscribe` relative to `async with writer` I learned from the
  retry page's deferred section, not from `async-accumulator.md`.
  `committed += await writer.submit(...)` on a `bool` result reads oddly;
  returning the row count per batch is not possible because results are per
  item.
- **Tenants** (`newcomer/round2/tenants.py`): `GroupConfig(starts, per=1.0,
  ...)` is where I noticed the positional `limit` changes meaning (S1). `run`
  takes positional job arguments only, so the tenant id travels into
  `backend()` as a closure while `group=tenant_id` routes; a reader sees the
  same value twice. The `QueueHandler` pattern from `observability.md` pasted
  in unchanged. `JobRejected.group` is `str | None`, which `logging`'s `extra`
  accepts without a cast.
- **Sync** (`newcomer/round2/sync_day_one.py`): `sync.md` was enough to write
  a working script in 60 lines, but I had to decide the drain order
  (`orders.aclose` before `http.aclose`) from prose and had no test example
  for a sync caller (S3). `portal.call(lambda: httpx.AsyncClient(base_url=...))`
  is needed because `portal.call` forwards positional arguments only, same as
  `run`. Typing of `portal.call(orders.run, fetch_status, http, order_id)`
  worked unaided.
- **Typing**: all four programs passed strict Pyright on the first run. The
  negative controls took longer than the programs: pyright cascades "type of
  `_` is unknown" onto the line *after* a failed `map` call, so a control must
  not use the result of the expression it is testing.

### What already works well (keep it)

- The round-1 fixes hold: every composition example keeps retry outside the
  gate, every queue is bounded, `UnboundedWait()` is explicit and unused, and
  the deferred queue drains inside its subscription.
- `controller.md` is now a real contract page: the grouped-versus-peer table
  at the top, the `map` promise list, § Whose error is it?, and the shutdown
  matrix each answered a question I had before I could ask it.
- Negative controls confirm the type surface is as strict as the prose:
  `cost` cannot reach a rate controller even through `RateJobOptions`, a
  grouped controller cannot be mistaken for a `Controller`, and both absence
  types (`estimated_start_at()`, `probe.current()`) force a `None` check.
- `limitful.testing` (`ManualClock`, `settle`, `EventRecorder`) and the
  defined `advance()` semantics in PY-024 make every page's test readable
  without a sleep; the "release the gate in `finally`" habit is everywhere.
- The README § Siblings table is accurate against both sibling READMEs apart
  from the retry delay (B1) and two Go wording slips (N4); the naming table
  links a decision for every deviation from the contract.

### Author response

Every finding was re-checked against the current text. Two of the changes
(S1 `GroupConfig` constructors, S3 the shipped sync bridge) were drafted in
parallel and merged; the full harness was re-run after the merge:
`check.sh` → checked=245 passed=245 failed=0 skipped=6, and
`negative-controls=37 rejected=37 accepted=0 stray=0` (the 27 round-2 controls
kept; the two old `GroupConfig(per=...)` controls replaced by six for the new
constructors; two retry-delay controls and four `LoopThread` controls added).

**Blocking**

- B1 — fixed. `limitful.retry(...)` requires exactly one of `delay=` or
  `backoff=`; neither or both is a `ValueError` at construction, and two
  overloads make the type checker reject both forms first
  (`limitful.retry(attempts=3)  # expect-error` is now a control). The
  retry page's options table marks them **required (one of)**, its quick
  start says why, PY-010 § Decision and § Consequences record it, the README
  utility map, naming table, and Siblings cells read
  `@limitful.retry(attempts=3, delay=0.2)`, and the retry-delay default is a
  row in [Owner decisions needed](./decisions.md#owner-decisions-needed)
  beside `max_queued`. The Go author should update the Go README's Python
  column, which still shows `@limitful.retry(attempts=3)`.

**Should fix**

- S1 — fixed. `GroupConfig.rate(limit, *, max_queued, ...)` and
  `GroupConfig.throughput(limit, per, *, strategy, max_queued, ...)` name the
  policy where the limit is written; there is no public `GroupConfig(...)`;
  the value keeps D-230's `limit` and nullable `per`. PY-021 is rewritten
  (the old one-class shape is now a rejected option), the pages, newcomer
  programs, and controls use the new shape, and the README naming row says so.
- S2 — fixed. `controller.md` § `run` says an unknown keyword (`expand=True`)
  raises `TypeError` naming `functools.partial`, and a known key with a bad
  value raises `InvalidJobOptionsError`; § Exceptions by default has both rows.
- S3 — fixed. The bridge ships in the core as `limitful.sync.LoopThread`:
  nothing starts at construction, the first use in a process starts the loop
  thread and enters your lifespan (so Gunicorn `--preload` and Celery forks are
  handled by the library), `call`/`submit`/`close`, and close drains in the
  lifespan's own `async with` order. Flask, Django, and Celery recipes shrink to
  a lifespan plus `bridge.call(...)`; anyio's portal stays as an alternative;
  `sync.md` § Testing drives a `ManualClock` through the bridge from a sync
  test. PY-015 is amended (a threaded twin is still rejected).
- S4 — fixed. The retry page says out loud that an execution-stage timeout is
  retried by default (D-011) although the call may have happened, and the
  backoff recipe's `http_outcome` classifies `TimedOutError(stage="execution")`
  as `"caller-error"` while retrying queue-stage timeouts.
- S5 — fixed. `controller.md` and PY-002 state that the decorator-factory form
  takes `name=` only, because `deduplicate_by` is typed from parameters the
  factory has not seen; a `Callable[..., Hashable]` factory was rejected as
  runtime-only checking.
- S6 — fixed. README § Conventions states the one rule: if any member of a
  closed choice carries parameters, all members are frozen values
  (`Reject()`/`Wait(...)`, `SlidingWindow()`/`TokenBucket(...)`); if none can,
  it is a string literal (`mode`, `over_max`, `mismatch`), with the Rust and Go
  enum names mapped (`Shutdown::Drain`, `limitful.Drain`;
  `OverMaxPolicy::RunAlone`, `Strict`/`Flexible`). The naming table gains the
  `mismatch` row. (The rule as suggested, "parameterless choices are
  literals", would contradict `Reject()` and `SlidingWindow()`.)
- S7 — fixed. The advanced example closes inside the subscription's `finally`,
  still inside the client's lifetime, and the bullets below it say why.

**Nice to have**

- N1 — fixed: the quick start has the function-not-coroutine bullet.
- N2 — fixed: the token recipe checks `token_budget(prompt) <= BURST_TOKENS`
  before `run` and says to split the prompt.
- N3 — fixed: the midnight refill is wall-clock by design (calendar time no
  `Clock` models), takes an injectable `now=`, and the page says to test it
  with looptime.
- N4 — fixed: the Siblings table was re-synced cell by cell with both sibling
  READMEs; Go's fan-out is labelled a `Map` recipe on its channels page and
  Rust's the standard `buffer_unordered` combinator, both "no library API".
- N5 — fixed: § Conventions § Time names `limitful.testing` (`ManualClock`,
  `settle`, `EventRecorder`).
- N6 — fixed: the accumulator options table says `accumulation_interval` is
  TypeScript's name and other utilities say `every`.
- N7 — fixed: `probe.md` and `synchronization-provider.md` say the class is
  the contract's `controller-closed` category and means "this resource is
  closed".
- N8 — fixed: `controller.md` says a module-level controller works in a
  one-loop server and breaks only with several loops or a test clock, and
  gives the session-scoped-loop remedy; PY-002 records it.

**Devil's advocate**

- DA-PY-001 → pick holds (still **needs owner decision**): the reviewer's
  "inline by default plus an explicit detached form" is now Option D in PY-001
  with its own comparison column and a "why not D" paragraph; A wins on
  safety by default (a forgotten detach half-completes a payment), and the
  owner table shows the reviewer's lean.
- DA-PY-002 → pick holds because `run` is the one shape that carries per-call
  options and binding at a root also admits a test clock; the module-level
  warning is now precise (N8).
- DA-PY-003 → pick holds because `name=` already labels every event a
  wrapper causes, so per-function counts come from `JobFinished.task_name`;
  a second class would split one budget's lifecycle in two.
- DA-PY-004 → pick holds because positional forwarding plus keyword-only
  library options is the `run_in_executor`/`start_soon` precedent and `wrap`
  keeps full signatures; S2 now documents the runtime error.
- DA-PY-005 → pick holds narrowly because `priority=2, deadline=0.5` is what a
  newcomer types first and the `TypedDict` still rejects `cost` on a rate
  controller; PY-005 § What would change now names the job-kwargs pressure and
  ties a revisit to PY-004.
- DA-PY-006 → pick holds because a required `max_queued` is the only bound
  nobody invented, matching Rust and Go; the cost is acknowledged and the
  value is in the owner table.
- DA-PY-007 → pick holds (still **needs owner decision**): the reviewer's
  case is folded in as Option D (exceptions only) with a comparison column,
  and the `Ok`/`Err` versus trio `Value`/`Error` naming is named as a smaller
  owner choice; A keeps a value form because `map(capture=True)`,
  `RetryFinished.outcome`, and batch results need one anyway.
- DA-PY-008 → pick holds because a `BaseException` would escape `TaskGroup`s
  and `except Exception` handlers that servers rely on; retry and
  classification name the two terminal classes explicitly.
- DA-PY-009 → pick holds because D-017 requires every attempt, and
  `RetryExhaustedError.last` plus `except*` recover the single-exception
  ergonomics.
- DA-PY-010 → changed: exactly one of `delay`/`backoff` is now required (B1).
  The policy shape holds. A controller around a `limitful.retry` function stays
  accepted, as the neutral design allows (see DA-PY-026).
- DA-PY-011 → pick holds because a `TaskGroup` cancels siblings on the first
  failure and bounds nothing; the queue stays small.
- DA-PY-012 → pick holds because an event-based token would be bypassed by
  any `asyncio.timeout` around the call; subset cancellation is a `TaskGroup`
  per subset.
- DA-PY-013 → pick holds because `aclose` is the httpx/redis-py/async-generator
  spelling and an un-awaited `close()` coroutine silently skips shutdown; a
  signal handler uses `loop.create_task(c.aclose())`.
- DA-PY-014 → pick holds because zero dependencies suits a library that bounds
  other code, and 3.11 is the oldest version with `TaskGroup` and `except*`;
  the floor is revisited at 3.11's end of life.
- DA-PY-015 → changed: the core stays async-only and a threaded twin is still
  rejected, but the bridge now ships as `limitful.sync.LoopThread` (S3).
- DA-PY-016 → pick holds because the delivery guarantee is "every event", and
  a stream must drop or block; the listener's duty to stay fast is documented
  with a `QueueHandler` example.
- DA-PY-017 → pick holds narrowly, now marked **needs owner decision**: the
  reviewer's "ship it under an honest name" is Option D (`TaskWorkers`) in
  PY-017 with a parity row in the comparison, and PY-017 is in the owner table
  with the reviewer's lean.
- DA-PY-018 → pick holds because per-item exceptions are the simplest typed
  shape that works, `key=` covers reordering, and the forbidden case
  (an exception as a value) is documented.
- DA-PY-019 → pick holds because an eagerly started probe can outlive the
  client it reads through; `AsyncExitStack` flattens the nesting.
- DA-PY-020 → pick holds because each `group_by` is type-checked against its
  own function's parameters, and `run(..., group=...)` stays explicit.
- DA-PY-021 → changed: `GroupConfig.rate(...)` and
  `GroupConfig.throughput(...)` name the policy at the call site, as Rust and
  Go do (S1).
- DA-PY-022 → pick holds because Python has no standard bounded fan-out
  combinator; the nesting warning now sits beside `map`, which also says that
  mapping a `limitful.retry` function is the usually-wrong order.
- DA-PY-023 → pick holds for v1 (one version, one changelog); PY-023 already
  names the switch if the owner reads D-091 as "separate packages".
- DA-PY-024 → pick holds because D-103 makes the clock public API, and the
  defined `advance()` semantics are what make every page's tests
  deterministic; looptime stays documented for code that sleeps on its own.
- DA-PY-025 → pick holds because D-104 bans inheritance as the extension
  mechanism; a composition helper such as a `ListenerSet` for provider authors
  can be added later without a base class, and is not needed for v1.
- DA-PY-026 → pick holds because a combinator algebra would be a second
  language. The reviewer's runtime check is **not** adopted: the neutral design
  allows retry inside the limiter ("use it only when a slot must represent a
  whole logical operation") and leaves composition order to the caller, so a
  Python-only refusal would break INV-13. It is recorded as [PY-027](./decisions.md#py-027-should-a-controller-refuse-a-retrying-function), coded both
  ways and marked **needs owner decision**, with recommendation A (accept and
  document). The docs label the order "usually wrong" and show its one
  legitimate use.

**Correction after the coordinator's review.** A first version of this
response made `wrap`, `run`, `map`, and an accumulator's `controller=` refuse a
`limitful.retry` function with a `TypeError`. That diverged from the neutral
design ([architecture § Retry inside the limiter](../../architecture.md#retry-inside-the-limiter--rarely-what-you-want),
[design-principles § Composability](../../design-principles.md#composability))
and from Rust and Go, so it was withdrawn: the order is accepted and documented
as usually wrong, with an example of the legitimate use in
`retry-decorator.md` § Composition, and the refusal is the owner question
[PY-027](./decisions.md#py-027-should-a-controller-refuse-a-retrying-function). The same correction softens round 1's B3 wording: the
inverse order is "usually wrong", not "never"; the recommended composition
(`policy(gate.wrap(batch))`, retry above `wrap`) is unchanged. The negative
controls now include an unmarked line proving the order type-checks.

