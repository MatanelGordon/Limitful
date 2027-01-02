# Decision Log

Durable design decisions for Limitful, consolidated from `CLAUDE.md`, the
round-3 design grooming Q&A (`Q&A-Round-3.md`), and the approved consolidated
round-3/round-4 source. Each entry states what was decided and what it costs.
Superseded and rejected positions are preserved rather than deleted, because the
reasoning is what stops them being re-proposed.

**Consolidated:** 2026-10-03. **Status of the project:** design stage, no
implementation ([testing.md § Implementation status](./testing.md#implementation-status)).

**Status values.** `Accepted` — settled. `Accepted, with open items` — the
direction is settled but named details are not. `Superseded` / `Rejected` — see
[Superseded and rejected](#superseded-and-rejected).

- [RateController and the core ceiling](#ratecontroller-and-the-core-ceiling)
- [Retries](#retries)
- [ParallelWorkers](#parallelworkers)
- [Queue and admission](#queue-and-admission)
- [Accumulators](#accumulators)
- [Weighted batching](#weighted-batching)
- [Grouping](#grouping)
- [Lifecycle](#lifecycle)
- [Distributed coordination](#distributed-coordination)
- [Observability](#observability)
- [Project-wide](#project-wide)
- [TypeScript binding](#typescript-binding)
- [Shared controller contract](#shared-controller-contract)
- [DynamicGroupController](#dynamicgroupcontroller)
- [Supervision, flushing, and shares](#supervision-flushing-and-shares)
- [Outcome classification and adaptive presets](#outcome-classification-and-adaptive-presets)
- [Provider capabilities](#provider-capabilities)
- [Roadmap and scope](#roadmap-and-scope)
- [Consolidated library contracts](#consolidated-library-contracts)
- [Documentation site](#documentation-site)
- [Superseded and rejected](#superseded-and-rejected)
- [Unresolved items](#unresolved-items)

## RateController and the core ceiling

### D-001 RateController limits by concurrency, not by time window

**Status:** Accepted · **Source:** `CLAUDE.md` § RateController

**Context.** "Rate limiter" usually implies a time window, and the name invites
that reading.

**Decision.** `RateController` enforces its limit by **concurrency**: up to `N`
concurrent jobs in flight at any moment, pulling from the bounded queue as slots
free. It is not a fixed window, a sliding window, or a token bucket, and there is
no per-second cap. 1,000 jobs arriving in the first millisecond are processed at
whatever speed the concurrency configuration allows. Limitful implements a
deliberate subset of Bottleneck; minimum job spacing is not a goal.

**Consequences.** Burst smoothing is not available from this utility. A per-second
limiter would be entirely different logic and remains
[unresolved](#unresolved-items).

### D-002 N is the hard global in-flight ceiling

**Status:** Accepted, clarified for coordinated operation by [D-202](#d-202-coordinated-ratecontroller-uses-divided-allocation-only) · **Source:** Q&A Q2; `CLAUDE.md` § RateController

**Context.** `RateController` runs on `ParallelWorkers`, whose worker count is
sampled from a user function. If that count drove capacity, a sampler could
silently raise the limit.

**Decision.** During normal coordinated operation the configured `N` is the hard
global in-flight ceiling. The sampled worker count only **divides that fixed
budget** among workers; it must never increase total allowed in-flight work, and
any requested count is clamped to `N`.

**Consequences.** Enforcement lives in slot acquisition, never in trusting the
worker count. Across coordinated instances, an accurate synchronizer keeps `N` exact; with a
loose synchronizer each instance enforces its own share and the total can briefly
exceed `N` while membership changes propagate ([D-204](#d-204-every-backend-has-an-accurate-and-a-loose-synchronizer)). During a synchronization outage the guarantee weakens to a
finite, reported local share, exceeded only by a bounded amount
([D-199](#d-199-losing-the-synchronization-backend-never-stops-the-application)).

### D-003 Queues are always bounded

**Status:** Accepted, with open items · **Source:** `CLAUDE.md` § RateController, § Queues and Data Reliability

**Decision.** Every internal queue is bounded, with configuration for maximum
queued items, timeouts, and an overflow strategy. Unbounded growth causes serious
memory problems at larger scale, and worse when the service is stacked on
something more constrained.

**Open.** The default capacity value is not chosen.

### D-004 RateController never retries

**Status:** Accepted · **Source:** `CLAUDE.md` § RateController

**Decision.** `RateController` does not support retries at all. Retry logic lives
in the separate, composable [RetryDecorator](./utilities/retry-decorator.md).

**Consequences.** Users wanting retries compose two utilities, and the composition
order is a documented decision
([architecture.md § Composition](./architecture.md#composition-guidance)). The
limiter stays a limiter.

### D-005 A failing task is isolated to itself

**Status:** Accepted · **Source:** `CLAUDE.md` § RateController

**Decision.** A task that throws is isolated to that single task: the failure is
surfaced via the error event and to its own caller, and the queue and workers
continue unaffected. One task failing never disrupts the rest.

## Retries

### D-010 The retry budget is named Attempts and includes the initial execution

**Status:** Accepted, with open items · **Source:** Q&A Q8 and its addendum

**Context.** "3 retries" is ambiguous: three executions, or four?

**Decision.** The public configuration field is **`Attempts`** — or equivalent
total-attempts wording — and it **includes the initial execution**. `Attempts = 3`
means at most three executions overall. It is never named `Retries` and never
described as a retry count.

**Consequences.** `Attempts = 1` means retrying is off. Supersedes
[S-001](#s-001-retry-count-semantics).

**Open.** The default value.

### D-011 RetryDecorator retries every ordinary failure by default

**Status:** Accepted, with open items · **Source:** Q&A Q7

**Decision.** With no retry predicate supplied, retry every ordinary failure
automatically. A simple fixed delay must be configurable **without defining any
predicate at all**. Advanced users opt into complex, explicit retry conditions.

**Consequences.** The friendly path requires no predicate, which is the whole
point ([D-102](#d-102-progressive-disclosure-sensible-defaults-advanced-opt-in)).

**Open.** The cross-language definition of an "ordinary failure".

### D-012 Cancellation is terminal during retry

**Status:** Accepted · **Source:** Q&A Q6

**Decision.** Cancellation immediately stops retry and backoff, is never retried,
and **can never be overridden by the user's retry predicate**. The predicate is
not consulted for cancellation at all.

**Consequences.** A retry-everything predicate still cannot resurrect a cancelled
operation. This is a rule, not a default.

### D-013 A retrying job releases its concurrency slot during backoff

**Status:** Accepted · **Source:** Q&A Q4; `CLAUDE.md` § Retry Decorator

**Context.** If one logical job kept its in-flight slot across every attempt and
delay, a retry storm would park every slot in a sleep.

**Decision.** A failed attempt releases its in-flight slot **before** waiting.

**Consequences.** Backoff is free of concurrency cost, and retry-outside-limiter
becomes the recommended composition.

### D-014 Two retry API styles: awaited and deferred

**Status:** Accepted, with open items · **Source:** Q&A Q4

**Decision.** Support both an **awaited retry path**, and a **deferred
fire-and-forget retry path** that places failed work into a delayed /
dead-letter-style queue and reports ultimate success or failure through an event.

**Open.** The exact API shape and naming, and the boundary between a delayed retry
queue and terminal dead-letter storage.

### D-015 Awaited retries re-enter normal admission

**Status:** Accepted, with open items · **Source:** Q&A Q5

**Decision.** Awaited retries re-enter normal admission rather than bypassing it,
acquiring a new in-flight slot for each attempt.

**Open.** What happens when a retry re-enters a **full** bounded queue.

### D-016 Retry scheduling priority is configurable

**Status:** Accepted, with open items · **Source:** Q&A Q5

**Decision.** Three modes: **full retry prioritization** (the retry jumps ahead),
**no prioritization** (normal queued work goes first), and **probabilistic
prioritization** (a configurable probability `X` decides). The goal is timely
retries that never starve normal queued jobs.

**Open.** The default mode, and exact arbitration and starvation guarantees for
all three. Probabilistic mode requires an injectable random source for
deterministic tests.

### D-017 Exhausted retries surface an aggregated error

**Status:** Accepted · **Source:** `CLAUDE.md` § Retry Decorator

**Decision.** Wherever possible, return an aggregated exception — the combination
of **all** errors encountered during the retry attempts, not only the last.
Per-attempt hooks and callbacks give full visibility; backoff is computed from a
context of the item, the received error, and current metrics.

**Open.** Whether the aggregate includes errors from attempts the predicate
declined to retry.

## ParallelWorkers

### D-020 Worker count comes from a user sampling function

**Status:** Accepted, with open items · **Source:** `CLAUDE.md` § Parallel Workers

**Decision.** The number of active workers is determined by a user-supplied
sampling function plus a sample interval. The function receives a context of
metrics and data and returns the desired number of active workers at that
evaluation.

**Consequences.** Scaling policy is injected, not configured by enum
([design-principles.md](./design-principles.md#policy-versus-mechanism)).

**Open.** Default min/max counts, the default interval, and sampler behavior while
a resize is settling.

### D-021 Worker count changes by one per sample by default

**Status:** Accepted · **Source:** `CLAUDE.md` § Parallel Workers

**Decision.** By default the worker count changes by one at a time per sample —
analogous to Kubernetes scaling pods one at a time. The user may optionally define
a **max delta**: the maximum number of worker changes, adding or killing, allowed
per sampling interval.

### D-022 Workers drain gracefully and are never revived

**Status:** Accepted · **Source:** `CLAUDE.md` § Parallel Workers

**Decision.** Dying workers are treated with patience: they stop reading more
items from the queue, finish their current task, and only then disappear — never
cancelled mid-work. A worker marked dead is **never revived**; if capacity is
needed again, a fresh worker is spun up. Kill and recreate, never resurrect.

**Consequences.** The worker state machine has no transition out of `Dead`, which
is what keeps it simple ([INV-8](./architecture.md#invariants)).

## Queue and admission

### D-030 A full queue rejects immediately by default

**Status:** Accepted, clarified by [D-179](#d-179-wait-mode-has-a-configurable-bounded-waiting-room), with open items · **Source:** Q&A Q20; `CLAUDE.md` § Queues and Data Reliability

**Decision.** When a bounded queue is full, insertion **fails immediately**. The
queue never waits for space; waiting is available only through the explicit
wait mode.

**Consequences.** Reject remains the simplest bounded default. D-179 later added
a separately bounded waiting room and an explicit unbounded option with a memory
warning.

**Open.** The default capacity ([D-003](#d-003-queues-are-always-bounded)).

### D-031 Await insertion is the only waiting mode, and it is advanced

**Status:** Superseded by [D-179](#d-179-wait-mode-has-a-configurable-bounded-waiting-room) · **Source:** Q&A Q20, Q21

**Decision.** In await-insertion mode new tasks wait on **admission itself**;
callers can hold a number of tasks pending their own insertion, and as the queue
drains those tasks are admitted and processed in turn. It is an advanced,
explicitly chosen mode.

**Open.** Exactly which utilities inherit this and the other queue policies.

### D-032 Admission waiters are uncapped and the caller's responsibility

**Status:** Superseded by [D-179](#d-179-wait-mode-has-a-configurable-bounded-waiting-room) · **Source:** Q&A Q21

**Decision.** Limitful does **not** cap the number of callers waiting outside a
full queue. That memory and backpressure responsibility — including any unbounded
set of admission waiters — belongs to the caller, who composes their own upstream
controls, such as web-controller or middleware rate limiting. The default API
stays dead simple: full queues fail immediately.

### D-033 No FIFO guarantee for admission waiters

**Status:** Accepted · **Source:** Q&A Q22

**Decision.** Admission order among callers awaiting insertion is
implementation-dependent. Strict FIFO adds unnecessary complexity and is not
required.

**Consequences.** No test may assert FIFO among waiters
([QA-006](./testing.md#queue-and-admission-qa)).

### D-034 Cancellation while awaiting insertion is immediate and final

**Status:** Accepted, with open items · **Source:** Q&A Q23

**Decision.** Cancellation while awaiting insertion immediately removes the
pending request and guarantees it never enters the queue later.

**Open.** The exact atomic rule when admission and cancellation become ready
concurrently.

### D-035 Timeout scopes are distinct per lifecycle stage

**Status:** Accepted for generic controllers; accumulator-specific behavior
superseded by [D-187](#d-187-accumulator-item-and-instance-signals-have-distinct-effects) · **Source:** Q&A Q15, Q16

**Decision.** Four distinct scopes: **pre-admission** (optional, before the item
gains entry), **queue-wait** (while waiting under backlog), **execution** (once
work is running — it **signals cancellation to the running function** rather than
only timing out the callers), and a **possible separate whole-batch-function
timeout**. Once an item is dequeued into a batch and execution begins, its
queue-wait timeout no longer applies; the execution policy takes over. The
accumulation interval is batching behavior, not a failure timeout.

**Open.** Whether the whole-batch timeout exists, whether execution deadlines are
batch-wide or per item, and behavior when user code ignores a cancellation signal.

### D-036 A queue-wait timeout removes the item permanently

**Status:** Accepted, with open items · **Source:** Q&A Q14

**Decision.** On queue-wait timeout the item is **removed and guaranteed never to
execute later**. The caller does not merely stop waiting while the item lingers.

**Open.** The atomic race rule when timeout and the execution claim become ready
concurrently. Minimum guarantee until then: the item resolves exactly once.

### D-037 A cancelled item never runs

**Status:** Accepted · **Source:** Q&A Q14 clarification; `CLAUDE.md` § AsyncAccumulator

**Decision.** If a queued item's main task has been cancelled, that item must not
run at all, even if it still physically resides in the queue.

### D-240 The portable default queue bound is 1024, and 32 for a dynamic group's child

**Status:** Accepted; the dynamic child's default is superseded by [D-246](#d-246-a-dynamic-groups-child-states-its-own-queue-bound) · **Source:** Owner decision on [GO-004](./go/v1/decisions.md#go-004-how-are-settings-validated) (2026-12-22)

**Context.** Every queue is bounded ([D-003](#d-003-queues-are-always-bounded)),
but no default bound had been chosen. The Go, Rust and Python proposals therefore
made callers state `maxQueued` on every queue owner, while the C# implementation
used a local default of 1024. A number a newcomer cannot size is not safer than a
documented finite one, and a setting that is required but only checked when the
program runs cannot be caught by a compiler.

**Decision.**

- Every queue owner that does not set `maxQueued` gets **1024**: rate and
  throughput controllers, each static group, both accumulators and the deferred
  retry queue. This matches the C# implementation and the throughput
  specification's earlier candidate.
- A dynamic group's child gets **32**. Its bound is multiplied by the active-group
  cap: at 10,000 groups, 1024 per child would allow about ten million queued jobs,
  while 32 allows 320,000.
- An unset execution timeout means **no execution timeout**, in every binding.

**Consequences.** `maxQueued` is required nowhere. Explicit values keep working,
and a full queue still rejects by default
([D-030](#d-030-a-full-queue-rejects-immediately-by-default)). The other settings
without a portable default (retry attempts and delay, accumulator batch size and
interval, the weighted over-max policy) stay without one; each binding requires
them in its own way. Matrix cases QA-022, QA-023 and DGC-035.

### D-246 A dynamic group's child states its own queue bound

**Status:** Accepted · **Source:** Owner decision (2026-12-22) · **Supersedes:** the dynamic child's default of 32 in [D-240](#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)

**Context.** D-240 gave a dynamic group's child a default `maxQueued` of 32,
smaller than a standalone queue's 1024 because the bound is multiplied by
`maxActiveGroups`. Any default there still picks a memory budget the caller never
chose: 5,000 active keys at 32 each is 160,000 queued jobs.

**Decision.** A dynamic group's child has **no default** `maxQueued`. Every child
policy states its bound, the same treatment the idle TTL and the key cap already
get ([D-121](#d-121-idle-ttl-and-maximum-active-groups-are-mandatory)). Each binding
enforces it as early as its language allows: a positional parameter where the
compiler checks it, otherwise a required argument that fails configuration. Every
other queue owner keeps D-240's default of 1024.

**Consequences.** A child policy without a bound cannot be configured, and nothing
falls back to a default. Binding guides that adopted 32 under D-240 follow this
record. Matrix case DGC-035.

### D-247 Python raises by default and offers an Ok or Err form

**Status:** Accepted · **Source:** Owner decision (2026-12-23) on [PY-007](./python/v1/decisions.md#py-007-how-are-expected-outcomes-represented) · **Amends:** [D-185](#d-185-expected-outcomes-use-semantic-library-errors-and-result-values) for Python

**Context.** D-185 makes a `Result` or value-or-error form the default in every
binding, with throwing as opt-in. TypeScript follows it
([D-239](#d-239-typescript-results-and-promises-expose-orthrow)). Python's idiom
is the opposite: a failed `await` raises.

**Decision.** In Python the default is to raise: `await controller.run(...)` returns
the value or raises the library's semantic error. The library supports both
forms, so a caller can also get the outcome as an `Ok | Err` value
(`capture(...)` in the PY-007 recommendation). The semantic error categories, and
when each failure happens, stay identical across bindings.

**Consequences.** D-185's "Result by default" is read as "the idiomatic failure
channel by default" for Python only; TypeScript, Rust, Go and C# are unchanged.
The Python binding guide, ER-001/ER-002/ER-004 and the "Result by default" line in
`design-principles.md` and `CLAUDE.md` still need to follow. Not yet edited.

**Open.** The exact name and shape of the value form (`capture` or another).

### D-248 Running work gets a graceful shutdown period before it is stopped

**Status:** Accepted · **Source:** Owner decision (2026-12-23) on [PY-001](./python/v1/decisions.md#py-001-where-does-a-submitted-job-run-and-what-does-caller-cancellation-stop), RS-007 and GO-007 · **Supersedes in part:** [D-182](#d-182-queued-cancellation-wins-the-caller-outcome-without-stopping-running-work) (what caller cancellation does to running work)

**Context.** D-182 never stops work that has started. That fights Python task
cancellation, Rust future drop and Go context forwarding, which is why the owner
changed it.

**Decision.** Who cancels decides what happens to running work. Queued work is still
removed at once in every case.
- **A caller cancels** (a timeout, a disconnected client, a cancelled token): the
  library aborts the work's token or signal immediately. There is no grace period.
- **The system cancels** (for example a controller shutdown or drain): the library
  waits `gracefulShutdownPeriod` for the work to finish, then aborts the token or
  signal.

**Caller outcome.** The caller hears "cancelled" at once, while the work may still
be running. This states the timing D-182 left open.

**Configuration.** `gracefulShutdownPeriod` is set per controller, not per call. It
has no default value: enabling it requires a number.

**What "abort" means.** The library aborts the work's token or signal (a C# token, a
TypeScript `AbortSignal`, a Go context, a Python task cancel, Rust's equivalent)
and does nothing else. It never kills a thread or process, so work that ignores the
signal keeps running.

**Slot.** The slot stays held until the work actually ends, including after the
abort.

**Consequences.** The Python PY-001 option A (controller-owned task, D-182 kept) and
Go's GO-007 / D-243 (no forwarding of the caller's cancellation) no longer stand
as written. Binding guides, TypeScript `controller.md` and the matrix still need to
follow. Not yet edited.

**No period configured.** When the system cancels and no `gracefulShutdownPeriod`
is configured, running work is aborted at once, the same as a caller cancel.

### D-249 Retry with no arguments uses a fixed default delay

**Status:** Accepted, with open items · **Source:** Owner decision (2026-12-23) on the shared retry defaults · **Closes in part:** the "default attempts, default delay, backoff curve and jitter" item of [D-010](#d-010-the-retry-budget-is-named-attempts-and-includes-the-initial-execution), [D-011](#d-011-retrydecorator-retries-every-ordinary-failure-by-default) and S-002

**Context.** Attempts and delay were required in every binding because no portable
default existed. Options were A (keep both required), B (fixed delay and a default
attempt count) and C (exponential backoff with full jitter). Claude and Codex both
recommended C. Their strongest rival was B: easy to explain, but clients that fail
together retry together.

**Decision.** Option B. A retry created with no arguments makes **3 attempts in
total** (the first call included) and waits a **fixed 100 ms** before each retry,
with no jitter. The default is simple on purpose. Exponential backoff, jitter and
`Retry-After` handling are explicit opt-ins through `delay=`, `backoff=` and the
existing backoff helpers.

**Consequences.** Every binding makes `attempts` and the delay optional, with these
defaults. Supplying both a fixed delay and a backoff function stays a configuration
error. Python PY-010, the Rust and Go "delay required" rules and the TypeScript
"no stated behavior when neither is given" gap follow this record. Not yet edited.

**Open.** Whether the exponential helpers apply jitter by default.
`DeferredRetryQueue` delays. (The "ordinary failure" definition is now
[D-250](#d-250-what-retry-treats-as-an-ordinary-failure).)

### D-250 What retry treats as an ordinary failure

**Status:** Accepted · **Source:** Owner decision (2026-12-23), taking Codex's side on queue pressure · **Closes:** the "ordinary failure" open item of [D-011](#d-011-retrydecorator-retries-every-ordinary-failure-by-default)

**Decision.** With no `on=` or `classify=`, retry repeats a failure that the wrapped
task reports through its language's normal error channel: a Python `Exception`, a
Rust task `Err`, a Go non-nil task error, or a TypeScript throw, rejection or typed
failure result. A dependency's own timeout, reported as a task failure while the
caller is live, is ordinary.

**Not retried by default, but a classifier may opt in:** queue-full, queue-wait
timeout and other admission refusals, execution-stage timeout (the work may already
have had effects), and a nested `RetryExhausted`.

**Always terminal, never overridable (D-012):** caller cancellation or expiry of the
caller's deadline, Limitful cancelling the job, a closed controller, invalid
configuration, and process-control exceptions and panics.

**No programmer-error blacklist.** `TypeError` and similar are not excluded, since
JavaScript `fetch` reports network failures as `TypeError`.

**Reason.** A full queue signals overload, and retrying adds load to it.

**Consequences.** Python's PY-010 and the TypeScript, Rust and Go retry guides follow
this record. Not yet edited. Rust's "retry everything except `Cancelled` and `Closed`"
and Go's undecided queue-full handling both change. The Python draft's default for
execution timeout also changes.

### D-251 The coalescing key option is named shareJobBy

**Status:** Accepted · **Source:** Owner decision (2026-12-27)

**Context.** "Coalesce" reads like C#'s null-coalescing operator. `partitionBy`
and `groupBy` suggest a separate limit per key, which is what the grouped
controllers do.

**Decision.** The option that enables [D-244](#d-244-optional-call-coalescing-shares-one-job-among-concurrent-identical-calls)
with a key function is named `shareJobBy`, in each language's casing
(`share_job_by` in Python and Rust).

**Consequences.** Rust's `coalesce_by` ([RS-021](./rust/v1/decisions.md#rs-021-how-does-rust-expose-call-coalescing))
is renamed. Not yet edited.

**Open.** Whether the related names (`Coalesced`, `CoalescedCall`,
`CallCoalesced` and the feature's name in prose) change too.

### D-252 A caller joining a shared job keeps its own start deadline, id and cancellation

**Status:** Accepted · **Source:** Owner decision (2026-12-28), choosing the flexible option (Claude's verdict) over cancellation-only · **Closes:** part of the open item of [D-244](#d-244-optional-call-coalescing-shares-one-job-among-concurrent-identical-calls)

**Decision.** On a coalesced call, `deadline`, `id` and cancellation belong to
each caller, including the first. A caller whose start deadline cannot be met or
expires leaves with that outcome; the shared job stays for the other callers.

`priority` and `cost` are still rejected as `InvalidJobOptions`.

**Consequences.** Replaces D-244's interim cancellation-only rule. Each caller
with a deadline needs its own timer, and `CallCoalesced` needs the caller's id.
Binding docs and the controller contract: not yet edited.

**Open.** Whether `priority` is accepted later (Claude proposed the highest among
callers still attached), which waits on the priority bands of
[D-112](#d-112-priority-is-optional-banded-and-protected-by-aging).

### D-253 TypeScript v1 ships the deferred retry queue

**Status:** Accepted · **Source:** Owner decision (2026-12-29). Claude advised
removing it and Codex advised deferring it to v1.x.

**Decision.** `createDeferredRetryQueue` is part of TypeScript v1, as documented
in [the retry decorator](./typescript/v1/retry-decorator.md#deferred-retries-are-a-resource).
It applies [D-014](#d-014-two-retry-api-styles-awaited-and-deferred). Rust is
unaffected ([D-245](#d-245-rust-v1-ships-a-smaller-set-of-utilities)).

**Consequences.** The queue is in memory: pending retries are lost when the
process stops.

**Open.** Dead-letter storage, overflow behavior, and how a subscriber avoids
missing a result published before it subscribed.

### D-254 Rust checks required options at compile time

**Status:** Accepted · **Source:** Owner decision (2026-12-29); Claude and Codex
both advised it.

**Decision.** In Rust v1, a required builder option is enforced by a type-state
builder, so `build()` does not compile until it is set. This covers
`idle_time_to_live`, `max_active_groups`, `max_batch_size` (or `weigh_by`) and
`accumulation_interval`, which has no default. The token bucket's starting level
becomes a required argument of its strategy, for example
`ThroughputStrategy::token_bucket(100, Start::Empty)`.

**Consequences.** Call sites of the builders do not change; builder types gain
type parameters. `build()` still returns an error for invalid values. Binding
docs: not yet edited.

**Open.** The shared variants of the token bucket's starting level, and the
`RedisHealthcheck` options (v1.1).

### D-255 Go static groups are built with NewGroup

**Status:** Accepted · **Source:** Owner decision (2026-12-30); Claude and Codex
both advised it.

**Decision.** A Go static group is built with
`NewGroup(name, concurrency, match, ...options)`; `Group[I]` has no exported
fields. A left-out name, concurrency or match does not compile. Other settings,
including the queue bound, are options.

**Consequences.** Invalid values (an empty name, a non-positive concurrency, a
nil predicate, a zero `Group[I]{}`, a duplicate name) are still rejected by
`NewGroupedRateController`. Binding docs: not yet edited.

### D-256 Deferred retry results are available through a callback and per job

**Status:** Accepted · **Source:** Owner decision (2026-12-30), modeled on
react-query's `useMutation`

**Decision.** In the TypeScript deferred retry queue
([D-253](#d-253-typescript-v1-ships-the-deferred-retry-queue)), a job's outcome
is available two ways: a queue-wide `onFinished` callback given when the queue
is created, and a per-job `done` promise returned on acceptance, which resolves
to the outcome and does not reject.

**Consequences.** A caller cannot miss a result by listening late. `onFinished`
and `done` are working names. Binding docs: not yet edited.

The per-job handle also exposes a readable `status`
(owner, same day), so a caller can check a job without waiting. The set of
status values is not yet fixed.

**Open.** The status values.

### D-257 A full deferred retry queue rejects, and there is no dead-letter storage

**Status:** Accepted · **Source:** Owner decision (2026-12-30); Claude and Codex
both advised it.

**Decision.** In the TypeScript deferred retry queue, `submit` on a full queue
returns a `QueueFull` error at once; it neither waits nor drops an older job.
When attempts run out, the failed outcome is delivered through `onFinished`,
`done` and the `retry-finished` event. v1 stores no failed jobs; a caller who
needs them saves them.

**Consequences.** Settles the overflow and dead-letter items left open by
[D-253](#d-253-typescript-v1-ships-the-deferred-retry-queue) for TypeScript.
Binding docs: not yet edited.

### D-258 TypeScript wrapResult envelopes the task's returned error

**Status:** Accepted · **Source:** Owner decision (2026-12-30); Claude and Codex
both advised it · **Amends:** [D-239](#d-239-typescript-results-and-promises-expose-orthrow)

**Context.** `E | LimitfulError` cannot say who failed when the task's error has
the same tag as a library error, or has no `type` field.

**Decision.** In `wrapResult`, an error the task returned arrives as
`{ type: "task-failed", cause: E }`, so the error type is
`TaskFailed<E> | LimitfulError`. A thrown or rejected task stays `task-threw`.
`wrap` is unchanged.

**Consequences.** A caller reads its own error at `error.cause`. Binding docs:
not yet edited.

**Open.** Whether other operations that interpret a task's `Result`, such as
retries, use the same envelope; any further fields on `TaskFailed`.

### D-259 TypeScript wrapped functions offer map

**Status:** Accepted · **Source:** Owner decision (2026-12-30). Claude and Codex
both advised a method on the wrapped function; the owner then chose its return
type.

**Decision.** In TypeScript v1, the function returned by `wrap` or `wrapResult`
has `map(items, options?)`. It returns a list with one promise per item, in input
order, each the same `LimitfulPromise` a single call returns, so none of them
rejects. `map` submits gradually and waits for queue room whatever the
controller's overflow setting is; single calls keep following that setting. On
cancellation, each unfinished item's promise resolves as cancelled and finished
results are kept.

**Consequences.** `Promise.all` over the list waits for every item;
`orThrow()` on an item's promise gives the usual rejecting behavior. There is no
batch-level `all`, `allSettled` or `orThrow`, and no `controller.map` or
`mapControlled` in v1. Binding docs: not yet edited.

**Open.** Which input types are accepted; the submission limit when a controller
has no concurrency limit.

### D-260 Python v1 does not ship ParallelWorkers

**Status:** Accepted · **Source:** Owner decision (2026-12-30); Claude and Codex
both advised it. Settles PY-017 with its option A.

**Decision.** The Python binding does not expose `ParallelWorkers` or a renamed
equivalent. The docs show `TaskGroup`, executors and a tested recipe for a
resizable poller pool.

**Consequences.** The `PW-*` cases do not apply to Python. Adding a utility later
breaks no caller. Binding docs and PY-017's status: not yet edited.

### D-261 A controller accepts a retrying function, in every binding

**Status:** Accepted · **Source:** Owner decision (2026-12-30); Claude and Codex
both advised it. Settles PY-027 with its option A.

**Decision.** No binding refuses, warns about or asks for an opt-in to wrap a
retrying function in a controller. That order holds one slot across all attempts
and backoff waits. The docs show both orders, retry outside the controller first,
and say when each is right.

**Consequences.** A conformance test covers that the inner retry holds one slot.
The docs also say that start-rate limits do not see the later attempts in this
order. Binding docs and PY-027's status: not yet edited.

### D-262 TypeScript v1 merges the accumulators and keeps adaptive capacity

**Status:** Accepted · **Source:** Owner decision (2026-12-30)

**Decision.** TypeScript v1 has one creator, `createAsyncAccumulator`, with
weighting as an option (`weight`, `maxBatchWeight`); there is no
`createWeightedAsyncAccumulator`. `AdaptiveCapacityPolicy` ships in v1, against
Claude's and Codex's advice to defer it. The owner's condition for the merge is
that each language gets what suits it best
([D-101](#d-101-api-surfaces-are-idiomatic-per-language)).

**Consequences.** All `WAA-*` behavior still applies to the merged creator.
Other bindings are not changed by this record. Binding docs: not yet edited.

### D-263 TypeScript Probe has retry built in

**Status:** Accepted, with open items · **Source:** Owner decision (2026-12-30)

**Decision.** `Probe` carries the whole retry infrastructure inside it, is event
driven and highly configurable, and works in browsers and Node, while simple use
stays simple. Retry is on by default with the ordinary defaults of
[D-249](#d-249-retry-with-no-arguments-uses-a-fixed-default-delay) and
[D-250](#d-250-what-retry-treats-as-an-ordinary-failure). Exponential delay is
not the default; a caller may choose it.

**Open.** Settled by [D-264](#d-264-typescript-probe-behavior-timeouts-freshness-and-events).

### D-264 TypeScript Probe behavior, timeouts, freshness and events

**Status:** Accepted · **Source:** Owner decision (2026-12-30) · **Completes:** [D-263](#d-263-typescript-probe-has-retry-built-in)

**Decision.**

- **Source stays down:** after a round fails every attempt, each later round
  makes one attempt until a read succeeds. `maxEvery` is an opt-in slow-down.
- **Timeouts:** `timeout` bounds a whole refresh round; `attemptTimeout`
  optionally bounds each try.
- **Freshness:** `freshFor` defaults to 3 x `every`.
- **Events:** `initialized` (the first value arrives, once), `updated` (each
  later value), `attempt-failed`, `refresh-failed`, `stale`, `closed`.
- **Browser:** refreshing pauses in hidden tabs and re-reads when back online.
- **Node:** timers do not keep the process alive; `close()` stops everything.

**Consequences.** Other bindings are not changed by this record; the shared Probe
page still says freshness is slightly longer than the interval. Binding docs:
not yet edited.

### D-265 A Go dynamic group states its queue bound as `MaxQueued(n)`

**Status:** Accepted · **Source:** Owner decision (2026-12-30); Claude and Codex
both advised it.

**Decision.** `ConcurrencyGroup` and `ThroughputGroup` take the required queue
bound as a labelled value, `ConcurrencyGroup(5, limitful.MaxQueued(20))`.
`MaxQueued` returns an opaque struct, not a defined integer type, which untyped
constants would still satisfy. Static groups use the same `MaxQueued(n)` as their
optional setting.

**Consequences.** Swapped or missing arguments do not compile. A zero-value
struct is rejected when the group is built. Keeps D-246. Binding docs: not yet
edited.

### D-266 The controller's number is the ceiling, and policies report warnings

**Status:** Accepted, with open items · **Source:** Owner decision (2026-12-30)
· **Amends:** [D-167](#d-167-adaptivecapacitypolicy-proposes-controllers-validate-and-clamp)

**Decision.**

- With an adaptive policy attached, the number given to a controller is its hard
  ceiling, on every controller and in every binding. The default overclock
  policy states only the normal (nominal) value, so no number is written twice.
- A setup that can run but does not make sense builds with a warning, not an
  error. Example: a normal value at or above the ceiling, which leaves no room
  to overclock; the ceiling still holds.
- Every policy has a check that a controller's builder calls to collect these
  warnings and tell the user.

**Open.** How each binding delivers a warning, and the names of the check and of
the nominal setter. Binding docs and the shared spec: not yet edited.

### D-268 Rust calls listeners on the thread that committed the event

**Status:** Accepted · **Source:** Owner decision (2027-01-02), on a review
finding of Rust v1: a slow listener under load held one caller for as long as
the load lasted, and the delivery queue had no bound.

**Decision.** In the Rust binding each thread calls the listeners itself for the
events of its own commits, after it has released every lock. There is no shared
delivery queue, no thread that delivers for another, and no taking of turns.

- What a listener's own calls into the same utility cause is delivered after
  that listener returns, on the same thread, so there is no recursion.
- A job that had to wait runs only after the listeners were told that it
  started, and is woken then, also if something else polled it in between. A
  job that its own submission admits at once never waited: its listeners are
  called before that call returns, and it may run as soon as the call does.
  Inside a listener the call returns first, and the events follow when the
  listener does.
- `closed()` resolves only once every event committed before the end has been
  delivered.
- No event is dropped, outcome-only events such as `CompensationFailed`
  included, and a panicking listener stays isolated.

**Consequences.** Listeners of one utility may run on several threads at once,
and events can arrive out of order, also two events of one job. A listener must
tolerate both. This differs from TypeScript, where listener calls never overlap
and follow commit order. A slow listener holds only the threads whose events it
is given, and no queue grows behind it. A controller's timer tasks are such
threads too: they call the listeners for what they did (a timed start, a
timeout, a sample). While a listener runs there, that task times nothing, so
other jobs' timed starts and timeouts on its runtime wait until the listener
returns or another change of the controller applies them. Handing those events
to another task would need the queue between threads that this decision
removes. A listener that blocks until its own
call's effect on the same utility has happened (a job it let start, `closed()`)
can wait for ever, because that effect waits for the listener to return.

**Open.** Events that a listener's calls cause in another utility are delivered
inside that call.

## Accumulators

### D-040 AsyncAccumulator invokes one true batch function per batch

**Status:** Accepted · **Source:** Q&A Q9

**Context.** "Batching" could mean one call with many inputs, or many calls
started together.

**Decision.** `AsyncAccumulator` accumulates inputs into batches and invokes **one
batch operation per batch**, returning per-input outcomes. It does not invoke each
item's own function while merely starting them together.

### D-041 AsyncAccumulator does not integrate with RateController

**Status:** Superseded by [D-180](#d-180-accumulators-accept-an-optional-controller) · **Source:** Q&A Q9

**Decision.** `AsyncAccumulator` does **not** integrate with or submit work to
`RateController`. A caller who wants both wraps the function with `RateController`
themselves, in whichever composition order they choose. That is user composition,
not the accumulator's responsibility.

### D-042 Outcome correlation is positional by default, keyed is advanced

**Status:** Accepted, with open items · **Source:** Q&A Q10

**Decision.** Default to positional input/output correlation — a same-length
sequence in input order — with an advanced keyed/ID-based correlation option for
callers who need reordered or partial-result handling.

**Open.** Keyed-correlation handling for duplicate and unknown returned keys, and
the exact C# surface. Missing required keys are resolved by D-181.

### D-043 Fewer outcomes than inputs fails only the unmatched inputs

**Status:** Superseded by [D-181](#d-181-batch-correlation-mismatches-fail-the-whole-batch-by-default) · **Source:** Q&A Q11

**Decision.** In positional mode, deliver every matching positional outcome
normally and fail only the unmatched inputs. **Never fail the entire batch.**

### D-044 Surplus positional outcomes are a contract error

**Status:** Superseded by [D-181](#d-181-batch-correlation-mismatches-fail-the-whole-batch-by-default) · **Source:** Q&A Q12

**Decision.** If positional mode returns more outcomes than inputs, surface a
contract error; never silently ignore the surplus.

**Open.** Where the error is surfaced, and whether it changes already-matched
callers' outcomes.

### D-045 A throwing batch function fails every input in that batch

**Status:** Accepted · **Source:** Q&A Q13

**Decision.** If the batch function throws before returning results, every input
in that batch completes with the same batch-level failure.

### D-046 Batching runs on ParallelWorkers with no fixed cadence

**Status:** Accepted · **Source:** Q&A Q9, Q17, Q18

**Decision.** Batching concurrency is implemented through `ParallelWorkers`, whose
long-lived looping batching workers accumulate queued items and invoke the batch
function repeatedly. While queued work remains, a worker invokes consecutive
batches **immediately** — there is no fixed cadence, and the next interval does not
wait on the previous batch function's duration.

**Consequences.** Supersedes a standalone parallel-groupers knob
([S-003](#s-003-a-standalone-parallel-groupers-knob)).

### D-047 The accumulation window starts when the first item arrives after idle

**Status:** Accepted, with open items · **Source:** Q&A Q17, Q19

**Decision.** Once the queue is empty no countdown runs. The **first new item to
arrive starts the full configured accumulation interval**, so it gets the whole
window to collect peers. Within that window, if the batch still has room, keep
waiting for more items; when the window elapses, **flush the partial batch
immediately** rather than waiting to fill it — with tens of thousands of incoming
jobs, waiting would add unacceptable latency.

**Open.** Ownership of the first-item window when several batching workers are
idle.

### D-048 Prefer event-driven waiting; poll at the batching interval

**Status:** Accepted, with open items · **Source:** Q&A Q19 implementation guidance

**Decision.** Prefer event-driven waiting wherever the language supports it — for
example awaiting the next item from a C# `Channel`. Where polling is necessary,
poll at the same configured batching interval. The exact low-level implementation
may be language-dependent; the observable behavior may not be.

**Open.** The latency semantics of polling implementations.

## Weighted batching

### D-050 A batch never overshoots max weight

**Status:** Accepted · **Source:** `CLAUDE.md` § WeightedAsyncAccumulator

**Decision.** When reading an item from the queue, if adding it would push the
batch over max weight, it is **not** added to the current batch — it starts the
next batch instead, carried over and run separately. Batches flush just under max
weight, never above it.

### D-051 A single over-max item runs alone in flexible mode, is blocked in strict mode

**Status:** Accepted, with open items · **Source:** `CLAUDE.md` § WeightedAsyncAccumulator

**Decision.** If one item's own weight exceeds the group's max weight and the user
has opted to allow it onto the queue, it runs as a **single-item batch** (flexible
mode). Otherwise it is **blocked** (strict mode).

**Consequences.** This is the only case where a batch may exceed max weight, and
it does so with exactly one item ([INV-9](./architecture.md#invariants)).

**Open.** Which mode is the default.

### D-052 Item weight is computed once at insertion

**Status:** Accepted · **Source:** `CLAUDE.md` § WeightedAsyncAccumulator

**Context.** The user's weight function may be heavy.

**Decision.** Compute each item's weight at insertion time and store it alongside
the item — a context or wrapper holding the item plus its precomputed weight, or a
dictionary. The batching hot path only **reads** the stored weight to decide
admission, never recomputing.

**Consequences.** The admission lock stays tight and an expensive weight function
is tolerated.

### D-053 The weighted admission sequence must be atomic

**Status:** Accepted · **Source:** `CLAUDE.md` § WeightedAsyncAccumulator

**Decision.** The peek → check weight → commit to batch → remove from channel
sequence is a genuine concurrency hazard and must be properly synchronized — for
example semaphores guarding the channel read, so the weight check and the
admission are atomic. **Thread safety here is critical, especially in C#.** This
is subtle and requires careful design in every language.

## Grouping

### D-060 Groups are static

**Status:** Accepted · **Source:** `CLAUDE.md` § GrouppedRateController

**Decision.** Groups are defined upfront, never created or changed at runtime.
Dynamic grouping is deliberately out of scope: too complex, and it introduces
idle-group cleanup and memory-leak concerns not worth taking on.

### D-061 Unmatched items route to a default group or throw

**Status:** Accepted · **Source:** `CLAUDE.md` § GrouppedRateController

**Decision.** Matching is by per-group predicate. When an item matches no group,
behavior is configurable: route it to a **default group**, or **throw** if no
default group is enabled. Whether a default group exists is itself a
configuration choice.

### D-062 Per-group limits plus a shared global ceiling

**Status:** Superseded by [D-186](#d-186-grouped-global-ceiling-is-optional-with-global-fcfs-contention) · **Source:** Q&A Q24

**Decision.** Enforce both numeric per-group concurrency limits **and** a numeric
shared global concurrency ceiling. Groups are not fully independent, so total
concurrency never reaches the sum of their limits. Allocation of the shared global
capacity must be normalized relative to both the number of active/contending
groups and the global worker/slot count.

**Consequences.** Rejects [S-005](#s-005-fully-independent-groups-summing-to-total-concurrency).

**Open.** The normalization algorithm, integer-remainder handling, the definition
of an active/contending group, unused-capacity redistribution, and the public API
shape.

### D-063 Fair rotation by default, caller priorities advanced

**Status:** Superseded by [D-186](#d-186-grouped-global-ceiling-is-optional-with-global-fcfs-contention) · **Source:** Q&A Q25

**Decision.** When a shared global slot opens and several groups have queued work,
the next group is chosen by **fair rotation** among competing groups by default.
Caller-assigned group priorities are an advanced API option.

**Open.** The exact fair-rotation algorithm, and how advanced priorities interact
with fairness and starvation.

## Lifecycle

### D-070 Shutdown is either drain or cancel pending

**Status:** Accepted for generic controllers; accumulator-specific cancellation
and disposal superseded by [D-187](#d-187-accumulator-item-and-instance-signals-have-distinct-effects) and
[D-188](#d-188-accumulator-compensation-runs-once-per-affected-batch) · **Source:** Q&A Q3; `CLAUDE.md` § Lifecycle and Disposal

**Decision.** On dispose, shut down with one of two user-chosen behaviors and only
then tear everything down: **drain** — let jobs already in the queue finish
processing; or **cancel pending** — cancel every queued-but-not-started job. Jobs
already executing are **not** included in that cancellation instruction and may
finish under their normal behavior.

**Consequences.** Cancel-pending is the explicit, announced exception to the
"every queued job is processed" invariant
([INV-1](./architecture.md#invariants), [INV-2](./architecture.md#invariants)).

**Open.** The disposition of callers already awaiting insertion when shutdown
begins; whether disposal is idempotent.

### D-071 Enqueues stop immediately once shutdown begins

**Status:** Accepted · **Source:** Q&A Q3

**Decision.** In both shutdown modes, stop accepting new enqueues immediately; any
enqueue attempted after shutdown begins fails with cancellation.

### D-072 Job persistence across restarts is out of scope

**Status:** Accepted · **Source:** `CLAUDE.md` § Lifecycle and Disposal

**Decision.** Job persistence across crashes and restarts is explicitly out of
scope. The reliability guarantee holds only within the running process lifetime,
with no durable-queue headache. Users who need a persistent queue add that layer
themselves; the library does not take on that dependency. Within the process
lifetime, reliability must be complete and precise.

### D-241 A drain may escalate to cancel-pending, never the reverse

**Status:** Accepted · **Source:** Owner decision on [GO-008](./go/v1/decisions.md#go-008-how-does-shutdown-join) (2026-12-22); refines [D-070](#d-070-shutdown-is-either-drain-or-cancel-pending)

**Context.** D-070 offers two shutdown modes but did not say what a second
shutdown request with the other mode does. Operators drain first and, when a
deadline approaches, give up on the backlog: the sequence of Go's
`http.Server.Shutdown` followed by `Close`, or gRPC's `GracefulStop` followed by
`Stop`. The Rust and Python proposals let the first mode win, so the second
request did nothing; the C# implementation already cancelled the remaining queue.

**Decision.** A cancel-pending request made while a drain is in progress cancels
every job still queued, announcing each as cancelled by shutdown, exactly as if
cancel-pending had been chosen first. Running jobs are unaffected, as under D-070.
A drain request after cancel-pending changes nothing: cancelled jobs are never
restored. Repeating the same mode stays harmless.

**Consequences.** Every binding exposes escalation through its existing shutdown
call; there is no new API. Bindings that let the first mode win change. Whether a
drain has a built-in deadline, and whether shutdown may stop waiting for running
work ([D-227](#d-227-c-shutdown-waits-for-running-work-only-up-to-a-timeout)),
stay open. Matrix cases LC-010 and LC-011.

## Distributed coordination

### D-080 In-memory by default; Redis is opt-in

**Status:** Superseded by [D-163](#d-163-synchronizationprovider-is-the-backend-neutral-public-contract) · **Source:** `CLAUDE.md` § Deployment Model

**Decision.** In-memory / in-process by default, with an optional ability to scale
out to a Redis cluster acting as a shared tracker, to synchronize rate control
across multiple processes in different services.

### D-081 Enabling Redis coordinates every utility

**Status:** Superseded by [D-163](#d-163-synchronizationprovider-is-the-backend-neutral-public-contract) · **Source:** `CLAUDE.md` § Redis Distributed Mode

**Decision.** When Redis is enabled, **everything is coordinated** across
instances: `RateController` concurrency, `ParallelWorkers`, and the accumulators.

**Open.** Whether coordination can be enabled per utility or only process-wide.

### D-082 Distributed counting is set-based, never increment or decrement

**Status:** Accepted, clarified by [D-164](#d-164-redis-coordination-is-a-concrete-provider-under-the-neutral-contract) · **Source:** `CLAUDE.md` § Redis Distributed Mode

**Context.** A dropped acknowledgement on an increment leaves a counter
permanently wrong, and a retried decrement double-counts.

**Decision.** Never use increment/decrement — that loses idempotency on retry.
Each counted entity has a specific ID and joins a Redis **set**; to release, it
removes **its own ID** from the set. The effective count is the **cardinality of
the set**, which is far more accurate and retry-safe than a mutated number.

### D-083 A Redis outage fails open to local continuation

**Status:** Accepted; narrowed by [D-164](#d-164-redis-coordination-is-a-concrete-provider-under-the-neutral-contract), then restored as a rule for every provider by [D-199](#d-199-losing-the-synchronization-backend-never-stops-the-application) · **Source:** Q&A Q1

**Decision.** Redis must never become a dependency whose outage disables the
application. Each process periodically samples the active worker/process count,
roughly once per minute. If Redis becomes unavailable, the process keeps running
and uses the **last sampled count** to divide the global allowance locally until
Redis recovers.

**Consequences.** Slow membership changes may cause a gradual, **bounded
overshoot** of the global ceiling. That tradeoff is accepted deliberately, and it
is the one documented exception to the hard coordinated ceiling
([D-002](#d-002-n-is-the-hard-global-in-flight-ceiling)). Rejects
[S-008](#s-008-failing-closed-during-a-redis-outage).

### D-084 Membership during an outage is configurable; frozen is defined

**Status:** Accepted for the Redis divided-allocation mode, clarified by [D-164](#d-164-redis-coordination-is-a-concrete-provider-under-the-neutral-contract), with open items · **Source:** Q&A Q1

**Decision.** Two policies. **Frozen membership:** treat the last sampled count as
the baseline — do not add capacity or account for newly appearing workers;
removals may only reduce the effective capacity/allocation, never increase it.
**Non-frozen membership:** supported as a configuration choice, but its exact
behavior is deferred.

**Open.** The non-frozen policy, and which policy is the default.

### D-085 Redis access goes through a user-supplied adapter

**Status:** Superseded as a controller boundary by [D-163](#d-163-synchronizationprovider-is-the-backend-neutral-public-contract); retained inside the Redis provider by [D-164](#d-164-redis-coordination-is-a-concrete-provider-under-the-neutral-contract), with open items · **Source:** `CLAUDE.md` § Redis Distributed Mode

**Decision.** The library does not bundle or control a specific Redis library.
Users inject their own adapter — how to connect, how to read values, how to
execute commands — so any Redis client works. Design goal: adaptive, comfortable,
and highly customizable.

**Consequences.** The adapter is also the test seam: a fake in-memory adapter plus
an injected clock makes outage and recovery deterministic.

**Open.** The exact adapter interface, especially for multi-key and scripted
operations.

### D-086 Liveness is a distributed self-cleaning protocol

**Status:** Accepted, with open items; generalized to every provider by [D-200](#d-200-every-provider-runs-a-distributed-peer-healthcheck); Redis representation set by [D-201](#d-201-redis-membership-and-heartbeats-live-in-one-sorted-set) · **Source:** `CLAUDE.md` § Redis Distributed Mode

**Decision.** Three mechanisms keep stale IDs from crashed instances from
inflating the set forever: **graceful removal on clean death**; a **heartbeat /
keep-alive service** started whenever Redis is enabled for any utility, on a
user-configurable interval; and a **last-seen timestamp plus peer
disqualification**, where workers periodically scan the sets and evict any member
whose keep-alive has gone stale. This is fully distributed — any worker can prune
dead peers, so there is no single reaper.

**Open.** Default heartbeat interval and staleness threshold.

### D-087 Cluster compliance requires deliberate selective slotting and a user prefix

**Status:** Accepted as Redis-provider mechanics, clarified by [D-164](#d-164-redis-coordination-is-a-concrete-provider-under-the-neutral-contract), with open items · **Source:** `CLAUDE.md` § Redis Distributed Mode

**Decision.** Cluster compliance is a hard requirement. (1) Any operation touching
multiple keys together must ensure those keys land in the same hash slot, using
hash tags; **every multi-key operation is an explicit slotting design point and
must be called out, not assumed.** (2) The user can define a **prefix** for all
Limitee keys, so the library coexists with a Redis instance used for other
purposes, and so multiple controllers across services can intentionally share or
isolate coordination. (3) **Slot selectively, not globally**: keys only ever
touched on their own slot naturally; impose hash tags only where an operation
genuinely reads multiple keys together, such as the liveness scan.

**Open.** ~~Whether the membership set and the last-seen timestamp key share a hash
tag.~~ **Resolved** by [D-201](#d-201-redis-membership-and-heartbeats-live-in-one-sorted-set): they are one sorted set.

## Observability

### D-090 Observability is event-driven and exposes raw data

**Status:** Accepted, with open items · **Source:** `CLAUDE.md` § Observability, § Notes

**Decision.** Build around an event-driven architecture with a rich set of niche
events, exposing data **raw** so each developer wires it into their own
observability as they see fit. Every utility also lets users read current state
and statistics — queue depth, in-flight counts, rate and batch metrics — which is
important for metrics and is public API.

**Open.** Exact payload shapes, delivery synchronicity, and ordering guarantees.

### D-091 OTel is a separate opt-in package per language

**Status:** Accepted · **Source:** `CLAUDE.md` § Observability

**Decision.** On top of the raw data there is an optional OpenTelemetry wrapper: a
**separate opt-in package per language**, living in the same monorepo, so the core
carries **zero OTel dependency**. The user brings and configures their own OTel
setup; overriding directive — always give the user a way to customize it.

### D-092 User traces pass through cleanly; library spans are targeted

**Status:** Accepted · **Source:** `CLAUDE.md` § Observability

**Decision.** The user's own function traces pass through cleanly, without the
library's boundaries or overhead polluting them — the user's code dominates the
span tree. On top of that, a few targeted spans are injected around the library's
own stages (wait time, batch size, which batch), so the user can diagnose when
slowness comes from the library rather than from their own code.

### D-242 A queued event subscription may drop telemetry, and counts what it drops

**Status:** Accepted · **Source:** Owner decision on [GO-010](./go/v1/decisions.md#go-010-how-do-events-reach-go-consumers) (2026-12-22); answers part of the [observability open item](./subsystems/observability.md#open-items) on delivery

**Context.** Whether events are delivered synchronously or through a queue was
not decided. Go delivers subscriptions through a buffered channel. With lossless
delivery, a full channel blocks the job that emits the event, so a slow or
forgotten metrics reader stalls admitted work.

**Decision.**

- A binding may offer a **queued subscription** with a finite buffer. When the
  buffer is full, a new event is dropped rather than waited for, and the
  subscription counts every event it dropped.
- **Synchronous observers never drop.** A binding that offers a queued
  subscription also offers a synchronous, lossless form.
- An event that is the **only record of an outcome** is never delivered solely
  through a lossy path. Today that is the deferred retry queue's final result,
  which has its own required callback. Every other outcome also reaches its
  caller as a return value or error, so no error is swallowed.

**Consequences.** Telemetry may lag or lose events under load but never slows
admitted work. Collectors that need every event use the synchronous form. Event
ordering, and whether other bindings queue at all, stay open. Matrix case OB-012.

## Project-wide

### D-100 Native reimplementation per language, no shared core

**Status:** Accepted · **Source:** `CLAUDE.md` § Implementation Strategy

**Decision.** Full native reimplementation per language. Targets share only the
design and behavior spec, not code — no shared Rust core with thin bindings.

**Rationale.** (1) **No FFI marshalling/overhead** — a shared core forces a
boundary crossing per operation, and for cheap rate-limiter operations the
crossing can cost more than it saves. (2) **Passing functions must be
first-class** — the API accepts user functions directly, and passing functions
across FFI is painful. (3) A shared core's real benefit would be
correctness/maintainability, not speed, and that is outweighed here by flexibility
and nativeness — and recovered through the shared test spec.

**Consequences.** Rejects [S-006](#s-006-a-shared-rust-core-with-thin-bindings).
Parity rests entirely on [D-105](#d-105-business-tests-come-from-one-shared-markdown-spec).

### D-101 API surfaces are idiomatic per language

**Status:** Accepted, clarified by [D-216](#d-216-typescript-does-not-expose-parallelworkers) · **Source:** `CLAUDE.md` § API Shape

**Decision.** Surfaces are hand-picked and custom to each language's conventions:
`async`/`await` in C# and TypeScript, idiomatic futures in Rust, channels and
contexts in Go, idiomatic Python. For every utility exposed across multiple
targets, **behavior is identical and only the surface differs**. A binding may
omit a utility only through an explicit recorded decision. A unified API that
doesn't match a language's conventions would damage the codebase of the people
adopting the library.

**Consequences.** Planned targets are C#, TypeScript, Rust, Go, and Python. A
target is not real until its binding exists
([testing.md](./testing.md#implementation-status)).

### D-102 Progressive disclosure: sensible defaults, advanced opt-in

**Status:** Accepted · **Source:** `CLAUDE.md` § Configuration Philosophy; Q&A closing notes

**Decision.** Simple by default for casual users; deeply customizable for advanced
users. APIs must be dead simple for beginners, which means defaulting every
behavior and value sensibly. Nuanced behavior is opt-in through properties or
function injection — never required up front. Guiding principle: simple for simple
users, fully customizable for advanced ones, without the maintainer losing their
sanity over the codebase.

### D-103 The clock is public API

**Status:** Accepted · **Source:** `CLAUDE.md` § Configuration Philosophy, § Testing Strategy

**Decision.** Timing-dependent behavior is tested against an injectable clock,
required to keep timing tests fast and deterministic, and every language's API
must support it. It is part of the **public API**: it exists primarily so tests can
control time, but advanced users can swap it in if they want.

### D-104 Prefer functions and events over object orientation

**Status:** Accepted · **Source:** `CLAUDE.md` § Notes

**Decision.** Maximize passing functions and events rather than relying on OOP.
OOP is still used where a lifetime must be owned and disposed, but not as the
primary structure. In C# and Rust, use functional programming paradigms and
features, plus the newest language features and best practices available.

### D-105 Business tests come from one shared Markdown spec

**Status:** Accepted · **Source:** `CLAUDE.md` § Testing Strategy

**Decision.** Tests split into **business tests** — core logic and API behavior
that must be identical across languages, driven from one shared spec — and
**technical tests** — language-specific behavior that doesn't generalize, tested
per language with variation. The shared business spec is written in Markdown and
is the **single source of truth**
([testing.md](./testing.md)). An LLM generates the appropriate native tests per
language from it; generated tests are then committed and maintained as normal code
going forward, not regenerated blindly.

### D-106 Stable case IDs trace every binding's tests

**Status:** Accepted · **Source:** `CLAUDE.md` § Testing Strategy

**Decision.** Every business test case gets a stable ID — a component prefix plus a
number, such as `RC-001` or `AA-001`. Each language's test carries its case ID in
a comment above the test, so when a spec case changes the ID locates every
language's implementation of that case and keeps all languages compliant with the
Markdown.

### D-107 Working name is Limitee

**Status:** Superseded by [D-162](#d-162-limitful-is-the-canonical-project-and-library-name) · **Source:** `CLAUDE.md` § Name

**Decision.** The working name is **Limitee**. Not a favorite aesthetically, but it
was verified available across all five target ecosystems — a hard constraint, since
npm and PyPI are among the largest registries in the world and a name free across
all five is rare. Availability wins.

**Open, and now urgent.** The name is **actively split in the documentation**:
`Limitee` in this file, `README.md`, `CLAUDE.md`, `architecture.md`, and the
original utility documents; `Limitful` in `throughput-controller.md`,
`synchronization-provider.md`, and the round-4 additions. The repository directory
is `Limitful`. Newer material consistently uses `Limitful`, which suggests a
rename that was never recorded. **One name must win and the other must be swept**;
until it is recorded here, new documents follow the file-local convention and the
split keeps widening. See [Unresolved items](#unresolved-items).

### D-108 High-concurrency efficiency and impeccable DX are explicit goals

**Status:** Accepted · **Source:** `CLAUDE.md` § Notes

**Decision.** Everything is designed to handle high-concurrency environments
efficiently, and every implementation must be as efficient, robust, and
maintainable as possible. The developer experience of this functionality must be
impeccable — functionally inclined (including in C#), friendly, and easy to use
across all supported languages. Every utility lets users access current state and
statistics, which is important for metrics
([D-090](#d-090-observability-is-event-driven-and-exposes-raw-data)).

**Consequences.** Performance and ergonomics are review criteria, not
afterthoughts. A correct implementation that allocates on the admission hot path,
or that forces ceremony on a simple caller, is not finished.

### D-109 A docs site with per-utility examples and a playground is a deliverable

**Status:** Superseded by [D-189](#d-189-the-site-contract-and-homepage-are-canonicalized-in-one-spec)
through [D-198](#d-198-the-static-site-shares-the-monorepo-framework-and-hosting-remain-undecided) · **Source:** `CLAUDE.md` § Notes

**Decision.** Beyond comprehensive documentation and examples for all utilities in
every supported language, the project ships a **docs site** that looks good and is
easy to navigate, with clear examples and explanations for each utility, including
a link to a **Replit playground** where users can experiment with the classes.

**Open.** The site's tooling, hosting, structure, and the playground's contents.
The design documents in `docs/` are the content source, not the site itself.

## TypeScript binding

### D-216 TypeScript does not expose ParallelWorkers

**Status:** Accepted · **Source:** User decision (2026-10-10)

**Decision.** The TypeScript binding does not expose `ParallelWorkers` or a
public factory for it. The utility's intended behavior is scheduled, recurring
execution of one function across genuinely parallel workers. An ordinary
TypeScript function running in one JavaScript runtime only provides asynchronous
concurrency, while real worker-thread execution requires a separate environment
and transport contract.

`RateController` owns the public TypeScript experience for bounding concurrent
function calls. A TypeScript implementation may reuse private scheduling
machinery, but it must not expose that machinery as `ParallelWorkers`.

**Consequences.** The TypeScript package has no `ParallelWorkers` export, worker
module descriptor, or worker-thread adapter in its core package. TypeScript API
design proceeds to `RateController`, the lowest-level public utility needed in
that binding. Adding real worker execution later requires a new explicit
environment-specific design rather than silently changing this contract.

### D-245 Rust v1 ships a smaller set of utilities

**Status:** Accepted · **Source:** Owner decision (2026-12-22), Rust utility review ([RS-022](./rust/v1/decisions.md#rs-022-what-ships-in-rust-v1))

**Context.** The Rust ecosystem already covers some Limitful utilities well,
and a Rust user who needs them reaches for those first. Shipping a weaker copy
adds API surface that has to be kept forever without bringing anything new.

**Decision.** The Rust binding does not expose `ParallelWorkers`,
`GroupedRateController`, or the deferred retry path
([D-014](#d-014-two-retry-api-styles-awaited-and-deferred)):

- `ParallelWorkers`: a supervised set of tokio tasks over the controller covers
  it, as [D-216](#d-216-typescript-does-not-expose-parallelworkers) decided for
  TypeScript.
- `GroupedRateController`: a `DynamicGroupController` whose policy maps a fixed
  set of keys covers fixed classes of work.
- Deferred retry: a spawned task that runs the awaited `Retry` covers it, with
  the outcome delivered by the caller's own channel.

Rust exposes weighted batching as an option of `AsyncAccumulator`, not as a
second type. The behavior and its `WAA-*` cases are unchanged; only the
surface differs.

Rust v1 also defers, without dropping, `Probe`, `AdaptiveCapacityPolicy`, and
the synchronization provider with its Redis implementations. Deferred
utilities stay specified and enter the Rust matrix when they ship.

**Consequences.** The `GRC-*` and `PW-*` cases, and `RD-015` and `RD-016`, do
not apply to Rust. Other bindings are unaffected.

### D-217 TypeScript controlled tasks use one object input

**Status:** Superseded in method ownership and arity by [D-218](#d-218-typescript-separates-one-function-controllers-from-shared-controller-factories), then [D-237](#d-237-typescript-controllers-are-reusable-function-wrappers); the one-object input remains accepted · **Source:** User decision (2026-10-10)

**Decision.** A TypeScript task controlled by `RateController` or
`ThroughputController` accepts exactly one application input, constrained with
`Input extends object`. Primitive inputs and positional argument lists are not
part of the controller surface; callers adapt them into one readonly object.

`run` and `wrap` each have exactly two positional arguments. `run` receives the
task and one submission object containing the application input plus optional
`JobOptions`. `wrap` receives the task and one required wrapper-options object,
which may be `{}`. The function returned by `wrap` accepts exactly one object
input. Result-returning and context-aware overloads keep the same arity.

**Consequences.** Job metadata does not pollute the application input, adding a
future option does not add a positional parameter, and multi-argument functions
need an explicit object adapter. Advanced tasks opt into a single
`TaskInvocation` object when they need controller context; ordinary tasks receive
their application input object directly. The intended TypeScript surface is
specified in [typescript/v1/controller.md](./typescript/v1/controller.md).

The one-object input constraint remains accepted. D-237 supplies the current
method ownership and arity: `wrap(task, options?)` returns a controlled function
called as `controlled(input, callOptions?)`.

### D-218 TypeScript separates one-function controllers from shared controller factories

**Status:** Superseded by [D-237](#d-237-typescript-controllers-are-reusable-function-wrappers) · **Source:** User decision (2026-10-10)

**Decision.** Each TypeScript rate or throughput policy has two public resource
classes with separate ownership:

- `*Controller` is bound to exactly one function when created and exposes
  `run(input)` with one object input.
- `*ControllerFactory` owns one queue and one scheduling budget and exposes
  `wrap(function)`. Every function wrapped by the same factory shares those
  limits.

No public object exposes both `run` and `wrap`. Both resource classes have
private constructors and are returned by `create*Controller(...)` or
`create*ControllerFactory(...)`; users never call `new`.

Result-returning functions use overload inference rather than separate
`runResult` or `wrapResult` method names. The one-object task-input rule from
D-217 remains in force.

**Consequences.** A controller's function type becomes part of the controller's
type, while a controller factory remains generic per `wrap` call and can control
heterogeneous functions. Factory snapshots, events, admission state, and
shutdown aggregate every wrapper created by that factory. The exact
TypeScript attachment point for per-invocation `JobOptions` and opt-in execution
context is reopened; it must not add a second `run`/`wrap` argument or mix
controller metadata into the business input.

### D-219 TypeScript grouped rate control uses a common static routing shape

**Status:** Superseded by [D-237](#d-237-typescript-controllers-are-reusable-function-wrappers) · **Source:** TypeScript DX design (2026-10-10)

**Decision.** The TypeScript binding applies D-218 to static grouped concurrency:
`GroupedRateController` binds one function and exposes `run(input)`, while
`GroupedRateControllerFactory` exposes `wrap(function)` and shares one grouped
scheduling budget across all wrappers.

Group definitions form a required non-empty readonly tuple. Names infer a
string-literal union, every group has a required concurrency ceiling, and an
optional default group has no predicate. A multi-function factory is generic
over one common routing-input object; every wrapped function's input must extend
that shape so the same group predicates can safely inspect heterogeneous calls.

Grouped admission queries are named `canStartNowFor(group)` and
`estimatedStartAtFor(group)` because an unqualified query has no group context.
The canonical unmatched “throw” policy is expressed as a typed
`unmatched-group` `Err` in TypeScript, consistent with D-185; explicit unwrapping
is the opt-in throw.

**Consequences.** Groups remain static as required by D-060, and factory
wrappers share per-group and optional global ceilings across functions rather
than receiving a fresh budget each. Functions without the common routing fields
fail at compile time. Dynamic tenant/API-key/IP creation remains
`DynamicGroupController`, not this utility. Predicate overlap order,
individual group shutdown, queue storage, reserved shares, and per-invocation
`JobOptions` remain unresolved in the canonical contracts.

### D-222 TypeScript factory deduplication uses typed configuration views

**Status:** Superseded by [D-237](#d-237-typescript-controllers-are-reusable-function-wrappers) · **Source:** User decision (2026-10-10)

**Decision.** A TypeScript controller factory enables queued-job deduplication
for a wrapped function through
`factory.withDeduplication<Input>(selector).wrap(function)`. The intermediate
object is an immutable typed view over the original factory. It creates no new
queue, budget, snapshot, lifecycle, or controller; every resulting wrapper still
submits to the original factory's shared scheduling core.

The explicit `Input` generic is part of the advanced API. Because the selector
is supplied before `wrap(function)`, TypeScript cannot contextually infer its
parameter from the later function. A view for `Input` may wrap functions whose
input extends that shape. One-function controllers instead accept
`deduplicateBy` in their generic creator options, where the preceding work
function provides the input type.

Selectors are synchronous functions from one readonly object input to an exact
string key. Limitful does not automatically hash or serialize arbitrary input
objects. This decision changes only the TypeScript attachment point: D-184's
queued-only behavior, separate correlation ID, and unresolved in-flight
semantics still apply.

**Consequences.** `run(input)` and `wrap(function)` retain the one-argument
surface required by D-218. The typed view exposes `wrap` but does not duplicate
resource-management methods. Factory users pay one explicit generic annotation
in exchange for a selector that is strongly typed for heterogeneous wrapped
functions.

### D-237 TypeScript controllers are reusable function wrappers

**Status:** Accepted, extended by [D-239](#d-239-typescript-results-and-promises-expose-orthrow) for result-returning tasks · **Source:** User decision (2026-10-28); supersedes
[D-218](#d-218-typescript-separates-one-function-controllers-from-shared-controller-factories),
[D-219](#d-219-typescript-grouped-rate-control-uses-a-common-static-routing-shape),
and [D-222](#d-222-typescript-factory-deduplication-uses-typed-configuration-views)

**Decision.** Each TypeScript scheduling policy exposes one creator-produced
`*Controller`. `create*Controller(options)` creates one queue, scheduling budget,
event stream, snapshot, synchronization scope, and lifecycle. Its
`wrap(task, wrapOptions?)` method may wrap one function or many heterogeneous
functions, all sharing that state. The returned function is called as
`controlled(input, callOptions?)`.

There is no TypeScript `*ControllerFactory`, direct `run(input)` operation,
public constructor, or inheritance contract. Simple users wrap one function;
advanced users retain the same controller and wrap several. The implementation
may use classes internally, but public construction remains through `create*`
functions and portable disposal uses idempotent `close(options?)`.

Application input remains exactly one readonly object under D-217. The optional
second call argument contains only Limitful metadata. A task may receive a
second `TaskContext` callback parameter with its effective abort signal.
Deduplication is configured per wrapper, where TypeScript can infer the task's
input, and wrapper identities namespace otherwise-equal keys by default.

Static grouped control uses one typed group record plus `groupBy`, avoiding
ordered predicate overlap. Dynamic grouped control uses the same unified wrapper
ownership. C# keeps its one-operation controller and shared limiter roles.

**Consequences.** Controller identity is the shared-budget identity. Events,
snapshots, admission state, synchronization, updates, and close behavior cover
every wrapped function. Higher-order function composition replaces a parallel
factory hierarchy and makes retry/controller ordering visible.

### D-238 TypeScript core uses structural Outcome values

**Status:** Superseded by [D-239](#d-239-typescript-results-and-promises-expose-orthrow) · **Source:** User decision (2026-10-28); TypeScript
expression of [D-185](#d-185-expected-outcomes-use-semantic-library-errors-and-result-values)

**Decision.** TypeScript core owns a minimal readonly discriminated union,
`Outcome<Value, Failure>`, and async operations return ordinary
`Promise<Outcome<...>>`. Expected queue pressure, cancellation, deadlines,
timeouts, task failures, and lifecycle failures use that value channel.
Configuration mistakes throw synchronously before a resource exists.

Core does not require neverthrow, Effect, or another result library. An optional
`@limitful/neverthrow` adapter may expose `Result` and `ResultAsync` without
changing scheduling behavior or core types. Thrown or rejected user work is
caught and normalized to a typed task-failure variant whose cause remains
`unknown`.

**Consequences.** Result-library users keep composable adapters, while every
consumer avoids a mandatory public dependency. Domain failures remain object-
shaped discriminated unions and flatten into the controlled outcome.

### D-239 TypeScript results and promises expose orThrow

**Status:** Accepted · **Source:** User decision (2026-12-21). Supersedes
[D-238](#d-238-typescript-core-uses-structural-outcome-values) and extends
[D-237](#d-237-typescript-controllers-are-reusable-function-wrappers) for TypeScript only.

**Decision.** The TypeScript binding implements [D-185](#d-185-expected-outcomes-use-semantic-library-errors-and-result-values)
with a [LimitfulResult and LimitfulPromise](./typescript/v1/controller.md#results-and-promises).
Ordinary awaits deliver a discriminated result, including for thrown or
rejected work. Creation errors still throw synchronously. Only an explicit
`orThrow()` converts a failed result to a `LimitfulException`. The caller can
choose that behavior on the returned promise or on its settled result.

`wrap` preserves fulfilled data. `wrapResult` interprets a task's structural
`Result<T, E>` and keeps its typed domain errors alongside library errors.
Both share the controller's budget. Core remains independent of neverthrow.

**Consequences.** Apply the same convention to all TypeScript operations that
return results, including retries, submissions, refreshes, and shutdown.
Decorate only Limitful-owned promises. Reading a result multiple ways never
resubmits the operation. See [ADR-0015](../.adr/0015-typescript-results-and-promises.md).

## Shared controller contract

### D-110 A shared controller contract owns submission, job options, and admission queries

**Status:** Accepted, with open items · **Source:** Round-4 grooming; `throughput-controller.md` § Shared controller contract

**Context.** `RateController` and `ThroughputController` had independently
specified submission, job metadata, and admission queries, with the shared surface
documented inside one of the two implementations.

**Decision.** The shared surface is specified once, in
[controller-contract.md](./subsystems/controller-contract.md): submission and the
returned awaitable outcome, `JobOptions`, advisory admission queries, bounded
admission, cancellation, stage deadlines, drain/cancel-pending disposal,
snapshots, and raw events. The two controllers are **peers**; neither is
secondary.

**Consequences.** The shared contract lets `DynamicGroupController` expose one
surface while creating either a rate or throughput child for each dynamic group
([D-230](#d-230-per-selects-each-dynamic-groups-controller-policy)). A shared
interface must never imply that pacing and concurrency have the same semantics,
so the contract document names every divergence explicitly.

### D-111 JobOptions is one shared envelope with per-controller cost semantics

**Status:** Accepted, with open items; TypeScript attachment resolved by [D-237](#d-237-typescript-controllers-are-reusable-function-wrappers) · **Source:** Round-4 grooming

**Decision.** One immutable submission envelope carries `id`, `priority`, `cost`,
`cancellation`, and `deadline`. **Every field is optional and function-only
submission remains the simple path.** Fields are evaluated once at submission and
stored in the queued envelope, never recomputed inside a scheduling lock.

TypeScript attaches this envelope as the optional `CallOptions` second argument
of the function returned by `wrap`. Wrapper-level configuration remains the
optional second argument of `wrap`, and neither object pollutes the application
input. Context-aware tasks receive the effective signal through their optional
second `TaskContext` callback parameter.

**Consequences.** `cost` is shared in *name* only: `ThroughputController` spends
credits at launch and never refunds them, while a `RateController` cost would mean
holding several concurrency slots for a job's duration. Collapsing those into one
semantic would be wrong, so each controller documents its own accounting.

### D-112 Priority is optional, banded, and protected by aging

**Status:** Accepted, with open items · **Source:** Round-4 grooming; `throughput-controller.md` § Priority

**Decision.** Priority is an advanced per-job option, neutral and FIFO by default.
It maps to a bounded set of priority bands with stable FIFO order inside each
band — not an arbitrary comparator. When enabled, selection defaults to aging or
weighted-fair service so ordinary work keeps a guaranteed turn; strict priority is
an expert mode that must warn about starvation. Priority changes selection order
only and never bypasses a hard gate.

**Open.** Whether `RetryDecorator`'s three retry-priority modes
([D-016](#d-016-retry-scheduling-priority-is-configurable)) collapse into this
field. Two mechanisms for one concept is a simplification opportunity.

### D-113 Admission estimation is advisory and never reserves capacity

**Status:** Accepted · **Source:** Round-4 grooming

**Decision.** `canStartNow` and `estimatedStartAt` report whether and when work
appears admissible. They **never reserve**, never mutate state, and never block. A
result may be stale the moment it returns, and two concurrent callers may both be
told "yes".

**Consequences.** They exist for early load shedding — rejecting an HTTP request
with `Retry-After` when it cannot begin before the client's own timeout — not for
coordinating admission. A caller that treats a query as a reservation has a race,
by design.

### D-114 EstimatedStartAt is best-effort and may be absent

**Status:** Accepted · **Source:** Round-4 grooming, pushback on uniform estimation

**Context.** Estimation is not equally honest on both controllers.
`ThroughputController` derives next eligibility deterministically from its pacing
schedule and quota refill. `RateController` cannot: a slot frees when user code
finishes, and the library has no model of user-code duration. A statistical
estimate from observed completion rates is wrong exactly when it matters most —
during a latency spike, when durations stop resembling their history.

**Decision.** `estimatedStartAt` returns the language's absence type when the
controller cannot compute an estimate, and **never fabricates a number**. Where
the value is statistical rather than computed, that distinction is **explicit in
the return value**, not a documentation footnote. The library ships no implicit
predictor of user-code duration; a caller may supply an estimator.

### D-115 Deadline-aware admission rejects at submission with controller-bounded accuracy

**Status:** Accepted · **Source:** Round-4 grooming

**Decision.** A `deadline` in `JobOptions` means "accept only if this can begin
before `X`". It is evaluated at submission — rejecting immediately when the
controller can **prove** the earliest possible start is after the deadline — and
again before launch commit, which is the existing queue-wait guarantee
([D-036](#d-036-a-queue-wait-timeout-removes-the-item-permanently)).

**Consequences.** Submission-time rejection is **sound** for
`ThroughputController`, where eligibility is computable, and **conservative only**
for `RateController`, which may reject only on provable infeasibility such as an
unclearable queue. A concurrency controller must never reject at submission on a
statistical estimate: a false rejection is an availability bug the library
invented, whereas letting the deadline expire in the queue is already announced
behavior ([INV-2](./architecture.md#invariants)).

### D-116 Weighted concurrency cost for RateController is deferred

**Status:** Deferred · **Source:** Round-4 grooming, pushback on a uniform cost field

**Context.** `cost` on a concurrency controller means occupying several of `N`
slots. That creates a head-of-line problem with no decided answer: a cost-10 job
with `N = 10` can start only when the controller is fully idle, so under steady
cost-1 traffic it may never start. Letting cheaper jobs pass starves it; making
them wait blocks the queue head behind a job that cannot run.
`ThroughputController` solved the equivalent problem by preserving order and
waiting for the next window — but a concurrency controller has no window. It waits
on user-code completion, which may never arrive.

**Decision.** Weighted concurrency cost is deferred until a bounded-starvation
rule exists. Until then `cost` on `RateController` is **rejected at submission
with a clear error**, not silently ignored — shipping it as ignored would let
callers build on a limit that is not being enforced.

## DynamicGroupController

### D-120 DynamicGroupController creates one controller per dynamic key

**Status:** Accepted, draft design; renamed by
[D-229](#d-229-dynamic-keyed-grouping-is-named-dynamicgroupcontroller) ·
**Source:** Round-4 grooming; chosen over framework adapters and a QoS partition
utility

**Context.** Groups are static and declared upfront
([D-060](#d-060-groups-are-static)), but tenants, API keys, and IP addresses are
discovered at runtime and unbounded in principle. Per-tenant and per-API-key
limiting is the most common real-world limiter requirement and Limitful could not
express it. Rust's Governor validates the demand with a first-class keyed limiter.

**Decision.** Build `DynamicGroupController` first: a lifecycle manager that
resolves each item to a group key through a caller-supplied pure selector and
creates one controller per group on first use. The group's configuration selects
rate or throughput behavior under [D-230](#d-230-per-selects-each-dynamic-groups-controller-policy).
The outer controller holds no per-group queue, slot, or pacing state of its own,
so the selected child owns those admission guarantees. See
[dynamic-group-controller-draft.md](./utilities/dynamic-group-controller-draft.md).

**Consequences.** Chosen over HTTP/gRPC adapters — which would couple core code to
framework maintenance — and over a QoS partition utility, which needs a scheduler
redesign. Reversible with effort. Doing nothing would leave Limitful strong for
fixed groups and awkward for tenant, IP, and API-key limits.

### D-121 Idle TTL and maximum active groups are mandatory

**Status:** Accepted · **Source:** Round-4 grooming

**Context.** Keys are frequently attacker-controlled. A client sending a random
API key per request would grow the dynamic-group map without bound.

**Decision.** `idleTimeToLive` and a finite `maxActiveGroups` are **required
configuration, not options**. There is no "never expire" value and no unbounded
group count. Eviction counts, refusal counts, active-group count, and high-water
mark are always observable, never debug-only.

**Consequences.** This is the one Limitful utility that requires more than its
limit, and the extra required inputs exist solely to make the memory bound
explicit — a deliberate exception to maximizing defaults
([D-102](#d-102-progressive-disclosure-sensible-defaults-advanced-opt-in)).

### D-122 Eviction never discards live work

**Status:** Accepted · **Source:** Round-4 grooming

**Decision.** Only a group whose controller has an **empty queue and nothing in
flight** is idle, and only an idle group is evictable. Idle means *empty*, not merely
quiet. Eviction disposes the controller through its normal disposal path, so there
is nothing to drain by construction.

**Consequences.** Forced by [INV-1](./architecture.md#invariants): evicting a
controller with queued work would drop that work unannounced. Reaching
`maxActiveGroups` therefore rejects the newcomer rather than evicting an incumbent.

### D-123 At-capacity refusal is distinct from queue overflow

**Status:** Accepted, with open items; aggregate exposure clarified by
[D-230](#d-230-per-selects-each-dynamic-groups-controller-policy) · **Source:**
Round-4 grooming

**Decision.** A submission refused because the dynamic group controller is at
`maxActiveGroups` carries its own reason code, distinct from a full queue, so an
operator can tell "this tenant is overloaded" from "we are tracking too many
tenants". An optional `globalCeiling` across all groups is included in the first
version and aggregate exposure is always reported in the snapshot.

**Consequences.** Independent per-group controllers reproduce exactly the
arrangement rejected for static groups
([S-005](#s-005-fully-independent-groups-summing-to-total-concurrency)); it is
acceptable only because it is documented and capped on request. Rate groups have
a computable ceiling; a throughput group has no in-flight ceiling, so aggregate
exposure is reported as unbounded when no `globalCeiling` exists
([D-230](#d-230-per-selects-each-dynamic-groups-controller-policy)).

**Open.** Whether `globalCeiling` should be mandatory rather than recommended. The
argument for mandatory is safety; the argument against is ergonomic only.

### D-124 Dynamic group controller disposal propagates and evictions are observable

**Status:** Accepted · **Source:** Round-4 grooming

**Decision.** Disposing the dynamic group controller stops accepting new groups
and submissions immediately ([INV-10](./architecture.md#invariants)), disposes
every live controller under the chosen shutdown mode, and returns only once all
of them are disposed. Every group creation, eviction, and at-capacity refusal is an
event.

**Consequences.** Raw keys may appear in events but **must not become unbounded
metric labels** — an attacker-controlled key is the cardinality-explosion hazard
that [observability.md](./subsystems/observability.md) warns about.

### D-223 Dynamic keyed grouping is named DynamicGroupedRateController

**Status:** Superseded by [D-229](#d-229-dynamic-keyed-grouping-is-named-dynamicgroupcontroller) · **Source:** User decision (2026-10-10)

**Decision.** The public utility previously called `KeyedControllerRegistry` is
named `DynamicGroupedRateController`. It is the runtime-key counterpart to the
static `GroupedRateController`; its internal per-key registry is an
implementation detail rather than the public abstraction. Documentation,
filenames, binding symbols, and test IDs use the new name and the `DGRC`
abbreviation. No compatibility alias is retained because the library is still in
its design stage.

**Consequences.** This is a naming change, not a behavior change. Mandatory key
bounds, idle eviction, one child controller per live key, and compatibility with
the shared controller contract remain unchanged. In TypeScript, the two public
roles are `DynamicGroupedRateController` and
`DynamicGroupedRateControllerFactory`.

### D-229 Dynamic keyed grouping is named DynamicGroupController

**Status:** Accepted; TypeScript controller/factory consequence superseded by [D-237](#d-237-typescript-controllers-are-reusable-function-wrappers) · **Source:** User decision (2026-10-10); supersedes
[D-223](#d-223-dynamic-keyed-grouping-is-named-dynamicgroupedratecontroller)

**Decision.** The public utility is named `DynamicGroupController`. The shorter
name is neutral between concurrency and throughput semantics while retaining its
relationship to static grouped control. Documentation, filenames, binding
symbols, and test IDs use the new name and the `DGC` abbreviation. The superseded
name is not retained as an alias because the library is still in its design
stage.

**Consequences.** TypeScript exposes one `DynamicGroupController` that may wrap
one function or many under D-237. Its public lifecycle vocabulary uses groups:
`groupBy`, `configureGroup`, `maxActiveGroups`, and group-tagged snapshots and
events. A selected group key remains the internal identity used for lookup and
eviction.

### D-230 Per selects each dynamic group's controller policy

**Status:** Accepted; TypeScript retains per-group policy selection, while [D-236](#d-236-a-dynamic-group-controller-has-one-explicit-policy) remains a C#-only proposal · **Source:** User decision (2026-10-10)

**Decision.** Each dynamic group is configured with a positive `limit` and a
nullable `per`. When `per` is a duration, the group uses
`ThroughputController` semantics: `limit` is its credit count and `per` is its
period. When `per` is omitted or `null`, the group uses `RateController`
semantics and `limit` is its concurrency ceiling.

Both variants accept the options shared by rate and throughput controllers:
queue, overflow, timeouts, clock, scheduler, synchronization, priority
scheduling, and adaptive capacity. Owner-level clock and scheduler values are
the child defaults, while a group may override them for its child. Throughput
groups additionally accept throughput-only options and must select a throughput
strategy; this decision introduces no hidden default strategy. The public
surface accepts group configuration rather than an arbitrary child-controller
factory.

**Consequences.** `DynamicGroupController` creates only rate or throughput child
controllers in its first version. Mandatory group-count and idle-lifetime bounds
remain unchanged. TypeScript models the two configurations as a readonly union,
so rate-only and throughput-only combinations are rejected at compile time.

## Supervision, flushing, and shares

### D-130 Worker failure behavior is an explicit enumerated supervision policy

**Status:** Superseded by [D-176](#d-176-parallelworkers-does-not-model-worker-loop-failure) · **Source:** Round-4 grooming; resolves a prior open item

**Context.** A failing *task* is isolated ([INV-12](./architecture.md#invariants)),
but a failing *worker loop* is different: if a worker dies and is not replaced,
throughput silently drops and stays dropped. One poisoned worker function must not
leave a controller permanently at half capacity.

**Decision.** Four enumerated policies, plus an optional per-failure callback that
selects among them: **Isolate** (default — surface and keep looping), **Replace**
(retire and start a fresh worker), **Reduce capacity** (retire without replacement,
down to the minimum), and **Stop controller** (drain everything and shut down).
Every outcome emits a worker-failure event, including under `Isolate`, so silent
capacity loss is impossible. Replacement is creation, never revival
([INV-8](./architecture.md#invariants)); retirement stays graceful; and replacement
is rate-limited so a permanently failing worker cannot become a create/destroy
spin.

**Consequences.** Resolves the earlier open question of whether the failure policy
is an enum or a callback: it is both. Supervision answers "what happens to the
worker"; [D-140](#d-140-callers-classify-outcomes-the-library-never-infers-capacity-pressure-from-generic-failures)
answers "what does this failure mean for capacity". They are deliberately separate.
Operational lessons are borrowed from Go worker pools such as `ants`, not their API.

### D-131 Batches flush on size, weight, interval, manual request, or shutdown

**Status:** Accepted · **Source:** Round-4 grooming

**Decision.** A batch closes for exactly five reasons: `maxBatchSize` reached,
`maxBatchWeight` would be exceeded, the accumulation window elapsed, an explicit
**manual flush**, or shutdown. Manual flush is the new capability: it closes the
current batch immediately, never exceeds a bound, awaits the batch outcomes so it
can be used as a barrier, is a successful no-op when empty, respects composed
admission rather than bypassing it, and coalesces with a concurrent flush.

**Consequences.** Interval-plus-size cannot express "no more input is coming" — end
of an HTTP request, end of a file, or a test asserting a deterministic batch
boundary. Manual flush fills that gap without changing the window rules
([D-047](#d-047-the-accumulation-window-starts-when-the-first-item-arrives-after-idle)).

### D-132 Reserved group shares are accepted in direction and deferred in scope

**Status:** Deferred, clarified by [D-186](#d-186-grouped-global-ceiling-is-optional-with-global-fcfs-contention) · **Source:** Round-4 grooming

**Context.** Per-group limits are maximums; they say how much a group **may** take,
never how much it is **guaranteed**. A reserved share would apply only when the
optional shared ceiling is enabled.

**Decision.** Optional reserved/minimum shares of the shared ceiling, with unused
reservation reclaimable by other groups, are accepted as a direction and deferred
out of the first version. Reservations are floors and limits are ceilings; both
bind. Reserved shares must sum to at most the shared ceiling, validated at
construction. Reclaimed capacity is surrendered on in-flight completion, never by
preemption.

**Consequences.** Stronger than priority — the difference between "checkout
usually wins" and "checkout always has 20 percent" — but it requires a separately
specified reservation allocator and remains deferred.

## Outcome classification and adaptive presets

### D-140 Callers classify outcomes; the library never infers capacity pressure from generic failures

**Status:** Accepted, with open items · **Source:** Round-4 grooming

**Context.** Adaptive capacity is only safe if the controller knows what a failure
meant. A burst of caller-side validation errors is indistinguishable from
downstream collapse if all the library can see is "the function threw".

**Decision.** Callers classify each outcome as `Success`, `Throttled`,
`Overloaded`, `TransientFailure`, `CallerError`, or `Ignore`. `Throttled` and
`Overloaded` reduce capacity; `CallerError` has **no capacity effect**;
`TransientFailure` is neutral by default. With no classifier supplied, every
failure is treated as `TransientFailure`, so adaptation can reduce capacity only
from explicit signals — never from raw failure counts. Cancellation is never a
capacity signal. Classes are a bounded enum usable as a metric dimension, and
classification never alters the caller's own outcome.

**Consequences.** The decisive pair is `Throttled` versus `CallerError`: a
downstream 429 must reduce throughput, and a malformed payload must not. Without
it, a client sending bad input could drive a service to throttle itself. This is
why AWS's adaptive retry mode treats throttling as its own category.

### D-141 One outcome-classification vocabulary is shared with the retry predicate

**Status:** Accepted in principle, with open items · **Source:** Round-4 grooming

**Decision.** The classification vocabulary in
[D-140](#d-140-callers-classify-outcomes-the-library-never-infers-capacity-pressure-from-generic-failures)
is the definition of an **"ordinary failure"** that
[D-011](#d-011-retrydecorator-retries-every-ordinary-failure-by-default) left open:
`TransientFailure`, `Throttled`, and `Overloaded` are retryable, `CallerError` is
not, and cancellation is terminal. One vocabulary shared by `RetryDecorator` and
`AdaptiveCapacityPolicy` is strongly preferred over two parallel taxonomies of
failure.

**Open.** Whether the two surfaces literally share a type, and whether the retry
predicate then becomes expressible as a classifier.

### D-142 Adaptive presets are opt-in and the congestion preset comes later

**Status:** Accepted · **Source:** Round-4 grooming

**Decision.** Presets are opt-in and never implicit; their presence in the library
is not consent to adapt. `DefaultOverclockPolicy` — demand-driven upward
adaptation — ships now as the built-in opt-in policy. A **congestion policy** —
pressure-driven downward adaptation when latency or failure pressure rises — is
accepted in direction and specified later.

**Consequences.** The two are complements: one finds spare capacity, the other
finds where a dependency starts degrading. Congestion control is the more broadly
useful of the two in production, as Netflix's concurrency-limits demonstrates, but
it is sequenced second because it needs outcome classification and a trustworthy
latency signal first. A congestion controller fed unclassified failures would
reduce capacity in response to caller errors — the exact outage it exists to
prevent.

## Provider capabilities

### D-150 Providers declare capabilities and insufficient providers fail configuration

**Status:** Accepted, with open items · **Source:** Round-4 grooming; resolves a prior open question

**Decision.** A provider **declares** its capabilities — atomic claim, leases and
TTL, membership, idempotent identity sets, authoritative coordination time,
configuration epoch, health and degradation signal. A controller **requires** a
named subset, and configuration **fails loudly at startup** when the two do not
match, naming the missing capability and the utility that required it. Declaration
is explicit and machine-checkable, never inferred from a backend's name. Partial
support is no support: "atomic except during failover" is not atomic. A provider
must never emulate a strict guarantee with eventual local guesses.

**Consequences.** `ThroughputController` cannot be coordinated without
authoritative coordination time, because pacing is a statement about *when*.
~~`GroupedRateController` needs a claim that checks the group limit and the global
limit **together**, so a provider offering only single-limit claims must be
rejected for grouped use even though it would serve a plain `RateController`. A
PostgreSQL provider that cannot express the grouped atomic claim is rejected at
startup instead of quietly degrading a tenant-isolation guarantee an operator
believes is enforced.~~ Superseded by [D-203](#d-203-coordinated-groupedratecontroller-uses-divided-allocation-only), then restored for accurate
synchronizers by [D-204](#d-204-every-backend-has-an-accurate-and-a-loose-synchronizer).

**Open.** Whether a capability can be declared at a *level* — "atomic claim,
single limit only" versus "multi-limit" — rather than as a boolean.

## Roadmap and scope

### D-160 Roadmap order: dynamic group controller, then shared job options, then supervision, then outcome classification

**Status:** Accepted; name updated by
[D-229](#d-229-dynamic-keyed-grouping-is-named-dynamicgroupcontroller) ·
**Source:** Round-4 grooming

**Decision.** Build in this order:

1. **`DynamicGroupController`** — one new core utility plus tests
   ([D-120](#d-120-dynamicgroupcontroller-creates-one-controller-per-dynamic-key)).
2. **Shared `JobOptions` plus deadline estimation** — the shared controller
   contract, advisory queries, and deadline-aware admission
   ([D-110](#d-110-a-shared-controller-contract-owns-submission-job-options-and-admission-queries)
   through [D-115](#d-115-deadline-aware-admission-rejects-at-submission-with-controller-bounded-accuracy)).
3. **Worker-loop resilience**
   ([D-176](#d-176-parallelworkers-does-not-model-worker-loop-failure)).
4. **Outcome classification**
   ([D-140](#d-140-callers-classify-outcomes-the-library-never-infers-capacity-pressure-from-generic-failures)).

Then, in no committed order: `DynamicGroupController` safeguard hardening,
accumulator flush controls
([D-131](#d-131-batches-flush-on-size-weight-interval-manual-request-or-shutdown)),
adaptive presets
([D-142](#d-142-adaptive-presets-are-opt-in-and-the-congestion-preset-comes-later)),
grouped QoS shares
([D-132](#d-132-reserved-group-shares-are-accepted-in-direction-and-deferred-in-scope)),
and provider capability checks
([D-150](#d-150-providers-declare-capabilities-and-insufficient-providers-fail-configuration)).

**Consequences.** The ordering is dependency-driven, not value-driven: the
dynamic group controller needs the shared contract to be useful across
controller types, outcome classification needs to exist before a congestion
preset can be trusted, and QoS shares need the grouped normalization algorithm
first.

### D-161 Explicitly out of scope

**Status:** Accepted · **Source:** Round-4 grooming

**Decision.** The following are deliberately not built, and a proposal to add one
must argue against this record:

| Not building | Why |
| --- | --- |
| Generic distributed payload or job queueing in the synchronization provider | The provider coordinates permission and shared state, never executable work. A durable transport is a different product with a different reliability contract ([D-163](#d-163-synchronizationprovider-is-the-backend-neutral-public-contract)) |
| Adaptive behavior on by default | Hidden adaptation is how limiters cause outages. It stays opt-in ([D-142](#d-142-adaptive-presets-are-opt-in-and-the-congestion-preset-comes-later)) |
| Unbounded completed-job history | Retaining every finished job ID forever is a memory leak with a reporting excuse. Retention is opt-in and bounded |
| A built-in metrics database | Core exposes raw events and snapshots; aggregation and storage belong to the user's stack ([D-090](#d-090-observability-is-event-driven-and-exposes-raw-data)) |
| Exactly-once execution promises for user functions | Unachievable without durable storage and idempotent user code, neither of which the library owns ([D-072](#d-072-job-persistence-across-restarts-is-out-of-scope)) |
| Framework-specific APIs in core | Go HTTP/gRPC and Rust Tower/Axum integrations ship as separate adapter packages, following the same zero-dependency rule as the OTel package ([D-091](#d-091-otel-is-a-separate-opt-in-package-per-language)) |

**Consequences.** Adapters are explicitly *not* rejected — only their presence in
core is. A Tower `ConcurrencyLimitLayer`-style adapter over `RateController` is a
welcome separate package.

### D-162 Limitful is the canonical project and library name

**Status:** Accepted · **Source:** User decision; supersedes [D-107](#d-107-working-name-is-limitee)

**Decision.** The canonical current name of the repository, project, library,
packages, documentation, examples, and future native bindings is **Limitful**.
New and maintained normative material uses `Limitful`.

**Consequences.** Historical material remains historical: the superseded D-107
record and the raw `Q&A-Round-3.md` transcript retain `Limitee` where that was the
name actually used. Preserving those references records provenance; it does not
create a current alias, compatibility promise, or unresolved naming question.

### D-163 SynchronizationProvider is the backend-neutral public contract

**Status:** Accepted · **Source:** User decision; supersedes [D-080](#d-080-in-memory-by-default-redis-is-opt-in), [D-081](#d-081-enabling-redis-coordinates-every-utility), and the controller-facing part of [D-085](#d-085-redis-access-goes-through-a-user-supplied-adapter)

**Decision.** `SynchronizationProvider` is the sole public cross-instance
coordination boundary. Controller and utility APIs depend on its semantic
operations and declared capabilities; they never name Redis, PostgreSQL, a client
library, raw commands, or a backend adapter. In-process operation remains the
zero-dependency default. Coordination is enabled explicitly per compatible
utility by injecting a provider; several utilities may share one provider
instance without making coordination process-wide or implicit.

A utility declares the capabilities it requires, and configuration fails before
work is accepted when the provider cannot supply them
([D-150](#d-150-providers-declare-capabilities-and-insufficient-providers-fail-configuration)).
The provider coordinates permission and shared state, never executable payloads
or a durable job queue ([D-161](#d-161-explicitly-out-of-scope)).

**Confirmed by the user (2026-10-10).** Coordination is per utility; not every
utility has to be coordinated. By default there is no synchronization provider at all (`null`)
([D-207](#d-207-no-synchronization-by-default)): users who use controllers the simple way never see or
configure a provider.

**Consequences.** Backend packages implement this contract. The old statement
that "enabling Redis coordinates every utility" no longer defines the API or
activation model. A backend-specific adapter may still be injected into its
concrete provider, but it never appears in a controller constructor or contract.

### D-164 Redis coordination is a concrete provider under the neutral contract

**Status:** Accepted, with inherited open items; its narrowing of D-083 is superseded by [D-199](#d-199-losing-the-synchronization-backend-never-stops-the-application) · **Source:** User decision; clarifies [D-082](#d-082-distributed-counting-is-set-based-never-increment-or-decrement) through [D-087](#d-087-cluster-compliance-requires-deliberate-selective-slotting-and-a-user-prefix)

**Decision.** `RedisSynchronizationProvider` is a concrete implementation of
`SynchronizationProvider`, not a competing generic coordination subsystem. Its
technical design owns Redis-specific identity sets, commands/scripts, key
prefixes, hash-slot placement, heartbeat records, stale-member pruning, outage
detection, and recovery. Its user-supplied Redis adapter remains the backend test
and client-integration seam described by D-085.

D-083's fail-open rule is narrowed from a project-wide controller rule to the
Redis provider's **divided-allocation mode** when the owning utility has a finite
previously allocated local share and documents that degraded behavior. The
provider reports degradation; the utility owns the product-level choice and must
not label a local approximation as a hard global guarantee. Capabilities that
need atomic global claims or authoritative coordination time do not acquire a
generic fail-open promise from this record. In particular, unresolved
`ThroughputController` partition behavior remains unresolved.

**Consequences.** D-082 remains the Redis representation rule and the
backend-neutral idempotency requirement. D-084's frozen-membership behavior,
D-086's self-cleaning liveness protocol, and D-087's cluster slotting rules remain
valid Redis-provider mechanics. Their existing open choices remain open; this
record does not guess the non-frozen policy, allocation remainder algorithm,
multi-key layout, adapter interface, or timing defaults.

### D-199 Losing the synchronization backend never stops the application

**Status:** Accepted, with open items · **Source:** User decision (2026-10-10); restores [D-083](#d-083-a-redis-outage-fails-open-to-local-continuation) for every provider and supersedes D-164's narrowing of it

**Context.** [D-164](#d-164-redis-coordination-is-a-concrete-provider-under-the-neutral-contract)
narrowed D-083's fail-open rule to the Redis provider's divided-allocation mode
and let each controller choose its own outage policy, including failing closed.
That made the outage guarantee depend on the backend and the controller, and
reopened the fail-closed option that [S-008](#s-008-failing-closed-during-a-redis-outage)
rejected.

**Decision.** An outage of the synchronization backend never stops the
application, for every provider and every coordinated utility. This is part of
the neutral `SynchronizationProvider` contract, not a Redis mechanic. While the
provider is degraded, each coordinated utility continues locally with a **finite
local share**: the last known global budget divided by the last known number of
instances. Membership during the outage follows
[D-084](#d-084-membership-during-an-outage-is-configurable-frozen-is-defined).
The utility reports the degraded state and never describes its local share as a
globally enforced limit. On recovery, the provider reconciles stale membership,
leases, and configuration epochs before any share grows again. Failing closed is
not an available policy.

Every provider must therefore report health (healthy, degraded/uncertain,
recovered), supply membership so a last known instance count exists when an
outage begins, and reconcile before re-normalizing upward.

**Consequences.** A bounded overshoot of the shared limit is accepted: instances
that start during an outage are not counted until the backend recovers.
Membership and health become required capabilities for every coordinated
utility. `ThroughputController` divides its rate the same way (a global 1,000
jobs/s across 4 instances continues at 250 jobs/s per instance) and never copies
the whole global reservoir into each process.

**Instances that start during an outage** (user decision, 2026-10-10). An
instance of the user's service that starts while the backend is unreachable has
no last known share. It uses a **default limit supplied by the user** until the
backend recovers and it receives a normal share.

A limit always exists, so nothing has to fail at startup: the provider may be
given its own outage default limit, and when it is not, the instance falls back
to the utility's normal configured limit (for example `RateController`'s `N`),
which the utility's options already require. Falling back to the full normal
limit is part of the accepted bounded overshoot.

### D-200 Every provider runs a distributed peer healthcheck

**Status:** Accepted · **Source:** User decision (2026-10-10); generalizes [D-086](#d-086-liveness-is-a-distributed-self-cleaning-protocol) from Redis to every provider

**Decision.** The `SynchronizationProvider` contract includes a healthcheck of the
instances in each scope. Each instance refreshes its own heartbeat on a
configurable interval. In addition, **every healthy instance checks the other
instances' heartbeats and cleans up the state of any instance whose heartbeat has
gone stale**: its membership and everything it owned (claims, leases). Any healthy
instance may do this, so dead state is removed as long as one instance is alive;
there is no single reaper and no leader election. Cleanup is idempotent, so two
instances removing the same dead peer is harmless. Heartbeats are timestamped with
authoritative coordination time, never an instance's local clock.

**Consequences.** Liveness is no longer a Redis-only mechanic; every future
provider (PostgreSQL, gRPC or other) must implement the same peer healthcheck.

### D-201 Redis membership and heartbeats live in one sorted set

**Status:** Accepted, with open items · **Source:** User decision (2026-10-10); implements [D-200](#d-200-every-provider-runs-a-distributed-peer-healthcheck) for Redis and resolves the open item of [D-087](#d-087-cluster-compliance-requires-deliberate-selective-slotting-and-a-user-prefix)

**Decision.** The Redis provider implements the healthcheck with a **sorted set
(ZSET)** per scope: the member is the instance ID and the score is the time of its
last heartbeat, taken from Redis server time. A heartbeat refreshes the score; any
instance removes stale peers by removing members whose score is older than the
staleness threshold; the live count is the sorted set's cardinality. Membership
remains a set of unique IDs, so [D-082](#d-082-distributed-counting-is-set-based-never-increment-or-decrement)
still holds. **Redis Streams** may be added if needed, for example to announce
joins and departures so peers re-divide immediately instead of at the next sample.

**Consequences.** Membership and last-seen are the same key, so the liveness scan
touches one key and needs no hash tag; D-087's open item is resolved.

**Open.** Whether Redis Streams are used, and for what. How the claims and leases
of an evicted peer are removed when they live in other keys, and how those keys
are slotted.

### D-202 Coordinated RateController uses divided allocation only

**Status:** Superseded in part by [D-204](#d-204-every-backend-has-an-accurate-and-a-loose-synchronizer): divided allocation is now the loose synchronizer, and per-item accuracy returns as the accurate synchronizer · **Source:** User decision (2026-10-10); removes the per-job "strict shared ceiling" mode

**Decision.** When `RateController` is coordinated across instances, it uses
**divided allocation** only. Each instance enforces its share of `N` locally (`N`
divided by the live member count from the peer healthcheck) and re-reads
membership periodically. No backend call is made per job. The per-job "strict
shared ceiling" mode, in which every job claimed one of the `N` global slots from
the backend before running, is dropped.

**Consequences.** Within one process `N` stays a hard ceiling. Across instances
each instance's share is hard, and the total in flight can briefly exceed `N`
while membership changes propagate, until the next sample; that bounded overshoot
is accepted in exchange for no backend round trip per job. `RateController` no
longer requires the atomic-claim capability.

### D-203 Coordinated GroupedRateController uses divided allocation only

**Status:** Superseded in part by [D-204](#d-204-every-backend-has-an-accurate-and-a-loose-synchronizer): divided allocation is now the loose synchronizer, and the atomic grouped claim returns with the accurate synchronizer · **Source:** User decision (2026-10-10); follows [D-202](#d-202-coordinated-ratecontroller-uses-divided-allocation-only)

**Decision.** When `GroupedRateController` is coordinated across instances, it
uses **divided allocation**, like `RateController`. Each instance enforces its
share of every group limit and of the optional global ceiling locally (each limit
divided by the live member count), with no backend call per job. The per-job
atomic claim spanning a group limit and the global limit is dropped.

**Consequences.** Totals across instances can briefly exceed a group or global
limit while membership changes propagate; that bounded overshoot is accepted.
`GroupedRateController` no longer requires the atomic-claim capability, so the
grouped example in [D-150](#d-150-providers-declare-capabilities-and-insufficient-providers-fail-configuration) no longer applies. Global first-come,
first-served selection applies within each instance.

### D-204 Every backend has an accurate and a loose synchronizer

**Status:** Accepted, with open items · **Source:** User decision (2026-10-10); supersedes the "divided allocation only" part of [D-202](#d-202-coordinated-ratecontroller-uses-divided-allocation-only) and [D-203](#d-203-coordinated-groupedratecontroller-uses-divided-allocation-only)

**Decision.** Synchronization is library-wide split into named implementations of
`SynchronizationProvider`, and the user chooses behavior by choosing the class:

- **`InMemorySynchronization`** — in-process, no dependencies. Not the default:
  by default there is no synchronizer at all ([D-207](#d-207-no-synchronization-by-default)).
- **`XSynchronization`** (accurate) for each backend `X` — every incoming item asks
  the backend for permission, so the limit is kept exactly across all instances.
- **`LooseXSynchronization`** (loose) for each backend `X` — an
  `InMemorySynchronization` that divides each limit by the live instance count it
  samples from a healthcheck. It makes no backend call per item, for volumes the
  backend could not serve item by item.

The abstraction gains an **admission check for every incoming item**: before an
item starts, the utility asks its synchronizer whether it can enter. In-memory and
loose synchronizers answer locally; accurate ones answer through the backend in
one atomic operation. Accurate mode counts every item by adding and removing a
claim ID, not by `INCR`/`DECR`
([D-082](#d-082-distributed-counting-is-set-based-never-increment-or-decrement)).

**Consequences.** `RateController`, `GroupedRateController` and
`ThroughputController` all work with either kind. Accuracy costs one backend
round trip per item plus a release; loose mode costs a bounded overshoot while
membership changes propagate. During an outage an accurate synchronizer falls
back to the loose local share
([D-199](#d-199-losing-the-synchronization-backend-never-stops-the-application)). The capability check
([D-150](#d-150-providers-declare-capabilities-and-insufficient-providers-fail-configuration)) applies to accurate synchronizers.

**Open.** ~~What an accurate synchronizer does when the per-item backend call is
slow but the backend is not down.~~ **Resolved** by [D-208](#d-208-backend-calls-time-out-after-500-ms-and-a-timeout-means-the-backend-is-down).

### D-205 The healthcheck is a separate, shareable abstraction

**Status:** Accepted, with open items · **Source:** User decision (2026-10-10); restructures [D-200](#d-200-every-provider-runs-a-distributed-peer-healthcheck)

**Decision.** The peer healthcheck (membership, heartbeats, peer cleanup) is its
own abstraction, separate from synchronizers. Several synchronizer
implementations share one healthcheck implementation — `RedisSynchronization`
and `LooseRedisSynchronization` both use `RedisHealthcheck` — and there is **one healthcheck per process**: it tracks membership per process
(the service instance), not per scope, and every synchronizer in that process
uses it, so the process heartbeats once.

**Open.** ~~Whether a shared healthcheck instance tracks membership per scope or
per process.~~ **Resolved:** per process (user decision, 2026-10-10).

### D-206 Redis ships RedisSynchronization and LooseRedisSynchronization

**Status:** Accepted, with open items · **Source:** User decision (2026-10-10); implements [D-204](#d-204-every-backend-has-an-accurate-and-a-loose-synchronizer) and [D-205](#d-205-the-healthcheck-is-a-separate-shareable-abstraction) for Redis

**Decision.** Redis provides three classes. `RedisHealthcheck` keeps membership and
heartbeats in one sorted set
([D-201](#d-201-redis-membership-and-heartbeats-live-in-one-sorted-set)).
`RedisSynchronization` (accurate) admits each item through an atomic script: for
concurrency it checks the claim count against the limit and adds the item's claim
ID tagged with its instance; for groups it checks the group limit and the global
ceiling together; for rates it reserves against Redis server time. Releases remove
the claim ID. `LooseRedisSynchronization` (loose) answers every admission check in
memory against `limit ÷ live instances` from `RedisHealthcheck`.

**Consequences.** Peer cleanup also removes a dead instance's claims. The grouped
claim touches several keys and needs a deliberate hash-tag design.

**Out of scope for now.** The key layout and hash tags for the accurate grouped
claim, and for removing a dead instance's claims, are designed at implementation
(user decision, 2026-10-10).

### D-207 No synchronization by default

**Status:** Accepted · **Source:** User decision (2026-10-10); refines [D-204](#d-204-every-backend-has-an-accurate-and-a-loose-synchronizer)

**Decision.** By default a utility's synchronization provider is `null` / `None` /
`nil`. The utility enforces its limits inside the process and makes no
synchronization calls and no admission checks through a synchronizer. Users who
use controllers the simple way never see or configure one. `InMemorySynchronization`
is not the default; it remains the in-process base that loose synchronizers build
on.

### D-208 Backend calls time out after 500 ms, and a timeout means the backend is down

**Status:** Accepted · **Source:** User decision (2026-10-10); resolves the open item of [D-204](#d-204-every-backend-has-an-accurate-and-a-loose-synchronizer)

**Decision.** Every backend call made by a synchronizer or healthcheck has a
timeout, **500 ms by default** and configurable by the user. A call that does not
answer in time is treated as a dead backend: the synchronizer stops using the
backend and continues on its finite local share, exactly as in an outage
([D-199](#d-199-losing-the-synchronization-backend-never-stops-the-application)). It returns to normal operation only after the healthcheck
reaches the backend again and recovery reconciles state.

**Consequences.** A slow backend never slows admission by more than the timeout.
An item whose claim call timed out has an uncertain claim; it proceeds under the
local share, and its claim ID is reconciled idempotently after recovery.

### D-209 C# results use CSharpFunctionalExtensions

**Status:** Accepted · **Source:** User decision (2026-10-10); applies [D-185](#d-185-expected-outcomes-use-semantic-library-errors-and-result-values) to C#

**Decision.** The C# binding returns `Result<T, LimitfulError>` from
CSharpFunctionalExtensions, a functional Result library with a `neverthrow`-style
API. A call with no value returns `Result<Unit, LimitfulError>` with Limitful's own
`Unit`, because the library has no `Unit` value type. `LimitfulError` is a closed
abstract record (its constructor is `private protected`) with one sealed record per
semantic error category. Typed expected failures use `ControlledError<TFailure>`
([D-224](#d-224-c-has-one-function-shape-per-entry-point-and-typed-expected-failures)). `OrThrow()` (or `.Value`) is the opt-in throw.

**Consequences.** The C# core package has a third-party dependency; it is no longer
dependency-free. Zero *observability* dependencies still holds.

### D-210 C# uses TimeProvider for time

**Status:** Accepted · **Source:** User decision (2026-10-10); applies [D-103](#d-103-the-clock-is-public-api) to C#

**Decision.** The C# binding defines no clock interface of its own. Every utility
accepts `System.TimeProvider` (default `TimeProvider.System`) as both the clock and
the scheduler seam; tests use `FakeTimeProvider`. The binding keeps targeting
`net8.0` and `netstandard2.0`, accepting the first-party
`Microsoft.Bcl.TimeProvider` package on `netstandard2.0`.

### D-211 C# worker inputs and expected failures are reference types

**Status:** Accepted · **Source:** User decision (2026-10-10)

**Decision.** A C# utility's item input and expected-failure type parameters are
constrained with `where ... : class`, so primitive inputs and primitive expected
failures do not compile. Successful outputs may be any type. Primitive jobs are
wrapped in a record. C# cannot exclude `string`, which is a reference type; the
bundled analyzer warns on `string`, arrays and delegates
([D-228](#d-228-c-ships-roslyn-analyzers-with-the-core-package)).

### D-215 C# ParallelWorkers runs a recurring function and takes no items

**Status:** Accepted, with open items · **Source:** User decision (2026-10-10)

**Decision.** In C#, `ParallelWorkers` is scheduled parallel work: it is configured
with one function and runs it repeatedly on a dynamically sampled number of
workers. It takes no items and has no queue, channel, or `Enqueue`; a function that
needs input fetches it itself. Handing in items one at a time and receiving each
item's result is `RateController`'s job. `ParallelWorkers.Start(maxWorkers, work)`
is the simple create-and-start call; `Create(options)` followed by `StartAsync`
lets advanced callers subscribe to events first.

**Consequences.** This keeps C# on the original language-neutral definition of
`ParallelWorkers`. TypeScript does not expose this utility
([D-216](#d-216-typescript-does-not-expose-parallelworkers)).

**Open.** Whether workers call the function back-to-back (pacing inside the
function) or wait an optional interval between calls.


### D-220 C# separates one-operation controllers from shared limiters

**Status:** Accepted, with open items · **Source:** C# API design (2026-10-10), revised in the C# design review (2026-10-10); C# counterpart of [D-218](#d-218-typescript-separates-one-function-controllers-from-shared-controller-factories)

**Decision.** Each C# rate, throughput, and grouped-rate policy has two public
sealed classes. `*Controller<TIn, TOut>` is bound to one function at creation and
exposes `RunAsync(input)`. `*Limiter` owns one queue and one budget and
exposes `Wrap(function, name)`. The limiter name reflects ownership of the
shared scheduling state and its lifetime. No type exposes both operations, and neither has a
public constructor: static `Create` methods are the only entry point. Controlled
functions take one reference-type input ([D-211](#d-211-c-worker-inputs-and-expected-failures-are-reference-types)).

`Wrap` returns a `Controlled<TIn, TOut>` object, not a delegate. Like a controller,
it has two `RunAsync` overloads, `(input, waitCancellationToken)` and
`(input, JobOptions, waitCancellationToken)`, so the common call needs no named
argument. It also carries a `Name` that every event it
causes reports. Controllers and wrapped functions both implement
`IControlled<TIn, TOut>`, and `Wrap` accepts one for composition, merging errors
instead of nesting Results.

The shared interfaces exist only for code that needs "any controller": `IControlled`,
the non-generic `IControllerResource`, `ILimitfulController<TIn, TOut>` and
`ILimitfulLimiter`. There are no per-policy interfaces. Each concrete
type returns its specific snapshot from a public `Snapshot()` and implements
`IControllerResource.Snapshot()` explicitly, so no member is hidden with `new`.
Grouped types implement `IControlled` but not `IControllerResource`, because their
admission queries need a group.

**Consequences.** This removes the earlier delegate with optional parameters. With
it, `load(input, ct)` did not compile, and wrapped functions could not identify
themselves in limiter events. Code that wants a plain delegate uses the `RunAsync`
method group.

**Open.** Whether per-call `JobOptions` as a second `RunAsync` overload is accepted
(TypeScript ruled out a second argument for itself), and an optional
dependency-injection package.

### D-221 C# grouped rate control mirrors the TypeScript routing shape

**Status:** Proposed · **Source:** C# API design (2026-10-10), aligned with TypeScript (2026-10-10); C# counterpart of [D-219](#d-219-typescript-grouped-rate-control-uses-a-common-static-routing-shape)

**Decision.** C# `GroupedRateController` follows the TypeScript grouped design.
The only differences are the ones C# idiom forces.

- **Group definitions.** Groups are a required, ordered, non-empty list of
  definitions, each with a name, a concurrency ceiling, a predicate (`matches`),
  and optional per-group overrides for queue size, overflow and timeouts. An
  optional default group has no predicate. The list is set through the `Groups`
  initializer property, like every other option, and the limiter also has a
  `Create(groups: [...])` shorthand.
- **No shorthand.** There is no `groupBy` key selector. That name belongs to
  `DynamicGroupController`.
- **Names.** Group names are an enum (`where TGroup : struct, Enum`), the C#
  counterpart of TypeScript's inferred string-literal union.
- **Limiter routing input.** A limiter is generic over a common routing type, and
  `Wrap` requires each input to extend it (`where TIn : class, TRouting`).
- **Admission queries.** Named `CanStartNowFor(group)` and
  `EstimatedStartAtFor(group)`.
- **Routing errors.** Typed by group:
  - `UnmatchedGroupError<TGroup>`, carrying the groups that were checked;
  - `GroupMatcherFailedError<TGroup>`, for a predicate that threw. Later predicates
    are not tried.
- **Snapshots.** Groups are an ordered list, plus an optional global snapshot.
- **Events.** Every job event carries its group. Routing failures raise
  `GroupUnmatched` and `GroupMatcherFailed`.
- **Deduplication.** A one-function controller's options take `DeduplicateBy`. A
  limiter uses a typed `WithDeduplication<TIn>(selector)` view that exposes only
  `Wrap`, as in [D-222](#d-222-typescript-factory-deduplication-uses-typed-configuration-views).
- **Validation.** `Create` throws for an empty group list, duplicate names
  (including the default group's), a `[Flags]` enum, invalid bounds, and a
  synchronization provider without atomic group and global claims.

**Consequences.**

- Every shared business test about predicates can be expressed the same way in
  both bindings.
- Things only C# has:
  - non-emptiness is checked at creation rather than by the type system;
  - `Fallible` entry points;
  - `GlobalSnapshot?` instead of an enabled/disabled union;
  - a per-call `JobOptions` overload (open under D-220);
  - `ShutdownTimeout`.
- Predicate overlap, per-group shutdown, reserved shares, adaptive capacity and
  deduplication scope stay open with the shared spec. This replaces the earlier C#
  proposals of a single routing function and a `groupBy` shorthand.

### D-224 C# has one function shape per entry point and typed expected failures

**Status:** Accepted · **Source:** C# design review (2026-10-10)

**Decision.** Every controlled function in C# takes the input and a
`CancellationToken` and returns a `Task`. Each entry point accepts exactly one
shape:

| The function returns | Entry point | Each call returns |
| --- | --- | --- |
| `Task<TOut>` | `Create<TIn, TOut>` / `Wrap<TIn, TOut>` | `Result<TOut, LimitfulError>` |
| `Task` | `Create<TIn>` / `Wrap<TIn>` | `Result<Unit, LimitfulError>` |
| `Task<Result<TOut, TFailure>>` | `CreateFallible<TIn, TOut, TFailure>` / `WrapFallible` | `Result<TOut, ControlledError<TFailure>>` |
| `Task<UnitResult<TFailure>>` | `CreateFallible<TIn, TFailure>` / `WrapFallible` | `Result<Unit, ControlledError<TFailure>>` |

Other shapes (no token, `ValueTask`, synchronous) adapt in a one-line lambda.

`ControlledError<TFailure>` is a closed record with two cases:

- `Expected(TFailure)`: a failure the function returned.
- `Library(LimitfulError)`: Limitful's own outcomes, and thrown exceptions.

Its `Match` takes one function per case. Limitful ships its own `Unit`. The earlier
`ExpectedFailureError<TFailure> : LimitfulError` is removed.

**Consequences.**

- No call is ambiguous: `Task` and `ValueTask` overloads, and plain and
  Result-returning overloads, no longer compete, and no tie-breaking rule is relied
  on.
- A caller's expected failure keeps its static type instead of being erased to
  `LimitfulError`.
- Method groups still need explicit type arguments, because C# can't infer `TIn`
  from them. Lambdas with typed parameters infer them.
- Limiter events carry returned failures as `object`, because one limiter wraps
  functions with different failure types.

### D-225 C# options take required values as constructor parameters

**Status:** Accepted · **Source:** C# design review (2026-10-10)

**Decision.** C# options records take the values a utility cannot default as
constructor parameters, as in `new RateControllerOptions(concurrency: 10)`.
Everything else is an `init` property with a default. The exception is an options
type whose required values include a list or a delegate: GroupedRateController's
`Groups`
([D-221](#d-221-c-grouped-rate-control-mirrors-the-typescript-routing-shape)) and
DynamicGroupController's `GroupBy`, `ConfigureGroup`, `IdleTimeToLive` and
`MaxActiveGroups`, and its per-group `RateGroupOptions` / `ThroughputGroupOptions`
([D-231](#d-231-c-dynamicgroupcontroller-mirrors-the-typescript-surface)). Those set
every required value in the initializer, which reads better than a mix of
constructor arguments and initializer. `Create` checks them, and analyzer LIM004
reports a missing one at compile time. Their simple entry points still take the
required values as named arguments.
The public API never uses `required` members. Consumers need C# 9 or later; the compiler-support types `init`
needs on `netstandard2.0` are internal to the package. Callbacks return `Task`, so
existing async methods can be passed as method groups.

**Consequences.** Consuming `required` members needs C# 11. That would have locked
out most `netstandard2.0` consumers (.NET Framework projects, and Unity, which is
on C# 9), even though [D-210](#d-210-c-uses-timeprovider-for-time) keeps that target for them. A missing
required value is still a compile error on every supported version.

### D-226 C# caller cancellation never reaches running work

**Status:** Accepted, with open items · **Source:** C# design review (2026-10-10); applies [D-182](#d-182-queued-cancellation-wins-the-caller-outcome-without-stopping-running-work) to C#

**Decision.** A C# controlled call involves two tokens.

- **The caller's token, passed to `RunAsync` as `waitCancellationToken`.**
  Cancelling it removes a queued call
  (`CancelledError(Queued)`). Once the call is running, cancelling it returns
  `CancelledError(Running)` to the caller immediately. The work runs on and holds
  its slot, and its result is discarded.
- **The token the function receives**, owned by the controller. It is cancelled only
  when the call's execution timeout fires
  ([timeout stages](./subsystems/queue-and-admission.md#timeout-stages)) or when a
  shutdown stops waiting for running work ([D-227](#d-227-c-shutdown-waits-for-running-work-only-up-to-a-timeout)).

The caller's token is never passed into the function.

When the function throws `OperationCanceledException`:

- if the controller's token caused it, the outcome is `TimedOutError(Execution)` or
  `CancelledError(Shutdown)`;
- otherwise it is `TaskFailedError`.

**Consequences.** Cancelling a request cannot interrupt work that has started, as
D-182 requires. A user's own timeout exception is not misreported as a Limitful
cancellation.

**Open.** D-182 says cancellation wins the caller's eventual outcome, but not when
that outcome is delivered. C# delivers it immediately, matching AsyncAccumulator
([D-187](#d-187-accumulator-item-and-instance-signals-have-distinct-effects)). The other languages should confirm the same timing.

### D-227 C# shutdown waits for running work only up to a timeout

**Status:** Proposed · **Source:** C# design review (2026-10-10); extends [D-070](#d-070-shutdown-is-either-drain-or-cancel-pending)

**Decision.** In C#, neither drain nor cancel-pending shutdown cuts off running
work, but both stop waiting for it.

When the token passed to `StopAsync(mode, ct)` is cancelled, shutdown escalates:

1. Queued work is cancelled.
2. The token each running function received is cancelled.
3. `StopAsync` returns.
4. Callers still awaiting running work receive `CancelledError(Shutdown)`. Results
   that arrive later are discarded and appear only in events.

`DisposeAsync`, which has no token, does the same once the `ShutdownTimeout` option
expires. The default is 30 seconds, matching the .NET generic host;
`Timeout.InfiniteTimeSpan` waits without limit, as before. ParallelWorkers abandons
workers the same way (`WorkerStopReason.Abandoned`). `DisposeAsync` can be called
more than once, which answers D-070's open item for C#.

**Consequences.** A stuck call can no longer hang `await using` or host shutdown.
Work may still be running after disposal returns, so it must not rely on resources
the utility owned. With a finite timeout this changes PW-013 ("dispose returns only
after every worker has stopped"). The shared shutdown rule needs a cross-language
decision before the other bindings follow.

### D-228 C# ships Roslyn analyzers with the core package

**Status:** Accepted · **Source:** C# design review (2026-10-10)

**Decision.** The C# core package includes Roslyn analyzers in its NuGet
`analyzers` folder:

- LIM001 warns when a `Result` from a Limitful call is ignored.
- LIM002 warns when a controlled input or failure type is `string`, an array or a
  delegate.
- LIM003 warns when a function that returns a value is passed to a no-value entry
  point (`Create<TIn>` / `Wrap<TIn>`).
- LIM004 is an error when a required option that is set in an initializer is
  missing, such as `Groups` on grouped options or `GroupBy` on dynamic group options
  ([D-231](#d-231-c-dynamicgroupcontroller-mirrors-the-typescript-surface)).

**Consequences.** With results as the default, failures can no longer disappear
silently, and the "objects only" rule from D-211 is enforced where generic
constraints can't reach. The simple user's opt-in throw is `OrThrow()`.

### D-231 C# DynamicGroupController mirrors the TypeScript surface

**Status:** Proposed · **Source:** C# API design (2026-10-10); C# counterpart of the TypeScript `DynamicGroupController` surface, applying [D-229](#d-229-dynamic-keyed-grouping-is-named-dynamicgroupcontroller) and [D-230](#d-230-per-selects-each-dynamic-groups-controller-policy)

**Decision.** C# `DynamicGroupController` follows the TypeScript design in
[typescript/v1/dynamic-group-controller.md](./typescript/v1/dynamic-group-controller.md).
The only differences are the ones C# idiom forces.

- **Two roles.** `DynamicGroupController<TIn, TOut, TKey>` binds one function, and
  `DynamicGroupLimiter<TRouting, TKey>` wraps many. Each group's child is
  a private rate or throughput limiter created on first use.
- **Group keys** are constrained to `notnull, IEquatable<TKey>`, so a key that
  compares by reference, which would create a new group on every call, does not
  compile. TypeScript gets the same protection by restricting keys to strings.
- **Group configuration** is `ConfigureRateGroup` returning
  `new RateGroupOptions { Limit = ... }`, or `ConfigureThroughputGroup` returning
  `new ThroughputGroupOptions { Limit = ..., Per = ..., Strategy = ... }`. Exactly one
  is set, so the whole controller has one policy
  ([D-236](#d-236-a-dynamic-group-controller-has-one-explicit-policy)).
  - Every value, required or not, is an init property; neither type takes
    constructor arguments.
  - `Per` and the throughput-only options exist only on the throughput type, and
    `Strategy` is required.
  - Missing required values are reported by analyzer LIM004, and otherwise as
    `InvalidGroupConfigurationError` on the group's first call.
- **Required values.**
  - The simple `Create` takes `groupBy`, `configureGroup`, `idleTimeToLive` and
    `maxActiveGroups` as named arguments.
  - The options objects set them in the initializer, checked by `Create` and by
    analyzer LIM004.
  - An infinite `IdleTimeToLive` is rejected.
- **Typed errors:** `GroupSelectorFailedError`,
  `GroupConfigurationFailedError<TKey>`, `InvalidGroupConfigurationError<TKey>` and
  `DynamicGroupAtCapacityError<TKey>`.
- **Snapshots and events.**
  - Snapshots report concurrency exposure as a closed `Bounded`,
    `ActiveRateGroupSum` or `Unbounded` record.
  - `SnapshotFor(group)` is a single lookup; groups cannot be enumerated.
  - Events are `GroupCreated`, `GroupEvicted`, `GroupRefused`, plus the shared job
    events carrying `Group` and `Policy`.
- **Deduplication** uses `DeduplicateBy` on a controller and a typed
  `WithDeduplication<TIn>` view on a limiter.

**Consequences.** Both bindings express every DGC business case the same way.
Things only C# has: `Fallible` entry points, the per-call `JobOptions` overload
(open under D-220), `ShutdownTimeout`, and `TimeProvider` in place of a separate
clock and scheduler.

**Open.** The shared spec still has to decide:

- whether `GlobalConcurrency` is mandatory;
- when idle time starts counting;
- which group is evicted first, and whether eviction can happen early;
- synchronization scope per group;
- deduplication scope.

The C# page uses the same working drafts as TypeScript.

### D-232 C# synchronization mirrors the TypeScript provider model

**Status:** Proposed · **Source:** C# API design (2026-10-11); C# counterpart of [typescript/v1/synchronization-provider.md](./typescript/v1/synchronization-provider.md), applying [D-163](#d-163-synchronizationprovider-is-the-backend-neutral-public-contract), [D-150](#d-150-providers-declare-capabilities-and-insufficient-providers-fail-configuration) and [D-199](#d-199-losing-the-synchronization-backend-never-stops-the-application)

**Decision.** C# adopts the TypeScript synchronization model.

- **Two identities.** A provider is bound to one `SynchronizationScope` when it is
  created. A healthcheck is bound to one `MembershipDomain`, so a process heartbeats
  once while each provider keeps an independent budget. Controller options take
  only `Synchronization`; `SynchronizationScope` is removed from every C# options
  type.
- **Borrowed lifetimes.** Controllers borrow providers, and providers borrow the
  healthcheck. Disposal order is controllers, then providers, then the healthcheck.
- **Provider types.** `SynchronizationProvider` is an abstract class with a
  protected constructor taking an `ISynchronizationDriver`. It has no overridable
  public members, so the core owns health transitions, the call timeout, the
  local-share fallback, reconciliation, idempotent retries, events and snapshots.
  Backends derive named types such as `RedisSynchronization`. Loose providers
  derive from `InMemorySynchronization` and need only a healthcheck.
- **Capabilities** are a `[Flags]` enum that includes `AtomicMultiLimitClaim`. A
  mismatch throws `SynchronizationCapabilityException` from the controller's
  `Create`.
- **Denials carry a relative wait.** A denial returns `TimeSpan? RetryAfter`,
  measured on the backend's clock, instead of an absolute coordination instant.
- **Disposed providers.** A provider used after disposal returns
  `SynchronizationDisposedError`.
- **Controller snapshots** report `SynchronizationEnforcement?`.

**Consequences.** Controllers never see a backend type, and application code cannot
reach admission. The canonical pages still use "scope" for both identities; if this
is accepted, the shared spec needs the same split.

**Open.** The shared spec still has to decide:

- multi-scope atomic coordination;
- the exact diagnostics;
- the degraded defaults per utility;
- what a scope means for each `DynamicGroupController` group.

### D-233 C# Redis synchronization uses a script-only adapter

**Status:** Proposed · **Source:** C# API design (2026-10-11); applies [D-085](#d-085-redis-access-goes-through-a-user-supplied-adapter), [D-087](#d-087-cluster-compliance-requires-deliberate-selective-slotting-and-a-user-prefix) and [D-206](#d-206-redis-ships-redissynchronization-and-looseredissynchronization)

**Decision.** `RedisHealthcheck`, `RedisSynchronization` and
`LooseRedisSynchronization` each have one `Create` taking one options record struct,
with every option an init property. Domain and scope convert implicitly from
strings (`Scope = "stripe:outbound-calls"`).

Every Redis operation Limitful performs is one of its own Lua
scripts, so `IRedisAdapter` has one method, `EvaluateAsync(script, keys, args,
ct)`. Scripts read Redis server time with `TIME`, which requires Redis 5 or later.

Packages:

- `Limitful.Redis`: `RedisHealthcheck`, `RedisSynchronization`,
  `LooseRedisSynchronization` and the adapter interface. No Redis client.
- `Limitful.Redis.StackExchange`: an optional adapter for `IConnectionMultiplexer`.
- `Limitful.Redis.Testing`: `FakeRedis`, which runs the scripts in memory under a
  `FakeTimeProvider` and can be taken down, brought back or slowed.

Proposed defaults:

- key prefix `limitful` (braces rejected);
- 5-second heartbeat;
- 20-second staleness threshold, which must exceed twice the heartbeat;
- `Frozen` outage membership;
- `Environment.MachineName` plus a per-start incarnation GUID as the instance
  identity.

**Consequences.** This answers the open adapter-interface question, and keeps every
operation atomic and cluster-safe by construction. A non-StackExchange client needs
only a few lines.

**Open.** Implementation still has to design:

- which instances count for a scope, given that membership is per domain;
- how a dead peer's claims are cleaned when claim keys and the membership key sit
  in different cluster slots (claims as heartbeat-renewed leases is proposed);
- whether Redis Streams are used.

### D-234 C# hosting integration registers singletons and stops them with the host

**Status:** Proposed · **Source:** C# API design (2026-10-11)

**Decision.** The optional `Limitful.Extensions.Hosting` package registers every
Limitful resource with `Microsoft.Extensions.DependencyInjection` and ties it to the
.NET Generic Host. It builds on `Limitful.Extensions.DependencyInjection`, which
provides the same registrations without the host.

- **Lifetime.** Every resource is a singleton: one registration is one budget.
- **Single-function controllers** register as
  `Add*Controller<TService, TIn, TOut>(work, ...)` and are injected by their concrete
  generic type. `TService` is resolved from a new async scope for every call or
  worker run, so scoped services are safe.
- **Limiters** are unkeyed or keyed by name. Generic limiter types such as
  `GroupedRateLimiter<TRouting, TGroup>` need no key.
- **Options** can come from a `Func<IServiceProvider, TOptions>`. `ParallelWorkers`
  takes a `configure` function that returns `options with { ... }`.
- **Start and stop.** `ParallelWorkers` start with the host. One Limitful hosted
  service stops every registered resource when the host stops, using the host's
  stopping token and therefore `HostOptions.ShutdownTimeout`. It stops in dependency
  order: controllers and workers, then providers, then healthchecks, then adapters.
- **Health checks.** `AddLimitfulSynchronization()` reports `Degraded`, never
  `Unhealthy`, while a provider runs on a local share.

**Consequences.** Shutdown order no longer depends on registration order, and
draining fits inside the host's own timeout
([D-227](#d-227-c-shutdown-waits-for-running-work-only-up-to-a-timeout)).
Registering a Limitful resource as scoped or transient is not offered, because it
would create a new budget per scope.

### D-235 C# controller timeouts are flat options

**Status:** Accepted · **Source:** User decision (2026-10-11); expresses [D-035](#d-035-timeout-scopes-are-distinct-per-lifecycle-stage) in C#

**Decision.** C# controllers have no nested timeouts object. The three timeout
stages are set where they apply:

- `QueueWaitTimeout` and `ExecutionTimeout` are ordinary `TimeSpan?` options on the
  controller, and on each group's definition, where they override the controller's.
- The pre-admission timeout is a parameter of `Overflow.Wait(..., timeout:)` and
  `Overflow.WaitUnbounded(timeout:)`, because a call waits to enter the queue only
  in wait mode.

**Consequences.** `ControllerTimeouts` is removed. `TimedOutError` still reports the
stage: `PreAdmission`, `QueueWait` or `Execution`.

### D-236 A dynamic group controller has one explicit policy

**Status:** Proposed for C#; rejected for TypeScript by the promoted TypeScript-native design and ADR-0012 · **Source:** User direction (2026-10-11); proposes narrowing [D-230](#d-230-per-selects-each-dynamic-groups-controller-policy)

**Context.** Under D-230, one configuration function could return rate options for
some groups and throughput options for others. A reader could not tell the
controller's behavior without tracing every branch of that function.

**Decision.** Every group of a `DynamicGroupController` uses the same policy, chosen
explicitly when the controller is created:

- In C#, exactly one of `ConfigureRateGroup` (`Func<TKey, RateGroupOptions>`) or
  `ConfigureThroughputGroup` (`Func<TKey, ThroughputGroupOptions>`) is set. A
  function that mixes the two option types does not compile.
- Setting both or neither throws at `Create`, and analyzer LIM004 reports it at
  compile time.
- Per-group configuration still varies the numbers and settings: `Limit`, queue size,
  timeouts and so on.
- Within throughput options, `Per` remains the period.
- Snapshots report the controller's `Policy`, and events no longer carry a
  per-group policy.

**Consequences.** Workloads that need concurrency limits for some tenants and rates
for others use two dynamic group controllers. Aggregate exposure is decided per
controller: a computed sum for rate, and unbounded for throughput unless
`GlobalConcurrency` is set.

**TypeScript.** The TypeScript binding deliberately keeps the `configureGroup`
union: each key may resolve to rate or throughput configuration through nullable
`per`. This proposal remains open only for C# and does not change its current
specification until separately accepted there.

### D-165 ThroughputController spends time credits atomically at launch

**Status:** Accepted, clarified by [D-178](#d-178-throughputcontroller-ships-caller-selected-throughput-strategies) · **Source:** `throughput-controller.md`

**Decision.** `ThroughputController` is the time-based peer of
`RateController`. Cost is a positive immutable value evaluated once at
submission, defaults to `1`, and is spent exactly once at the atomic launch
commit. Completion, failure, and cancellation after commit do not refund it. A
cost that can never fit the configured maximum fails at submission rather than
waiting forever.

This record does not make fixed windows the default or decide whether weighted
cost affects pacing as well as quota. D-178 requires explicit selection among the
three shipped strategies.

**Consequences.** The utility limits when work may start, not how many started
jobs remain in flight. A concurrency ceiling requires explicit composition with
`RateController`. Every retry attempt re-enters admission and spends its own
credit.

### D-166 ThroughputController uses one bounded event-driven scheduler

**Status:** Accepted · **Source:** `throughput-controller.md`

**Decision.** Each `ThroughputController` owns one bounded queue and one
event-driven scheduling loop with at most one armed wake-up for the earliest
known eligibility. It has no busy polling, timer per item, sleep per item, or
worker per queued job. User functions, policies, and event handlers run outside
the scheduler lock.

The controller follows the shared drain and cancel-pending lifecycle. Drain
continues to honor pacing and quota; cancel-pending announces every queued
non-execution; already-started work may finish. Ordered disposal releases timers,
subscriptions, provider reservations, and membership. Details already marked
open in the owning documents—such as drain escalation and awaiting-insertion
shutdown races—remain open.

### D-167 AdaptiveCapacityPolicy proposes; controllers validate and clamp

**Status:** Accepted · **Source:** `adaptive-capacity-policy.md`; complements [D-140](#d-140-callers-classify-outcomes-the-library-never-infers-capacity-pressure-from-generic-failures) through [D-142](#d-142-adaptive-presets-are-opt-in-and-the-congestion-preset-comes-later)

**Decision.** `AdaptiveCapacityPolicy` is an opt-in, reusable, pure policy
boundary. It receives immutable normalized inputs and proposes an effective
capacity plus a bounded reason code. The owning controller—not the policy—validates
freshness and numeric validity, clamps the proposal to its documented envelope,
applies hysteresis/dwell/cooldown, and commits the state transition.

Policy evaluation is synchronous, side-effect free, outside scheduling locks, and
never performs remote measurement. A throwing policy, stale/invalid signal, or
shutdown ends any overclock and returns to a safe controller-defined target
without failing queued work. Adaptation never raises a hard ceiling, manufactures
quota, accumulates unused headroom, or becomes enabled by the mere presence of
metrics.

### D-168 Probe retains the latest successful value with freshness metadata

**Status:** Accepted · **Source:** `probe.md`

**Decision.** `Probe<T>` periodically invokes a user measurement function and
publishes an immutable snapshot containing the latest successful value, success
and attempt times, latest failure, freshness, and a monotonically increasing
successful generation. A failed refresh updates failure metadata but never clears
or replaces the last-known-good value. Before the first success, `current()`
returns the language-idiomatic absence type, never a fabricated fallback.

The default history capacity is one and every configured history is bounded.
Probe reports data and freshness; callers decide what stale, unavailable, or
unhealthy means.

### D-169 Probe refreshes serially and coalesces missed intervals

**Status:** Accepted · **Source:** `probe.md`

**Decision.** A probe starts its first refresh immediately. At most one
measurement invocation is active for that probe. Later intervals begin after the
preceding refresh completes; a tick due during an active refresh is coalesced into
one subsequent refresh rather than overlapping or accumulating timers. The
measurement runs outside probe state synchronization, and publishing success or
failure is one atomic snapshot transition.

Refresh uses an injectable monotonic clock/scheduler and cooperative
cancellation/timeout; the default refresh timeout equals the interval.

### D-170 ParallelWorkers makes startup sampling configurable

**Status:** Accepted · **Source:** User decision

**Decision.** When a `ParallelWorkers` instance has a sampling function, it
evaluates that function immediately when the pool first starts by default, before
the first recurring sampling interval. Callers may configure deferred startup
sampling, which waits one full sampling interval before the initial evaluation.
The recurring schedule begins from the initial evaluation in either mode.

**Consequences.** The default lets the pool move toward the current desired count
without an avoidable startup delay; deferred startup supports callers that need a
full observation interval first. Neither mode starts workers before first use,
and normal clamping and the scaling-delta limit still apply to the initial sample.

### D-171 ParallelWorkers skips sampling during worker-count transitions

**Status:** Accepted · **Source:** User decision

**Decision.** While a `ParallelWorkers` scale-up or graceful scale-down is still
transitioning the worker count, scheduled sampling ticks are skipped. They are
neither evaluated concurrently nor retained for a later catch-up run. Once the
transition settles, the next regular sampling tick may evaluate the sampler.

**Consequences.** A resize is a stable decision boundary: no new target is based
on an in-between worker count. This avoids overlapping scale decisions while
preserving the configured sampling cadence and bounded work.

### D-172 ParallelWorkers defaults to one minimum worker

**Status:** Accepted · **Source:** User decision

**Decision.** `ParallelWorkers` defaults `minWorkers` to `1`. A pool without an
explicit minimum therefore never scales itself to zero workers.

**Consequences.** The simple path remains ready to process work without a
scale-from-zero transition. Callers may still configure a different explicit
minimum when their workload needs it.

### D-173 ParallelWorkers requires an explicit maximum worker count

**Status:** Accepted · **Source:** User decision

**Decision.** `ParallelWorkers` requires a finite, positive `maxWorkers` value
at construction. It does not infer a standalone maximum from processor count or
any other environment characteristic.

**Consequences.** Every pool has a caller-owned, visible resource bound. Owning
utilities may supply their own ceiling, but configuration still fails before work
is accepted when no finite maximum is available.

### D-174 ParallelWorkers defaults sampling to one second

**Status:** Accepted · **Source:** User decision

**Decision.** When `ParallelWorkers` has a sampling function and no explicit
sampling interval, it samples every one second. The interval remains configurable.

**Consequences.** Dynamic pools have a predictable responsive default without
requiring timing configuration. The injected clock and scheduler keep this timing
deterministic in tests.

### D-175 ParallelWorkers defaults replacement backoff to one second

**Status:** Superseded by [D-176](#d-176-parallelworkers-does-not-model-worker-loop-failure) · **Source:** User decision

**Decision.** The default backoff between `Replace` policy worker replacements is
one second. Callers may configure a different backoff.

**Consequences.** A repeatedly failing worker function cannot cause an unbounded
rapid create/destroy cycle. Replacement remains subject to the scaling delta and
always creates a fresh worker.

### D-176 ParallelWorkers does not model worker-loop failure

**Status:** Accepted · **Source:** User decision; supersedes [D-130](#d-130-worker-failure-behavior-is-an-explicit-enumerated-supervision-policy) and [D-175](#d-175-parallelworkers-defaults-replacement-backoff-to-one-second)

**Decision.** A Parallel Workers worker is a long-lived protected loop. It catches
each work-item failure, emits the ordinary error event, and continues. Worker-loop
failure is not modeled as a public behavior, so the utility exposes no supervision
policy, worker replacement, replacement backoff, or automatic escalation path.

**Consequences.** A failed work item is isolated without changing worker capacity.
The former worker-supervision and replacement test cases are retired. A defect that
escapes the internal loop is an implementation defect, not a caller-configurable
runtime policy.

### D-177 ProbeFactory shares due-time scheduling across probes

**Status:** Accepted · **Source:** User decision

**Decision.** `Probe<T>` may receive a scheduler that decides when its refresh
may begin. Standalone probes use a private scheduler. `ProbeFactory` creates a
managed collection of probes using one shared, next-due-time scheduler; it does
not use an LCM/GCD timing grid. Each probe retains its independent measurement,
snapshot, freshness, and single-active-refresh guarantee.

`ProbeFactory.maxConcurrentRefreshes` is unlimited by default. Callers may set a
finite positive cap to limit simultaneous refreshes across the factory. A due
probe delayed by that cap coalesces missed intervals into one later refresh.

**Consequences.** Many explicitly managed probes share timer and execution
infrastructure without changing standalone `Probe<T>` behavior. The factory owns
timing; `ParallelWorkers` may provide bounded execution for due refreshes but
does not own their clock. A generic scheduler utility remains deferred until a
second consumer requires the same contract.

## Consolidated library contracts

### D-178 ThroughputController ships caller-selected throughput strategies

**Status:** Accepted, with one open item · **Source:** Consolidated Q&A A1–A2

**Decision.** `RateController` remains exclusively concurrency-based.
`ThroughputController` is its time-throughput peer and requires the caller to
select one of the library's shipped strategies: fixed window, sliding window, or
token bucket. No strategy is designated as the default here, and this record does
not invent the algorithms behind those strategies.

**Open.** Whether callers may provide a custom throughput strategy.

### D-179 Wait mode has a configurable bounded waiting room

**Status:** Accepted · **Source:** Consolidated Q&A A3, A8; supersedes
[D-031](#d-031-await-insertion-is-the-only-waiting-mode-and-it-is-advanced) and
[D-032](#d-032-admission-waiters-are-uncapped-and-the-callers-responsibility)

**Decision.** Both `RateController` and `ThroughputController` support `Reject`
and `Wait`. Wait mode has a caller-configured capacity for callers waiting
outside the bounded queue. When both the queue and waiting room are full, the
preferred default is rejection. A caller may explicitly choose unbounded waiting,
but that deliberately gives up the memory guarantee and must carry a clear
warning.

### D-180 Accumulators accept an optional controller

**Status:** Accepted · **Source:** Consolidated Q&A A4; supersedes
[D-041](#d-041-asyncaccumulator-does-not-integrate-with-ratecontroller)

**Decision.** `AsyncAccumulator` accepts an optional controller through its
configuration. The caller may inject a `RateController`, a
`ThroughputController`, or an equivalent shared-contract controller to govern
batch-function invocations. With no controller it remains standalone. External
utility chaining remains caller-owned, nice to have, and not a current focus.

### D-181 Batch correlation mismatches fail the whole batch by default

**Status:** Accepted · **Source:** Consolidated Q&A A5–A6; supersedes
[D-043](#d-043-fewer-outcomes-than-inputs-fails-only-the-unmatched-inputs) and
[D-044](#d-044-surplus-positional-outcomes-are-a-contract-error)

**Decision.** Positional and keyed correlation remain supported. By default, a
wrong positional result count or missing keyed result is a batch contract
violation and fails the whole batch. Positional mode alone offers an explicit
lenient option: map the returned prefix to the first inputs and fail the
remainder. No keyed leniency is defined.

### D-182 Queued cancellation wins the caller outcome without stopping running work

**Status:** Accepted · **Source:** Consolidated Q&A A7

**Decision.** A caller cancellation signal removes work while it is queued. Once
physical execution has started, the library does not stop that work: it runs to
completion. If cancellation arrives while it is running, cancellation wins the
caller's eventual terminal outcome and the eventual work value or failure is
discarded. This does not change unrelated execution-timeout semantics.

### D-243 A caller's deadline bounds running work where the language keeps it separate from cancellation

**Status:** Accepted for Go · **Source:** Owner decision on [GO-007](./go/v1/decisions.md#go-007-whose-context-runs-the-work) (2026-12-22); clarifies [D-182](#d-182-queued-cancellation-wins-the-caller-outcome-without-stopping-running-work)

**Context.** D-182 says caller cancellation never stops running work. In most
bindings a caller's timeout is itself a cancellation signal: a C# token, an
`AbortSignal`, Python task cancellation, a dropped Rust future. D-182 covers
those. Go's `context.Context` carries a deadline separately from cancellation.
Dropping both left running work unbounded unless every caller set an execution
timeout, and Go code expects work to respect a request's deadline.

**Decision.** D-182 governs cancellation, not deadlines. In a binding whose caller
signal carries a deadline separately from cancellation (today only Go), running
work keeps the caller's deadline: its context expires at the earlier of that
deadline and the execution timeout. Caller cancellation still never reaches
running work. When the caller's deadline passes during execution, the caller's
outcome is cancelled at the executing stage, caused by the deadline, as D-182
already prescribes, and the work's value is discarded. An execution timeout that
fires first is still a timeout.

**Consequences.** Go work stops cooperatively at the request deadline; other
bindings are unchanged. Matrix case QA-024.

**Open.** Whether Go should also forward the caller's cancellation, which is the
usual Go convention. That needs D-182 itself to change.

### D-183 Invalid, missing, failed, or timed-out samples hold worker count

**Status:** Accepted · **Source:** Consolidated Q&A A10

**Decision.** A `ParallelWorkers` sample that is absent, invalid, throws, or
times out causes no scaling action; the current worker count holds until a later
valid sample. A thrown sampler emits an error event. The sampler timeout defaults
to the sampling interval, and sampling never overlaps.

### D-184 Optional queued-job deduplication rejects duplicates

**Status:** Accepted · **Source:** Consolidated Q&A A12

**Decision.** Controllers may enable queued-job deduplication and supply a
hash/key function. A duplicate queued submission is rejected as `AlreadyQueued`
and never attaches to the original submission's result. The correlation ID
remains a separate concept. This record does not define in-flight
deduplication. [D-244](#d-244-optional-call-coalescing-shares-one-job-among-concurrent-identical-calls)
adds coalescing, the attaching alternative, as a separate opt-in.

### D-244 Optional call coalescing shares one job among concurrent identical calls

**Status:** Accepted, with one open item · **Source:** Owner decision (2026-12-22) during the Rust review that adopted Asyncband ([RS-021](./rust/v1/decisions.md#rs-021-how-does-rust-expose-call-coalescing))

**Context.** Deduplication ([D-184](#d-184-optional-queued-job-deduplication-rejects-duplicates))
rejects a duplicate while the original is queued, and nothing is specified for
duplicates of running work. A common load pattern needs the opposite: a burst
of identical reads (one tenant's settings, one product page, one token
refresh) should cost one call, not a queue full of identical jobs. Without it,
each caller occupies a queue entry and a slot to fetch the same answer.

**Decision.** A wrapper may enable **call coalescing** with a caller-supplied
key function. While a coalesced job with key `K` is queued or running, a new
call with `K` does not submit a job: it attaches to the existing one.

- One shared job means one queue entry, one slot, one execution, and one set
  of job events. Each attachment is announced once (`CallCoalesced`, carrying
  the shared job's id).
- Every attached caller receives the same terminal outcome: the value, the
  task failure, or the library outcome (a queue-wait timeout, a shutdown). A
  failure is shared rather than retried by each caller, so an outage does not
  multiply calls.
- Outcomes are not cached. Once the shared job's outcome is delivered, the
  next call with `K` starts a new job.
- A caller's cancellation detaches that caller only, with the cancelled
  outcome for the stage the job is in. The shared job is cancelled only when
  every attached caller has cancelled, and then follows
  [D-182](#d-182-queued-cancellation-wins-the-caller-outcome-without-stopping-running-work):
  queued work is removed, running work completes and its result is discarded.
- Deduplication and coalescing are two answers to one question. A wrapper has
  at most one: enabling both is a configuration error, or unrepresentable
  where the language can express it.
- Until the open item below is decided, a coalesced call accepts only a
  cancellation signal. A `priority`, `deadline`, `cost`, or `id` on a
  coalesced call is rejected at submission as `InvalidJobOptions`, never
  silently ignored ([D-116](#d-116-weighted-concurrency-cost-for-ratecontroller-is-deferred)'s
  rule).

**Open item.** How an attached caller's `priority`, `deadline`, and `cost`
apply to a job it did not create.
[D-252](#d-252-a-caller-joining-a-shared-job-keeps-its-own-start-deadline-id-and-cancellation)
settles `deadline` and `id`; `priority` and `cost` stay rejected.

**Consequences.** Coalescing suits idempotent reads. A coalesced value is
handed to several callers, so bindings require it to be shareable: Rust
requires `T: Clone` and shares a task failure through `Arc` (RS-021).

### D-185 Expected outcomes use semantic library errors and Result values

**Status:** Accepted; TypeScript carrier selected by [D-239](#d-239-typescript-results-and-promises-expose-orthrow) · **Source:** Consolidated Q&A A14

**Decision.** Every binding exposes the same semantic library-error categories
with an idiomatic surface. Operations return a `Result` or value-or-error form by
default; throwing or unwrapping is explicit opt-in behavior. A user-function
failure is wrapped in a known task-failed library error whose cause remains
accessible. TypeScript core uses `LimitfulResult`. The neverthrow integration is
available only through an optional adapter and is not a core dependency.

### D-186 Grouped global ceiling is optional with global FCFS contention

**Status:** Accepted · **Source:** Consolidated Q&A A15; supersedes
[D-062](#d-062-per-group-limits-plus-a-shared-global-ceiling) and
[D-063](#d-063-fair-rotation-by-default-caller-priorities-advanced)

**Decision.** `GroupedRateController` always enforces per-group concurrency
limits. Its global ceiling is optional and off by default. When enabled and
groups contend for the remaining global slots, the globally longest-waiting
eligible jobs receive them first, regardless of group.

### D-187 Accumulator item and instance signals have distinct effects

**Status:** Accepted · **Source:** Consolidated Q&A A16–A17; supersedes only the
accumulator-specific portions of [D-035](#d-035-timeout-scopes-are-distinct-per-lifecycle-stage)
and [D-070](#d-070-shutdown-is-either-drain-or-cancel-pending)

**Decision.** For accumulators, a queued item timeout or cancellation removes and
fails that item. After the item joins a running batch, its own signal completes
its caller immediately and discards the later value, but never cancels the
batch. A batch timeout completes every still-pending affected caller with
timeout, does not stop the batch function, and holds the batch slot until the
function returns.
Instance-wide cancellation cancels queued items and running batches and is the
same operation as cancel-dispose. Disposal waits for required compensation.
`WeightedAsyncAccumulator` inherits these rules where applicable.

### D-188 Accumulator compensation runs once per affected batch

**Status:** Accepted · **Source:** Consolidated Q&A A18

**Decision.** An accumulator may receive a compensation function. It runs once
per batch for affected items after batch success, batch error, batch timeout, or
instance cancellation. It receives those items plus the available results,
error, or timeout marker, and must be safe when no work actually happened.
Compensation failure is event-only, has no implicit retry, and never changes
callers' already-settled outcomes. Disposal waits for pending compensation.

## Documentation site

### D-189 The site contract and homepage are canonicalized in one spec

**Status:** Accepted · **Source:** Consolidated Q&A B1, B3, B13; supersedes
[D-109](#d-109-a-docs-site-with-per-utility-examples-and-a-playground-is-a-deliverable)

**Decision.** [`docs/site/SPEC.md`](./site/SPEC.md) is the canonical site
contract. The site is beautiful, convincing, extremely fast and responsive,
installable, model-friendly, GEO-oriented, and example/playground driven. The
language-agnostic homepage presents the pitch, a visual—not real-library—load
simulation, then benchmarks. Simulation controls are flood size, concurrency,
and naive versus Limitful.

### D-190 Language site trees own URLs and front pages

**Status:** Accepted · **Source:** Consolidated Q&A B2, B18–B19

**Decision.** A global five-language selector switches the entire site and keeps
the equivalent page selected. Language belongs in the URL, including the
JavaScript/TypeScript `/js/` tree. Bare `/` is language-agnostic. Each language
tree has its own getting-started front page, package versions, and changelog.

### D-191 Benchmarks compare the five exact naive baselines

**Status:** Accepted · **Source:** Consolidated Q&A B4

**Decision.** Per-language before/after benchmarks compare Limitful with
`Promise.all`, `Task.WhenAll`, `join_all`, one goroutine per job with a
`WaitGroup`, and `asyncio.gather`, respectively. They report thread count, CPU,
and memory, and their reproducible code lives in the project. No environment,
dataset, budget, path, or result value is chosen by this record.

### D-192 Markdown is exact page source and supports models and GEO

**Status:** Accepted · **Source:** Consolidated Q&A B5, B7

**Decision.** Every page has five separate language-specific Markdown sources.
Markdown generates the page and is its exact source of truth; each page has a
`.md` variant. Root `llms.txt` maps the docs. There is no `llms-full.txt` and no
docs MCP. Every page begins with a standalone definition and schema.org data;
question pages answer first, then show Limitful. Competitor comparison pages are
excluded.

### D-193 PWA, offline content, and client-side search are one contract

**Status:** Accepted · **Source:** Consolidated Q&A B6, B11

**Decision.** The site is installable. After first visit, the homepage and all
five language trees work offline. Cmd+K/Ctrl+K search is available everywhere,
searches all five languages entirely in the browser, ships and caches its index,
and opens results offline. Cache-first instant repeat visits are not included,
and there is no "new version available" prompt. No particular cache/update
algorithm is specified.

### D-194 Every applicable page has a playground; iframe viability is open

**Status:** Accepted, with one open item · **Source:** Consolidated Q&A B8

**Decision.** Every applicable page offers one ready-made playground for exactly
that utility and language, preferably embedded. If embedding is unavailable,
TypeScript may use StackBlitz/CodeSandbox, C# .NET Fiddle, Python an in-browser
runtime, and Rust or Go outbound links.

**Open.** Whether a Replit iframe can embed an editable external project.

### D-195 Packages and the behavior spec version independently

**Status:** Accepted, with implementation mechanics unspecified · **Source:**
Consolidated Q&A B9, B18

**Decision.** Old docs remain available. Each language package and its docs have
independent versions and changelogs. The behavior spec has its own version, and a
compatibility table maps package versions to spec versions. A package bugfix
releases only that package; a behavior change advances the spec and bindings
catch up independently. SemVer policy, URL grammar, initial versions, and table
maintenance mechanics are not chosen.

### D-196 API reference is handwritten and future CI detects drift both ways

**Status:** Accepted · **Source:** Consolidated Q&A B12

**Decision.** API references are handwritten Markdown. Future per-language CI
compares every exported class or equivalent type, method/function, and option
against that reference in both directions and fails on either undocumented code
or documentation for a missing export. No extraction tool is selected.

### D-197 The site is dark, private, English-only, and accessible

**Status:** Accepted · **Source:** Consolidated Q&A B10, B14–B16

**Decision.** The site uses a dark-only, glowing Linear/Raycast product-marketing
direction. It is fully static, English-only, and has no analytics, tracking,
cookies, or light theme. It meets WCAG 2.2 AA for contrast and keyboard use and
respects reduced motion. Fonts, colors, tokens, and breakpoints remain
unspecified.

### D-198 The static site shares the monorepo; framework and hosting remain undecided

**Status:** Accepted, with implementation choices undecided · **Source:**
Consolidated Q&A B17

**Decision.** Site source, Markdown, reproducible benchmark code, and the future
five packages live in one monorepo so code and docs can change in one pull
request. The site is fully static and can use any static host. Framework and
hosting provider are intentionally undecided.

## Superseded and rejected

Preserved deliberately. These are the readings and alternatives that were
considered and closed; the reasoning is what prevents them being re-proposed.

### S-001 Retry-count semantics

**Status:** Superseded by [D-010](#d-010-the-retry-budget-is-named-attempts-and-includes-the-initial-execution)

Naming the budget `Retries`, or describing it as a count of retries *after* the
initial call, so that `3` would mean four executions. Rejected as ambiguous. The
public field is `Attempts` and includes the initial execution.

### S-002 100 ms as the default retry delay

**Status:** Superseded by [D-011](#d-011-retrydecorator-retries-every-ordinary-failure-by-default)

The 100 ms figure in the round-3 Q&A reads like a chosen default. It is explicitly
**an ease-of-configuration example, not a default**: the requirement is that a
simple fixed delay be settable without defining a predicate. The actual default
delay, backoff curve, and jitter remain undecided.

### S-003 A standalone parallel-groupers knob

**Status:** Superseded by [D-046](#d-046-batching-runs-on-parallelworkers-with-no-fixed-cadence)

`CLAUDE.md` originally listed "the amount of parallel groupers (maybe not for all
programming languages)" as its own AsyncAccumulator option. It is now expressed as
the `ParallelWorkers` batching-worker count, so scaling, drain, and events are
inherited rather than duplicated. The per-language caveat survives as a
[technical-test](./testing.md#technical-tests) concern: achievable parallelism
differs, semantics do not.

### S-004 RateController as a time-window rate limiter

**Status:** Rejected by [D-001](#d-001-ratecontroller-limits-by-concurrency-not-by-time-window)

The name invites a fixed window, sliding window, token bucket, or per-second cap.
None of those is what `RateController` does. A separate per-second limiter is
under consideration as a *different* utility and remains
[unresolved](#unresolved-items).

### S-005 Fully independent groups summing to total concurrency

**Status:** Superseded by [D-186](#d-186-grouped-global-ceiling-is-optional-with-global-fcfs-contention)

Letting each group have its own limit with no shared ceiling, so total concurrency
could reach the sum of group limits. This was rejected while the global ceiling
was mandatory. D-186 later made that ceiling optional and off by default.

### S-006 A shared Rust core with thin bindings

**Status:** Rejected by [D-100](#d-100-native-reimplementation-per-language-no-shared-core)

Write the tricky logic once in Rust and bind it everywhere. Rejected on FFI
marshalling cost per operation, the pain of passing user functions across the
boundary, and the loss of nativeness. The correctness benefit is recovered through
the shared business test spec instead.

### S-007 Unbounded queues and drop-oldest overflow

**Status:** Rejected by [D-003](#d-003-queues-are-always-bounded) and [INV-1](./architecture.md#invariants)

Unbounded growth is a memory failure at scale. Dropping the oldest item is silent
data loss. Neither is available in any utility, in any configuration.

### S-008 Failing closed during a Redis outage

**Status:** Rejected for every provider and coordinated utility by [D-199](#d-199-losing-the-synchronization-backend-never-stops-the-application); originally rejected for Redis by [D-083](#d-083-a-redis-outage-fails-open-to-local-continuation)

Stop admitting work during a Redis outage to preserve the global ceiling exactly.
Rejected: Redis must never be a dependency whose outage disables the application.
Bounded overshoot is the accepted price. D-199 extends this to every
synchronization provider and every coordinated utility.

### S-009 Minimum job spacing is not a goal

**Status:** Superseded by [D-001](#d-001-ratecontroller-limits-by-concurrency-not-by-time-window) and `ThroughputController`

The original scope said Limitful implements a subset of Bottleneck in which
"minimum job spacing is not a goal". That remains true **of `RateController`**,
which is still purely a concurrency limiter. It is no longer true of the library:
[`ThroughputController`](./utilities/throughput-controller.md) offers optional
`minimumStartSpacing` and smooth pacing as an explicit traffic-shaping choice. The
capability moved to a separate utility rather than being abandoned.

### S-010 A per-second limiter is merely under consideration

**Status:** Superseded — now built as `ThroughputController`

Earlier rounds listed "a separate per-second rate limiter" as an open item that
was explicitly *not* `RateController`. That question is resolved: the utility
exists as [`ThroughputController`](./utilities/throughput-controller.md), a peer of
`RateController` under the shared controller contract
([D-110](#d-110-a-shared-controller-contract-owns-submission-job-options-and-admission-queries)),
with its own pacing, quota, cost, and adaptive-policy design. The two remain
deliberately separate utilities: one bounds work in flight, the other bounds when
work may start.

## Unresolved items

Every open question in one place. Each is owned by a document that will record the
answer. **A blocked test case must never be implemented by guessing**
([testing.md § Cross-language parity](./testing.md#cross-language-parity-process)).

| Area | Question | Owner | Origin |
| --- | --- | --- | --- |
| ~~Rate limiting~~ | ~~Whether a separate per-second rate limiter utility is built~~ **Resolved: `ThroughputController`** | [S-010](#s-010-a-per-second-limiter-is-merely-under-consideration) | `CLAUDE.md` |
| Throughput strategies | Whether callers may supply a custom strategy in addition to fixed window, sliding window, and token bucket | [throughput-controller.md](./utilities/throughput-controller.md#throughput-strategies) | Consolidated Q&A A2 |
| ~~Rate limiting~~ | ~~Default `maxQueued`, and default execution timeout~~ **Resolved: 1024, no execution timeout, and a dynamic group's child must set its own** | [queue-and-admission.md](./subsystems/queue-and-admission.md#defaults) | [D-240](#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child), [D-246](#d-246-a-dynamic-groups-child-states-its-own-queue-bound) |
| Retries | API shape and naming of the awaited and deferred paths | [retry-decorator.md](./utilities/retry-decorator.md#open-items) | Q&A Q4 |
| Retries | Delayed-retry versus terminal dead-letter semantics | [retry-decorator.md](./utilities/retry-decorator.md#open-items) | Q&A Q4 |
| Retries | Re-admission behavior when a retry hits a full bounded queue | [retry-decorator.md](./utilities/retry-decorator.md#open-items) | Q&A Q5 |
| Retries | Default `Attempts`, default delay, backoff curve, and jitter | [retry-decorator.md](./utilities/retry-decorator.md#open-items) | Q&A Q7 |
| Retries | The cross-language definition of an "ordinary failure" | [retry-decorator.md](./utilities/retry-decorator.md#open-items) | Q&A Q7 |
| Retries | Default priority mode, and arbitration and starvation guarantees for all three | [retry-decorator.md](./utilities/retry-decorator.md#open-items) | Q&A Q5 |
| Retries | Whether the deferred path's delayed queue is bounded, and its overflow policy | [retry-decorator.md](./utilities/retry-decorator.md#open-items) | Consolidation |
| Batch outcomes | Keyed-correlation handling for duplicate and unknown returned keys | [async-accumulator.md](./utilities/async-accumulator.md#open-items) | Consolidation |
| Batch outcomes | The exact C# surface | [async-accumulator.md](./utilities/async-accumulator.md#open-items) | Q&A Q10 |
| Timeouts | Atomic race rules when timeout or cancellation and the execution claim or admission become ready together | [queue-and-admission.md](./subsystems/queue-and-admission.md#open-items) | Q&A Q14, Q23 |
| Batching workers | Ownership of the first-item accumulation window when several workers are idle | [async-accumulator.md](./utilities/async-accumulator.md#open-items) | Q&A Q19 |
| Batching workers | Latency semantics of polling implementations | [async-accumulator.md](./utilities/async-accumulator.md#open-items) | Q&A Q19 |
| Queue policy | Which non-controller utilities expose the controller-style bounded wait mode | [queue-and-admission.md](./subsystems/queue-and-admission.md#open-items) | Consolidated Q&A A3, A8 |
| Weighted batching | Whether strict or flexible is the default over-max policy | [weighted-async-accumulator.md](./utilities/weighted-async-accumulator.md#open-items) | Consolidation |
| Weighted batching | Whether size and weight bounds may be combined, and precedence | [weighted-async-accumulator.md](./utilities/weighted-async-accumulator.md#open-items) | Consolidation |
| Weighted batching | Zero, negative, and throwing weight results | [weighted-async-accumulator.md](./utilities/weighted-async-accumulator.md#open-items) | Consolidation |
| Grouping | Public API shape | [grouped-rate-controller.md](./utilities/grouped-rate-controller.md#open-items) | Q&A Q24 |
| Grouping | Predicate evaluation order and multi-match behavior | [grouped-rate-controller.md](./utilities/grouped-rate-controller.md#open-items) | Consolidation |
| Grouping | Whether `GroupedRateController` is one shared admission layer or per-group controllers plus an arbitrator | [grouped-rate-controller.md](./utilities/grouped-rate-controller.md#open-items) | Consolidation |
| Naming | `GroupedRateController` versus the earlier `GrouppedRateController` spelling | [grouped-rate-controller.md](./utilities/grouped-rate-controller.md#open-items) | Consolidation |
| Shutdown | Disposition of callers already awaiting insertion when shutdown begins | [queue-and-admission.md](./subsystems/queue-and-admission.md#open-items) | Q&A Q3 |
| Shutdown | Whether disposal is idempotent | [architecture.md](./architecture.md#open-items) | Consolidation |
| Redis | The non-frozen membership policy and which policy is the default | [redis-synchronization.md](./subsystems/redis-synchronization.md#open-items) | Q&A Q1 |
| ~~Redis~~ | ~~Whether the membership set and last-seen key co-locate under one hash tag~~ **Resolved: one sorted set by [D-201](#d-201-redis-membership-and-heartbeats-live-in-one-sorted-set)** | [redis-synchronization.md](./subsystems/redis-synchronization.md#open-items) | `CLAUDE.md` |
| Redis | Whether Redis Streams are used, and for what | [redis-synchronization.md](./subsystems/redis-synchronization.md#open-items) | [D-201](#d-201-redis-membership-and-heartbeats-live-in-one-sorted-set) |
| ~~Redis~~ | ~~How an evicted peer's claims and leases in other keys are removed, and how those keys are slotted~~ **Out of scope until implementation** | [redis-synchronization.md](./subsystems/redis-synchronization.md#open-items) | [D-206](#d-206-redis-ships-redissynchronization-and-looseredissynchronization) |
| Redis | Division of `N` across processes, including integer remainders | [redis-synchronization.md](./subsystems/redis-synchronization.md#open-items) | Consolidation |
| Redis | The exact adapter interface for multi-key and scripted operations | [redis-synchronization.md](./subsystems/redis-synchronization.md#open-items) | Consolidation |
| Redis | Default key prefix, heartbeat interval, and staleness threshold | [redis-synchronization.md](./subsystems/redis-synchronization.md#open-items) | Consolidation |
| ~~Redis~~ | ~~Whether coordination is per-utility or process-wide~~ **Resolved: explicitly enabled per compatible utility by [D-163](#d-163-synchronizationprovider-is-the-backend-neutral-public-contract), never process-wide or implicit** | [redis-synchronization.md](./subsystems/redis-synchronization.md#open-items) | Consolidation |
| Observability | Event payload shapes, delivery synchronicity, ordering guarantees | [observability.md](./subsystems/observability.md#open-items) | Consolidation |
| Observability | OTel metric and span naming conventions | [observability.md](./subsystems/observability.md#open-items) | Consolidation |
| Project | Which binding lands first, and per-language test tooling | [testing.md](./testing.md#open-items) | Consolidation |
| Docs site | Framework and static hosting provider | [site/SPEC.md](./site/SPEC.md#issues-to-resolve) | Consolidated Q&A B17 |
| Docs site | Whether a Replit iframe is viable | [site/SPEC.md](./site/SPEC.md#issues-to-resolve) | Consolidated Q&A B8 |
| Docs site | Package/spec version mechanics, all-language offline size/update behavior, and `.md` serving mechanism | [site/SPEC.md](./site/SPEC.md#issues-to-resolve) | Consolidated Q&A B5, B6, B9 |
| Controller contract | Whether `RetryDecorator`'s three priority modes collapse into `JobOptions.priority`, and where probabilistic prioritization then lives | [controller-contract.md](./subsystems/controller-contract.md#open-items) | Round 4 |
| Controller contract | The bounded-starvation rule that would unblock weighted concurrency cost | [controller-contract.md](./subsystems/controller-contract.md#open-items) | Round 4 |
| Controller contract | Priority band count, and whether aging or weighted-fair is the advanced default | [controller-contract.md](./subsystems/controller-contract.md#open-items) | Round 4 |
| Controller contract | Whether `estimatedStartAt` accepts a caller-supplied duration estimator | [controller-contract.md](./subsystems/controller-contract.md#open-items) | Round 4 |
| Controller contract | Whether the shared contract is a language interface or only a documented shape in Go and Rust | [controller-contract.md](./subsystems/controller-contract.md#open-items) | Round 4 |
| Dynamic group controller | Whether `globalCeiling` is mandatory rather than recommended | [dynamic-group-controller-draft.md](./utilities/dynamic-group-controller-draft.md#open-items) | Round 4 |
| Dynamic group controller | Whether idle TTL runs from last submission or from the moment the controller became empty | [dynamic-group-controller-draft.md](./utilities/dynamic-group-controller-draft.md#open-items) | Round 4 |
| Dynamic group controller | Eviction selection among several evictable groups, and whether eviction may be preemptive | [dynamic-group-controller-draft.md](./utilities/dynamic-group-controller-draft.md#open-items) | Round 4 |
| Dynamic group controller | Whether per-group cross-instance scopes are affordable at 10,000 groups | [dynamic-group-controller-draft.md](./utilities/dynamic-group-controller-draft.md#open-items) | Round 4 |
| Adaptive | Whether `RetryDecorator` and the adaptive policy share one outcome-classification type | [adaptive-capacity-policy.md](./utilities/adaptive-capacity-policy.md#open-items) | Round 4 |
| Adaptive | The congestion preset's algorithm and latency-signal source | [adaptive-capacity-policy.md](./utilities/adaptive-capacity-policy.md#open-items) | Round 4 |
| Adaptive | Whether the 80/20 safety-pressure guidance is a default or only documentation | [adaptive-capacity-policy.md](./utilities/adaptive-capacity-policy.md#open-items) | Round 4 |
| Grouped | Reserved-share allocation, pending the normalization algorithm | [grouped-rate-controller.md](./utilities/grouped-rate-controller.md#open-items) | Round 4 |
| ~~Synchronization outage~~ | ~~Whether the user-supplied default limit for an instance that starts during an outage is required, and what applies without one~~ **Resolved: optional on the provider; falls back to the utility's normal configured limit** | [synchronization-provider.md](./utilities/synchronization-provider.md#failure-and-degraded-mode) | [D-199](#d-199-losing-the-synchronization-backend-never-stops-the-application) |
| ~~Synchronization~~ | ~~What an accurate synchronizer does when the per-item backend call is slow but the backend is not down~~ **Resolved: 500 ms timeout, then treated as down ([D-208](#d-208-backend-calls-time-out-after-500-ms-and-a-timeout-means-the-backend-is-down))** | [synchronization-provider.md](./utilities/synchronization-provider.md#backend-call-timeout) | [D-204](#d-204-every-backend-has-an-accurate-and-a-loose-synchronizer) |
| ~~Synchronization~~ | ~~Whether a shared healthcheck instance tracks membership per scope or per process~~ **Resolved: per process** | [synchronization-provider.md](./utilities/synchronization-provider.md#peer-healthcheck) | [D-205](#d-205-the-healthcheck-is-a-separate-shareable-abstraction) |
| ~~Redis~~ | ~~Key layout and hash tags for the accurate grouped claim~~ **Out of scope until implementation** | [redis-synchronization.md](./subsystems/redis-synchronization.md#open-items) | [D-206](#d-206-redis-ships-redissynchronization-and-looseredissynchronization) |
| Provider | Whether capabilities are booleans or declared at a level | [synchronization-provider.md](./utilities/synchronization-provider.md#open-design-questions) | Round 4 |
