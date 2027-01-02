# Rust binding decisions

Language-specific decision records for the Rust v1 surface. They are
**proposals**: they decide how accepted language-neutral behavior is
*expressed* in Rust. None of them changes portable semantics: where the owner
has since decided a question they raised, the record says which D-record
applies. The owner confirmed the drain reading of [RS-008](#rs-008-how-do-lifecycle-and-shutdown-work-without-async-drop)
on 2027-01-02. One reading there is still awaiting the owner: work that finishes within a grace period returns its own result. [RS-020](#rs-020-is-asyncband-limitfuls-building-block), [RS-021](#rs-021-how-does-rust-expose-call-coalescing), and
[RS-022](#rs-022-what-ships-in-rust-v1) record owner decisions from the 2026-12-22 review: Asyncband as the
private building block, call coalescing, and the v1 scope.

Every record shows each option as code. The chosen option compiles against the
documented API. A rejected option shows an API that does not exist, so it is
marked as a fragment for the documentation compiler.

## Owner decisions needed

| ID | The question in plain words | What these pages assume | Status |
| --- | --- | --- | --- |
| [RS-008](#rs-008-how-do-lifecycle-and-shutdown-work-without-async-drop) | Running work finishes inside the `graceful_shutdown_period`. Does its caller get the work's own result, or `Cancelled`? | Its own result: the work was not stopped | Awaiting the owner |

Resolved by the owner, kept for history:

| ID | The question in plain words | Options | Recommendation | Resolution |
| --- | --- | --- | --- | --- |
| ~~`max_queued` default~~ | How many jobs may wait in a controller's queue when the caller does not say? The same question covers group queues, accumulator queues, and `DeferredRetryQueue`. | **A** no default: `max_queued` is required at `build()`, as today in Rust, Go, and Python. **B** adopt the spec draft's candidate, 1,024 (C#'s implementation default), in every binding. **C** a different number per utility | Pick one portable number (B is a sound choice). Until then keep **A**: dropping a requirement later is not a breaking change, while changing a default is | **Resolved by [D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child) (2026-12-22): B, with one exception.** Every queue owner that does not set `max_queued` gets 1,024; a dynamic group's child got a smaller one. `max_queued` is optional everywhere except on a dynamic group's child, which states its own since [D-246](../../decisions.md#d-246-a-dynamic-groups-child-states-its-own-queue-bound). D-240 also settles that an unset `execution_timeout` means no execution timeout |
| ~~[RS-007](#rs-007-how-does-rust-cancellation-map-onto-d-182)~~ | May Limitful stop running work when its caller cancels or drops it? | **A** drop only · **B** spawn every job · **C** inline `run` plus `spawn` · **D** the token stops running work too | **C**, keeping D-182 for every signalled cancellation | **Resolved by [D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped):** inline `run` plus `spawn`, and a token stops running work as a drop does (**C** with **D**'s token rule) |
| ~~[RS-019](#rs-019-is-a-controllers-builder-number-its-ceiling-when-a-policy-is-attached)~~ | With an adaptive policy attached, is the builder's number always the hard ceiling? | **A** ceiling for rate, nominal for throughput · **B** always the ceiling | **A** | **Resolved by [D-266](../../decisions.md#d-266-the-controllers-number-is-the-ceiling-and-policies-report-warnings): B** |
| ~~[RS-008](#rs-008-how-do-lifecycle-and-shutdown-work-without-async-drop)~~ | [D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped) says a system cancel with no `graceful_shutdown_period` stops running work at once, and names drain as an example. Does a drain with no period stop running work? | **A** it stops running work at once · **B** it waits for the work without a limit | **B**, as [D-070](../../decisions.md#d-070-shutdown-is-either-drain-or-cancel-pending) and matrix case LC-001 require | **Resolved by the owner (2027-01-02): B.** A drain lets running work finish, and with no period it waits for it; `CancelPending` stops it. The library never listens for process signals: the application chooses per signal ([recipe](./controller.md#process-signals)) |

Values the spec still marks `Undecided` are required until decided, or off
when omission is safe
([RS-004](#rs-004-how-are-utilities-constructed-and-validated) lists each).
They are open items in the shared specification, not Rust decisions.

| ID | Question | Pick |
| --- | --- | --- |
| [RS-001](#rs-001-what-is-the-primary-entry-point-and-which-shapes-are-adapters) | Primary entry point | `run(future)` inline; `wrap`, `spawn`, tower `Layer` are adapters |
| [RS-002](#rs-002-one-controller-handle-or-a-controller-plus-a-shared-limiter) | One controller or controller + limiter | One cheap-`Clone` controller handle |
| [RS-003](#rs-003-how-does-work-receive-its-input) | Input shape | The future captures its inputs; `wrap` takes `Fn(I)` |
| [RS-004](#rs-004-how-are-utilities-constructed-and-validated) | Construction | `builder(required)` + fallible `build()` |
| [RS-005](#rs-005-how-are-outcomes-and-errors-represented) | Errors | `Result<T, limitful::Error<E>>`, flat `#[non_exhaustive]` enum with `Task(E)` |
| [RS-006](#rs-006-how-does-retry-compose-with-a-controller) | Retry | A reusable `Retry<E>` policy that runs a closure *outside* the controller |
| [RS-007](#rs-007-how-does-rust-cancellation-map-onto-d-182) | Cancellation vs D-182 | Inline `run` + detached `spawn`; a caller's cancel drops the work (D-248) |
| [RS-008](#rs-008-how-do-lifecycle-and-shutdown-work-without-async-drop) | Lifecycle | `close(mode)` (sync; a later `CancelPending` escalates a drain) + `closed().await`; `graceful_shutdown_period` |
| [RS-009](#rs-009-which-runtime-edition-and-minimum-rust-version) | Runtime / edition / MSRV | tokio 1.x, edition 2024, MSRV 1.86 (raised from 1.85 by RS-020) |
| [RS-010](#rs-010-how-are-events-delivered) | Events | Typed enums to synchronous callbacks, panic-isolated |
| [RS-011](#rs-011-does-rust-keep-parallelworkers) | ParallelWorkers | **Superseded in part** by RS-022: cut; the `concurrency_sampler` rule stays |
| [RS-012](#rs-012-do-the-accumulators-survive-stream-combinators) | Accumulators vs `Stream` | Keep the accumulator, weighting as `weigh_by` (RS-022); no `Stream` extension trait |
| [RS-013](#rs-013-how-does-probe-publish-its-value) | Probe | Reshaped onto `tokio::sync::watch`; deferred after v1 (RS-022) |
| [RS-014](#rs-014-how-are-adapters-packaged) | Packaging | Separate `limitful-*` crates; no optional deps in core; amended by RS-020 and RS-022 |
| [RS-015](#rs-015-how-is-time-injected-and-tested) | Time | tokio time by default, public `Clock` + `ManualClock` |
| [RS-016](#rs-016-which-effect-ts-ideas-translate-to-rust) | Effect-TS | Typed errors, schedules, layers translate; fibers/DI do not |
| [RS-017](#rs-017-how-does-work-choose-a-group) | Group routing | The caller names the group: `run(group, fut)` / `group(key)`; `GroupedRateController` cut by RS-022 |
| [RS-018](#rs-018-is-the-shared-controller-contract-a-rust-trait) | Shared contract | A sealed `Controller` trait plus inherent methods |
| [RS-019](#rs-019-is-a-controllers-builder-number-its-ceiling-when-a-policy-is-attached) | Adaptive ceiling vs nominal | Always the ceiling (D-266) |
| [RS-020](#rs-020-is-asyncband-limitfuls-building-block) | Building block | Asyncband, private to core; as built, only `completion` |
| [RS-021](#rs-021-how-does-rust-expose-call-coalescing) | Call coalescing | `share_job_by` (D-251) → `Coalesced`; outcome `Result<T, Error<Arc<E>>>` |
| [RS-022](#rs-022-what-ships-in-rust-v1) | v1 scope | Three controllers, accumulator, retry, telemetry, tower; Redis in v1.1 |

## RS-001 What is the primary entry point, and which shapes are adapters?

**Status:** Proposed · **Affects:** [README](./README.md), [controller](./controller.md), every controller page, [integrations](./integrations.md)

### Context

The neutral contract has `run(work)` and `wrap(work)`. TypeScript chose
`wrap` only ([D-237](../../decisions.md#d-237-typescript-controllers-are-reusable-function-wrappers))
because JavaScript promises are eager: a started promise cannot be controlled.
Rust futures are **lazy** — nothing runs until polled — so a future *is* a
description of work, and passing one is safe. Rust also has tower `Layer`s and
RAII permits as familiar shapes.

### Options

#### Option A — `run(future)`, executed inline in the caller's task

```rust
use limitful::{Error, RateController};

pub struct Users {
    db_limit: RateController,
    pool: Pool,
}

impl Users {
    pub async fn load(&self, id: &str) -> Result<User, Error<DbError>> {
        // The future borrows `self.pool` and `id`: no clone, no 'static, no Send.
        self.db_limit.run(self.pool.load_user(id)).await
    }
}

// --- application types assumed by this example ---
pub struct Pool;
pub struct User;
#[derive(Debug, thiserror::Error)]
#[error("database error")]
pub struct DbError;
impl Pool {
    async fn load_user(&self, id: &str) -> Result<User, DbError> {
        todo!()
    }
}
```

Like `tokio::time::timeout(d, fut)` and `Semaphore::acquire`: familiar, full
outcome tracking, works with non-`Send` futures, and needs no runtime to admit.

#### Option B — `wrap(fn)` as the only entry point (the TypeScript shape)

<!-- dx: fragment -->
```rust
impl Users {
    pub async fn load(&self, id: &str) -> Result<User, Error<DbError>> {
        // No run(): even a one-off call needs a closure with one owned input,
        // and the pool must be cloned in because the closure cannot borrow `id`.
        let pool = self.pool.clone();
        let load_user = self
            .db_limit
            .wrap(move |id: String| { let pool = pool.clone(); async move { pool.load_user(&id).await } });
        load_user.call(id.to_owned()).await
    }
}
```

Reusable and nameable in events, but it forces a closure per operation and an
owned input, and a returned closure type cannot be stored in a struct field on
stable Rust (no `impl Fn` in fields, no TAIT).

#### Option C — a tower `Layer` as the primary surface

<!-- dx: fragment -->
```rust
impl Users {
    pub async fn load(&self, id: &str) -> Result<User, BoxError> {
        let pool = self.pool.clone();
        let service = ServiceBuilder::new()
            .layer(ControllerLayer::new(self.db_limit.clone()))
            .service_fn(move |id: String| { let pool = pool.clone(); async move { pool.load_user(&id).await } });
        // A Service per call site, an owned request, and the typed DbError is gone.
        service.oneshot(id.to_owned()).await
    }
}
```

Native for axum/tonic/hyper, but every call needs a `Service`, `Clone` inner
services, `poll_ready` discipline, and type-erased errors at the axum edge.

#### Option D — an RAII permit, `acquire()`

<!-- dx: fragment -->
```rust
impl Users {
    pub async fn load(&self, id: &str) -> Result<User, LoadError> {
        let permit = self.db_limit.acquire(JobOptions::new()).await?; // holds one slot
        let user = self.pool.load_user(id).await;                     // Limitful never sees this outcome
        drop(permit);                                                 // no execution timeout, no JobFinished event
        Ok(user?)
    }
}
```

The most familiar shape (`Semaphore`), but the controller never sees the job's
outcome, so execution timeout, job events, `ThroughputController` launch
accounting, and adaptive classification all become impossible.

### Comparison

| Criterion | A `run(fut)` | B `wrap` only | C `Layer` | D permit |
| --- | --- | --- | --- | --- |
| Simple-path ergonomics | One call, borrows freely | Closure + owned input | Service plumbing | Two calls + manual drop |
| Advanced power | `run_with(JobOptions)`, `spawn` | Names, dedup keys | Whole tower stack | None |
| Type-system friction | Low (`F: Future`) | Unnameable closure types | High | Low |
| Ecosystem fit | `timeout`, `Semaphore`, failsafe | tower `service_fn` | axum/tonic | `Semaphore` |
| Testability | Plain futures | Same | `oneshot` | Same |
| Invariant safety | Full outcome tracking | Full | Full | Loses execution timeout, events |

### Decision

`run(future)` (and `run_with(JobOptions, future)`) is the primary verb and runs
**inline** in the caller's task. Adapters, in order of how often they are
needed: `wrap` returns a named [`Controlled`](./controller.md#wrap-a-function-you-call-from-many-places)
for reuse, naming, and deduplication; `spawn` runs detached work
([RS-007](#rs-007-how-does-rust-cancellation-map-onto-d-182)); a tower
`ControllerLayer` ships in `limitful-tower`. No permit API ships in v1.

### Why

- **TypeScript's reason for `wrap` does not exist in Rust.** A JavaScript
  promise is already running when you hold it, so TypeScript must receive a
  function. A Rust future does nothing until it is polled, so handing Limitful
  the future itself is safe: the work starts only when Limitful polls it.
- **The simple call stays one line and keeps borrowing.** `run` executes the
  future in the caller's own task, so the future may borrow `&self`, `&str`
  arguments, or request data — no `clone`, no `'static`, no `Send`. Option B and
  C force an owned input and cloned dependencies into every call site.
- **It matches what Rust developers already use.** `tokio::time::timeout(d, fut)`
  and `Semaphore::acquire` also take or wrap work inline; middleware such as
  `reqwest-middleware`, whose `Next<'_>` borrows the request, could not work
  with a limiter that required owned, `'static` work.
- **The controller must see the outcome.** A permit (Option D) hides whether
  the work succeeded, timed out, or panicked, so execution timeouts, job
  events, and adaptive capacity could not work. `run` keeps the whole job
  inside Limitful.

### Consequences

- Each call site repeats `controller.run(...)`. Code that wants one name for a
  limited operation uses `wrap`.
- A bare in-flight ceiling with no queue, events, or timeouts is still a
  `tokio::sync::Semaphore`; the README says so.
- What Limitful gates is the **first poll**, and what dropping prevents is
  **further polls**. Work a function does before returning its future
  (reqwest's `send()` builds its timeout; `tokio::spawn` starts the task) and
  work the future hands elsewhere (a spawned task, a `spawn_blocking`
  closure, a request the server already received) are outside that control.
  Every page therefore builds operations inside `async { .. }` and never
  passes a `JoinHandle` to `run`.

### What would change this decision

Stable TAIT (naming returned closures) would make `wrap` cheaper to store, but
would not displace `run`.

## RS-002 One controller handle, or a controller plus a shared limiter?

**Status:** Proposed · **Affects:** [controller](./controller.md), every controller page

### Context

TypeScript has one `*Controller` that wraps many functions
([D-237](../../decisions.md#d-237-typescript-controllers-are-reusable-function-wrappers)).
C# splits a one-function `*Controller<TIn, TOut>` from a shared `*Limiter`
([D-220](../../decisions.md#d-220-c-separates-one-operation-controllers-from-shared-limiters)).
In Rust, "shared" is normally expressed by cloning a handle (`Arc` inside).

### Options

#### Option A — one cheap-`Clone` controller handle owns one budget

```rust
use limitful::{ConfigError, RateController};

pub struct Payments {
    limit: RateController, // a clone of the same handle may live elsewhere
}

pub fn build_services() -> Result<(Payments, Refunds), ConfigError> {
    let limit = RateController::builder(32).max_queued(1_000).build()?;
    // Both services share the same 32 slots: cloning shares, it never copies.
    Ok((
        Payments {
            limit: limit.clone(),
        },
        Refunds { limit },
    ))
}

pub struct Refunds {
    limit: RateController,
}
```

#### Option B — a one-function controller and a separate shared limiter (C#)

<!-- dx: fragment -->
```rust
pub fn build_services(gateway: Arc<Gateway>) -> Result<(Payments, Refunds), ConfigError> {
    // The shared budget is one type...
    let limiter = RateLimiter::builder(32).max_queued(1_000).build()?;
    // ...and each operation is another, with the function baked into its type.
    let charge: RateController<Order, Receipt, GatewayError, _> =
        limiter.controller(move |order: Order| { let gateway = gateway.clone(); async move { gateway.charge(&order).await } });
    let refund = limiter.controller(refund_order); // a second controller type, same 32 slots
    Ok((Payments { charge }, Refunds { refund }))
}
```

Mirrors C#'s `RateLimiter` plus one-function `RateController<TIn, TOut>`. It
makes "this operation" a value, but the function becomes part of the
controller's type, every struct field names four type parameters, and users
must learn which of the two types owns the budget.

### Comparison

| Criterion | A one handle | B controller + limiter |
| --- | --- | --- |
| Simple-path ergonomics | One type to learn | Two types and a choice |
| Advanced power | Same handle wraps many functions | Same |
| Type-system friction | None; `Clone` is idiomatic | Function type in the controller's type |
| Ecosystem fit | `deadpool::Pool`, `mpsc::Sender`, `leaky_bucket::RateLimiter` | No Rust precedent |
| Testability | Inject the handle | Inject either type |
| Invariant safety | Identity = budget, visible | Same |

### Decision

One handle per policy (`RateController`, `ThroughputController`, ...). It is
`Clone + Send + Sync + 'static`; clones share one queue, budget, event stream,
and lifecycle.

### Why

- **Cloning a handle is how Rust shares a resource.** A database pool, a
  channel sender, and an HTTP client are all cheap handles: clone one into
  each service and they all use the same underlying thing. A controller works
  the same way, so "these services share 32 slots" is just `limit.clone()`.
- **C#'s reason for two types does not arise.** C# binds one function into
  each controller because its call takes an input for that function. Rust's
  `run` takes any future ([RS-001](#rs-001-what-is-the-primary-entry-point-and-which-shapes-are-adapters)),
  so one handle can admit charges, refunds, and anything else without naming
  them in its type.
- **One type means one thing to learn.** The handle *is* the budget: whoever
  holds a clone shares it, and building a second controller creates a second
  budget — a rule the docs can state in one sentence.

### Consequences

Two controllers built with the same numbers are two budgets; the docs repeat
this wherever a controller is built in a loop or per request.

### What would change this decision

Nothing likely; this mirrors TypeScript's accepted D-237 in Rust form.

## RS-003 How does work receive its input?

**Status:** Proposed · **Affects:** [controller](./controller.md), [async-accumulator](./async-accumulator.md), [retry-decorator](./retry-decorator.md)

### Context

TypeScript and C# require exactly one object input
([D-217](../../decisions.md#d-217-typescript-controlled-tasks-use-one-object-input),
[D-211](../../decisions.md#d-211-c-worker-inputs-and-expected-failures-are-reference-types))
so metadata never pollutes application arguments and deduplication has a
boundary. Rust closures and `async` blocks capture their arguments.

### Options

#### Option A — the future captures its inputs; `wrap` takes one `I`

```rust
use limitful::{Error, RateController};

pub async fn quote(
    limit: &RateController,
    api: &Api,
    sku: &str,
    qty: u32,
) -> Result<Quote, Error<ApiError>> {
    // Any number of borrowed arguments: they are captured by the future.
    limit.run(api.quote(sku, qty)).await
}

pub async fn quote_many(limit: &RateController, api: &Api) -> Result<Vec<Quote>, Error<ApiError>> {
    // wrap takes exactly one input; a tuple or a struct groups several.
    let quote = limit.wrap(|(sku, qty): (String, u32)| async move { api.quote(&sku, qty).await });
    let a = quote.call(("sku-1".into(), 2)).await?;
    let b = quote.call(("sku-2".into(), 5)).await?;
    Ok(vec![a, b])
}

// --- application types assumed by this example ---
pub struct Api;
pub struct Quote;
#[derive(Debug, thiserror::Error)]
#[error("pricing API error")]
pub struct ApiError;
impl Api {
    async fn quote(&self, sku: &str, qty: u32) -> Result<Quote, ApiError> {
        todo!()
    }
}
```

#### Option B — one object input passed to `run` (TypeScript/C# shape)

<!-- dx: fragment -->
```rust
#[derive(Clone)]
pub struct QuoteInput {
    pub sku: String,
    pub qty: u32,
}

pub async fn quote(limit: &RateController, api: &Api, sku: &str, qty: u32) -> Result<Quote, Error<ApiError>> {
    // A struct per operation, owned strings, and a closure that unpacks it again.
    let input = QuoteInput { sku: sku.to_owned(), qty };
    limit.run_input(input, |input| async move { api.quote(&input.sku, input.qty).await }).await
}
```

The TypeScript/C# shape: metadata can never be confused with arguments, but
every call allocates and defines a struct that exists only to be unpacked.

#### Option C — a controller generic over its input type

<!-- dx: fragment -->
```rust
pub struct Pricing {
    // The controller is typed by its one input, so quotes and stock checks
    // against the same vendor need two controllers — and two budgets.
    quotes: RateController<QuoteInput>,
    stock: RateController<StockInput>,
}

pub fn pricing(api: Arc<Api>) -> Result<Pricing, ConfigError> {
    let quotes = RateController::builder(8).max_queued(100).build_for(quote_with(api.clone()))?;
    let stock = RateController::builder(8).max_queued(100).build_for(stock_with(api))?;
    Ok(Pricing { quotes, stock }) // 16 calls in flight to a vendor that allows 8
}
```

Typed end to end, but one controller can serve only one input type, so
unrelated operations that share a downstream limit cannot share a budget.

### Comparison

| Criterion | A captured inputs | B object input | C generic controller |
| --- | --- | --- | --- |
| Simple-path ergonomics | Call any `async fn` | Define a struct per call | Define a struct per controller |
| Advanced power | `wrap` gives `I` for dedup keys | Same | Same |
| Type-system friction | None | Ownership of input forced | Heterogeneous work impossible |
| Ecosystem fit | `timeout(d, fut)` | None | None |
| Testability | Same | Same | Same |
| Invariant safety | Metadata is a separate `JobOptions` | Same | Same |

### Decision

Work is a future that captures whatever it needs. `JobOptions` is always a
separate argument (`run_with`), so metadata never mixes with application data.
`wrap` takes `Fn(I) -> Fut` with exactly one input `I`; several arguments
become a tuple or a struct. Deduplication keys are computed from that `I`
(`deduplicate_by`), which is the only place a typed input is needed.

### Why

TypeScript and C# require one object input for two reasons: limiter metadata
(priority, deadline) must never be mistaken for an application argument, and
deduplication needs a typed value to compute its key from. Rust meets both
without the rule:

- **Metadata cannot mix with arguments**, because a Rust future carries its own
  arguments inside it and `JobOptions` is always a separate parameter of
  `run_with`.
- **Deduplication still gets a typed input**: `wrap` takes a function of
  exactly one `I`, and `deduplicate_by` computes the key from that `I`.
- **Anything more would be ceremony.** Defining and unpacking a struct for
  every call (Option B), or one controller per input type (Option C), is code
  a Rust developer would not otherwise write, and Option C would even split a
  shared downstream limit into several budgets.

### Consequences

`run` cannot deduplicate (there is no typed input); deduplication is a
`wrap` feature, as it is in TypeScript.

A wrapper holds the function, so it decides when the function is called: when
the job starts, at the first poll after admission, as a shared call does. A
job that is refused or that leaves the queue without starting drops its input
and runs nothing of the caller's. `call` therefore returns
`Run<Call<I, F, Fut>>`, whose work is the function and its input until the job
starts, and `spawn` needs `I: Send + 'static` and `F: Send + Sync + 'static`,
because the function is called in the job's task. (Changed after the docs
review, R10-6: `call` used to call the function while it built the `Run`, so a
plain function that returns a future had already run its body when the job
was refused.)

### What would change this decision

If the owner wants deduplication available on `run`, a
`JobOptions::deduplication_key(String)` field could be added without changing
this shape.

## RS-004 How are utilities constructed and validated?

**Status:** Proposed, revised after DX round 2 (the positional-argument rule and integer widths); revised 2026-12-22 for [D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child) (`max_queued` is no longer required), and for [D-246](../../decisions.md#d-246-a-dynamic-groups-child-states-its-own-queue-bound), [D-249](../../decisions.md#d-249-retry-with-no-arguments-uses-a-fixed-default-delay) and [D-254](../../decisions.md#d-254-rust-checks-required-options-at-compile-time) (required options are checked at compile time) · **Affects:** every utility page

> **Contained one owner question, now resolved: the `max_queued` default.**
> *Question:* how many jobs may wait when the caller does not set
> `max_queued`? *Options:* A keep it required (this record's first answer) ·
> B adopt the spec draft's 1,024 everywhere · C a number per utility.
> *Recommendation:* pick one portable number; until then A, because removing a
> requirement later is not a breaking change. *Resolution:*
> [D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)
> picked B with one exception, a smaller default for a dynamic group's child.
> [D-246](../../decisions.md#d-246-a-dynamic-groups-child-states-its-own-queue-bound)
> has since removed that exception: a child states its bound. `max_queued` is an
> optional named method on every other queue owner; the analysis below is kept
> as written, and the places that changed say so
> ([owner table](#owner-decisions-needed)). The rest of this record is a Rust
> surface choice.

### Context

Some values have no defensible default (`concurrency`, a throughput strategy).
Some have a default the spec marks `Undecided` (accumulator bounds, and
`max_queued` until D-240). Configuration often comes from files, so invalid
values must be reportable, not only panics. Rust offers builders, `Default`
config structs, typestate builders, and validated newtypes.

Round 2 of the DX review showed that the first version of this record applied
its "defining value is positional" rule unevenly: `max_queued`, then just as
mandatory, was a named method, while three builders took two or three
positional values, two of them a `Duration` pair that compiles when swapped
(`RedisHealthcheck::builder(adapter, prefix, heartbeat_every, stale_after)`).
Option E records that first version.

### Options

#### Option A — `Type::builder(required)` + options + fallible `build()`

```rust
use limitful::{ConfigError, Overflow, RateController};
use std::time::Duration;

pub fn payments_limit(settings: &Settings) -> Result<RateController, ConfigError> {
    RateController::builder(settings.concurrency) // the defining value, up front
        .max_queued(settings.max_queued) // optional: 1,024 when omitted (D-240)
        .overflow(Overflow::Wait { max_waiting: 200 })
        .queue_wait_timeout(Duration::from_secs(2))
        .build() // Err(ConfigError::Invalid { option: "concurrency", .. }) for 0
}

// --- application types assumed by this example ---
pub struct Settings {
    pub concurrency: usize,
    pub max_queued: usize,
}
```

#### Option E — every required value positional (this record's first version)

<!-- dx: fragment -->
```rust
// Three positional values; the comments are the only way to read them.
let tenants = DynamicGroupController::builder(
    |_: &TenantId| GroupPolicy::rate(8).max_queued(100),
    Duration::from_secs(600), // idle_time_to_live
    10_000,                   // max_active_groups
)
.build()?;
// Two Durations in a row: swapped, this compiles and fails only at spawn().
let health = RedisHealthcheck::builder(adapter, "checkout:", Duration::from_secs(5), Duration::from_secs(1)).spawn()?;
```

Short, and a missing value is a compile error. But call sites need comments to
be read, same-typed neighbours can be swapped silently, and a value that is
required only because its default is `Undecided` could never become optional
without a breaking change.

#### Option B — a public config struct with `Default` (serde-friendly)

<!-- dx: fragment -->
```rust
#[derive(serde::Deserialize)]
pub struct Settings {
    pub payments: RateConfig, // deserialized straight from payments.toml
}

pub fn payments_limit(settings: &Settings) -> Result<RateController, ConfigError> {
    RateController::new(RateConfig {
        overflow: Overflow::Wait { max_waiting: 200 },
        queue_wait_timeout: Some(Duration::from_secs(2)),
        ..settings.payments.clone() // concurrency and max_queued have no default to fall back on
    })
}
```

Reads well and deserializes directly, but every new field is a semver break
unless the struct is `#[non_exhaustive]` — and then struct literals stop
compiling downstream.

#### Option C — a typestate builder (`bon`/`typed-builder` style)

<!-- dx: fragment -->
```rust
pub fn payments_limit(settings: &Settings) -> RateController {
    RateController::builder()
        .concurrency(settings.concurrency)
        .max_queued(settings.max_queued) // forget this line and the error is
        // "no method named `build` found for `RateControllerBuilder<(Set, Unset, Unset)>`"
        .overflow(Overflow::Wait { max_waiting: 200 })
        .queue_wait_timeout(Duration::from_secs(2))
        .build() // still needs a runtime check: concurrency 0 from the file is a valid `usize`
}
```

Catches a missing option at compile time, at the cost of generated builder
state types in every error message and rustdoc page.

#### Option D — validated newtypes and an infallible constructor

<!-- dx: fragment -->
```rust
pub fn payments_limit(settings: &Settings) -> Result<RateController, SettingsError> {
    let concurrency = NonZeroUsize::new(settings.concurrency).ok_or(SettingsError::Zero("concurrency"))?;
    let max_queued = NonZeroUsize::new(settings.max_queued).ok_or(SettingsError::Zero("max_queued"))?;
    // Positional and infallible: every later option is another argument or another constructor.
    Ok(RateController::new(concurrency, max_queued)
        .with_overflow(Overflow::Wait { max_waiting: NonZeroUsize::new(200).unwrap() })
        .with_queue_wait_timeout(Duration::from_secs(2)))
}
```

Zero becomes unrepresentable, but each caller converts every number itself,
`max_queued(0)` (a valid "no queue" setting) cannot be expressed, and a
positional `max_queued` could never become optional without a breaking
change.

### Comparison

| Criterion | A builder + `build()?` | B config struct | C typestate | D newtypes |
| --- | --- | --- | --- | --- |
| Simple-path ergonomics | One chain | Struct literal | One chain | `unwrap` noise |
| Advanced power | Closures, enums, seams | Data only | Same as A | Positional only |
| Type-system friction | Low | Low | Generated generic states in rustdoc | `NonZero` everywhere |
| Ecosystem fit | deadpool, tower-resilience, tokio `Builder` | deadpool `PoolConfig` | `bon` | governor `Quota` |
| Testability | Same | Same | Same | Same |
| Invariant safety | Validated once, actionable error | Same | Missing value is a compile error | Zero impossible |
| Evolution | New options are additive | Breaking | Additive | Breaking |

And, for which values go into `builder(..)`:

| Criterion | A: only what defines the utility, never a swappable pair; bounds named | E: every required value positional |
| --- | --- | --- |
| Reading a call site | Every bound is named | Comments explain argument order |
| Swapping two values | Impossible | `Duration`/`Duration` compiles |
| Missing value | Compile error, by type state (D-254; `ConfigError::Missing` before it) | Compile error |
| Deciding a default later | Drop the requirement: not breaking | Remove a parameter: breaking |

### Decision

Option A everywhere, with one rule for what goes into `builder(..)`:
**positional values only for what defines the utility, and never two that can
be swapped silently; every bound or policy is a named method. A required one is
tracked in the builder's type, so `build()` does not compile until it is set**
([D-254](../../decisions.md#d-254-rust-checks-required-options-at-compile-time);
this record first returned `ConfigError::Missing` at run time). The methods may
be called in any order. A value that is present but invalid still fails at
`build()`.

`max_queued` is optional and defaults to 1,024 on every queue owner
([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)),
except on a dynamic group's child: `GroupPolicy::rate` and
`GroupPolicy::throughput` do not convert into `GroupPolicy`, and have no
`build()`, until `.max_queued(n)` is called
([D-246](../../decisions.md#d-246-a-dynamic-groups-child-states-its-own-queue-bound)).

| Builder | Positional (defines it) | Named and required |
| --- | --- | --- |
| `RateController::builder(concurrency)` | the ceiling | — (`max_queued` until D-240) |
| `ThroughputController::builder(limit, per, strategy)` | the rate: three different types that only mean something together | — (`max_queued` until D-240) |
| `GroupPolicy::rate(concurrency)`, `GroupPolicy::throughput(limit, per, strategy)` | as above | `max_queued` (D-246) |
| `GroupedRateController::builder()` → `.group(key, GroupLimits::new(concurrency))` | each group's ceiling | — (`GroupLimits::max_queued` until D-240) |
| `DynamicGroupController::builder(configure_group)` | the per-key policy | `idle_time_to_live`, `max_active_groups` |
| `AsyncAccumulator::builder(batch)` | the batch function | `max_batch_size` or `weigh_by`, and `accumulation_interval` (and `max_queued` until D-240) |
| `WeightedAsyncAccumulator::builder(batch, weight)` | the batch and weight functions | `max_batch_weight`, `over_max`, `accumulation_interval` (and `max_queued` until D-240) |
| `ParallelWorkers::builder(work)` | the work function | `max_workers` |
| `Probe::builder(read, every)` | the read and its interval (one `Duration`, nothing to swap) | `fresh_for` |
| `DeferredRetryQueue::builder(task)` | the task | `attempts`, `backoff` (and `max_queued` until D-240) |
| `RedisHealthcheck::builder(adapter)` | the Redis connection | `key_prefix`, `heartbeat_every`, `stale_after` |
| `RedisSynchronization::builder(adapter, &health)` | connection and healthcheck (different types) | — |

Every other option is a chained method with the spec's default. Every enum a
builder takes (`Overflow`, `Shutdown`, `Pacing`, `OverMaxPolicy`,
`StartupSampling`, `Safety`) derives `Debug, Clone, Copy,
PartialEq` (and `Eq` unless a float is inside), so it can be logged,
compared, and stored in settings; and every public type is re-exported at the
crate root. Integer widths follow one rule: counts and concurrency are `usize` (ceilings, queue sizes,
worker counts, effective capacity, member counts); cost, credits, and weight
are `u32` (`JobOptions::cost`, throughput `limit`, quota sizes, item weight),
the range every binding can represent exactly.

An option with no portable default gets one of three treatments, and every
options table says which:

| Treatment | When | Options |
| --- | --- | --- |
| **Required by the type** | Omitting it would mean inventing a capacity or a schedule | accumulator `max_batch_size` (or `weigh_by`) and `accumulation_interval`, dynamic group `idle_time_to_live`, `max_active_groups` and child `max_queued`. `over_max` is part of `weigh_by`, and a token bucket's starting level is an argument of `token_bucket` |
| **Off when unset** | Omission has a safe, observable meaning | a weighted accumulator's `max_batch_size` (weight only), `graceful_shutdown_period` (D-248) |
| **Spec candidate when unset** | The spec records a candidate value and omission cannot break a bound | `max_concurrent_batches` (1) |

Utilities that come after v1 (overclock dwell times, a probe's `fresh_for`,
Redis `key_prefix` and `stale_after`) report a missing option as
`ConfigError::Missing` from `build()` or `spawn()`.

Retry's attempts and delay left this list with
[D-249](../../decisions.md#d-249-retry-with-no-arguments-uses-a-fixed-default-delay)
(3 attempts, a fixed 100 ms).
[D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)
had already taken `max_queued` (now 1,024) and `execution_timeout` (none) out
of it.

Utilities that own a background task finish with `.spawn()` instead of
`.build()` ([RS-011](#rs-011-does-rust-keep-parallelworkers)). Builder
configuration is immutable after `build()`. The only runtime changes are the
explicit operations a spec defines on the handle —
`ThroughputController::update` (validated, generation-checked, swapped
atomically) and `adjust_quota` — never mutation of the builder's values.

A `DynamicGroupController`'s per-key policy cannot be checked by `build()`,
because the keys arrive at runtime. It is validated when the key's child is
created; an invalid policy fails that submission with
`Error::InvalidGroupConfiguration`, creates no child, and consumes no group slot.
`RateGroup::build()` / `ThroughputGroup::build()` validate a policy up front
for callers who want startup failures
([dynamic-group-controller.md](./dynamic-group-controller.md#how-it-behaves)).

Option names are the TypeScript names in
`snake_case`, with two Rust conventions applied: durations are
`std::time::Duration`, and booleans become enums (C-CUSTOM-TYPE) — so
TypeScript's `smooth: true` is `pacing(Pacing::Smooth)`, and tagged option
objects such as `{ type: "wait", maxWaiting }` are enum variants
(`Overflow::Wait { max_waiting }`).

### Why

- **Bad configuration is reported, not panicked.** Limits usually come from a
  config file or environment. A fallible `build()` turns "concurrency 0" or a
  zero `graceful_shutdown_period` into a `ConfigError` the service can log at startup and
  refuse to boot on, instead of a panic.
- **Names beat comments.** A bound read at a call site
  (`.idle_time_to_live(Duration::from_secs(600))`) explains itself; a
  positional one needs a comment, and two neighbours of the same type can be
  swapped without a compile error. The devil's-advocate pass in round 2
  (DA-RS-004) argued this, and the rule above is the result.
- **Undecided defaults can be decided later without breaking anyone.**
  `max_queued` is a chained method, not a `builder(..)` argument. While it had
  no portable default, `build()` required it; once the owner picked one, the
  requirement simply disappeared. That is what happened with D-240: every
  existing `.max_queued(n)` call still compiles and means the same thing, and
  new code may leave it out. A positional parameter could never be removed
  compatibly.
- **New options are additive.** Adding a method to a builder breaks no caller;
  adding a field to a public config struct (Option B) does.
- **Setup mistakes and runtime outcomes stay apart.** `ConfigError` is a
  deployment error from `build()`; `Error<E>` is what a job returns. TypeScript
  throws and C# raises `ArgumentException` for the same split.

### Consequences

- Forgetting a required option is a compile error. The builder's generic state
  (`Unset`, `Set`) shows in rustdoc and in that error. (Until D-254 it was a
  startup error.)
- Panicking is reserved for literal programmer errors with a fallible twin, the
  std way (`slice::chunks(0)` vs a checked API): `.attempts(0)` panics,
  `.try_attempts(n)` returns `Result<_, ConfigError>` for values read from
  configuration.
- A serde-friendly settings struct is left to applications (Option B can be
  built on top in user code).

### What would change this decision

The owner chose compile-time enforcement for required options (D-254), which
is Option C's strength on those methods only. Nothing else here is open.

## RS-005 How are outcomes and errors represented?

**Status:** Proposed — revised after DX round 2 (an accumulator's whole-batch failure became its own variant; see DA-RS-005) · **Affects:** every page

### Context

[D-185](../../decisions.md#d-185-expected-outcomes-use-semantic-library-errors-and-result-values)
requires semantic library errors in a `Result` by default, with the task's own
failure wrapped so its cause stays accessible.
[D-017](../../decisions.md#d-017-exhausted-retries-surface-an-aggregated-error)
requires an aggregate over all attempts. The naming contract fixes the
category names.

Accumulators add a second shape of failure. One batch call serves many
callers: it can fail for one item (that caller's problem) or as a whole (every
caller's problem, one error value). The representation has to say which, and
has to hand one error to many callers — without forcing every application
error type to be `Clone`, which `reqwest::Error`, `tokio_postgres::Error`,
`sqlx::Error`, and `anyhow::Error` are not.

### Options

#### Option A — one flat generic enum, `limitful::Error<E>`, with `Task(E)`

```rust
use limitful::{CancelStage, Error, RateController, TimeoutStage};

pub async fn charge(limit: &RateController, api: &Gateway, order: &Order) -> String {
    match limit.run(api.charge(order)).await {
        Ok(receipt) => format!("charged {}", receipt.id),
        Err(Error::Task(GatewayError::Declined)) => "card declined".to_owned(),
        Err(Error::Task(other)) => format!("gateway failed: {other}"),
        Err(Error::QueueFull | Error::WaitingRoomFull) => "busy, try again".to_owned(),
        Err(Error::TimedOut {
            stage: TimeoutStage::QueueWait,
        }) => "waited too long".to_owned(),
        Err(Error::Cancelled {
            stage: CancelStage::Executing,
        }) => "client went away".to_owned(),
        Err(other) => format!("not charged: {other}"),
    }
}

// --- application types assumed by this example ---
pub struct Gateway;
pub struct Order;
pub struct Receipt {
    pub id: String,
}
#[derive(Debug, thiserror::Error)]
pub enum GatewayError {
    #[error("card declined")]
    Declined,
    #[error("gateway unavailable")]
    Unavailable,
}
impl Gateway {
    async fn charge(&self, order: &Order) -> Result<Receipt, GatewayError> {
        todo!()
    }
}
```

The same enum carries an accumulator's two kinds of failure apart. A
whole-batch `Err(e)` reaches every caller in the batch as
`BatchFailed { batch_id, error }`, sharing one `Arc<E>`; a per-item `Err(e)`
stays `Task(e)`:

```rust
use limitful::{AsyncAccumulator, Error};

pub async fn price(prices: &AsyncAccumulator<String, u64, PricingError>, sku: String) -> String {
    match prices.submit(sku).await {
        Ok(cents) => format!("{cents} cents"),
        Err(Error::Task(error)) => format!("this sku failed: {error}"), // my item
        Err(Error::BatchFailed { batch_id, error }) => {
            format!("pricing batch {batch_id} failed: {error}") // everyone in the batch; one Arc<E>
        }
        Err(other) => format!("not priced: {other}"),
    }
}

// --- application types assumed by this example ---
#[derive(Debug, thiserror::Error)] // not Clone, and it need not be
#[error("pricing error")]
pub struct PricingError;
```

#### Option B — nested results (`tokio::time::timeout` style)

<!-- dx: fragment -->
```rust
pub async fn charge(limit: &RateController, api: &Gateway, order: &Order) -> String {
    // run returns Result<Result<Receipt, GatewayError>, Rejected>: two layers to match.
    match limit.run(api.charge(order)).await {
        Ok(Ok(receipt)) => format!("charged {}", receipt.id),
        Ok(Err(GatewayError::Declined)) => "card declined".to_owned(),
        Ok(Err(other)) => format!("gateway failed: {other}"),
        Err(Rejected::QueueFull | Rejected::WaitingRoomFull) => "busy, try again".to_owned(),
        Err(other) => format!("not charged: {other}"),
    }
}
```

Familiar from `tokio::time::timeout`, but every caller matches two layers (or
writes `??`), and the task's error sits beside the library outcome instead of
inside it, as D-185 asks.

#### Option C — the user's error absorbs rejection (`E: From<Rejected>`)

<!-- dx: fragment -->
```rust
#[derive(Debug, thiserror::Error)]
pub enum GatewayError {
    #[error("card declined")]
    Declined,
    #[error("gateway unavailable")]
    Unavailable,
    #[error("payments busy: {0}")]
    Busy(#[from] limitful::Rejected), // every application error type must grow this variant
}

pub async fn charge(limit: &RateController, api: &Gateway, order: &Order) -> Result<Receipt, GatewayError> {
    limit.run(api.charge(order)).await // Result<Receipt, GatewayError>: Limitful's categories now live in your enum
}
```

One `?` and no Limitful type in signatures, but each error type needs a
`From` impl and a variant, and code that only sees `GatewayError` can no longer
match Limitful's categories uniformly across services.

#### Option D — type-erased `BoxError` (tower style)

<!-- dx: fragment -->
```rust
pub async fn charge(limit: &RateController, api: &Gateway, order: &Order) -> String {
    match limit.run(api.charge(order)).await {
        Ok(receipt) => format!("charged {}", receipt.id),
        // Box<dyn Error + Send + Sync>: every category is a runtime downcast.
        Err(error) if error.is::<limitful::QueueFull>() => "busy, try again".to_owned(),
        Err(error) => match error.downcast_ref::<GatewayError>() {
            Some(GatewayError::Declined) => "card declined".to_owned(),
            _ => format!("not charged: {error}"),
        },
    }
}
```

Composes with tower and axum, which already erase errors, but the compiler can
no longer say which failures are possible, and a missed downcast fails silently
at runtime.

#### Option E — whole-batch failures reuse `Task(E)` (the round-1 shape)

<!-- dx: fragment -->
```rust
// The batch's Err(E) is cloned to every caller as Task(E), so E must be Clone, and a
// real database error has to be wrapped in Arc by every user, per-item errors included.
type DbError = Arc<tokio_postgres::Error>;

pub async fn price(prices: &AsyncAccumulator<String, u64, DbError>, sku: String) -> String {
    match prices.submit(sku).await {
        Ok(cents) => format!("{cents} cents"),
        // Was it my sku, or did the whole batch fail? The type cannot say.
        Err(Error::Task(error)) => format!("failed: {error}"),
        Err(other) => format!("not priced: {other}"),
    }
}
```

One variant fewer, but `E: Clone` lands on every accumulator user, the usual
workaround (`Arc<E>`) leaks into per-item errors that never needed sharing, and
"my item failed" is indistinguishable from "the batch failed".

### Comparison

| Criterion | A flat `Error<E>` | B nested | C `From<Rejected>` | D `BoxError` |
| --- | --- | --- | --- | --- |
| Simple-path ergonomics | One `?` (works with `anyhow`) | `??` | One `?` | One `?` |
| Advanced power | Exhaustive `match`, stages | Two matches | Lost unless user keeps it | Downcasts |
| Type-system friction | `Error<E>` in signatures | Nested types | Trait impl per error type | None, but untyped |
| Ecosystem fit | deadpool `PoolError<E>`, failsafe `Error<E>` | `timeout` | `reqwest-middleware` | tower/axum |
| Testability | `matches!` | `matches!` twice | Depends on user | Downcast in tests |
| Invariant safety | D-185 exact: cause in `Task(E)` | Cause beside, not wrapped | Library categories erased | Categories erased |

For the accumulator's whole-batch case, between the two flat-enum shapes:

| Criterion | A `BatchFailed { error: Arc<E> }` | E reuse `Task(E)` |
| --- | --- | --- |
| Bound on `E` | `Send + Sync + 'static` | `Clone + Send + 'static` |
| Real errors (`reqwest`, `tokio_postgres`, `sqlx`, `anyhow`) | Used as they are | Wrapped in `Arc` by the user, everywhere |
| Caller can tell item from batch failure | Yes, by variant | No |
| Compensation (`ItemOutcome::BatchFailed`) | Same `Arc<E>` the caller saw | A clone |
| Cost | One more variant | None |

### Decision

`run` returns `Result<T, limitful::Error<E>>`. `Error<E>` is one flat
`#[non_exhaustive]` enum for every utility: `QueueFull`, `WaitingRoomFull`,
`DeadlineUnreachable`, `TimedOut { stage }`, `Cancelled { stage }`,
`AlreadyQueued { key }`, `InvalidJobOptions { reason }`,
`ContractViolation { reason }`, `Closed`,
`UnmatchedGroup { group }`, `GroupCapacityReached { max_active_groups }`,
`InvalidGroupConfiguration { group, reason }`,
`BatchFailed { batch_id, error: Arc<E> }` (accumulators only: the whole batch
failed, and every caller in it receives the same shared error),
`RetryExhausted { errors, ended_by }`, and `Task(E)` (your own failure — for an
accumulator, this item's own result). Accumulators therefore require
`E: Send + Sync + 'static` and never `E: Clone`. `is_rejection()` is true exactly for the admission refusals — the
variants a `JobRejected` event reports (`QueueFull`, `WaitingRoomFull`,
`DeadlineUnreachable`, `AlreadyQueued`, `InvalidJobOptions`, `Closed`,
`UnmatchedGroup`, `GroupCapacityReached`, `InvalidGroupConfiguration`); a job that
timed out or was cancelled before it started is not a rejection, and
[controller.md](./controller.md#errors-and-outcomes) tabulates which variants
mean the work started and which are worth retrying. It implements `Display`, `Clone`
when `E: Clone`, and `std::error::Error` when `E: std::error::Error`. A
message never repeats what `source()` returns: `Task(E)` shows the task
error's own message and passes on the task error's `source()`, while
`BatchFailed` shows only its own message and returns its cause from
`source()` (changed after the foundations review, R02-16;
before it `Task` printed "the task failed: " plus the cause and also returned
the cause from `source()`, so a chain report named it twice). Of the two contract spellings, `Closed` and
`Task(E)` are used. Configuration errors are the separate `ConfigError`
([RS-004](#rs-004-how-are-utilities-constructed-and-validated)). A panic in
inline work unwinds into the caller as it would without Limitful — taking
sibling futures joined in the same task with it — while the controller
releases the slot and reports `JobOutcome::Panicked`; a panic in `spawn`ed
work is resumed only in the task that awaits its `JobHandle`.

### Why

- **Your error stays typed and reachable.** `Error::Task(E)` holds the value
  your future returned, so `match` reaches `GatewayError::Declined` directly —
  exactly the "wrapped cause" D-185 requires. Its message and `source()` are
  the task error's own.
  Database pools (`PoolError<E>`) and other Rust libraries that run your work
  report errors the same way.
- **One vocabulary everywhere.** Every utility and adapter returns the same
  enum, so a handler that maps `QueueFull` to 503 works for rate, throughput,
  grouped, and dynamic controllers, and for retry output.
- **The simple path stays one `?`.** `Error<E>` implements `std::error::Error`
  when `E` does, so `?` then converts it into `anyhow::Error` or `Box<dyn Error>`
  without a single extra line. `Box<dyn Error>` and `anyhow::Error` do not
  implement that trait, so an `E` of either type needs a `map_err` with
  [a small function](./controller.md#when-your-error-is-boxed-or-anyhowerror).
- **A shared failure is shared, not cloned.** A batch that fails fails for
  every caller at once; handing each of them the same `Arc<E>` as
  `BatchFailed` tells them it was the batch, not their item, and keeps
  `E: Clone` off every accumulator. The round-1 shape (Option E) cost every
  real user an `Arc` around their error type — the devil's-advocate review
  (DA-RS-005) argued this and it holds.
- **Retry needs no second type.** `RetryExhausted { errors: Vec<Error<E>>, ended_by: Option<Box<Error<E>>> }`
  keeps every attempt's error in order (D-017), and because it is the same
  `Error<E>`, retry output can be fed back into controllers and matched the
  same way.

### Consequences

- Infallible work writes `Ok::<_, Infallible>(value)` or uses its own error
  type; there is no separate `run` for plain values.
- Variants that one utility never returns (for example `GroupCapacityReached`
  or `BatchFailed` from `RateController`) still appear in the type;
  `#[non_exhaustive]` already forces a wildcard arm.
- `BatchFailed` is not a rejection (`is_rejection()` is false): the batch ran.
  Its `source()` is the shared error.

### What would change this decision

If the owner wants per-utility error types, each utility can expose a
narrower enum with `From` into `Error<E>`; the flat type would stay as the
common currency.

## RS-006 How does retry compose with a controller?

**Status:** Proposed; the `DeferredRetryQueue` part is superseded by [RS-022](#rs-022-what-ships-in-rust-v1) · **Affects:** [retry-decorator](./retry-decorator.md), every controller page

### Context

Retry must live **outside** the controller so each attempt re-enters
admission and backoff holds no slot (INV-6,
[D-015](../../decisions.md#d-015-awaited-retries-re-enter-normal-admission)).
Cancellation is terminal (INV-5), errors aggregate (D-017), and the
classification vocabulary is shared with adaptive capacity
([D-141](../../decisions.md#d-141-one-outcome-classification-vocabulary-is-shared-with-the-retry-predicate)).
Rust's popular retry crate, backon, is an extension trait on closures.

### Options

#### Option A — a reusable `Retry<E>` policy that runs a closure

```rust
use limitful::{Error, RateController, Retry};
use std::time::Duration;

pub async fn profile(
    limit: &RateController,
    api: &Api,
    id: &str,
) -> Result<Profile, Error<ApiError>> {
    let policy = Retry::new(); // 3 attempts, a fixed 100 ms (D-249)
    // Each attempt calls run() again: it re-enters admission and holds no slot while waiting.
    policy.run(|| limit.run(api.profile(id))).await
}

// --- application types assumed by this example ---
pub struct Api;
pub struct Profile;
#[derive(Debug, thiserror::Error)]
#[error("profile API error")]
pub struct ApiError;
impl Api {
    async fn profile(&self, id: &str) -> Result<Profile, ApiError> {
        todo!()
    }
}
```

#### Option B — a backon-style extension trait on closures

<!-- dx: fragment -->
```rust
use limitful::RetryExt; // must be imported before `.retry` exists on closures

pub async fn profile(limit: &RateController, api: &Api, id: &str) -> Result<Profile, Error<ApiError>> {
    (|| limit.run(api.profile(id)))
        .retry(Retry::new()) // policy built per call site
        .await
}
```

Fluent and familiar to backon users, but the policy is rebuilt or cloned at
every call site, and the trait must be imported to discover the feature.

#### Option C — a retry option inside the controller

<!-- dx: fragment -->
```rust
pub fn profile_limit() -> Result<RateController, ConfigError> {
    RateController::builder(8)
        .max_queued(100)
        .attempts(3) // D-004 forbids this: a RateController never runs a job twice
        .retry_delay(Duration::from_millis(100))
        .build()
}

pub async fn profile(limit: &RateController, api: &Api, id: &str) -> Result<Profile, Error<ApiError>> {
    limit.run(api.profile(id)).await // repeat attempts hidden inside admission: does a backoff keep the slot?
}
```

The shortest call site, but the order of retry and admission is invisible,
and the natural implementation keeps the slot through every backoff (INV-6).

#### Option D — tower's `retry::Policy` layer around a `ControllerLayer`

<!-- dx: fragment -->
```rust
pub async fn profile(limit: RateController, api: Arc<Api>, id: String) -> Result<Profile, BoxError> {
    let service = ServiceBuilder::new()
        .retry(ProfileRetryPolicy { attempts_left: 2 }) // a tower::retry::Policy you implement
        .layer(ControllerLayer::new(limit))
        .service_fn(move |id: String| { let api = api.clone(); async move { api.profile(&id).await } });
    // Policy::retry(&mut self, &mut Req, &mut Result<Res, E>) sees only the latest error,
    // and the request type must be Clone so it can be re-sent.
    service.oneshot(id).await
}
```

Native inside a tower stack, but every attempt's error except the last is
lost (D-017 needs all of them), and cancellation-is-terminal must be
re-implemented in each policy.

### Comparison

| Criterion | A `Retry` policy | B extension trait | C inside controller | D tower `retry` |
| --- | --- | --- | --- | --- |
| Simple-path ergonomics | `policy.run(\|\| ...)`; `Retry::new()` has working defaults | `(\|\| ...).retry(p)` | One option | Needs a `Service` |
| Advanced power | Classify, schedules, jitter, hooks | Same | Hidden ordering | `Policy` trait |
| Type-system friction | `FnMut() -> Fut` | Same + trait import | None | `Clone` requests |
| Ecosystem fit | backon semantics | backon syntax | None | tower |
| Testability | Clock-injected backoff | Same | Same | tower mocks |
| Invariant safety | Order visible; INV-5/6 enforced | Same | Holds slot across backoff (INV-6) | Last error only (D-017) |

### Decision

`limitful::Retry<E>` is a reusable, `Clone` policy value. `policy.run(|| ...)`
runs a closure returning `Result<T, Error<E>>` and returns the same type, so
it composes with `controller.run`, `Controlled::call`, and accumulator
`submit` without adapters. Plain futures enter with
`.map_err(Error::Task)`. By default only `Error::Task` is retried, and a
classifier may opt in the failures listed by
[D-250](../../decisions.md#d-250-what-retry-treats-as-an-ordinary-failure);
`Cancelled`, `Closed` and the other terminal errors never reach it
([retry-decorator.md](./retry-decorator.md#how-it-behaves)). Fire-and-forget
retry is a spawned task running the policy. Option D is not shipped;
`limitful-tower` users retry outside the service call.

**Which failures are terminal** follows D-250:

- Never shown to `classify`: `Cancelled`, `Closed`, `InvalidJobOptions`,
  `InvalidGroupConfiguration`, and the caller's deadline, which is
  `DeadlineUnreachable` and a missed deadline (below). `ContractViolation` is
  terminal too; D-250 does not list it, and it is a bug in a batch function.
- A nested `RetryExhausted`, which D-250 lets a classifier opt in, is terminal
  when one of the failures above ended the inner retry (its `ended_by`): a
  closed controller and the caller's deadline stay "never overridable" one
  level up. One that only ran out of attempts may be opted in.
- `AlreadyQueued` and `UnmatchedGroup` are admission refusals. They are not
  retried by default, and a classifier may opt them in. An earlier text of
  this record kept them terminal because "a retry cannot usefully change any
  of them". That was wrong: a duplicate is accepted as soon as its twin has
  started.
- A controller reports a missed start deadline as `TimedOut { stage:
  QueueWait }` wherever the job waited, in the queue or for room in it, the
  same error as its own `queue_wait_timeout`. `Retry` tells them apart by time: when the error
  arrives and the attempt's deadline (the `at` instant, or the attempt's start
  plus `within`) has passed on the policy's clock, it is the caller's deadline
  and terminal. Before that it is the controller's timeout, which a classifier
  may opt in.
- The deadline is about the start. Only an attempt that timed out waiting can
  have missed it. Any other failure that arrives after an `at` deadline is
  classified and counted like every failure, and the budget only refuses the
  wait that would follow.

**A choice for the owner.** `StartDeadline::within` restarts for every attempt,
so one attempt that misses it ends the operation, but the deadline does not
bound the operation as a whole. D-250 does not say which of the two a relative
deadline means under retry.

**A known gap.** Telling the two timeouts apart by time errs in two cases: an
attempt that started in time, in which a second controller timed out after the
deadline, and a closure that did slow work before it submitted, so that the
controller counted `within` from a later moment. In both the timeout is taken
for the missed deadline, and the operation ends early. `Retry` cannot do
better with what it sees. The engine knows which limit expired; when it says
so, in the error or by a signal inside the crate, the guess can go.

**What a stopped retry returns.** One rule is above the others: the result
never says "nothing started" once an attempt may have run. An attempt may have
run unless its error is a refusal, a waiting-stage timeout or a cancellation
before the start. `Retry` sees nothing but the error.

- A declined failure, by the classifier or by the default rule, is returned as
  it is when it is the only failure. After earlier failures the result is
  `RetryExhausted { errors, ended_by: None }` with every error, oldest first,
  and the declined one last ([RD-009](../../testing.md#retrydecorator-rd);
  D-017 leaves this open).
- A cancellation is terminal
  ([D-012](../../decisions.md#d-012-cancellation-is-terminal-during-retry)) and
  always a plain `Cancelled`, whoever cancelled. Its stage is `Executing` once
  an attempt may have run: for a cancelled backoff, for a later attempt that
  was withdrawn from the queue, and for a token that fired while an attempt
  failed. In that last case `classify` is not asked and no wait is announced;
  a value that arrives all the same is returned. While nothing may have run,
  the stage is the cancelled attempt's own, and `PreAdmission` for a cancelled
  backoff. A `Cancelled` cannot carry the earlier errors, and no new public
  type was added for them: they are in the events only.
- Any other terminal failure is returned as itself while no attempt may have
  run. After that, one that says its own job never started (`Closed`,
  `DeadlineUnreachable`, a missed deadline, `InvalidJobOptions`,
  `InvalidGroupConfiguration`) is the `ended_by` of
  `RetryExhausted { errors, ended_by }`. `errors` holds one error per attempt
  and nothing else, so its length is the number of attempts made
  ([D-010](../../decisions.md#d-010-the-retry-budget-is-named-attempts-and-includes-the-initial-execution));
  the message counts those and names `ended_by`, and `source()` is the last
  attempt's error. `Error::is_rejection()` on the result is therefore `true`
  only if no attempt started. That holds as far as the attempts' errors tell:
  an attempt that flattens two controllers and does work of its own between
  them hides that work behind the inner refusal, which `Retry` cannot see.
- A `ContractViolation` is returned as itself also after earlier attempts. It
  is a bug in a batch function, not an exhausted retry, and says by itself
  that work ran; the earlier errors are then in the events only.
- An `at` deadline ends retrying between two attempts with
  `DeadlineUnreachable` when the next backoff would end after it, and with
  `TimedOut { stage: PreAdmission }` when the backoff's timer fired late. Both
  follow the rule above: alone while nothing may have run, the `ended_by` of
  `RetryExhausted` after that.

An earlier text of this record said that these results are the ones of the
TypeScript binding. They are not. TypeScript reaches its deadline results only
before a task has started, and Rust took them over without that condition, so
a request that was sent could be reported as not sent.

**Differences from the TypeScript binding.** For the same program the two
bindings can return different results. No record settles these; they are for
the owner. The TypeScript side was read in its retry engine, not run. [retry-decorator.md](./retry-decorator.md#the-same-program-a-different-result)
has the whole table.

1. Scope of the deadline. TypeScript: until the first attempt has started.
   Rust: `at` counts for every attempt, `within` for each attempt by itself.
2. A relative deadline. TypeScript: one budget from the call; attempts that
   were refused get what is left. Rust: `within` starts again every time.
3. Exactly at the deadline. TypeScript: too late. Rust: on time, as its
   controllers are.
4. Terminal failures. TypeScript: `cancelled`, `controller-closed`,
   `invalid-call-options`; a classifier may repeat `deadline-unreachable`.
   Rust: also `DeadlineUnreachable`, `InvalidGroupConfiguration`,
   `ContractViolation` and a missed deadline.
5. A terminal failure after an attempt ran. TypeScript: returned as itself,
   `controller-closed` included. Rust: `Closed`, a refusal or a deadline is
   the `ended_by` of `RetryExhausted`.
6. A later attempt cancelled in the queue after work ran. TypeScript:
   `cancelled` with the stage `queued`. Rust: `Cancelled { stage: Executing }`.
7. The token fires during an attempt that ignores it. TypeScript: answers
   `cancelled` at once and lets the task go on, so a value is lost. Rust:
   waits for the attempt and returns a value; a failure becomes `Cancelled`.
8. Errors of a controller nested inside the attempt. TypeScript looks through
   them. Rust sees them only if the attempt flattens them.
9. A policy function that fails. TypeScript: the result `retry-policy-threw`
   with the errors so far. Rust: the panic unwinds into the caller.
10. Smaller ones: TypeScript announces `attempt-failed` only, gives
    `retry-exhausted` a `reason` and an attempt count, shows the classifier
    every error so far, uses one job id for all attempts and reports a cancel
    reason. Rust has no `reason`, no earlier errors for the classifier and no
    cancel reason; its attempt count is `errors.len()`, its events carry one
    `operation_id` for all attempts (TypeScript's `callId`) while each
    attempt's job gets a new id unless `JobOptions::id` sets one. It announces
    how an operation ended, and clamps a random source that leaves its range.

The two agree that a cancelled backoff is `Executing` once work ran and
`PreAdmission` after refusals only, and that a cancellation wins over a
deadline that has passed.

**Not in Rust v1: `retry_priority`.** The three modes of
[D-016](../../decisions.md#d-016-retry-scheduling-priority-is-configurable) are
the matrix rows RD-017 to RD-020, which are blocked: arbitration against queued
work and the guarantee against starvation are undecided, and
[D-112](../../decisions.md#d-112-priority-is-optional-banded-and-protected-by-aging)
asks whether the modes should become `JobOptions::priority`. A caller sets that
priority from `attempt.attempt`
([recipe](./retry-decorator.md#not-in-rust-v1-retry-priority-modes)).

Construction ([D-249](../../decisions.md#d-249-retry-with-no-arguments-uses-a-fixed-default-delay)):

- `Retry::new()` (also `Default`) is 3 attempts with a fixed 100 ms delay and
  no jitter. `Retry::with_delay(d)`, `Retry::with_backoff(|ctx| ..)` and
  `Retry::with_backoff_schedule(|| iterator)` (so backon's builders plug in
  with no dependency) choose the wait. A fixed delay and a backoff function
  together cannot be written. Until D-249 the delay was required, and the type
  after `attempts(n)` had no `run`.
- `.attempts(n)` changes the count and panics when `n == 0`, like
  `slice::chunks(0)`, because a literal zero is a programming error.
  `.try_attempts(n)` returns `Result<Retry<E>, ConfigError>` for values read
  from configuration.
- `classify`, `random`, `clock`, and `on_event` chain too; omitted, they mean
  the D-250 default, random numbers from the standard library's seeded hasher,
  `TokioClock`, and no hook. `random` is the source of `RetryContext::random()`,
  which a backoff function calls for jitter; it does not reach a schedule.
- The future of `run` is `Send` when the closure, its futures and `T` are, and
  `E` is `Send + Sync`: the errors kept between attempts can hold a batch's
  shared `Arc<E>`. With the default clock a backoff outside a tokio runtime
  panics; an injected `Clock` is used instead.
- `E` is inferred from the closure passed to `run`, which comes last. A
  `classify` or backoff that calls a method on the error, or a policy built
  before it is used, names it: `Retry::<reqwest::Error>::new()`; otherwise
  rustc reports E0282 (DX round 2, S1).
- `DeferredRetryQueue` is not in Rust v1
  ([RS-022](#rs-022-what-ships-in-rust-v1)).

Both nesting orders work
([D-261](../../decisions.md#d-261-a-controller-accepts-a-retrying-function-in-every-binding));
the docs show retry outside the controller first.

Per-call cancellation and job metadata use `policy.run_with(JobOptions, |attempt| ...)`.
The options' token interrupts a backoff at once
([D-012](../../decisions.md#d-012-cancellation-is-terminal-during-retry)),
is checked before every attempt, and is copied with the id and deadline into
`attempt.job_options()`. `StartDeadline::at` is therefore one absolute budget
across attempts; `StartDeadline::within` restarts at each submission.

### Why

- **The order is visible where it matters.** In `policy.run(|| limit.run(..))`
  the retry is literally outside the controller, so a reader can see that each
  attempt queues again and that no slot is held while waiting (INV-6). Hiding
  retry inside the controller (Option C) makes that order invisible and is
  forbidden by D-004 anyway.
- **A policy is configured once and reused**, the way a service keeps one HTTP
  client or one connection pool in its state. An extension trait (Option B)
  pushes policy construction to every call site and needs an import to be
  discovered.
- **Every attempt's error survives.** `Retry` returns
  `RetryExhausted { errors, .. }` with all attempts (D-017) and stops at once on
  cancellation (INV-5). tower's retry layer (Option D) sees only the latest
  error and knows nothing about terminal cancellation.
- **It composes with everything that returns `Result<T, Error<E>>`**:
  `controller.run`, `Controlled::call`, and accumulator `submit` plug in with
  no adapter.

### Consequences

- The closure re-creates its future per attempt, so captured inputs must be
  borrowable or `Clone`. This is also why `Retry::run` takes a closure while
  `controller.run` takes a future: a future runs once, a retry needs a new
  one per attempt.
- One policy is typed by one error type. A service retrying calls with
  different error types keeps one policy per dependency, which is how such
  policies are usually organized anyway; typed `classify` (matching
  `PspError::RateLimited { retry_after }`) is the feature that costs it.
- Caller cancellation, the deadline and a priority for repeat attempts are
  reached through `run_with(options, |attempt| ...)`; plain `run(|| ...)` is
  `run_with(JobOptions::new(), |_| ...)`.
- A caller that matches on a declined failure after a retry
  (`Err(Error::Task(..))`) must also look at the last of
  `RetryExhausted { errors, .. }`, because that is where it sits when earlier
  attempts failed. `Closed`, a refusal and a deadline are in `ended_by` once
  an attempt may have run.
- `errors` is one entry per attempt in every case. An earlier shape put the
  deadline that refused the next backoff at its end, which made the message
  count an attempt that was never made and hid the real failure from
  `source()`; `ended_by` was added for it before the first release.
- A cancelled backoff after a failure that left no trace still reports
  `Executing`. That errs on the side of "the outcome is unknown", because
  `Retry` cannot know which failures of the caller leave no trace.
- `RetryEvent<'_, E>` borrows the attempt's error; hooks that forward events
  copy them into owned values ([retry-decorator.md](./retry-decorator.md#observability)).

### What would change this decision

If backon adds aggregated errors and a terminal-error hook, Limitful could
document it as a drop-in alternative to `Retry`.

## RS-007 How does Rust cancellation map onto D-182?

**Status:** Accepted ([D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped)) · **Affects:** [README](./README.md#runtime-model), [controller](./controller.md#cancellation-and-deadlines), every controller page

**History.** The first version was a proposal: inline `run` plus `spawn`, with a
token that let running work finish, as
[D-182](../../decisions.md#d-182-queued-cancellation-wins-the-caller-outcome-without-stopping-running-work)
required, and only a dropped `run` stopping it. D-248 replaced that part of
D-182: a caller's cancellation stops running work in every binding.

### Context

D-182 said: a caller cancellation removes queued work; once execution starts,
the work runs to completion and its result is discarded. D-248 says: a caller's
cancellation aborts the work's token or signal at once. A Rust future that
Limitful runs has no signal of its own, so "abort" has to be chosen.

Rust has two cancellation mechanisms:

1. **Dropping a future.** It is never polled again; its state is destroyed at
   the last `.await`. This is how `tokio::time::timeout`, `select!`, and axum
   (when a client disconnects) cancel. If `run` executes inline, dropping its
   future necessarily **stops** the work — the library cannot keep polling a
   future it no longer owns.
2. **A cooperative signal**, `tokio_util::sync::CancellationToken`, which the
   library can observe without destroying the work.

Running the work somewhere the caller does not own (a spawned task) is the only
way to let it complete after the caller gave up, and that requires
`Send + 'static`.

### Options

#### Option A — inline `run` only; dropping it is a hard cancel

<!-- dx: fragment -->
```rust
// Only run() exists: there is no way to say "finish this even if I stop waiting".
pub async fn export_inline(limit: &RateController, store: &Store, client_gone: CancellationToken) -> Result<Report, Error<StoreError>> {
    tokio::select! {
        report = limit.run(store.build_report()) => report,
        // The client left: dropping the run future stops polling the half-built
        // report, and nothing else is offered.
        () = client_gone.cancelled() => Err(Error::Cancelled { stage: CancelStage::Executing }),
    }
}
```

#### Option B — detached execution only (every job is spawned)

<!-- dx: fragment -->
```rust
// run() always spawns a task: work can outlive its caller on every path, but the
// job must be Send + 'static, so nothing can be borrowed from the request.
pub async fn export(limit: &RateController, store: Arc<Store>, client_gone: CancellationToken) -> Result<Report, Error<StoreError>> {
    let options = JobOptions::new().cancellation(client_gone);
    // `store` must be an Arc cloned into the task; `&Store` would not compile.
    limit.run_with(options, async move { store.build_report().await }).await
}
```

#### Option C — inline `run` plus a detached `spawn`

```rust
use limitful::{CancellationToken, Error, JobOptions, RateController};
use std::sync::Arc;

pub async fn export_inline(
    limit: &RateController,
    store: &Store,
    client_gone: CancellationToken,
) -> Result<Report, Error<StoreError>> {
    // Token while queued: removed, Err(Cancelled { stage: Queued }).
    // Token while running: the work future is dropped, and the caller gets
    // Err(Cancelled { stage: Executing }) at once.
    limit
        .run_with(
            JobOptions::new().cancellation(client_gone),
            store.build_report(),
        )
        .await
}

pub async fn export_detached(limit: &RateController, store: Arc<Store>) {
    // Nobody can cancel this one by leaving: detach the handle and it runs to the end.
    limit
        .spawn(async move { store.build_report().await })
        .detach();
}

// --- application types assumed by this example ---
pub struct Store;
pub struct Report;
#[derive(Debug, thiserror::Error)]
#[error("store error")]
pub struct StoreError;
impl Store {
    async fn build_report(&self) -> Result<Report, StoreError> {
        todo!()
    }
}
```

Dropping the inline `run` future removes queued work (INV-7) and drops running
work. Effects the work already started outside its own future may still
complete.

#### Option D — a token that stops running work

<!-- dx: fragment -->
```rust
// The token behaves like dropping: the caller gets Cancelled { Executing } at once
// and the half-built report is never polled again.
pub async fn export(limit: &RateController, store: &Store, client_gone: CancellationToken) -> Result<Report, Error<StoreError>> {
    let options = JobOptions::new().cancellation(client_gone);
    limit.run_with(options, store.build_report()).await
}
```

### Comparison

| Criterion | A inline only | B spawn only | C inline + spawn | D token = drop |
| --- | --- | --- | --- | --- |
| Simple-path ergonomics | Best (borrows) | `Arc` + `move` everywhere | Best by default | Best |
| Work outliving its caller | No | Every job | `spawn`, on request | Orthogonal |
| Type-system friction | None | `Send + 'static` always | Only on `spawn` | None |
| Ecosystem fit | `timeout`, `Semaphore` | `tokio::spawn` | Both idioms | `select!` |
| Meets D-248 | Only by drop | Needs an abort too | With D's token rule | Yes |

### Decision

**Option C, with Option D's token rule.**

- `run`/`run_with` execute inline. `spawn`/`spawn_with` run the job as a tokio
  task (`Send + 'static`).
- A caller cancels by firing `JobOptions::cancellation(token)`, calling
  `JobHandle::cancel()`, or dropping the `run` future. Queued work is removed.
  Running work is **dropped**: never polled again, as on an execution timeout.
  A token or `cancel()` answers `Cancelled { stage: Executing }` at once, the
  slot is released because the work has ended, and a
  `JobFinished { outcome: Cancelled { stage: Executing, .. } }` event announces
  it. No path keeps polling after a caller cancels.
- To let work finish when the caller leaves, `spawn` it and detach or drop the
  `JobHandle`. Dropping a handle never cancels.
- Dropping means "no further polls", not "no further effects": a task the work
  spawned, a `spawn_blocking` closure, or a request a server already received
  may still complete. A poll already running finishes first.
- An execution timeout drops the work future too
  ([D-035](../../decisions.md#d-035-timeout-scopes-are-distinct-per-lifecycle-stage)),
  returns `TimedOut { stage: Execution }`, and releases the slot. For a write,
  that outcome is ambiguous, and the docs label it for reconciliation.

### Why

- **Dropping is how Rust cancels.** `select!`, `tokio::time::timeout`, and axum
  (when a client disconnects) all drop. With a token meaning the same thing,
  one rule covers every caller cancellation.
- **Keeping work alive needs a task of its own.** Only a spawned task outlives
  its caller, and it must own its data (`Send + 'static`). Making that the only
  mode (Option B) would cost every simple call the ability to borrow.

### Consequences

- Docs must teach: "need the work to finish even if the caller leaves? `spawn`
  it and detach; do not give it the caller's token".
- A cancelled write has an unknown outcome: send an idempotency key.
- Blocking work stays under its job only while the job awaits it: start
  `spawn_blocking` inside the job and await its `JoinHandle` there. It is not
  interrupted by a cancel.

### What would change this decision

A new decision that running work must survive its caller's cancellation. Stable
`AsyncDrop` would not change anything: it runs cleanup, it does not keep a
dropped computation alive.

## RS-008 How do lifecycle and shutdown work without async Drop?

**Status:** Proposed; revised 2026-12-22 for [D-241](../../decisions.md#d-241-a-drain-may-escalate-to-cancel-pending-never-the-reverse) (a later `CancelPending` escalates a drain; the first mode no longer wins) and for [D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped) (graceful shutdown period; the owner confirmed the drain reading on 2027-01-02) · **Affects:** every stateful utility page

### Context

[D-070](../../decisions.md#d-070-shutdown-is-either-drain-or-cancel-pending)
defines drain and cancel-pending; INV-10 rejects new work once shutdown
begins.
[D-241](../../decisions.md#d-241-a-drain-may-escalate-to-cancel-pending-never-the-reverse)
adds what a second request with the other mode does: cancel-pending during a
drain escalates it, and a drain after cancel-pending changes nothing. Rust
cannot run async cleanup in `Drop` (`AsyncDrop` is nightly). C# added a
`ShutdownTimeout` option ([D-227](../../decisions.md#d-227-c-shutdown-waits-for-running-work-only-up-to-a-timeout)).

### Options

#### Option A — `close(mode)` (sync, idempotent) + `closed().await`

```rust
use limitful::{RateController, Shutdown};
use std::time::Duration;

pub async fn shutdown(limit: &RateController) {
    limit.close(Shutdown::Drain); // returns at once; new work now fails with Error::Closed
    // Bound the wait yourself, the same way you bound any future.
    if tokio::time::timeout(Duration::from_secs(30), limit.closed())
        .await
        .is_err()
    {
        // Still draining after 30 s: give up on the backlog (D-241).
        limit.close(Shutdown::CancelPending); // queued jobs are cancelled now (D-248 for running ones)
    }
}
```

#### Option B — `async fn close(mode)` that waits (TypeScript shape)

<!-- dx: fragment -->
```rust
pub async fn shutdown(limit: &RateController) {
    // Begins and waits in one call: nothing is refused until this future is polled,
    // so a signal handler that cannot await yet keeps admitting new payments.
    let drained = tokio::time::timeout(Duration::from_secs(30), limit.close(Shutdown::Drain)).await;
    if drained.is_err() {
        // The timeout dropped the close future: is shutdown still in progress?
        eprintln!("payments still draining after 30 s");
    }
}
```

One call, the TypeScript shape, but "stop admitting" happens only when the
future is first polled, and dropping it (as `timeout` does) leaves it unclear
whether shutdown continues.

#### Option C — shutdown when the last handle is dropped

<!-- dx: fragment -->
```rust
pub async fn shutdown(limit: RateController) {
    // Dropping the last handle starts a drain on a hidden task...
    drop(limit);
    // ...that nothing can await or bound: there is no handle left to ask
    // whether the queued payments finished before the process exits.
    tokio::time::sleep(Duration::from_secs(30)).await; // a guess, not a wait
}
```

Zero calls in the happy path, but the drain is invisible, unbounded, and
racy, and a handle dropped by accident shuts the controller down.

#### Option D — a `shutdown_timeout` option (C# D-227)

<!-- dx: fragment -->
```rust
pub fn payments_limit() -> Result<RateController, ConfigError> {
    RateController::builder(32)
        .max_queued(2_000)
        .shutdown_timeout(Duration::from_secs(30)) // the bound is fixed when the controller is built
        .build()
}

pub async fn shutdown(limit: &RateController) {
    limit.close(Shutdown::Drain);
    limit.closed().await; // waits at most 30 s, whatever the deployment's grace period is today
}
```

The C# shape (D-227): one option, but the bound is chosen at construction,
not by the code that knows the remaining grace period, and it duplicates what
`tokio::time::timeout` already does.

### Comparison

| Criterion | A `close` + `closed` | B async `close` | C drop | D option |
| --- | --- | --- | --- | --- |
| Simple-path ergonomics | Two calls | One call | Zero calls | One option |
| Advanced power | Begin now, wait elsewhere; compose `timeout`/`select!` | Must await to begin | None | Fixed policy |
| Type-system friction | None | None | Hidden task | None |
| Ecosystem fit | `TaskTracker::close`/`wait`, `Semaphore::close` | TS | Anti-pattern | .NET host |
| Testability | Deterministic | Deterministic | Racy | Clock-driven |
| Invariant safety | INV-10 at `close` | Same | Unannounced | Same |

### Decision

Every stateful utility has `close(Shutdown::Drain | Shutdown::CancelPending)`
— synchronous, and safe to call more than once — and `closed()`, a future that
resolves when shutdown has finished. A second call follows
[D-241](../../decisions.md#d-241-a-drain-may-escalate-to-cancel-pending-never-the-reverse):

| First call | Later call | Effect of the later call |
| --- | --- | --- |
| `Drain` | `CancelPending` | Escalates: every job still queued is cancelled at once, announced as cancelled by shutdown. Running jobs are dropped when the grace period that began with the drain ends, or at once if there is none |
| `CancelPending` | `Drain` | None: a cancelled job is never restored |
| either | the same mode | None |

The first version of this record let the first mode win, so a later
`CancelPending` did nothing; D-241 replaced that rule. There is no new API:
escalation is another `close(Shutdown::CancelPending)` call. `ParallelWorkers`,
`Probe`, and `ProbeScheduler` have no pending queue, so their `close()` takes
no mode.

**Running work at shutdown (D-248).** The rate and throughput builders and both
group policies take `graceful_shutdown_period(Duration)`. It has no default, and
zero is `ConfigError::Invalid`. It counts from the first `close` call.

| Mode | With a period | With none |
| --- | --- | --- |
| `CancelPending` | Queued jobs are cancelled at once. Running work gets the period, then is dropped with `Cancelled { stage: Executing }`. Work that finishes within the period returns its own result | Queued jobs are cancelled and running work is dropped at once |
| `Drain` | Queued and running jobs complete. When the period ends, running work is dropped and jobs still queued are cancelled | Queued and running jobs complete, without a limit |

`CancelCause::Shutdown` marks these events. D-248 also says that with no period
a system cancel aborts running work at once, and names drain; read literally that
would contradict D-070 and LC-001, which it does not supersede. The owner decided
it on 2027-01-02: a drain lets running work finish, and with no period it waits
for the work; `CancelPending` stops it. We also read the period as follows: work
that finishes within it returns its own result, not `Cancelled`: **awaiting the
owner**.

The library never listens for process signals. The application decides what each
signal means and calls `close` itself
([recipe](./controller.md#process-signals)).

Accumulators have no grace period:
[D-187](../../decisions.md#d-187-accumulator-item-and-instance-signals-have-distinct-effects)
stands, and `close(CancelPending)` fires the batch's cancellation token at once.

The period bounds running work, not the wait: to bound the wait, wrap
`closed()` in `tokio::time::timeout`. Dropping the last handle does nothing asynchronous;
every queued or running job holds a handle, so when the last one drops there
is nothing left to drain.

**Task-owning utilities and the last-owner signal.** `ParallelWorkers`,
`Probe`, and `ProbeScheduler` run loops on tasks they spawned, so "the last
handle disappeared" cannot be detected by counting all references: the loop
itself must hold the shared state. The rule is:

- The spawned tasks hold the internal state, **never a user handle**. Every
  user-facing handle (each `Clone`) shares one drop guard.
- When the **last user handle** drops, the guard calls `close()`
  synchronously — the same graceful close as calling it by hand: no new
  invocation or refresh starts, current worker calls finish, an in-flight probe
  read is dropped. Nobody can await `closed()` any more, so this is a detached
  graceful stop, never an abort of a running call (INV-8).
- The handles are `#[must_use]`, so `let _ = ParallelWorkers::builder(..).spawn()?;`
  warns instead of silently stopping the pool.
- A work or read closure that captures **its own** utility's handle keeps the
  guard alive and the loop running until someone calls `close()`. The docs say
  not to do it; a worker gets what it needs from `WorkerContext`.

### Why

- **Rust cannot await in `Drop`.** Async cleanup needs a future someone awaits,
  so shutdown must be an explicit call; dropping a handle (Option C) could only
  start an invisible drain nobody can wait for.
- **Stopping and waiting are separate moments.** A signal handler must refuse
  new work immediately, without awaiting anything; the code that waits for the
  drain often runs elsewhere. A synchronous `close(mode)` plus an awaitable
  `closed()` gives each its own call — the same split as tokio-util's
  `TaskTracker` (`close()` then `wait()`).
- **The caller picks the bound.** `tokio::time::timeout(d, limit.closed())`
  bounds the wait with the tool every Rust developer already uses, at the
  moment the remaining grace period is known, so no `shutdown_timeout` option
  (Option D) is needed.
- **Repeating `close` is harmless, and escalating needs no new call.** The
  same mode twice changes nothing, so several shutdown paths can call it
  without coordinating. A later `CancelPending` is how an operator gives up
  on the backlog when a deadline nears — the same step as Go's
  `http.Server.Shutdown` followed by `Close` — and a later `Drain` can never
  undo it. (Until D-241 the first mode won, and this escalation was not
  possible.)

### Consequences

- Escalation from drain to cancel-pending is offered through the same
  `close` call
  ([D-241](../../decisions.md#d-241-a-drain-may-escalate-to-cancel-pending-never-the-reverse)).
  This replaces the first version's consequence, "escalation is not offered",
  which waited on question 24 of the
  [throughput spec](../../utilities/throughput-controller.md#unresolved-design-questions).
  A controller's `ControllerStateChanged` events then go
  `Draining → Cancelling → Closed`.
- Callers already waiting for queue room when `close` is called fail with
  `Error::Closed` (the "consistent reading" of the open item in
  [queue-and-admission.md](../../subsystems/queue-and-admission.md#shutdown-interaction)).

### What would change this decision

The owner answering the drain question above. A rule that shutdown may stop
waiting for work it cannot drop, such as a blocking call
([D-227](../../decisions.md#d-227-c-shutdown-waits-for-running-work-only-up-to-a-timeout)),
would change this record again.

## RS-009 Which runtime, edition, and minimum Rust version?

**Status:** Proposed; MSRV revised to 1.86 by [RS-020](#rs-020-is-asyncband-limitfuls-building-block) · **Affects:** [README](./README.md#install), [testing](./testing.md), every page

### Context

tokio is the dominant runtime (about 40× smol's recent downloads); async-std
is discontinued. Admission itself needs only wakers, but timers (timeouts,
pacing, accumulation windows) need a timer source. The repo scaffold
(`rust/Cargo.toml`) is edition 2021.

### Options

#### Option A — tokio 1.x, edition 2024, MSRV 1.85

```rust
use limitful::RateController;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let limit = RateController::builder(8).max_queued(100).build()?;
    let body = limit
        .run(reqwest::get("https://example.com/health"))
        .await?;
    println!("status {}", body.status());
    Ok(())
}
```

#### Option B — runtime-agnostic through cargo features

<!-- dx: fragment -->
```rust
// Cargo.toml: limitful = { version = "1", default-features = false, features = ["rt-smol"] }
fn main() -> anyhow::Result<()> {
    smol::block_on(async {
        // Err(ConfigError::NoRuntimeSelected) if no rt-* feature is enabled.
        let limit = RateController::builder(8).max_queued(100).build()?;
        let status = limit.run(async { surf::get("https://example.com/health").await }).await?.status();
        println!("status {status}");
        Ok(())
    })
}
```

Any executor works, but every timer, `spawn`, and test helper exists once per
feature, and a dependency graph that enables two runtimes must pick one.

#### Option C — stay on edition 2021 and MSRV 1.75 (the scaffold)

```toml
[package]
name = "limitful"
edition = "2021"
rust-version = "1.75"
```

<!-- dx: fragment -->
```rust
// Library code under MSRV 1.75 (rejected): `#[diagnostic::on_unimplemented]` needs 1.78,
// so passing a non-controller to generic code reports "`Mailer: Sealed` is not
// satisfied" instead of naming the problem.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a Limitful controller",
    label = "pass a RateController, ThroughputController, or a `group(key)` handle"
)]
pub trait Controller: sealed::Sealed + Clone + Send + Sync + 'static { /* run, run_with, spawn, ... */ }
```

### Comparison

| Criterion | A tokio, 2024, 1.85 | B agnostic | C 2021, 1.75 |
| --- | --- | --- | --- |
| Simple-path ergonomics | `#[tokio::main]` and go | Pick a feature | Same as A |
| Advanced power | `start_paused` tests, `TaskTracker` | Any runtime | Same as A |
| Type-system friction | Low | Feature matrix | Older capture rules |
| Ecosystem fit | axum, tonic, reqwest, redis are tokio-first | deadpool, backon | Same as A |
| Testability | tokio virtual time | Per runtime | Same as A |
| Invariant safety | One timer source | One per feature | Same |

### Decision

v1 targets **tokio 1.x** only (1.49 or newer; CI checks the stated minimum of every direct
dependency), **edition 2024**, **MSRV 1.86**: 1.85 is the
first release with edition 2024, and [RS-020](#rs-020-is-asyncband-limitfuls-building-block) raises it one release to
Asyncband's minimum (current stable is 1.100). The
admission core is written without runtime calls so a `smol` feature can be
added later without changing the API; only timers (`TokioClock`) and `spawn`
touch tokio. The Rust package scaffold moves from edition 2021 to 2024 when
implementation starts.

### Why

- **Users are already on tokio.** axum, tonic, reqwest, and redis-rs — the
  integrations people reach for first — all run on tokio, and async-std is
  discontinued. Supporting several runtimes (Option B) would multiply timers,
  `spawn`, and test helpers for little real demand.
- **Tests get virtual time for free.** tokio's paused clock makes every
  Limitful timeout, pacing window, and backoff instant and deterministic in
  `#[tokio::test(start_paused = true)]`
  ([RS-015](#rs-015-how-is-time-injected-and-tested)).
- **1.85 is old enough to be safe, and it is the edition-2024 release.** It is
  almost two years old at release, and 1.86 is one release later. What the library itself uses from it is
  edition 2024's lifetime-capture rules for returned `impl Future`s (every
  `run`, `submit`, and builder method returns one) and, from 1.78,
  `#[diagnostic::on_unimplemented]`, which lets the compiler say "this is not a
  controller" in plain words. No public API takes an async closure: every
  callback is `Fn(..) -> Fut`, so users on 1.86 or later may pass `async ||`
  closures where they fit, but nothing requires them.
- **The door to other runtimes stays open.** Admission is written without
  runtime calls, so only `TokioClock` and `spawn` touch tokio and an `rt-smol`
  feature could be added later without an API change.

### Consequences

Stable-Rust limits remain and are designed around: no RTN (named futures
instead), no `async fn` in `dyn` traits (`BoxFuture` for
`SynchronizationProvider` and `Clock`), no `AsyncDrop` (RS-008), no `Send`
bound on async-closure futures (callbacks we spawn are `Fn(..) -> Fut`).

### What would change this decision

Demand from embedded or smol users would add an `rt-smol` feature; stable RTN
would let the shared trait return `impl Future + Send`.

## RS-010 How are events delivered?

**Status:** Proposed · **Affects:** [observability](./observability.md), every utility page

### Context

Events must be raw, immutable, isolated from handler failure, and never
replace a caller's result ([observability.md](../../subsystems/observability.md)).
Some events must not be missed — for `DeferredRetryQueue` the event *is* the
outcome channel. No logger dependency in core.

### Options

#### Option A — typed enums to synchronous callbacks, panic-isolated

```rust
use limitful::{ControllerEvent, JobOutcome, RateController, Subscription};

pub fn watch_rejections(limit: &RateController) -> Subscription {
    // Runs after the transition commits, outside every lock, one listener call at a time.
    limit.subscribe(|event| {
        if let ControllerEvent::JobFinished {
            outcome: JobOutcome::TimedOut { stage },
            job_id,
            ..
        } = event
        {
            eprintln!("job {job_id} timed out during {stage:?}");
        }
    }) // dropping the returned Subscription unsubscribes
}
```

#### Option B — a `tokio::sync::broadcast` channel

<!-- dx: fragment -->
```rust
pub fn watch_timeouts(limit: &RateController) -> JoinHandle<()> {
    let mut events: broadcast::Receiver<ControllerEvent> = limit.events(256); // per-receiver buffer
    tokio::spawn(async move {
        loop {
            match events.recv().await {
                Ok(ControllerEvent::JobFinished { outcome: JobOutcome::TimedOut { stage }, job_id, .. }) => {
                    eprintln!("job {job_id} timed out during {stage:?}");
                }
                Ok(_) => {}
                Err(RecvError::Lagged(missed)) => eprintln!("{missed} events were dropped"), // reader too slow
                Err(RecvError::Closed) => break,
            }
        }
    })
}
```

A reader task per consumer, and a slow reader silently loses the oldest
events (`Lagged`); every event must also be `Clone`.

#### Option C — a `Stream` of events

<!-- dx: fragment -->
```rust
pub fn watch_timeouts(limit: &RateController) -> JoinHandle<()> {
    // Events wait in a buffer between the commit and this task's next poll.
    let events = limit.event_stream(); // impl Stream<Item = ControllerEvent>
    tokio::spawn(async move {
        let mut events = std::pin::pin!(events);
        while let Some(event) = events.next().await {
            if let ControllerEvent::JobFinished { outcome: JobOutcome::TimedOut { stage }, job_id, .. } = event {
                eprintln!("job {job_id} timed out during {stage:?}");
            }
        }
    })
}
```

Composes with stream combinators, but the buffer must either be bounded
(events are dropped while the task is slow) or unbounded (memory grows).

#### Option D — emit `tracing` events from core

<!-- dx: fragment -->
```rust
// Inside limitful's own scheduler (rejected): core depends on `tracing` and
// logs on the user's behalf, which CLAUDE.md and D-091 forbid.
fn on_job_finished(&self, job_id: &JobId, outcome: &JobOutcome, duration: Duration) {
    tracing::debug!(target: "limitful", %job_id, ?outcome, duration_ms = duration.as_millis() as u64, "job finished");
}

// In the application: no typed match on timeouts, only a filter on log text.
pub fn watch_timeouts() {
    tracing_subscriber::fmt().with_env_filter("limitful=debug").init();
}
```

Zero code for the user, but every service gets Limitful's log lines whether it
wants them or not, and timeouts can only be found by parsing fields.

### Comparison

| Criterion | A callbacks | B broadcast | C stream | D tracing |
| --- | --- | --- | --- | --- |
| Simple-path ergonomics | One closure | Spawn a reader task | Spawn a reader task | Zero code |
| Advanced power | Typed, exhaustive | Typed | Typed | Untyped fields |
| Type-system friction | `Fn + Send + Sync` | `Clone` events | `Unpin`/pinning | None |
| Ecosystem fit | tower-resilience `on_*`, backon `notify` | tokio | futures | facade |
| Testability | Collect into a `Vec` | Await recv | Await next | Capture subscriber |
| Invariant safety | Lossless, ordered per controller | **Lossy** (`Lagged`) | Lossy or unbounded | No core logger rule |

### Decision

Each utility has a typed `#[non_exhaustive]` event enum (`ControllerEvent`
for every controller, `AccumulatorEvent`, `WorkerEvent`, `RetryEvent`,
`ProbeEvent`, `SynchronizationEvent`). Listeners are `Fn(&Event) + Send + Sync`
closures registered with `on_event(..)` on the builder (sees every event from
the first) or `subscribe(..)` at runtime, which returns an RAII
`Subscription`.

Each thread delivers what it committed
([D-268](../../decisions.md#d-268-rust-calls-listeners-on-the-thread-that-committed-the-event)):
the events of a commit are queued for the committing thread, which calls the
listeners after releasing every internal lock. There is no shared delivery
queue, so listeners of one utility may run on several threads at once, and no
order across threads is promised. A listener may call back into the utility
(`snapshot`, `run`, `close`): no lock is held, and the events of its own call
are delivered after it returns, never recursively. A job that had to wait
runs only after its start was announced, and `closed()` resolves after every
earlier event was delivered. Each listener call is wrapped in `catch_unwind`; with
`panic = "unwind"` a panicking listener is counted in
`snapshot().listener_panics` and never affects the job or other listeners
(with `panic = "abort"` it aborts, like any panic).

Payloads are owned `'static` values except `RetryEvent<'_, E>` and
`DeferredRetryEvent<'_, E>`, which borrow the caller's error so `E` need not
be `Clone`; listeners convert them to owned summaries before sending them on.
Field names are the TypeScript names in `snake_case` (`controller_id`,
`task_name`, `job_id`, `occurred_at`, `ControllerStateChanged`), with one Rust
convention: durations are `Duration`, so the unit suffix is dropped
(`queuedForMs` → `queued_for`, `durationMs` → `duration`).
No channel or stream ships in core; [observability.md](./observability.md#forward-events-to-an-async-consumer)
shows the explicit bounded-channel bridge and its loss accounting. `tracing`,
`metrics`, and OpenTelemetry are separate crates ([RS-014](#rs-014-how-are-adapters-packaged)).

### Why

- **Nothing can be lost.** A callback runs right after the state change, on the
  thread that made it, so no event waits behind another thread's listener. A
  channel or a stream needs a buffer between the commit and the reader:
  bounded, it drops events when the reader is slow (broadcast reports them as
  `Lagged`); unbounded, it grows. For `DeferredRetryQueue`, whose `Finished`
  event *is* the outcome, a dropped event is a lost result.
- **One direction is free, the other is impossible.** Turning callbacks into a
  channel takes ten lines and counts what it drops
  ([observability.md](./observability.md#forward-events-to-an-async-consumer));
  turning a lossy channel back into a lossless one cannot be done.
- **No logger in core.** The project forbids logging on the user's behalf
  (D-091); `tracing`, `metrics`, and OpenTelemetry become ordinary listeners in
  separate crates.
- **Free when unused.** With no listener registered, no event payload is built.

### Consequences

- Listeners must be cheap and must not block; a slow listener holds up the
  callers whose events it is given, and a controller's timers when it runs on
  a timer task. The docs say "hand off to a channel or a task for slow work".
- Listeners must tolerate being called on several threads at once, and events
  out of order. TypeScript promises both the opposite.

### What would change this decision

The open portable item on synchronous versus queued delivery
([observability.md](../../subsystems/observability.md#open-items)) could
require a queued mode; it would be an additional builder option.

## RS-011 Does Rust keep ParallelWorkers?

**Status:** Superseded in part by [RS-022](#rs-022-what-ships-in-rust-v1): Rust v1 has no `ParallelWorkers`. The `concurrency_sampler` rule for `RateController` stays · **Affects:** parallel-workers (removed), [rate-controller](./rate-controller.md)

### Context

TypeScript omits `ParallelWorkers` because JavaScript has no parallel
execution ([D-216](../../decisions.md#d-216-typescript-does-not-expose-parallelworkers)).
Rust on tokio's multi-threaded runtime runs tasks on several OS threads, so
"several recurring workers in parallel" is honest. Native alternatives exist:
`JoinSet`, `TaskTracker` + a loop. Separately, `RateController`'s worker
sampler has no workers to resize when `run` executes inline.

### Options

#### Option A — keep it, built on tokio tasks, started with `.spawn()`

[RS-022](#rs-022-what-ships-in-rust-v1) removed this API, so the block below is kept as history and is no
longer compiled.

<!-- dx: fragment -->
```rust
use limitful::{ParallelWorkers, WorkerContext};
use std::time::Duration;

pub fn start_outbox_relay(outbox: Outbox) -> Result<ParallelWorkers, limitful::ConfigError> {
    ParallelWorkers::builder(move |ctx: WorkerContext| {
        let outbox = outbox.clone();
        async move { outbox.relay_next_batch(ctx.worker_id()).await }
    })
    .max_workers(8) // required, never inferred from CPU count (D-173)
    .sampler(|s| {
        Some(if s.completed_since_last_sample > 1_000 {
            8
        } else {
            2
        })
    })
    .sample_interval(Duration::from_secs(5))
    .spawn() // starts tokio tasks: call inside a runtime
}

// --- application types assumed by this example ---
#[derive(Clone)]
pub struct Outbox;
#[derive(Debug, thiserror::Error)]
#[error("relay failed")]
pub struct RelayError;
impl Outbox {
    async fn relay_next_batch(&self, worker: limitful::WorkerId) -> Result<(), RelayError> {
        todo!()
    }
}
```

#### Option B — omit it and document a `TaskTracker` recipe

```rust
use tokio_util::{sync::CancellationToken, task::TaskTracker};

pub fn start_outbox_relay_by_hand(outbox: Outbox, stop: CancellationToken) -> TaskTracker {
    let tracker = TaskTracker::new();
    for worker in 0..4 {
        let (outbox, stop) = (outbox.clone(), stop.clone());
        tracker.spawn(async move {
            // Fixed count: no sampling, no scaling delta, no worker events. Drain = stop + wait.
            while !stop.is_cancelled() {
                if let Err(error) = outbox.relay_next_batch(worker).await {
                    eprintln!("worker {worker}: {error}"); // the loop must survive failures itself
                }
            }
        });
    }
    tracker.close();
    tracker
}

// --- application types assumed by this example ---
#[derive(Clone)]
pub struct Outbox;
#[derive(Debug, thiserror::Error)]
#[error("relay failed")]
pub struct RelayError;
impl Outbox {
    async fn relay_next_batch(&self, worker: u32) -> Result<(), RelayError> {
        todo!()
    }
}
```

### Comparison

| Criterion | A keep | B recipe |
| --- | --- | --- |
| Simple-path ergonomics | One builder | ~15 lines per use |
| Advanced power | Sampling, delta, min/max, events, sync | Whatever the user writes |
| Type-system friction | `Fn(WorkerContext) -> Fut + Send` | Same |
| Ecosystem fit | Built on `TaskTracker` | Native |
| Testability | Clock-driven sampling | Hand-rolled |
| Invariant safety | INV-8, INV-12, never cancel mid-task | User must remember each |

### Decision

Keep `ParallelWorkers` with the portable semantics, implemented on tokio tasks
and `TaskTracker`. Its builder ends in `.spawn()` because creating it starts
tasks ([RS-004](#rs-004-how-are-utilities-constructed-and-validated)).
CPU-bound work inside a worker goes to `tokio::task::spawn_blocking`, which the
page shows; data-parallel work can use rayon the same way, handing its result
back through a `tokio::sync::oneshot`. The sampler is synchronous (`Fn(&SampleContext) -> Option<usize>`)
because a sync closure cannot be preempted; remote measurements arrive through
a [`Probe`](./probe.md), so no sampler timeout option exists. For
`RateController`, which runs work inline, the portable "worker-count sampler"
becomes a `concurrency_sampler` that sets an **effective concurrency** at or
below `N` — the same budget-division semantics without phantom workers.

One capacity seam per controller: `sampler` and `adaptive` are mutually
exclusive on `ParallelWorkers`, as are `concurrency_sampler` and `adaptive` on
`RateController`. Setting both makes `build()`/`spawn()` return
`ConfigError::Invalid`, rather than inventing a precedence rule (minimum? last
writer?) that every reader would have to remember. `max_workers` is a named,
required option (`ConfigError::Missing` without it), following RS-004's rule
that bounds are named. Applying the initial worker count emits no
`WorkerCountChanged`; only later changes do.

### Why

- **The reason to omit it elsewhere does not apply.** TypeScript and Python
  run on one event loop, so "parallel workers" would promise CPU parallelism
  they cannot deliver; D-216 and PY-017 omit the utility for that reason. A
  tokio multi-threaded runtime runs tasks on several OS threads, so in Rust —
  as in Go (GO-011) — the name is honest.
- **A fixed pool is easy; a *changing* pool is not.** A loop of `tokio::spawn`
  calls under a `TaskTracker` (Option B) covers a fixed worker count in a
  dozen lines. What it does not cover is resizing while running: retiring a
  worker only after its current invocation (INV-8), never exceeding
  `max_workers`, holding the count when the sampler fails or returns nothing
  (D-183), and keeping a failure from killing the loop (D-176). Those rules
  are subtle and identical in every service, so the library should own them.
- **The fixed-count recipe is still documented.** The parallel-workers page,
  removed by [RS-022](#rs-022-what-ships-in-rust-v1), showed Option B for users who never resize, so nobody is forced into the
  utility.

### Consequences

`ParallelWorkers` requires a tokio multi-threaded runtime for real
parallelism; on a `current_thread` runtime the workers interleave.

### What would change this decision

None expected; INV-13 parity favors keeping it.

## RS-012 Do the accumulators survive Stream combinators?

**Status:** Proposed; amended by [RS-022](#rs-022-what-ships-in-rust-v1): weighting is `AsyncAccumulator::weigh_by`, not a second type · **Affects:** [async-accumulator](./async-accumulator.md), [weighted-async-accumulator](./weighted-async-accumulator.md), [integrations](./integrations.md#streams)

### Context

`futures`/`tokio-stream` already batch (`chunks`, `ready_chunks`,
`chunks_timeout`) and bound concurrency (`buffer_unordered(n)`). The question
is whether `AsyncAccumulator` is redundant in Rust, and whether controllers
need a `Stream` extension trait (`.limited(&controller)`).

### Options

#### Option A — keep both accumulators; use plain combinators for streams

```rust
use limitful::{AsyncAccumulator, Batch, Error};
use std::time::Duration;

pub fn user_loader(
    db: Db,
) -> Result<AsyncAccumulator<UserId, User, DbError>, limitful::ConfigError> {
    AsyncAccumulator::builder(move |ids: Batch<UserId>| {
        let db = db.clone();
        async move { db.load_users(&ids).await } // one query per batch, one result per id
    })
    .max_batch_size(100)
    .accumulation_interval(Duration::from_millis(5))
    .max_queued(10_000)
    .build()
}

pub async fn handler(
    loader: &AsyncAccumulator<UserId, User, DbError>,
    id: UserId,
) -> Result<User, Error<DbError>> {
    loader.submit(id).await // each concurrent caller awaits only its own user
}

// --- application types assumed by this example ---
#[derive(Clone)]
pub struct Db;
pub struct UserId(pub u64);
pub struct User;
#[derive(Debug, thiserror::Error)] // no Clone needed: a failed batch shares one Arc
#[error("database error")]
pub struct DbError;
impl Db {
    async fn load_users(&self, ids: &[UserId]) -> Result<Vec<Result<User, DbError>>, DbError> {
        todo!()
    }
}
```

#### Option B — replace them with `chunks_timeout`

```rust
use futures::{Stream, StreamExt};
use std::time::Duration;

pub async fn import(rows: impl Stream<Item = Row>, db: &Db) {
    // One producer, no per-caller result: chunks_timeout is the right tool here.
    let batches = tokio_stream::StreamExt::chunks_timeout(rows, 500, Duration::from_millis(50));
    let mut batches = std::pin::pin!(batches);
    while let Some(batch) = batches.next().await {
        if let Err(error) = db.insert_rows(&batch).await {
            eprintln!("batch of {} failed: {error}", batch.len());
        }
    }
}

// --- application types assumed by this example ---
pub struct Row;
pub struct Db;
#[derive(Debug, thiserror::Error)]
#[error("database error")]
pub struct DbError;
impl Db {
    async fn insert_rows(&self, rows: &[Row]) -> Result<(), DbError> {
        todo!()
    }
}
```

#### Option C — a `Stream` extension trait for controllers

<!-- dx: fragment -->
```rust
// A `.limited(..)` adapter (rejected): the same repricing fan-out as the
// integrations page, with the submission bound and `run` hidden in one call.
use limitful::StreamControllerExt; // one more trait to import and discover

pub async fn reprice_all(pricing: &RateController, api: &PricingApi, skus: Vec<String>) -> Vec<(String, Result<Price, Error<PricingError>>)> {
    stream::iter(skus)
        .limited(pricing, 32, |sku: &String| api.quote(sku)) // = .map(|sku| pricing.run(..)).buffer_unordered(32)
        .collect()
        .await
}
```

Python ships `controller.map(fn, items)` and C# `SelectControlled`, because
neither language has a standard bounded-concurrency combinator to lean on.
Rust does.

### Comparison

| Criterion | A keep + combinators | B streams only | C extension trait |
| --- | --- | --- | --- |
| Simple-path ergonomics | `submit(item).await` from any task | Needs one producer | One call |
| Advanced power | Per-caller outcome, compensation, controller gating | None of those | Same as `buffer_unordered` |
| Type-system friction | Builder generics | Pinning | Another trait to import |
| Ecosystem fit | dataloader, batch-aint-one | futures, tokio-stream | governor `ratelimit_stream` |
| Testability | Clock-driven windows | tokio paused time | Same |
| Invariant safety | INV-1/3/7/9 | No bounded admission, no announced removal | Same as A |

### Decision

Keep `AsyncAccumulator` and `WeightedAsyncAccumulator`: many concurrent
callers each awaiting their own item's outcome is a shape streams do not have.
Document `chunks_timeout` as the right tool for a single producer with no
per-caller result. Ship **no** `Stream` extension trait: `buffer_unordered(n)`
over `controller.run(..)` already bounds submissions and returns per-item
`Result`s ([integrations.md](./integrations.md#streams)).

### Why

- **Accumulators serve many independent callers.** Each caller awaits *its
  own* item's result from a shared batch. A stream has one consumer, so
  `chunks_timeout` cannot give a hundred request handlers their individual
  answers. The accumulators also keep invariants a combinator does not:
  bounded admission, announced removal, per-caller correlation, and a batch
  that never exceeds its weight.
- **Fan-out over one stream is already solved.** `stream.map(|x| controller.run(work(x))).buffer_unordered(n)`
  bounds how many items are submitted, and the controller bounds how many
  run. Every Rust developer who uses `futures` knows those two calls.
- **A `.limited(..)` trait would add a name, not behavior.** It would wrap
  exactly those two calls, add a trait to import, and hide the one number the
  caller must choose (`n`, sized against `max_queued`). That is why Rust
  differs from Python's `controller.map` and C#'s `SelectControlled`: those
  languages lack a standard bounded combinator; Rust has one, so the docs
  teach it instead ([integrations.md](./integrations.md#streams)).

### Consequences

- The integrations page must show the `buffer_unordered` pattern prominently
  so users do not hand-roll a worse one.
- Per-caller correlation includes failure: a whole-batch error reaches every
  caller of that batch as `Error::BatchFailed` with one shared `Arc<E>`, and a
  per-item error as `Error::Task(E)`
  ([RS-005](#rs-005-how-are-outcomes-and-errors-represented)), which no stream
  combinator can express.

### What would change this decision

Repeated user demand for a one-call stream adapter; it could ship in a
`limitful-stream` crate.

## RS-013 How does Probe publish its value?

**Status:** Proposed; deferred after v1 by [RS-022](#rs-022-what-ships-in-rust-v1), the design stands for when it ships · **Affects:** [probe](./probe.md), [adaptive-capacity-policy](./adaptive-capacity-policy.md)

### Context

A `Probe` keeps the latest successful value plus freshness metadata
([D-168](../../decisions.md#d-168-probe-retains-the-latest-successful-value-with-freshness-metadata)),
refreshes serially, and coalesces missed intervals
([D-169](../../decisions.md#d-169-probe-refreshes-serially-and-coalesces-missed-intervals)).
Readers include hot paths (an adaptive policy) and async tasks that want to
react to changes. tokio's `watch` channel is exactly "latest value plus change
notification". Two of its rules shape the docs: an outstanding `borrow()` holds
a read lock, so a reader that keeps a `watch::Ref` across an `.await` blocks
the next publish; and `changed()` reports only values published after the
receiver last looked, so the value current at subscription is skipped unless
the reader checks it or calls `mark_changed()`.

### Options

#### Option A — `current()`, `snapshot()`, and `watch()` returning `watch::Receiver`

<!-- dx: after-v1 -->
```rust
use limitful::{Probe, ProbeSnapshot};
use std::time::Duration;

pub async fn follow_replica_lag(db: Db) -> Result<(), limitful::ConfigError> {
    let lag = Probe::builder(
        move || {
            let db = db.clone();
            async move { db.replica_lag().await }
        },
        Duration::from_secs(5),
    )
    .fresh_for(Duration::from_secs(15))
    .spawn()?;

    let mut changes = lag.watch(); // tokio::sync::watch::Receiver<ProbeSnapshot<Duration>>
    changes.mark_changed(); // also report the value that is already current
    while changes.changed().await.is_ok() {
        // Clone before doing anything else: a held borrow blocks the next publish.
        let snapshot: ProbeSnapshot<Duration> = changes.borrow_and_update().clone();
        if let Some(lag) = snapshot.fresh_value() {
            println!("replica lag {lag:?} (generation {})", snapshot.generation);
        }
    }
    Ok(())
}

// --- application types assumed by this example ---
#[derive(Clone)]
pub struct Db;
#[derive(Debug, thiserror::Error)]
#[error("query failed")]
pub struct DbError;
impl Db {
    async fn replica_lag(&self) -> Result<Duration, DbError> {
        todo!()
    }
}
```

#### Option B — a mutex-guarded value plus callbacks

<!-- dx: fragment -->
```rust
pub async fn follow_replica_lag(lag: &Probe<Duration>) {
    let latest: Arc<Mutex<Option<Duration>>> = lag.value(); // hot paths lock to read
    let fresh: Arc<AtomicBool> = lag.is_fresh_flag();       // freshness lives in a second cell
    let (tx, mut rx) = tokio::sync::mpsc::channel(1);
    lag.on_change(move |snapshot: &ProbeSnapshot<Duration>| {
        let _ = tx.try_send(snapshot.clone()); // full channel: this update is silently dropped
    });
    while let Some(snapshot) = rx.recv().await {
        if let Some(lag) = snapshot.fresh_value() {
            println!("replica lag {lag:?} (generation {})", snapshot.generation);
        }
    }
}
```

Every user rebuilds "latest value, wake me on change" with a mutex, a channel,
and a drop policy, and reading `latest` and `fresh` separately can pair a new
value with old freshness.

### Comparison

| Criterion | A `watch` | B mutex + callbacks |
| --- | --- | --- |
| Simple-path ergonomics | `probe.current()` | Lock and clone |
| Advanced power | `changed().await`, `wait_for`, `borrow()`, select loops | Callbacks only |
| Type-system friction | `T: Clone + Send + Sync` | Same |
| Ecosystem fit | tokio `watch` is the Rust "latest value" idiom | Hand-rolled |
| Testability | Await `changed()` deterministically | Poll |
| Invariant safety | Atomic snapshot replacement; readers see old or new (a reader holding a borrow delays, never tears, a publish) | Torn reads possible across fields |

### Decision

`Probe<T>` exposes `current() -> Option<T>` (the absence type before the first
success), `snapshot() -> ProbeSnapshot<T>`, and `watch()`, which returns a
`tokio::sync::watch::Receiver<ProbeSnapshot<T>>`. `watch` keeps only the
latest value by design, which matches the spec's "latest successful value"
contract — it is not lossy in the sense that matters. Lifecycle events
(`Refreshed`, `RefreshFailed`, `BecameStale`) are callbacks, exactly like every
other utility: `on_event` on the builder, `subscribe(listener) -> Subscription`
on a live handle ([RS-010](#rs-010-how-are-events-delivered)). The value channel
is named `watch()` rather than `subscribe()` so that `subscribe` means "raw
events" on every Limitful type (naming contract, rule 4). The TypeScript
`ProbeScheduler` name is kept for the shared due-time scheduler.

Details the docs commit to:

- **Borrowing.** Readers clone what they need out of `borrow()` /
  `borrow_and_update()` before any `.await`; a held `watch::Ref` delays the
  probe's next publish (it never tears it).
- **First value.** `changed()` skips the snapshot that was current when the
  receiver was created; readers for whom that value already matters call
  `mark_changed()` first or use `wait_for(predicate)`, which checks the current
  value before waiting.
- **Freshness.** `is_fresh` is evaluated when a snapshot is taken;
  `probe.snapshot()` takes one now, and the probe republishes to `watch()`
  receivers when the retained value crosses `fresh_for`.
- **Forced refresh.** `refresh()` never overlaps an active read. A forced
  request that arrives during a read — with any other forced request or due
  tick — coalesces into one following read, and `refresh()` resolves with that
  read's outcome (the TypeScript scheduling rule), so the caller always gets a
  value read after it asked.
- **Read timeout.** `refresh_timeout` (default `every`) names the per-read
  timeout, as in Go and Python; "never a bare `timeout`" is a rule about a
  controller's admission stages.
- **History.** v1 does not expose the spec's `historyCapacity` (nor does
  TypeScript): the probe retains exactly the latest successful value, the
  spec's default capacity of 1. An option with no read API would be a knob that
  does nothing, so `history_capacity(n)` ships only together with a
  `history()` read.
- **Failures keep their cause.** `ProbeFailureKind::Failed(Arc<dyn Error + Send + Sync>)`
  holds the read's own error (also `ProbeFailure::source()`), so a
  `RefreshFailed` event or `last_failure` says *why*, not only *that*.
- **Deciding readers use freshness.** `current()` keeps the last good value
  while the source is down; samplers, safety signals, and gates read
  `snapshot().fresh_value()` so a stale reading becomes `None` (D-183: hold).
- **Event fields.** Every `ProbeEvent` carries `probe_id` and `occurred_at`,
  matching `ControllerEvent`'s `controller_id` and `occurred_at`.

### Why

- **The probe's contract is the primitive.** A probe is "the latest value, and
  tell me when it changes". `tokio::sync::watch` is exactly that, and every
  tokio user already knows `borrow()`, `changed()`, `wait_for()`, and how to
  `select!` on them.
- **Readers never see a half-updated probe.** A refresh publishes a whole
  `ProbeSnapshot` at once, so a reader sees the old snapshot or the new one,
  never a new value with old freshness.
- **Skipping intermediate values is the specified behavior.** The spec keeps
  only the latest successful value (D-168), so `watch` dropping superseded
  values loses nothing a reader was promised.
- **One meaning for `subscribe`.** Lifecycle events stay callbacks, as on every
  other utility, so `subscribe` always means "raw events" and `watch()` is the
  value channel.

### Consequences

- `T` must be `Clone`; large values should be `Arc<T>`.
- `Probe` and `ProbeScheduler` are task-owning handles: dropping the last one
  closes them ([RS-008](#rs-008-how-do-lifecycle-and-shutdown-work-without-async-drop)).

### What would change this decision

A portable `historyCapacity > 1` feature would add `history_capacity(n)` and a
`history()` read together; `watch` would still carry the latest snapshot.

## RS-014 How are adapters packaged?

**Status:** Proposed; amended by [RS-020](#rs-020-is-asyncband-limitfuls-building-block) (core depends privately on Asyncband) and [RS-022](#rs-022-what-ships-in-rust-v1) (`limitful-tracing` and `limitful-metrics` merge into `limitful-telemetry`; `limitful-redis` in v1.1; `limitful-reqwest` after v1) · **Affects:** [README](./README.md#install), [integrations](./integrations.md), [observability](./observability.md), [redis-synchronization](./redis-synchronization.md)

### Context

[D-091](../../decisions.md#d-091-otel-is-a-separate-opt-in-package-per-language)
and [D-161](../../decisions.md#d-161-explicitly-out-of-scope) keep
OpenTelemetry, Redis clients, loggers, and framework APIs out of core. A
public dependency's breaking release is the dependent crate's breaking
release, and tower (0.5) and opentelemetry (0.33) are pre-1.0.

### Options

#### Option A — separate `limitful-*` crates

```rust
use axum::{Router, error_handling::HandleErrorLayer, http::StatusCode, routing::get};
use limitful::RateController;
use limitful_tower::ControllerLayer;
use std::convert::Infallible;
use tower::ServiceBuilder;

pub fn app(limit: RateController) -> Router {
    // limitful-tower depends on tower 0.5; core does not.
    Router::new()
        .route("/reports", get(|| async { "ok" }))
        .route_layer(
            ServiceBuilder::new()
                .layer(HandleErrorLayer::new(
                    |err: limitful::Error<Infallible>| async move {
                        (StatusCode::SERVICE_UNAVAILABLE, err.to_string())
                    },
                ))
                .layer(ControllerLayer::new(limit)),
        )
}
```

#### Option B — cargo features on the core crate

<!-- dx: fragment -->
```rust
// Cargo.toml: limitful = { version = "1", features = ["tower"] }
use limitful::{RateController, tower::ControllerLayer}; // the layer lives inside core

pub fn app(limit: RateController) -> Router {
    Router::new().route("/reports", get(|| async { "ok" })).route_layer(
        ServiceBuilder::new()
            .layer(HandleErrorLayer::new(|err: limitful::Error<Infallible>| async move {
                (StatusCode::SERVICE_UNAVAILABLE, err.to_string())
            }))
            .layer(ControllerLayer::new(limit)),
    )
}
// When tower 0.6 ships, `limitful` itself needs a major release (or a second
// `tower-0-6` feature), even for users who never enabled `tower`.
```

One flag instead of one crate, but core's manifest lists every integration
dependency and core's version follows their breaking releases.

### Comparison

| Criterion | A separate crates | B features |
| --- | --- | --- |
| Simple-path ergonomics | One more `cargo add` | One feature flag |
| Advanced power | Same | Same |
| Type-system friction | None | `cfg` in docs |
| Ecosystem fit | tower-http/tower-resilience split by crate when deps are heavy; `deadpool-redis`, `reqwest-retry` | tower-http features |
| Testability | Each crate tests in isolation | Feature matrix in CI |
| Invariant safety | Core provably has no OTel/Redis/logger dependency | Optional dependencies still listed in core's manifest |
| Semver isolation | A tower 0.6 bump is a `limitful-tower` major only | A core major |

### Decision

Core `limitful` depends only on `tokio`, `tokio-util`, and `futures-core`, with
no optional dependencies. Adapters ship as separate crates in the same
repository:

| Crate | Provides | Public dependency |
| --- | --- | --- |
| `limitful-tower` | `ControllerLayer`, `ControllerService` (axum, tonic, hyper) | tower 0.5 |
| `limitful-reqwest` | `ControllerMiddleware` for `reqwest-middleware` | reqwest-middleware 0.5 |
| `limitful-redis` | `RedisHealthcheck`, `RedisSynchronization`, `LooseRedisSynchronization`, and `RedisAdapter` (one object-safe `execute(RedisOperation) -> BoxFuture<Result<RedisReply, AdapterError>>`; implementations for `redis::aio::ConnectionManager`, `fred` (feature), and `Arc<A>`) | redis 1.x |
| `limitful-tracing` | Event listeners that emit `tracing` events | tracing 0.1 |
| `limitful-metrics` | Listeners and snapshot exporters for the `metrics` facade | metrics 0.25 |
| `limitful-opentelemetry` | `ControllerMetrics` instruments | opentelemetry 0.33 |

**Amended (2026-12-22).** [RS-020](#rs-020-is-asyncband-limitfuls-building-block)
adds `asyncband` as a fourth dependency of core. It is private: no public
type comes from it, so it is not a public dependency in the sense of this
table. [RS-022](#rs-022-what-ships-in-rust-v1) merges `limitful-tracing` and
`limitful-metrics` into one `limitful-telemetry` crate with a `tracing` and a
`metrics` feature, ships `limitful-redis` in v1.1, and ships
`limitful-reqwest` after v1.

Streams, deadpool, and tonic need no adapter crate: their integrations are a
few lines over `run` ([integrations.md](./integrations.md)).

### Why

- **Core stays free of integrations.** The project keeps OpenTelemetry, Redis
  clients, loggers, and framework APIs out of core (D-091, D-161). With
  separate crates, `limitful`'s manifest simply does not list them; with
  features, they are optional but still core's dependencies.
- **Other crates' breaking releases stay contained.** tower (0.5) and
  opentelemetry (0.33) are pre-1.0 and break often. If one of their types is in
  core's public API, each of their breaking releases forces a breaking release
  of core. In a separate crate, tower 0.6 bumps only `limitful-tower`.
- **Adapters cannot change limiting behavior.** An adapter crate can use only
  core's public API, so removing one changes plumbing or telemetry, never a
  queue, timer, or limit.
- **The cost is one line.** Users add a second crate, the same split
  `deadpool-redis` and `reqwest-retry` use for their integrations.

### Consequences

Users add a second crate for an integration; the README install section lists
them.

### What would change this decision

If tower and opentelemetry reach 1.0, merging `limitful-tower` into core
behind a feature becomes reasonable.

## RS-015 How is time injected and tested?

**Status:** Proposed · **Affects:** [testing](./testing.md), every utility page

### Context

[D-103](../../decisions.md#d-103-the-clock-is-public-api) makes the clock
public API. tokio's `time::pause()` "only affects the `Instant` type in
Tokio", and with `start_paused = true` tokio auto-advances to the next timer
when the runtime is idle. Anything reading `std::time::Instant` or a
third-party clock silently ignores paused time.

### Options

#### Option A — tokio time by default, plus a public `Clock` with `ManualClock`

```rust
use limitful::{Error, RateController, TimeoutStage};
use std::{convert::Infallible, time::Duration};

#[tokio::test(start_paused = true)]
async fn queued_job_times_out_after_two_seconds() -> anyhow::Result<()> {
    let limit = RateController::builder(1)
        .max_queued(10)
        .queue_wait_timeout(Duration::from_secs(2))
        .build()?; // default TokioClock: follows paused time

    let (started, running) = tokio::sync::oneshot::channel::<()>();
    let (release, held) = tokio::sync::oneshot::channel::<()>();
    let first = limit.spawn(async move {
        started.send(()).ok();
        held.await.ok();
        Ok::<_, Infallible>(())
    });
    running.await?; // barrier: `first` holds the only slot before `second` is submitted
    let second = limit.spawn(async { Ok::<_, Infallible>(()) });

    // Paused tokio auto-advances to the 2 s deadline as soon as everything is idle.
    assert!(matches!(
        second.await,
        Err(Error::TimedOut {
            stage: TimeoutStage::QueueWait
        })
    ));
    release.send(()).ok();
    first.await?;
    Ok(())
}
```

`ManualClock` is the step-by-step alternative for tests that must stop at an
exact instant ([testing.md](./testing.md#step-time-by-hand-with-manualclock)).

#### Option B — a mandatory clock type parameter on every utility

<!-- dx: fragment -->
```rust
// The clock is part of every controller's type, and of every type that stores one.
pub struct Checkout<C: Clock> {
    payments: RateController<C>,
}

#[tokio::test]
async fn queued_job_times_out_after_two_seconds() -> anyhow::Result<()> {
    let clock = ManualClock::new();
    let limit: RateController<ManualClock> = RateController::builder(1)
        .max_queued(10)
        .queue_wait_timeout(Duration::from_secs(2))
        .clock(clock.clone())
        .build()?;
    // ... hold the only slot, queue a second job, then step time exactly:
    clock.advance(Duration::from_secs(2)).await;
    Ok(())
}
```

Zero-cost dispatch and exact steps, but `C` spreads into every struct, handler
state, and function signature that touches a controller.

#### Option C — no `Clock` at all; rely on tokio's paused time only

<!-- dx: fragment -->
```rust
#[tokio::test(start_paused = true)] // tokio's virtual time is the only lever
async fn queued_job_times_out_after_two_seconds() -> anyhow::Result<()> {
    let limit = RateController::builder(1)
        .max_queued(10)
        .queue_wait_timeout(Duration::from_secs(2))
        .build()?; // there is no `.clock(..)`
    // ... hold the only slot, queue a second job ...
    // Auto-advance jumps straight to the next timer: the test cannot stop at
    // 1.999 s to assert "still queued", and a non-tokio runtime has no hook at all.
    Ok(())
}
```

Nothing to configure, but D-103 makes the clock public API, and exact-instant
assertions become impossible.

### Comparison

| Criterion | A default + `Clock` | B type parameter | C tokio only |
| --- | --- | --- | --- |
| Simple-path ergonomics | Nothing to configure | Clock in every type | Nothing to configure |
| Advanced power | Inject any clock | Same | None |
| Type-system friction | `Arc<dyn Clock>` inside | Generic everywhere | None |
| Ecosystem fit | tokio tests, governor `Clock`, backon `Sleeper` | governor | tokio |
| Testability | Auto-advance or exact steps | Exact steps | Auto-advance only |
| Invariant safety | One clock per utility | Same | Same |

### Decision

Every utility reads time through `limitful::Clock` (`now() -> tokio::time::Instant`,
`sleep_until(Instant) -> BoxFuture<'static, ()>`). The default `TokioClock`
uses `tokio::time`, so `#[tokio::test(start_paused = true)]` makes every
Limitful timer virtual with no configuration. `ManualClock` (cheap `Clone`)
advances only when told (`advance(d).await`) and is **not** affected by tokio's
pause or auto-advance. Limitful never reads `std::time::Instant`. Jitter in a
retry backoff function comes from `RetryContext::random()`, whose source is
injectable with `Retry::random`.

### Why

- **The common case needs no setup.** Most Rust services already test with
  `#[tokio::test(start_paused = true)]`. The default clock reads tokio's time,
  so every Limitful timeout, pacing delay, and backoff is virtual in those
  tests automatically.
- **Some tests must stop at an exact instant.** Paused tokio jumps to the next
  timer on its own, so "still queued at 1.999 s" cannot be asserted with it.
  `ManualClock` moves only when the test says so.
- **The clock is public API by project decision** (D-103): a seam tests need is
  a seam users get. Taking it as an option (`.clock(..)`) keeps it out of
  every type signature, which Option B would not.
- **One clock per utility, never `std::time::Instant`,** so nothing inside
  Limitful silently ignores paused time.

### Consequences

Do not mix the two in one utility: a `ManualClock` utility does not move when
tokio auto-advances, which is the point, and the docs say so on
[testing.md](./testing.md#which-clock-to-use).

### What would change this decision

A `smol` runtime feature would add a `SmolClock`; the trait does not change.

## RS-016 Which Effect-TS ideas translate to Rust?

**Status:** Proposed · **Affects:** [README](./README.md#conventions), [retry-decorator](./retry-decorator.md), [testing](./testing.md)

### Context

The owner's mental model is Effect-TS: typed errors in signatures, composable
policies, scoped resources, testable time, dependencies supplied from outside.
Rust has strong native equivalents for some of these and none for others.

### Options

#### Option A — express each idea with std types, combinators, and handles

```rust
use limitful::{Error, JobOptions, RateController, Retry, StartDeadline, ThroughputController};
use std::time::Duration;
use tokio::time::Instant;

pub struct Vendor {
    pace: ThroughputController, // "Layer": dependencies are fields, supplied by the caller
    slots: RateController,
    retry: Retry<VendorError>, // "Schedule": a reusable policy value
}

impl Vendor {
    // "Effect<Quote, Error<VendorError>>": the error channel is the signature.
    pub async fn quote(&self, api: &Api, sku: &str) -> Result<Quote, Error<VendorError>> {
        self.retry
            .run(|| async {
                // One absolute 250 ms start budget for this attempt, shared by both gates:
                // time spent waiting for pacing counts against the slot's deadline too.
                let start_by = JobOptions::new().deadline(StartDeadline::at(
                    Instant::now() + Duration::from_millis(250),
                ));
                // Throughput outside, concurrency inside: the order is the code.
                let slot = self.slots.run_with(start_by.clone(), api.quote(sku));
                self.pace
                    .run_with(start_by, slot)
                    .await
                    .map_err(Error::flatten) // Error<Error<E>> -> Error<E>
            })
            .await
    }
}

// --- application types assumed by this example ---
pub struct Api;
pub struct Quote;
#[derive(Debug, thiserror::Error)]
#[error("vendor error")]
pub struct VendorError;
impl Api {
    async fn quote(&self, sku: &str) -> Result<Quote, VendorError> {
        todo!()
    }
}
```

#### Option B — an Effect-style policy pipeline object

<!-- dx: fragment -->
```rust
pub struct Vendor {
    policy: Policy<VendorError>, // one pipeline object replaces the three fields
}

impl Vendor {
    pub fn new(pace: ThroughputController, slots: RateController) -> Self {
        let policy = Policy::new()
            .retry(Schedule::exponential(Duration::from_millis(100)).take(3))
            .start_within(Duration::from_millis(250))
            .limit(pace) // outside or inside `slots`? The reader must know the pipeline's rule.
            .limit(slots);
        Self { policy }
    }

    pub async fn quote(&self, api: &Api, sku: &str) -> Result<Quote, PolicyError<VendorError>> {
        self.policy.execute(|| api.quote(sku)).await // a second error vocabulary beside Error<E>
    }
}
```

Reads like Polly or Effect, but adds a vocabulary and an error type of its
own, and the admission order is a library rule instead of visible nesting.

#### Option C — an environment/context type for dependencies (`Effect<A, E, R>`)

<!-- dx: fragment -->
```rust
// Dependencies travel in a typed environment instead of struct fields.
type VendorEnv = Env<(ThroughputController, RateController, Retry<VendorError>)>;

pub fn quote<'a>(api: &'a Api, sku: &'a str) -> Effect<'a, Quote, Error<VendorError>, VendorEnv> {
    Effect::service::<Retry<VendorError>>().flat_map(move |retry| {
        retry.run(|| Effect::service::<RateController>().flat_map(|slots| slots.run(api.quote(sku))))
    })
}

// At the edge, provide the environment and run the effect on Limitful's own runtime.
let quote = limitful::effect::run(quote(&api, "sku-42"), env).await?;
```

Mirrors `Effect<A, E, R>` closely, but needs a runtime and combinators that
Rust's `async`/`await` and struct fields already replace.

### Comparison

| Effect idea | Rust expression in Limitful | Verdict |
| --- | --- | --- |
| Typed error channel `Effect<A, E, R>` | `Result<T, Error<E>>`, exhaustive `match`, `?` | **Translates**, stronger than TS |
| `Schedule` | `Retry::with_delay`, `with_backoff`, `with_backoff_schedule(\|\| iterator)` — iterator adapters (`take`, `chain`, `map`) compose delays | **Translates** for delays; input-aware schedule algebra (`whileInput`, `union`) would be **forced** |
| `Effect.retry` / `timeout` | `Retry::run`, `tokio::time::timeout`, stage timeouts | **Translates** |
| Concurrency/rate policies | `RateController`, `ThroughputController` handles | **Translates** |
| `Scope` / `acquireRelease` | RAII for sync release (`Subscription`); explicit `close` + `closed().await` for async | Partly; async finalizers are **forced** until `AsyncDrop` |
| Fiber interruption | Drop a future; `CancellationToken`; `spawn` and detach for run-to-completion | Translates |
| `Layer` / `Context` (DI) | Pass `Clone` handles as fields or axum `State` | Container-style DI **rejected** |
| `TestClock` | `#[tokio::test(start_paused = true)]`, `ManualClock` | **Translates**, better |
| `pipe` / `Effect.gen` | `async`/`await` and `?` | Pipelines **rejected** |
| Ergonomics | Plain code | Option B and C add a vocabulary |

### Decision

Option A. Limitful's Rust surface uses no effect vocabulary. It provides typed
errors, reusable policy values (`Retry`), resource handles with explicit
lifecycles, injected time, and composition by ordinary nesting.

### Why

- **Rust already has what Effect adds to TypeScript.** `Result<T, Error<E>>`
  puts the error channel in the signature and `match` checks every case;
  `async`/`await` and `?` replace `pipe` and `Effect.gen`; a cloned handle in a
  struct field is a dependency supplied by whoever builds the struct.
- **So Limitful adds only what Rust lacks:** limit policies (the controllers),
  a reusable retry policy value, and injected time.
- **Nesting shows the order.** Retry outside, throughput, then concurrency is
  visible in the code; a pipeline object or an environment would hide it
  behind library rules and add a second vocabulary. Rust crates that ship
  Polly-style pipelines see on the order of a hundred downloads.
- **Forced ideas are named, not imitated.** Where an Effect idea would fight
  the language — async finalizers, input-aware schedule algebra — the
  comparison table says so.

### Consequences

Nesting two controllers nests their error types (`Error<Error<E>>`);
`Error::flatten` collapses them, as the example shows
([controller.md](./controller.md#compose-two-controllers)).

### What would change this decision

None expected.

## RS-017 How does work choose a group?

**Status:** Proposed; the `GroupedRateController` part is superseded by [RS-022](#rs-022-what-ships-in-rust-v1) · **Affects:** grouped-rate-controller (removed), [dynamic-group-controller](./dynamic-group-controller.md)

### Context

The neutral spec routes with per-group predicates; TypeScript uses a typed
record plus `groupBy(input)`
([D-237](../../decisions.md#d-237-typescript-controllers-are-reusable-function-wrappers)).
In Rust, `run` takes a future, which has no inspectable input, and group sets
are naturally enums (static) or keys (dynamic).

### Options

#### Option A — the caller names the group: `run(group, fut)` and `group(key)`

[RS-022](#rs-022-what-ships-in-rust-v1) removed this API, so the block below is kept as history and is no
longer compiled.

<!-- dx: fragment -->
```rust
use limitful::{Error, GroupLimits, GroupedRateController};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Tier {
    Premium,
    Free,
}

/// The group's label in events and errors.
impl std::fmt::Display for Tier {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Tier::Premium => "premium",
            Tier::Free => "free",
        })
    }
}

pub fn tiers() -> Result<GroupedRateController<Tier>, limitful::ConfigError> {
    GroupedRateController::builder()
        .group(Tier::Premium, GroupLimits::new(20).max_queued(500))
        .group(Tier::Free, GroupLimits::new(4).max_queued(100))
        .global_concurrency(24)
        .build()
}

pub async fn handle(
    groups: &GroupedRateController<Tier>,
    api: &Api,
    req: Request,
) -> Result<Reply, Error<ApiError>> {
    let tier = if req.plan == "pro" {
        Tier::Premium
    } else {
        Tier::Free
    }; // routing is your code
    groups.run(tier, api.handle(&req)).await
}

// --- application types assumed by this example ---
pub struct Api;
pub struct Request {
    pub plan: String,
}
pub struct Reply;
#[derive(Debug, thiserror::Error)]
#[error("api error")]
pub struct ApiError;
impl Api {
    async fn handle(&self, req: &Request) -> Result<Reply, ApiError> {
        todo!()
    }
}
```

#### Option B — a `group_by` selector over a typed input (TypeScript shape)

<!-- dx: fragment -->
```rust
// The controller is typed by its input; routing lives in the builder.
pub fn tiers() -> Result<GroupedRateController<Tier, Request>, limitful::ConfigError> {
    GroupedRateController::builder()
        .group(Tier::Premium, GroupLimits::new(20).max_queued(500))
        .group(Tier::Free, GroupLimits::new(4).max_queued(100))
        .global_concurrency(24)
        .group_by(|req: &Request| if req.plan == "pro" { Tier::Premium } else { Tier::Free })
        .build()
}

pub async fn handle(groups: &GroupedRateController<Tier, Request>, api: Arc<Api>, req: Request) -> Result<Reply, Error<ApiError>> {
    // No run(future): the selector needs the input, so work goes through an owned-input wrapper.
    let handle = groups.wrap(move |req: Request| {
        let api = api.clone();
        async move { api.handle(&req).await }
    });
    handle.call(req).await
}
```

Familiar to TypeScript users, but every grouped call needs an owned input and
a wrapper, and one controller serves only one input type.

#### Option C — ordered per-group predicates (neutral sketch)

<!-- dx: fragment -->
```rust
pub fn tiers() -> Result<GroupedRateController<Tier, Request>, limitful::ConfigError> {
    GroupedRateController::builder()
        // One predicate per group. A "pro" request on a free trial matches both:
        // which group wins is an overlap rule the spec has not decided.
        .group(Tier::Premium, GroupLimits::new(20).max_queued(500), |req: &Request| req.plan == "pro")
        .group(Tier::Free, GroupLimits::new(4).max_queued(100), |req: &Request| req.plan != "pro" || req.trial)
        .global_concurrency(24)
        .build()
}
```

Close to the neutral spec, but it has the same input-type problem as B and
needs an overlap rule that is still open.

### Comparison

| Criterion | A caller names group | B `group_by` | C predicates |
| --- | --- | --- | --- |
| Simple-path ergonomics | A `match` you already have | One closure | One closure per group |
| Advanced power | `group(key)` handle is a full `Controller` | Typed input | Multi-match semantics undecided |
| Type-system friction | `G: Copy + Eq + Hash + Debug + Display + Send + Sync + 'static` (static); `K: Clone + Eq + Hash + Display + Send + Sync + 'static` (dynamic) | Input type in controller type | Same as B |
| Ecosystem fit | `HashMap::entry`-like keyed access | TS | None |
| Testability | Same | Same | Same |
| Invariant safety | Unmatched → `UnmatchedGroup` or default group | Same | Overlap is an open item |

### Decision

`GroupedRateController<G>` and `DynamicGroupController<K>` take the group as an
argument: `run(group, fut)`, `run_with(group, options, fut)`, and
`group(key)`, which returns a cheap handle implementing the shared
[`Controller`](#rs-018-is-the-shared-controller-contract-a-rust-trait) trait
(so `wrap`, `spawn`, `can_start_now`, and `estimated_start_at` work per
group). Static keys are `Copy + Eq + Hash + Debug + Display + Send + Sync + 'static`
and dynamic keys `Clone + Eq + Hash + Display + Send + Sync + 'static`; the
`Send + Sync + 'static` part is what lets a group handle satisfy
`Controller: Clone + Send + Sync + 'static`. `Display` is required on both
because the key's text appears in events (`group: Option<Arc<str>>`, computed
once per group) and in `Error::UnmatchedGroup`, often as a metric label;
derived `Debug` output is not a stable contract, so a static enum writes a
short `Display` impl naming its groups. A group handle stores the key and
resolves its group on every call; it has `snapshot()` for that group but no
`close` or `subscribe`, because shutdown and events belong to the whole
controller and single-group drain is an open portable item. A static group with no configured limits goes to `default_group` if
set, otherwise fails with `Error::UnmatchedGroup` (D-061). The fallback is
named `default_group(G)` — the neutral spec's term — rather than TypeScript's
`unmatched: { type: "use-group" }`, because an enum key makes the "reject"
arm the default and only the fallback needs a name. A dynamic
`configure_group` may return `GroupPolicy::reject()` for keys it refuses
(TypeScript's `unknownGroup: { type: "reject" }`).

### Why

- **A future has nothing to route on.** `run` receives a future, which cannot
  be inspected, so a `group_by` closure would have no input to look at.
  Options B and C force every grouped call through an owned-input wrapper and
  lose the borrowing `run` that the rest of the library uses.
- **Choosing a group is ordinary code.** Groups are an enum (static) or a key
  (dynamic); picking one is a `match` the caller usually already has, and the
  compiler checks it covers every variant.
- **No overlap rule is needed.** The caller's code is the selector, so "two
  predicates matched" cannot happen; that rule is still open in the neutral
  spec.
- **Per-group features come for free.** `group(key)` returns a full
  `Controller`, so per-group admission queries (TypeScript's `canStartNowFor`,
  [D-219](../../decisions.md#d-219-typescript-grouped-rate-control-uses-a-common-static-routing-shape)),
  `wrap`, and `spawn` need no extra API.

### Consequences

`wrap` on a grouped controller is reached through `group(key).wrap(..)`; a
wrapper that routes per input is the caller's closure.

### What would change this decision

A portable decision fixing predicate order would not affect Rust: the caller's
code is the predicate.

## RS-018 Is the shared controller contract a Rust trait?

**Status:** Proposed · **Affects:** [controller](./controller.md), [async-accumulator](./async-accumulator.md), [integrations](./integrations.md)

### Context

The contract's open item asks whether the shared surface is a language
interface "or only a documented shape" and warns against forcing OO structure
on Rust ([controller-contract.md](../../subsystems/controller-contract.md#open-items)).
Accumulators, the tower layer, and the reqwest middleware accept "any
controller". Generic trait methods are not `dyn`-compatible, and stable Rust
cannot bound a trait method's returned future with `Send` (no RTN).

### Options

#### Option A — a sealed `Controller` trait, plus the same methods inherent

```rust
use limitful::{Controller, Error};

// Generic code accepts any controller: rate, throughput, or a group handle.
pub async fn fetch_all<C: Controller>(
    limit: &C,
    client: &reqwest::Client,
    urls: &[String],
) -> Vec<Result<String, Error<reqwest::Error>>> {
    let calls = urls
        .iter()
        .map(|url| limit.run(async move { client.get(url).send().await?.text().await }));
    futures::future::join_all(calls).await
}
```

`Run<F>` is a named future, so `Send` follows `F` through auto traits without
RTN. Users never import the trait for ordinary calls: the concrete types have
the same methods inherently.

#### Option B — inherent methods only, and an enum for "any controller"

<!-- dx: fragment -->
```rust
// No trait: "any controller" is a closed enum the library ships.
pub enum AnyController {
    Rate(RateController),
    Throughput(ThroughputController),
    // Group<G> and DynamicGroup<K> are generic: more variants, or erasure.
}

pub async fn fetch_all(limit: &AnyController, client: &reqwest::Client, urls: &[String]) -> Vec<Result<String, Error<reqwest::Error>>> {
    let calls = urls.iter().map(|url| async move {
        let request = async move { client.get(url).send().await?.text().await };
        match limit {
            AnyController::Rate(rate) => rate.run(request).await,
            AnyController::Throughput(pace) => pace.run(request).await,
        }
    });
    futures::future::join_all(calls).await
}
```

No trait to learn, but every "any controller" call site matches on the enum,
and group handles do not fit a closed list.

#### Option C — an object-safe `dyn Controller` with boxed futures

<!-- dx: fragment -->
```rust
// Object-safe: every method boxes the future and erases its output and error.
pub trait DynController: Send + Sync {
    fn run_boxed<'a>(&'a self, work: BoxFuture<'a, Result<Box<dyn Any + Send>, BoxError>>)
        -> BoxFuture<'a, Result<Box<dyn Any + Send>, Error<BoxError>>>;
}

pub async fn fetch_all(limit: &dyn DynController, client: &reqwest::Client, urls: &[String]) -> Vec<Result<String, Error<BoxError>>> {
    let calls = urls.iter().map(|url| async move {
        let work = Box::pin(async move {
            let body = client.get(url).send().await?.text().await?;
            Ok(Box::new(body) as Box<dyn Any + Send>)
        });
        let output = limit.run_boxed(work).await?;
        Ok(*output.downcast::<String>().expect("we boxed a String")) // typed results come back by downcast
    });
    futures::future::join_all(calls).await
}
```

Allows `Vec<Box<dyn DynController>>`, at the price of a box per job, a
downcast per result, and an untyped error.

### Comparison

| Criterion | A sealed trait | B enum | C `dyn` |
| --- | --- | --- | --- |
| Simple-path ergonomics | No import needed | Same | Downcasts |
| Advanced power | Generic adapters, group handles | Closed list | Runtime polymorphism |
| Type-system friction | Generic methods, no `dyn` | Enum matching | Boxing + erasure |
| Ecosystem fit | tower `Service`-like bound | Rare | `async_trait` |
| Testability | Same | Same | Same |
| Invariant safety | Sealed: only Limitful types implement admission | Same | Anyone can implement |

### Decision

`limitful::Controller` is a **sealed** trait (`Clone + Send + Sync + 'static`)
with `run`, `run_with`, `spawn`, `spawn_with`, `can_start_now`,
`estimated_start_at`, and a provided `wrap`. `wrap` returns
`Controlled<I, F>`: the type is named, but `F` is the caller's closure type,
so a struct stores it as a generic field, as a boxed
`Box<dyn Fn(I) -> Pin<Box<dyn Future<..> + Send>> + Send + Sync>`, or not at
all — keeping the controller handle and wrapping at the call site, which is
cheap ([controller.md](./controller.md#storing-a-wrapper)). `spawn` requires
the future **and** its output types `T` and `E` to be `Send + 'static`. It is implemented by
`RateController`, `ThroughputController`, `Group<G>`, and `DynamicGroup<K>`,
which also expose the same methods inherently. Lifecycle, snapshots, and
events stay inherent because their types differ per controller.

### Why

- **"Any controller" is a trait bound in Rust.** Accumulators, the tower layer,
  and the reqwest middleware accept any controller; Rust says that with
  `C: Controller`, the way tower code says `S: Service`. This answers the
  contract's open item for Rust.
- **Results stay typed.** The methods are generic over your future and its
  output, so callers keep `Result<T, Error<E>>`; the `dyn` form (Option C)
  would box every job and hand back values you downcast.
- **Sealed, because admission is an invariant.** Only Limitful's types
  implement it. Queueing and the hard ceiling live inside those types; an
  outside implementation could claim to enforce a limit it does not. Users
  compose by passing functions, not by implementing controllers.
- **Ordinary code never imports it.** The concrete types have the same methods
  inherently; only generic code names the trait.
- **`Send` stays visible.** Methods return the named future `Run<F>`, so a
  caller can see the future is `Send` without the unstable return-type
  notation.

### Consequences

The trait is not `dyn`-compatible; code that needs a heterogeneous collection
stores concrete handles or an application enum.

### What would change this decision

Stable RTN would allow `-> impl Future<Output = ..> + Send` methods; the named
`Run<F>` type would remain for storage. Once an implementation exists, the
seal could be lifted behind a documented contract (what an implementation
must enforce, and a conformance test) so users can write a pass-through fake
for unit tests; until then a fake is `RateController::builder(usize::MAX)`
with a large `max_queued`, plus a `ManualClock` where timing matters.

## RS-019 Is a controller's builder number its ceiling when a policy is attached?

**Status:** Resolved by [D-266](../../decisions.md#d-266-the-controllers-number-is-the-ceiling-and-policies-report-warnings): Option B · **Affects:** [adaptive-capacity-policy](./adaptive-capacity-policy.md#the-builder-number-is-the-ceiling), [throughput-controller](./throughput-controller.md#options-and-defaults), [rate-controller](./rate-controller.md#options-and-defaults) · **Amends:** [D-167](../../decisions.md#d-167-adaptivecapacitypolicy-proposes-controllers-validate-and-clamp)

### Context

The shared specification gives the two controllers different envelopes on
purpose. For `RateController`, `N` is absolute: a policy may only move the
effective target at or below it. For `ThroughputController`, the configured
`limit` is the nominal rate, and "an overclock above nominal is possible only
when the caller explicitly provides an absolute maximum and enables it". The
round-2 DX review found the Rust pages read two ways: a reader who learned on
the rate page treats `ThroughputController::builder(100, ..)` as a cap, then
sees `DefaultOverclockPolicy::builder(150)` run above it. The reviewer proposed
one rule for both controllers.

### Options

#### Option A — a ceiling for `RateController`, the nominal for `ThroughputController` (rejected)

<!-- dx: after-v1 -->
```rust
use limitful::{
    ConfigError, DefaultOverclockPolicy, RateController, ThroughputController, ThroughputStrategy,
};
use std::time::Duration;

/// Rate: 40 is the ceiling; the policy runs at 24 and grows toward 40, never past it.
pub fn checkout_slots() -> Result<RateController, ConfigError> {
    let policy = DefaultOverclockPolicy::builder(40)
        .nominal(24)
        .enter_after(Duration::from_secs(10))
        .exit_after(Duration::from_secs(5))
        .cooldown(Duration::from_secs(60))
        .build()?;
    RateController::builder(40)
        .max_queued(1_000)
        .adaptive(policy) // build() rejects a policy maximum above 40
        .build()
}

/// Throughput: 100/s is the nominal rate; the policy may burst to 150/s, the
/// absolute maximum written right here.
pub fn partner_pace() -> Result<ThroughputController, ConfigError> {
    let policy = DefaultOverclockPolicy::builder(150)
        .enter_after(Duration::from_secs(30))
        .exit_after(Duration::from_secs(10))
        .cooldown(Duration::from_secs(300))
        .build()?;
    ThroughputController::builder(
        100,
        Duration::from_secs(1),
        ThroughputStrategy::SlidingWindow,
    )
    .max_queued(5_000)
    .adaptive(policy)
    .build()
}
```

Matches the shared spec, TypeScript ("a throughput controller exceeds nominal
only when the user explicitly supplies an absolute maximum"), and C#. Without
a policy both numbers are exact. The cost is two meanings for "the builder
number" — which the pages now spell out in one table.

#### Option B — the builder number is always the ceiling (chosen)

<!-- dx: after-v1 -->
```rust
use limitful::{ConfigError, DefaultOverclockPolicy, ThroughputController, ThroughputStrategy};
use std::time::Duration;

/// 150/s is the ceiling; the policy normally runs at 100/s and grows toward 150/s.
/// build() rejects a policy maximum above 150.
pub fn partner_pace() -> Result<ThroughputController, ConfigError> {
    let policy = DefaultOverclockPolicy::builder(150)
        .nominal(100)
        .enter_after(Duration::from_secs(30))
        .exit_after(Duration::from_secs(10))
        .cooldown(Duration::from_secs(300))
        .build()?;
    ThroughputController::builder(
        150,
        Duration::from_secs(1),
        ThroughputStrategy::SlidingWindow,
    )
    .max_queued(5_000)
    .adaptive(policy)
    .build()
}
```

One rule to teach, and `build()` can reject `maximum > limit` on both
controllers. But it redefines a throughput `limit` as "the most this may ever
reach", so the same `ThroughputController::builder(150, ..)` *without* a policy
now runs at 150/s where every other binding — and a user who adds a policy
later — means 100/s plus headroom. It also changes D-167's envelope for
throughput, which no binding can do alone.

### Comparison

| Criterion | A spec's per-controller meaning | B builder number is always the ceiling |
| --- | --- | --- |
| Simple-path ergonomics | No policy: both numbers exact | Same |
| Advanced power | Overclock above nominal with an explicit maximum; B's shape is also expressible (`builder(150)` + `.nominal(100)`) | Overclock only below the builder number |
| Type-system friction | None | None |
| Ecosystem fit | Same meaning as TypeScript, C#, Go, Python | Rust-only meaning unless every binding changes |
| Testability | Same | Same |
| Invariant safety | D-142 holds: no policy raises a hard ceiling; for throughput the hard ceiling is the explicit maximum | D-142 holds; one fewer reading of "ceiling" |
| Teaching cost | One table explains two meanings | One rule |

### Decision

**Option B, decided by the owner (D-266), in every binding.** The number given
to a controller is its hard ceiling. The rate and throughput options tables say
so, and the adaptive page has one example per controller. A setup that can run
but makes no sense, such as a nominal at or above the ceiling, builds with a
warning. The recommendation here had been Option A.

### Why

- **One rule to teach.** A reader of any controller page knows the number in
  the builder is never exceeded.

### Consequences

- A throughput policy moves at or below `limit`; a `maximum` above it is
  `ConfigError::Invalid`.
- D-266 also says the default overclock policy states only the nominal value.
  The names of that setter and of the warning check are open, so the proposed
  Rust surface is unchanged until they are chosen.

### What would change this decision

A new owner decision amending D-266.

## RS-020 Is Asyncband Limitful's building block?

**Status:** Accepted (owner, 2026-12-30) · **Affects:** [building-blocks](./building-blocks.md), [README](./README.md#install), [research](./research.md)

**PR review reminder (owner, 2026-12-30):** at the implementation PR, question
whether Asyncband was really needed. Compare it with Option A (tokio plus
Limitful's own code) against what was actually built.

### Context

The owner asked for [Apache Asyncband](https://github.com/apache/asyncband)
(formerly `mea`) as the building block of the Rust binding, wherever its
primitives fit and are easy to use. Asyncband 0.8.1 is runtime-agnostic,
Apache-2.0, edition 2024, with MSRV 1.86 and no features on by default. It is
an Apache Incubator project at version 0.x. Limitful still needs tokio for
timers and `spawn` ([RS-009](#rs-009-which-runtime-edition-and-minimum-rust-version)),
so Asyncband replaces synchronization, not the runtime.

The question is where Asyncband sits: inside Limitful only, or in its API.

### Options

#### Option A — tokio::sync, tokio-util, and Limitful's own code

```rust
use std::sync::Arc;
use tokio::sync::Semaphore;

#[test]
fn tokio_cannot_shrink_below_the_permits_in_use() {
    let slots = Arc::new(Semaphore::new(4));
    let running: Vec<_> = (0..4)
        .map(|_| slots.clone().try_acquire_owned().expect("a free slot"))
        .collect();

    // A sampler lowers the limit from 4 to 2 while four jobs run. `forget_permits`
    // removes only idle permits, and none are idle, so nothing changes.
    assert_eq!(slots.forget_permits(2), 0);

    // When the jobs finish, the limit is 4 again. Limitful would have to keep its
    // own deficit counter and forget permits one by one as they come back.
    drop(running);
    assert_eq!(slots.available_permits(), 4);
}
```

tokio's semaphore can only forget idle permits. Lowering a sampled limit while
jobs run needs a deficit counter that Limitful would write and test itself.
The same goes for one outcome delivered to many waiters, and for waiting on
every queued and running job at shutdown.

#### Option B — Asyncband, private to Limitful

```rust
use std::sync::Arc;

#[test]
fn asyncband_records_the_shrink_as_a_deficit() {
    let slots = Arc::new(asyncband::semaphore::Semaphore::new(4));
    let mut running: Vec<_> = (0..4)
        .map(|_| slots.clone().try_acquire_owned(1).expect("a free slot"))
        .collect();

    // The same shrink while four jobs run: no job is interrupted.
    slots.reduce_permits(2);

    // The first two jobs to finish repay the deficit; the limit is now 2.
    running.truncate(2);
    assert_eq!(slots.available_permits(), 0);
    running.truncate(1);
    assert_eq!(slots.available_permits(), 1);
}
```

`reduce_permits` records the shrink as a deficit that returning permits repay.
`completion` delivers one value to many waiters, including late ones, and
`shutdown` pairs a request with guards that every job holds. No public
signature names an Asyncband type.

#### Option C — Asyncband in the public API

<!-- dx: fragment -->
```rust
// Rejected: Limitful's API would carry Asyncband's types and its 0.x version.
impl RateController {
    pub fn slots(&self) -> Arc<asyncband::semaphore::Semaphore> { /* ... */ }
}
pub struct JobHandle<T, E>(asyncband::oneshot::Receiver<Result<T, Error<E>>>);
```

### Comparison

| Concern | A: tokio + own code | B: Asyncband, private | C: Asyncband, public |
| --- | --- | --- | --- |
| Shrinking a sampled limit under load | Own deficit counter | `reduce_permits` | `reduce_permits` |
| One outcome to many callers | Own code over `watch` or `Shared` | `completion` | `completion` |
| Waiting for every job at shutdown | `TaskTracker` plus own request flag | `shutdown` request and guards | Same |
| Limitful's semver | Independent | Independent | Every Asyncband 0.x break is a Limitful break |
| MSRV | 1.85 | 1.86 | 1.86 |
| If Asyncband stalls | Nothing to do | Replace one module at a time, no API change | Breaking change |

### Decision

**Option B.** Limitful builds on Asyncband's `semaphore`, `shutdown`,
`completion`, and `oneshot`, with `latch` in its own tests. Each use, and each
module considered and not used, is listed in
[building-blocks.md](./building-blocks.md). The public API keeps its own types
(`JobHandle`, `Error`) and tokio-util's `CancellationToken`.

### Why

- **It removes code Limitful would otherwise own.** The deficit, the shared
  outcome, and the shutdown guards are each a small, subtle primitive that
  Asyncband has already written and tested.
- **Private keeps Limitful 1.x independent of Asyncband 0.x.** A breaking
  Asyncband release changes Limitful's internals, never its users' code.
- **It fits where it fits, and nowhere else.** The queue stays Limitful's own:
  priority, deadlines, timeouts, and cancellation by stage are not a semaphore's
  waiting line. Where a primitive needs an operation Asyncband lacks, such as
  removing a map entry only while it is idle, Limitful keeps its own small
  locked map.

### Consequences

- The MSRV rises from 1.85 to 1.86, Asyncband's minimum.
- `limitful` depends on `asyncband = "0.8"` with only the features it uses.
- No public signature, trait bound, or re-export names an Asyncband type. Review
  enforces it until a public-API check runs in CI.
- Asyncband never makes Limitful runtime-agnostic. tokio still supplies timers
  and `spawn`.

### As built in v1

The v1 crate uses less of Asyncband than this record planned: only
`completion`, for `closed()` and for the outcome of a shared job. Slots and
the shared ceiling are counts under the engine's lock, shutdown is a lifecycle
state of the engine, and `JobHandle` wraps tokio's `JoinHandle`.
[building-blocks.md](./building-blocks.md#considered-and-not-used) gives the
reason for each. Asyncband stays private to core, as decided.

### What would change this decision

Asyncband being retired from the Incubator or going unmaintained: each module
has a named fallback in [building-blocks.md](./building-blocks.md#if-asyncband-goes-away),
and swapping one changes no public API. tokio gaining deficit semantics would
make Option A cheaper, but would not by itself justify a swap.

## RS-021 How does Rust expose call coalescing?

**Status:** Accepted (owner, 2026-12-30) · **Affects:** [controller](./controller.md#coalesce-concurrent-identical-calls), [observability](./observability.md)

**Amended on acceptance:** the option, first proposed as `coalesce_by`, is
`share_job_by`
([D-251](../../decisions.md#d-251-the-coalescing-key-option-is-named-sharejobby));
each caller keeps its own start deadline, id and cancellation
([D-252](../../decisions.md#d-252-a-caller-joining-a-shared-job-keeps-its-own-start-deadline-id-and-cancellation));
and the last caller leaving drops running work
([D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped)).
The type names `Coalesced`, `CoalescedCall` and `CallCoalesced` are unchanged.

### Context

[D-244](../../decisions.md#d-244-optional-call-coalescing-shares-one-job-among-concurrent-identical-calls)
adds opt-in coalescing: a call whose key matches a queued or running job
attaches to it, and every attached caller gets the same outcome. In Rust the
shared job cannot borrow from one caller, because it must outlive whichever
caller leaves first, and its outcome must be handed out more than once.

### Options

#### Option A — `share_job_by` on a wrapper, outcome `Result<T, Error<Arc<E>>>`

```rust
use limitful::RateController;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let limit = RateController::builder(8).build()?;

    // Build it once and keep it: calls share a job only through this value and its clones.
    let settings = limit
        .wrap(fetch_settings)
        .name("tenant-settings")
        .share_job_by(|tenant: &String| tenant.clone());

    // Three requests for one tenant: one queue entry, one slot, one call to the service.
    let (a, b, c) = tokio::join!(
        settings.call("acme".to_owned()),
        settings.call("acme".to_owned()),
        settings.call("acme".to_owned()),
    );

    // Every caller receives the same outcome; a task error arrives as `Error::Task(Arc<E>)`.
    for outcome in [a, b, c] {
        println!("{}", outcome?.theme);
    }
    Ok(())
}

// --- application types assumed by this example ---
#[derive(Clone, Debug)]
pub struct Settings {
    pub theme: String,
}
#[derive(Debug, thiserror::Error)]
#[error("settings service failed")]
pub struct SettingsError;
async fn fetch_settings(tenant: String) -> Result<Settings, SettingsError> {
    todo!()
}
```

#### Option B — a per-call key on `run`

<!-- dx: fragment -->
```rust
// Rejected: each caller passes its own future, and only the first is ever polled.
let settings = limit
    .run_with(
        fetch_settings(tenant.clone()),
        JobOptions::new().share_key(tenant.clone()),
    )
    .await?;
```

#### Option C — require `E: Clone`

<!-- dx: fragment -->
```rust
// Rejected: most error types are not Clone (std::io::Error, reqwest::Error, sqlx::Error).
pub fn share_job_by(self, key: impl Fn(&I) -> String) -> Coalesced<I, F>
where
    T: Clone,
    E: Clone;
```

### Decision

**Option A.** `Controlled::share_job_by(key)` returns `Coalesced<I, F>`.
`call` and `call_with` return a `CoalescedCall<T, E>` future whose output is
`Result<T, Error<Arc<E>>>`.

- The shared job runs as a spawned task, so the wrapper requires
  `F: Send + Sync + 'static`, `I: Send + 'static`, `Fut: Send + 'static`,
  `T: Clone + Send + Sync`, and `E: Send + Sync`.
- Keys belong to the `Coalesced` value and its clones, not to the wrapper's
  name: two separately wrapped functions never attach to each other.
- Dropping a `CoalescedCall` detaches that caller, like a cancellation. When the
  last caller is gone the job is cancelled as `JobHandle::cancel` cancels it:
  removed if queued, its work future dropped if running.
- A panic in the shared job is raised again in every attached caller, with the
  panic message when it was a string.
- Coalescing and deduplication cannot both be set, because the type rules it
  out: `deduplicate_by` returns `Controlled<I, F, Deduplicating>`, which has no
  `share_job_by`.
- `call_with` accepts `deadline`, `id` and `cancellation`, each belonging to
  that caller, the first included. `priority` and `cost` resolve to
  `Err(Error::InvalidJobOptions { .. })`. A caller whose deadline passes before
  the job starts leaves with `TimedOut { stage: QueueWait }`, or
  `DeadlineUnreachable` when provable, and the job stays for the others.
- Each attachment emits `ControllerEvent::CallCoalesced`, carrying the shared
  job's `job_id` and the caller's `caller_id`.

### Why

- **One function behind one key.** A wrapper fixes the function, so equal keys
  mean equal work. Option B trusts every call site to pass the same future for
  the same key, and drops all but the first unpolled.
- **`Arc<E>` once, inside the library.** `Error::BatchFailed` already shares
  one error among many callers this way. Option C would push every user to
  wrap their error type themselves.
- **Unrepresentable beats rejected.** The marker type makes "both duplicate
  policies" a compile error rather than a `ConfigError`.

### Consequences

- A coalesced wrapper must be stored, not rebuilt per call. The page shows
  storing it as a field.
- Coalescing is for idempotent reads. It never caches and never retries.

### What would change this decision

A portable rule for `priority` on a shared job (D-252 leaves it open):
`call_with` would then accept it, and the output type would not change.

## RS-022 What ships in Rust v1?

**Status:** Accepted (owner, 2026-12-30) · **Affects:** [README](./README.md#what-ships-in-v1), every utility page, [integrations](./integrations.md)

### Context

The round-2 proposal documented twelve utilities and seven adapter crates.
Several duplicate what Rust users already reach for, and a few depend on
decisions still open in the shared spec. The owner reviewed them utility by
utility, and asked what Limitful brings to Rust that matters at scale.

### Options

#### Option A — ship everything documented

<!-- dx: fragment -->
```rust
// The round-2 surface: every utility, including the ones the ecosystem already covers.
let workers = ParallelWorkers::builder(work).max_workers(8).spawn()?;
let tiers = GroupedRateController::builder()
    .group(Tier::Free, GroupLimits::new(4))
    .build()?;
let hooks = DeferredRetryQueue::builder(deliver).attempts(8).build()?;
let batches = WeightedAsyncAccumulator::builder(insert, weight).build()?;
```

#### Option B — a focused v1; the ecosystem covers the rest

```rust
use limitful::{Error, RateController, Retry};
use std::{sync::Arc, time::Duration};
use tokio::{sync::mpsc, task::JoinSet};

/// Instead of `ParallelWorkers`: a fixed set of tokio tasks that share one controller.
pub fn start_workers(limit: RateController, jobs: Arc<Jobs>, count: usize) -> JoinSet<()> {
    let mut workers = JoinSet::new();
    for _ in 0..count {
        let (limit, jobs) = (limit.clone(), Arc::clone(&jobs));
        workers.spawn(async move {
            while let Some(job) = jobs.next().await {
                // A failed job never ends the loop (D-176).
                if let Err(error) = limit.run(jobs.process(job)).await {
                    eprintln!("job failed: {error}");
                }
            }
        });
    }
    workers
}

/// Instead of `DeferredRetryQueue`: spawn the awaited retry, and send the outcome
/// wherever the caller wants it.
pub fn deliver_later(
    limit: RateController,
    jobs: Arc<Jobs>,
    job: Job,
    outcomes: mpsc::UnboundedSender<Result<(), Error<JobError>>>,
) {
    tokio::spawn(async move {
        let outcome =
            Retry::with_backoff(|ctx| Duration::from_secs(1) * 2u32.pow(ctx.attempt.min(8)))
                .attempts(8)
                .run(|| limit.run(jobs.process(job.clone())))
                .await;
        let _ = outcomes.send(outcome);
    });
}

// --- application types assumed by this example ---
pub struct Jobs;
#[derive(Clone)]
pub struct Job;
#[derive(Debug, thiserror::Error)]
#[error("job failed")]
pub struct JobError;
impl Jobs {
    async fn next(&self) -> Option<Job> {
        todo!()
    }
    async fn process(&self, job: Job) -> Result<(), JobError> {
        todo!()
    }
}
```

### Decision

**Option B.** [D-245](../../decisions.md#d-245-rust-v1-ships-a-smaller-set-of-utilities)
records the shared consequence.

| Utility or crate | Rust v1 |
| --- | --- |
| `RateController`, `ThroughputController`, `DynamicGroupController` | Ships |
| `AsyncAccumulator`, with weighting as `weigh_by` | Ships |
| `Retry`, events and snapshots, `limitful-tower` | Ships |
| `limitful-telemetry` (`tracing` and `metrics` features), `limitful-opentelemetry` | Ship |
| `SynchronizationProvider` and `limitful-redis` | v1.1 |
| `AdaptiveCapacityPolicy`, `Probe`, `limitful-reqwest` | After v1 |
| `ParallelWorkers` | Cut: a set of tokio tasks over a controller |
| `GroupedRateController` | Cut: a `DynamicGroupController` keyed by an enum |
| `DeferredRetryQueue` | Cut: a spawned task running `Retry` |

### Why

- **Limitful's value in Rust is admission.** A bounded queue with timeouts by
  stage, deadlines, priorities, live dynamic groups, and announced outcomes is
  what governor, tower, and backon do not give. That is v1.
- **A worker pool and a delayed task are a few lines of tokio.** Shipping them
  costs permanent API for nothing new.
- **Static groups are dynamic groups with a closed key set.** An enum key
  makes an unknown group a compile error, which is stronger than
  `GroupedRateController`'s runtime `UnmatchedGroup`.
- **Weighting is a batching rule, not a second type.** One builder option keeps
  one accumulator to learn.
- **Deferred is not dropped.** Coordination, adaptation, and probing stay
  specified and enter Rust when they ship.

### Consequences

- The pages for `ParallelWorkers` and `GroupedRateController` are removed, and
  `retry-decorator` loses its `DeferredRetryQueue` section. Their records here
  stay as history and are marked superseded where this record replaces them.
- Deferred pages keep their design under a "Not in Rust v1" banner.
- `limitful-tracing` and `limitful-metrics` merge into `limitful-telemetry`.

### What would change this decision

Users of the v1 crate asking for a cut utility with a need the tokio recipe
cannot meet. A deferred utility ships when its shared open items are decided.
