# Research: how a Rust developer expects Limitful to feel

Condensed and re-verified from the run's Rust research brief. Every crate
version and API claim below was checked on 2026-12-18 against crates.io and
the published crate sources (`static.crates.io` tarballs) or the Rust project
pages. The Asyncband rows were checked on 2026-12-22 against the published
0.8.1 source. Claims I could not verify are marked **unverified** and nothing in the
design depends on them.

## Toolchain facts the design relies on

| Fact | Verified against | Consequence for Limitful |
| --- | --- | --- |
| Rust 1.100 is current stable (1.101 ships 2026-12-24) | releases.rs | MSRV can be modern without stranding users |
| Edition 2024 and async closures (`AsyncFn*`) stable since 1.85 | releases.rs 1.85.0 | Edition 2024 ([RS-009](./decisions.md#rs-009-which-runtime-edition-and-minimum-rust-version)) |
| Asyncband 0.8.1 declares `rust-version = "1.86.0"` | its `Cargo.toml` | MSRV 1.86 ([RS-020](./decisions.md#rs-020-is-asyncband-limitfuls-building-block)) |
| `async fn` / RPITIT in traits stable since 1.75 | releases.rs 1.75.0 | Usable for generic traits, not `dyn` |
| Return-type notation (RTN) and TAIT still nightly; the 2026 goal targets "late this year" | goals.rust-lang.org/2026/rtn | No `Send` bounds on trait-returned futures; we return **named** futures (`Run<F>`) so `Send` leaks through auto traits |
| `async fn` in `dyn Trait` is not stable | goals.rust-lang.org (afidt-box) | `SynchronizationProvider` and `Clock` return `BoxFuture` |
| `AsyncDrop` is an experimental nightly API | doc.rust-lang.org `core::future::AsyncDrop` | Shutdown is explicit `close` + `closed().await`; `Drop` only signals |
| Async closures cannot bound their returned future with `Send` | RFC 3668 | Callbacks that we spawn take `Fn(..) -> Fut` with `Fut: Send`, not `AsyncFn` |

## Alternatives weighed for dyn-compatible traits and capability sets

| Need | Chosen | Weighed and rejected |
| --- | --- | --- |
| Async methods on `dyn SynchronizationProvider`, `dyn Clock` | Return `BoxFuture<'_, T>` by hand | `async-trait` (a proc-macro dependency that boxes anyway, and hides the boxing in rustdoc); `trait-variant` + `dynosaur` (generate a dyn-compatible twin; young crates and two names per trait). Native `async fn` in `dyn` traits is not stable |
| A provider's declared `Capabilities` | A hand-written `Copy` bitset over a `#[non_exhaustive]` `Capability` enum | `HashSet<Capability>` (allocates on every `build()` check); `enumset` (a dependency in core for one type) |
| Scope names passed to a provider | `&str` | A `ScopeName` newtype: a provider only receives names Limitful hands it, and `ClaimId` is already a distinct type, so the mix-up it prevents cannot happen |

## Reference libraries (versions verified on crates.io)

| Crate | Version | What we took | What we rejected |
| --- | --- | --- | --- |
| `tokio` | 1.54.2 | Runtime, `time::pause`/`advance` virtual time, `Semaphore`'s documented `# Cancel safety` section, `watch` for "latest value" (a held `watch::Ref` blocks the writer, so readers clone before awaiting; `changed()` skips the value already seen) | `Semaphore` as the core: its waiter queue is unbounded (INV-3) |
| `asyncband` (formerly `mea`) | 0.8.1 | The private building block ([RS-020](./decisions.md#rs-020-is-asyncband-limitfuls-building-block)): `semaphore` (`reduce_permits` records a deficit that returning permits repay; cancel-safe `acquire`), `shutdown` (request plus guards), `completion` (one value to many waiters, late ones included), `oneshot`; `latch` in tests. Apache-2.0, incubating, no default features | `OnceMap` (no remove-if), `singleflight` (a cancelled leader makes the next caller run again; errors are not shared), `mpsc` (FIFO only, unbounded `send` waiters), `broadcast` (drops values), any Asyncband type in the public API |
| `tokio-util` | 0.7.20 | `CancellationToken` (`cancelled`, `child_token`, `cancelled_owned`, `run_until_cancelled`) as the cancellation primitive; `TaskTracker` (`close`, `wait`) as the lifecycle model | — |
| `tower` | 0.5.3 | `Layer`/`Service` for the `limitful-tower` adapter; `GlobalConcurrencyLimitLayer::with_semaphore` shows that sharing a budget needs one shared handle | `BoxError` + downcast as the core error model; `ConcurrencyLimitLayer::new` builds a new semaphore per `layer()` call |
| `backon` | 1.7.1 | Retry as a combinator over `FnMut() -> Fut`; backoff is `Iterator<Item = Duration>` (`pub trait Backoff: Iterator<Item = Duration> + Send + Sync + Unpin`) so backon builders plug into `Retry::backoff_schedule` with no dependency | Re-exporting backon: it returns only the **last** error (D-017 needs all) and knows nothing of terminal cancellation (INV-5) |
| `deadpool` | 0.13.1 | `Pool::builder(manager).max_size(..).build() -> Result<_, BuildError>`; `PoolError<E>::Backend(E)` | Pub-field config structs as the primary API (a new field is a semver break) |
| `reqwest-middleware` | 0.5.2 | `Middleware::handle(&self, req, &mut Extensions, Next<'_>)` — the `Next<'_>` borrow proves an inline, non-`'static` `run` is required | — (its trait still uses `#[async_trait]`) |
| `redis` | 1.8.5 | The app owns the client; we accept `aio::ConnectionManager` (`ConnectionLike` via boxed `RedisFuture`); `Script::invoke_async` for atomic claims | Owning connections or a pool inside Limitful |
| `fred` | 10.1.0 | Second Redis adapter behind a feature | — |
| `tracing` | 0.1.45 | Facade; libraries must not install subscribers | A `tracing` dependency in core (no logger in core) |
| `metrics` | 0.25.1 | `counter!`/`gauge!`/`histogram!` facade macros | A metrics dependency in core |
| `opentelemetry` | 0.33.1 | Separate crate isolates 0.x churn (D-091) | — |
| `axum` | 0.8.9 | `HandleErrorLayer` turns a fallible layer into a response | — |
| `tonic` | 0.14.11 | Limit inside the RPC method with `run`. Declares Rust 1.88, as do `redis` 1.8.5 and `deadpool-redis` 0.23.1: integration MSRVs sit above core's 1.85 | — |
| `thiserror` | 2.0.21 | Conventional `Display`/`source()` derivation for `Error<E>` | — |
| `governor` | 0.10.4 | `Clock` trait and `FakeRelativeClock` precedent | Wrapping it: its default clock ignores tokio's paused time (**unverified** inference from source), it has no bounded queue, and keyed state needs manual `retain_recent()` |
| `tower-resilience` | 0.13.0 | Per-listener `catch_unwind` isolation; `ResilienceError<E>::Application(E)` precedent | Its "pipeline of layers" as the primary surface. Its README also lists bulkhead, adaptive, and coalescing layers (checked 2026-12-22); they serve tower services only, while Limitful's work on any future and share its bounded queue |
| `futures` / `tokio-stream` | 0.3.34 / 0.1.19 | `buffer_unordered(n)` is the native way to bound stream submissions | `chunks_timeout` as an accumulator: no per-caller outcome |

## Idioms adopted

1. **A future, not a closure, is the unit of work.** Rust futures are lazy, so
   the body of `controller.run(async { repo.load(&id).await })` cannot start
   before its first poll — the reason TypeScript demands a function does not
   exist here. The limit is the first poll: a plain function that *returns* a
   future may work eagerly (reqwest 0.13.5 `execute_request` builds its timeout
   when `send()` is called; `tokio::spawn` starts at once), so the docs build
   such operations inside `async { .. }`. Closures appear only where work must
   be *re-run* (retry) or *reused* (`wrap`).
2. **Inline execution in the caller's task** (`Semaphore::acquire`, tower
   `ConcurrencyLimit`, `governor::until_ready` all work this way): no `Send`, no
   `'static`, borrowing works. A detached `spawn` sibling exists for D-182.
3. **Cheap `Clone` handles** (`Arc` inside), like `deadpool::Pool` and
   `tokio::sync::mpsc::Sender`. No singletons, no registry.
4. **`Result<T, limitful::Error<E>>`** with a flat `#[non_exhaustive]` enum and
   a `Task(E)` variant (deadpool `Backend(E)`, failsafe `Inner(E)`).
5. **Fallible builders with required values up front** (deadpool,
   tower-resilience), `Duration` for time, enums instead of booleans.
6. **Explicit `close(mode)` + `closed().await`** (TaskTracker `close`/`wait`),
   because async cleanup cannot live in `Drop`.
7. **`# Cancel safety` notes** on every async method, following tokio.
8. **Virtual time through tokio** (`#[tokio::test(start_paused = true)]`) by
   default, plus a public `Clock` for deterministic stepping (D-103).
9. **Adapters as separate crates** when they expose a third-party public
   dependency that is pre-1.0 (tower 0.5, opentelemetry 0.33) or heavy (redis).

## Idioms rejected (and why)

| Rejected | Why |
| --- | --- |
| `#[limited]` attribute macro | Needs a `static` limiter: an ambient singleton |
| Polly-style pipeline objects (`resilient`, `do-over`) | ~100–170 downloads each; Rust composes with combinators and layers |
| `tokio::sync::broadcast` for events | Drops values for slow receivers (`RecvError::Lagged`) — wrong for events a user must not miss |
| `Semaphore`/tower waiters as the queue | Unbounded waiters break INV-3 and D-179 |
| Spawning in `build()` | Needs a runtime at construction and violates "no background work before first use"; utilities that *own* a task say so with `.spawn()` |
| Typestate builders (`bon`, `typed-builder`) | Macro-generated types dominate rustdoc; fallible `build()` is enough |

## Sources

- crates.io API (versions and dates): `https://crates.io/api/v1/crates/{name}`
- Crate sources read: tokio 1.54.2 (`src/time/clock.rs`: pause "only affects
  the `Instant` type in Tokio"; `src/sync/semaphore.rs`: "Cancelling a call to
  `acquire` makes you lose your place in the queue"; `src/sync/broadcast.rs`:
  `RecvError::Lagged`), tokio-util 0.7.20 (`task/task_tracker.rs`,
  `sync/cancellation_token.rs`), tower 0.5.3 (`limit/concurrency/layer.rs`),
  backon 1.7.1 (`backoff/api.rs`, `retry.rs`, `backoff/exponential.rs`:
  `ExponentialBuilder` is `Copy`), reqwest-middleware 0.5.2 (`middleware.rs`),
  redis 1.8.5 (`aio/mod.rs`, `aio/connection_manager.rs`, `script.rs`),
  metrics 0.25.1 (`macros.rs`), asyncband 0.8.1 (`Cargo.toml`;
  `semaphore/mod.rs`: `reduce_permits`, `drain_permits`, `release`;
  `completion/mod.rs`; `shutdown/mod.rs`; `once/once_map/mod.rs`: `compute`,
  `discard`, `remove`, with no conditional removal), and tokio's
  `Semaphore::forget_permits`, which removes only idle permits.
- Rust: <https://releases.rs/docs/1.85.0/>, <https://releases.rs/docs/1.75.0/>,
  <https://goals.rust-lang.org/2026/rtn.html>,
  <https://doc.rust-lang.org/nightly/core/future/trait.AsyncDrop.html>,
  <https://rust-lang.github.io/rfcs/3668-async-closures.html>,
  <https://rust-lang.github.io/api-guidelines/checklist.html>.
- Ecosystem docs: <https://docs.rs/tokio>, <https://docs.rs/tokio-util>,
  <https://docs.rs/tower>, <https://docs.rs/backon>, <https://docs.rs/deadpool>,
  <https://docs.rs/redis>, <https://docs.rs/tracing> ("In libraries"),
  <https://docs.rs/metrics>, <https://docs.rs/axum/latest/axum/error_handling/>.
- Limitful: `docs/architecture.md`, `docs/subsystems/*.md`,
  `docs/utilities/*.md`, `docs/decisions.md`, `docs/typescript/v1/*.md`,
  `docs/csharp/v1/*.md`.

## Effect-TS ideas checked against the ecosystem

No Effect-style runtime crate has traction (a crates.io search for "effect"
finds nothing relevant), so the mapping in
[RS-016](./decisions.md#rs-016-which-effect-ts-ideas-translate-to-rust) uses
std types, iterators, and extension points rather than an effect system.
