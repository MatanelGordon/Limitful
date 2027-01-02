//! Bounded admission for async Rust: limit how much work is in flight or starts
//! per period, with a bounded queue, a timeout for each stage, typed errors and
//! events.
//!
//! Hand a controller a future, and it decides when that future may run:
//!
//! ```
//! use limitful::{Error, RateController};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), limitful::ConfigError> {
//! // At most 8 in flight; up to 100 more wait.
//! let limit = RateController::builder(8).max_queued(100).build()?;
//! match limit.run(async { Ok::<_, std::io::Error>("done") }).await {
//!     Ok(value) => assert_eq!(value, "done"),
//!     Err(Error::QueueFull) => eprintln!("busy, try again later"),
//!     Err(error) => eprintln!("failed: {error}"),
//! }
//! # Ok(())
//! # }
//! ```
//!
//! # Which type do I need?
//!
//! | You need | Use |
//! | --- | --- |
//! | At most N operations in flight | [`RateController`] |
//! | At most N starts per period | [`ThroughputController`] |
//! | A limit per runtime key (tenant, API key, IP), or per known class with an enum key | [`DynamicGroupController`] |
//! | Many callers' items turned into one bulk call | [`AsyncAccumulator`], with [`AccumulatorBuilder::weigh_by`] for a weight budget |
//! | Identical concurrent calls answered by one call | [`Controlled::share_job_by`] |
//! | Retry with backoff, without holding a slot while waiting | [`Retry`] |
//! | A named operation, or one that refuses queued duplicates | [`RateController::wrap`], [`Controlled::deduplicate_by`] |
//! | Work that finishes after its caller has left | [`RateController::spawn`] |
//! | Code that accepts any controller | [`Controller`] |
//!
//! A throughput limit is not a concurrency limit: slow jobs pile up under it.
//! Nest a [`RateController`] inside when you need both, and remove the extra
//! error level with [`Error::flatten`].
//!
//! # Submitting work
//!
//! Every controller has the same methods:
//!
//! - `run(future)` runs one job in the task that awaits it, and `run_with` adds
//!   [`JobOptions`]: an id, a priority, a cost, a start deadline or a
//!   cancellation token.
//! - `wrap(f)` binds a function to the controller's budget. The [`Controlled`]
//!   it returns can be named, stored, and called from many places.
//! - `spawn(future)` runs the job as a tokio task and returns a [`JobHandle`].
//! - `can_start_now` and `estimated_start_at` answer without reserving
//!   anything, so that you can shed load early.
//!
//! A [`DynamicGroupController`] takes the key first, `run(key, future)`, and
//! [`DynamicGroupController::group`] gives one key's group with the methods
//! above. An [`AsyncAccumulator`] takes items, not futures:
//! `submit(item)` resolves to the result for that item.
//!
//! A controller is a cheap handle: clones share one queue and one limit. Build
//! it once and keep it. A controller built per request limits nothing.
//!
//! # Outcomes
//!
//! Every job resolves to `Result<T, Error<E>>`, where `E` is your own error
//! type. Your error arrives unchanged in [`Error::Task`]. Every other variant
//! says what the library did, and [`Error::is_rejection`] tells whether the
//! job was refused before it entered the queue. A builder that cannot be used
//! returns a [`ConfigError`] from `build`.
//!
//! `?` converts an `Error<E>` into a boxed or `anyhow` error only when `E`
//! implements [`std::error::Error`], which `Box<dyn Error>` and
//! `anyhow::Error` themselves do not. [`Error`] shows a conversion that keeps
//! your error.
//!
//! # Runtime model
//!
//! - **Work runs inline.** `run` polls your future in the task that awaits it,
//!   so the future needs neither `Send` nor `'static`, and it may borrow. The
//!   library decides when it is polled for the first time. Build the whole
//!   operation inside the future: a function called to make the future runs
//!   before admission. A function given to `wrap` is different: it is called
//!   when its job starts, so a refused job has run none of it.
//! - **A cancel drops the work.** A fired [`JobOptions::cancellation`] token,
//!   [`JobHandle::cancel`] and dropping a [`Run`] all do the same. A queued job
//!   is removed and never runs. Running work is dropped at its current
//!   `.await`, and its slot is released. An execution timeout stops work the
//!   same way. What the work already handed elsewhere, such as a spawned task
//!   or a request that was sent, can still complete.
//! - **`spawn` to detach.** Dropping a [`JobHandle`] does not cancel its job,
//!   so a spawned job finishes after its caller has left.
//! - **Timers follow tokio time.** Timeouts, deadlines and throughput periods
//!   read a [`Clock`], which is tokio's clock unless you pass another one.
//!   Under `#[tokio::test(start_paused = true)]` every timeout is virtual, and
//!   [`ManualClock`] moves only when a test says so.
//! - **Timeouts run where the jobs run.** A controller keeps one timer task on
//!   each runtime that has a job of it which needs a timer; a dynamic
//!   controller does so for each group. The task applies the deadlines and stage
//!   timeouts that are due, also for a queued job whose future is not polled;
//!   running work times its own execution timeout as well. So a controller
//!   shared by several runtimes depends on none of them in particular: one that
//!   is idle, blocked or gone delays no timeout of a job that is awaited
//!   elsewhere. A job on an idle runtime still holds what it was given: once it
//!   is granted a slot it keeps it until it is polled or dropped, and jobs of
//!   other runtimes wait for that slot.
//! - **Nothing runs before first use.** A builder spawns nothing and needs no
//!   runtime. Jobs with a deadline or a timeout, jobs of a controller with a
//!   grace period or a sampler, every job of a [`ThroughputController`] and
//!   every item of an [`AsyncAccumulator`] must be submitted from inside a
//!   tokio runtime with time enabled. A controller refuses such a job anywhere
//!   else with [`Error::InvalidJobOptions`], so a timeout is never silently off.
//!
//! # Shutdown
//!
//! `close` begins a [`Shutdown`] and returns at once, and `closed` waits for
//! it. [`Shutdown::Drain`] finishes everything that was accepted.
//! [`Shutdown::CancelPending`] cancels what is still queued. A builder's
//! `graceful_shutdown_period` bounds how long running work may take once
//! shutdown has begun. Dropping a handle closes nothing: a job that is queued
//! or running keeps its controller alive.
//!
//! # Events and snapshots
//!
//! A controller reports each change as a [`ControllerEvent`] to the listeners
//! given to `on_event` on its builder or to `subscribe`. Each thread calls the
//! listeners for what it did, with no lock held, so calls may overlap and
//! events may arrive out of order: write listeners that tolerate both. A job
//! that had to wait runs only after they were told that it started. The timer
//! tasks call listeners for what they did, and time nothing meanwhile. An
//! accumulator reports [`AccumulatorEvent`]s the same way. `snapshot` returns
//! the state at one moment as a plain value, such as a [`RateSnapshot`].
//!
//! # Cargo features and Rust version
//!
//! The crate has no optional features. It needs tokio 1.49 or newer and Rust
//! 1.86 or newer.

// Compiles and runs every example of the README with `cargo test --doc`.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;

pub mod accumulator;
mod builder;
mod clock;
mod controller;
mod dynamic;
mod engine;
mod error;
mod events;
mod options;
mod rate;
pub mod retry;
mod run;
mod shared;
mod spawn;
pub mod throughput;
mod typestate;
mod wrap;

pub use accumulator::{
    AccumulatorBuilder, AccumulatorEvent, AccumulatorSnapshot, Affected, AsyncAccumulator, Batch,
    BatchReason, Compensation, CompensationError, CompensationReason, Correlation, ItemOutcome,
    OverMaxPolicy, Submit,
};
pub use clock::{BoxFuture, Clock, ManualClock, TokioClock};
pub use controller::Controller;
pub use dynamic::{
    AggregateExposure, DynamicBuilder, DynamicGroup, DynamicGroupController, DynamicKey,
    DynamicSnapshot, GroupPolicy, GroupSnapshot, RateGroup, ThroughputGroup,
};
pub use engine::SampleContext;
pub use error::{CancelStage, ConfigError, Error, TimeoutStage};
pub use events::{
    CancelCause, CapacityReason, ControllerEvent, ControllerState, JobOutcome, RejectReason,
    Subscription,
};
pub use options::{
    EstimateBasis, JobId, JobOptions, Overflow, Shutdown, StartDeadline, StartEstimate,
};
pub use rate::{RateBuilder, RateController, RateSnapshot, Totals};
pub use retry::{Attempt, OutcomeClass, Retry, RetryContext, RetryEvent};
pub use run::Run;
pub use shared::{Coalesced, CoalescedCall};
pub use spawn::JobHandle;
pub use throughput::{
    Pacing, Quota, QuotaAdjustment, QuotaAdjustmentError, Start, ThroughputBuilder,
    ThroughputController, ThroughputSnapshot, ThroughputStrategy, ThroughputUpdate, UpdateError,
};
pub use tokio_util::sync::CancellationToken;
pub use typestate::{Set, Unset};
pub use wrap::{Call, Controlled, Deduplicating, Plain};
