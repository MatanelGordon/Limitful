//! Bounded admission for async Rust: limit how much work is in flight or starts
//! per period, with a bounded queue, timeouts for each stage, typed errors and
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
pub use retry::{Attempt, OutcomeClass, Retry, RetryContext, RetryEvent, RetryPriority};
pub use run::Run;
pub use shared::{Coalesced, CoalescedCall};
pub use spawn::JobHandle;
pub use throughput::{
    Pacing, Quota, QuotaAdjustment, QuotaAdjustmentError, Start, ThroughputBuilder,
    ThroughputController, ThroughputSnapshot, ThroughputStrategy, ThroughputUpdate, UpdateError,
};
pub use tokio_util::sync::CancellationToken;
pub use typestate::{Set, Unset};
pub use wrap::{Controlled, Deduplicating, Plain};
