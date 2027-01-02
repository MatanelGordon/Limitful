//! Batching: many callers hand over one item each, and one call of a batch
//! function serves them together.
//!
//! An [`AsyncAccumulator`] collects items until a batch is full or its window
//! ends, calls the batch function once, and gives every caller the result for
//! its own item:
//!
//! ```
//! use limitful::{AsyncAccumulator, Batch, Error};
//! use std::time::Duration;
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! // One call for up to 100 ids, at the latest 20 ms after the first of them.
//! let lengths = AsyncAccumulator::builder(|names: Batch<String>| async move {
//!     Ok::<_, std::io::Error>(names.iter().map(|name| Ok(name.len())).collect())
//! })
//! .max_batch_size(100)
//! .accumulation_interval(Duration::from_millis(20))
//! .build()?;
//!
//! let (a, b) = tokio::join!(lengths.submit("ada".to_owned()), lengths.submit("grace".to_owned()));
//! assert_eq!((a?, b?), (3, 5));
//!
//! match lengths.submit("linus".to_owned()).await {
//!     Ok(length) => assert_eq!(length, 5),
//!     Err(Error::QueueFull) => eprintln!("busy, try again later"),
//!     Err(error) => eprintln!("failed: {error}"),
//! }
//! # Ok(())
//! # }
//! ```
//!
//! Batches can close on a weight budget instead of, or next to, a count: see
//! [`AccumulatorBuilder::weigh_by`].

mod batch_task;
mod batching;
mod builder;
mod compensation;
mod core;
mod correlate;
mod events;
mod plan;
mod state;
mod submit;
mod timer;

use std::{fmt, future::Future, ops::Deref, sync::Arc};

use tokio_util::sync::CancellationToken;

use self::core::Inner;
pub use self::{
    builder::AccumulatorBuilder,
    compensation::{Affected, Compensation, CompensationError, CompensationReason, ItemOutcome},
    correlate::Correlation,
    events::{AccumulatorEvent, AccumulatorSnapshot, BatchReason},
    submit::Submit,
};
use crate::{JobOptions, Shutdown, Subscription};

/// What happens to an item whose weight alone is above `max_batch_weight`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum OverMaxPolicy {
    /// The item is refused at submission with
    /// [`Error::InvalidJobOptions`](crate::Error::InvalidJobOptions).
    Reject,
    /// The item runs as a batch of its own. This is the one case in which a
    /// batch is heavier than `max_batch_weight`.
    RunAlone,
}

/// The inputs of one batch call, in the order they were submitted.
///
/// It dereferences to a slice; [`into_vec`](Self::into_vec) takes the inputs.
#[derive(Debug)]
pub struct Batch<I> {
    items: Vec<I>,
    cancellation: CancellationToken,
    total_weight: Option<u32>,
}

impl<I> Batch<I> {
    fn new(items: Vec<I>, cancellation: CancellationToken, total_weight: Option<u32>) -> Self {
        Self {
            items,
            cancellation,
            total_weight,
        }
    }

    /// The inputs, by value.
    #[must_use]
    pub fn into_vec(self) -> Vec<I> {
        self.items
    }

    /// Fires when the accumulator is closed with
    /// [`Shutdown::CancelPending`]. Nothing else fires it: no single caller
    /// can cancel a batch. The batch function is never dropped by the
    /// accumulator, so it should watch this token if it can stop early.
    #[must_use]
    pub fn cancellation(&self) -> &CancellationToken {
        &self.cancellation
    }

    /// The summed weight of the inputs, or `None` without
    /// [`weigh_by`](AccumulatorBuilder::weigh_by).
    #[must_use]
    pub fn total_weight(&self) -> Option<u32> {
        self.total_weight
    }
}

impl<I> Deref for Batch<I> {
    type Target = [I];

    fn deref(&self) -> &[I] {
        &self.items
    }
}

/// Collects single items into batches and gives each caller its own result.
///
/// A handle is cheap to clone, and every clone is the same accumulator. Nothing
/// runs until the first item is submitted, and nothing counts down while the
/// queue is empty.
///
/// An accumulator runs its batches and timers as tokio tasks on the runtime of
/// the latest submission. If that runtime shuts down, the callers of what was
/// queued or running are told so with `Cancelled`, and the next submission from
/// a live runtime continues there.
pub struct AsyncAccumulator<I, T, E>(Arc<Inner<I, T, E>>);

impl<I, T, E> AsyncAccumulator<I, T, E>
where
    I: Send + 'static,
    T: Send + 'static,
    E: Send + Sync + 'static,
{
    /// Starts configuring an accumulator around `batch`.
    ///
    /// `batch` receives the inputs of one batch and returns one result per
    /// input, in the same order (or as the chosen [`Correlation`] says). An
    /// `Err` for the whole call fails every caller of the batch with
    /// [`Error::BatchFailed`](crate::Error::BatchFailed); an `Err` at one
    /// position fails that caller alone with
    /// [`Error::Task`](crate::Error::Task).
    pub fn builder<Fut>(
        batch: impl Fn(Batch<I>) -> Fut + Send + Sync + 'static,
    ) -> AccumulatorBuilder<I, T, E>
    where
        Fut: Future<Output = Result<Vec<Result<T, E>>, E>> + Send + 'static,
    {
        AccumulatorBuilder::new(batch)
    }

    fn from_inner(inner: Arc<Inner<I, T, E>>) -> Self {
        Self(inner)
    }

    /// Hands one item over and waits for its result.
    ///
    /// The item is handed over on the first poll of the returned future. See
    /// [`Submit`] for what dropping it does.
    pub fn submit(&self, input: I) -> Submit<T, E> {
        self.submit_with(input, JobOptions::new())
    }

    /// Like [`submit`](Self::submit), with an id, a start deadline or a
    /// cancellation token for this item.
    ///
    /// The deadline and the token act on this item only: they remove it while it
    /// is queued, and after its batch has started they end the wait of this
    /// caller and leave the batch alone. An accumulator has no priorities and
    /// no job cost, so options that set one are refused with
    /// [`Error::InvalidJobOptions`](crate::Error::InvalidJobOptions).
    pub fn submit_with(&self, input: I, options: JobOptions) -> Submit<T, E> {
        let inner = Arc::clone(&self.0);
        Submit::new(move || inner.enter(input, options))
    }

    /// Closes the batches that hold everything queued now, without waiting for
    /// their windows, and resolves once those batches have ended.
    ///
    /// A full batch still closes on its bound, so a backlog becomes several
    /// batches. An injected controller still decides when each of them runs.
    /// With nothing queued, or on a closed accumulator, it returns at once.
    ///
    /// # Cancel safety
    ///
    /// Dropping the future stops the wait and nothing else: the batches it
    /// closed still run.
    pub async fn flush(&self) {
        self.0.flush().await;
    }

    /// Stops accepting items.
    ///
    /// [`Shutdown::Drain`] runs everything queued as batches, without waiting
    /// for their windows. [`Shutdown::CancelPending`] cancels what is queued,
    /// fires the cancellation token of every running batch and answers their
    /// callers with `Cancelled`; the batch functions are not dropped. A drain
    /// may be followed by `CancelPending`.
    pub fn close(&self, mode: Shutdown) {
        self.0.close(mode);
    }
}

impl<I, T, E> AsyncAccumulator<I, T, E> {
    /// Resolves once the accumulator is closed: nothing is queued, every batch
    /// function has returned and every compensation call has finished.
    ///
    /// # Cancel safety
    ///
    /// Dropping the future stops the wait and nothing else.
    pub async fn closed(&self) {
        self.0.closed().await;
    }

    /// Attaches a listener until the returned [`Subscription`] is dropped.
    ///
    /// Listeners run one at a time, in commit order, with no lock held.
    pub fn subscribe(
        &self,
        listener: impl Fn(&AccumulatorEvent) + Send + Sync + 'static,
    ) -> Subscription {
        self.0.hub.subscribe(listener)
    }

    /// The accumulator's state now, as a value that never changes.
    #[must_use]
    pub fn snapshot(&self) -> AccumulatorSnapshot {
        self.0.snapshot()
    }
}

impl<I, T, E> Clone for AsyncAccumulator<I, T, E> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<I, T, E> fmt::Debug for AsyncAccumulator<I, T, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AsyncAccumulator")
            .field("name", &self.0.limits.name)
            .finish_non_exhaustive()
    }
}
