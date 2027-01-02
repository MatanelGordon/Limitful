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
mod signals;
mod state;
mod submit;
mod undo;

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
///
/// It has no default: [`AccumulatorBuilder::weigh_by`] takes it with the
/// budget, because only you know whether the budget is a hard limit.
///
/// ```
/// use limitful::{AsyncAccumulator, Batch, OverMaxPolicy};
/// use std::time::Duration;
///
/// # #[tokio::main(flavor = "current_thread", start_paused = true)]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// // At most 1,000 bytes per call. A larger document travels alone.
/// let batch_sizes = AsyncAccumulator::builder(|documents: Batch<String>| async move {
///     let size = documents.len();
///     Ok::<_, std::io::Error>(documents.iter().map(|_| Ok(size)).collect())
/// })
/// .weigh_by(
///     |document: &String| u32::try_from(document.len()).unwrap_or(u32::MAX),
///     1_000,
///     OverMaxPolicy::RunAlone,
/// )
/// .accumulation_interval(Duration::from_millis(10))
/// .build()?;
///
/// let (large, small) = tokio::join!(
///     batch_sizes.submit("x".repeat(5_000)),
///     batch_sizes.submit(String::from("y")),
/// );
/// assert_eq!((large?, small?), (1, 1)); // two batches of one
/// # Ok(())
/// # }
/// ```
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
///
/// ```
/// use limitful::{AsyncAccumulator, Batch};
/// use std::time::Duration;
///
/// async fn store(rows: Batch<String>) -> Result<Vec<Result<usize, std::io::Error>>, std::io::Error> {
///     assert!(!rows.is_empty()); // it reads like a slice: a batch is never empty
///     let owned: Vec<String> = rows.into_vec(); // or gives up its inputs
///     Ok(owned.into_iter().map(|row| Ok(row.len())).collect())
/// }
///
/// # #[tokio::main(flavor = "current_thread", start_paused = true)]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let writer = AsyncAccumulator::builder(store)
///     .max_batch_size(500)
///     .accumulation_interval(Duration::from_millis(10))
///     .build()?;
/// assert_eq!(writer.submit(String::from("row")).await?, 3);
/// # Ok(())
/// # }
/// ```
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
    ///
    /// ```
    /// use limitful::Batch;
    ///
    /// async fn fetch(ids: Batch<u32>) -> Result<Vec<Result<String, std::io::Error>>, std::io::Error> {
    ///     tokio::select! {
    ///         () = ids.cancellation().cancelled() => Err(std::io::Error::other("shutting down")),
    ///         pages = download(&ids) => pages,
    ///     }
    /// }
    ///
    /// /// Stands for your bulk request.
    /// async fn download(ids: &[u32]) -> Result<Vec<Result<String, std::io::Error>>, std::io::Error> {
    ///     Ok(ids.iter().map(|id| Ok(format!("page {id}"))).collect())
    /// }
    /// # let _ = fetch;
    /// ```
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
/// # Runtimes
///
/// An accumulator has no task of its own that keeps time. Each [`Submit`]
/// future waits for its own item's window and timeouts on the runtime that
/// polls it, so one caller's timing never depends on another caller's runtime.
///
/// Each batch runs as a tokio task on the runtime of a caller that waits for
/// it: the caller whose poll made the batch due, or else the caller of its
/// first item. When handles to one accumulator are used from several runtimes,
/// a batch can hold items of all of them and still runs on one:
///
/// - If that runtime shuts down before the batch function is called, the task
///   starts again on the runtime of another caller of the batch.
/// - If it shuts down while the batch function runs, the batch cannot be
///   resumed. Its callers get `Cancelled { stage: Executing }`, and with a
///   compensation function configured
///   [`AccumulatorEvent::CompensationFailed`] says that it could not run.
/// - A runtime that is alive but not driven, such as a `current_thread`
///   runtime between two `block_on` calls, runs nothing: a batch on it keeps
///   its batching slot until the runtime is driven again. The timeouts of the
///   callers on other runtimes still answer them.
///
/// An item that is only queued is not lost when its runtime shuts down: its
/// batch runs on the runtime of another caller. Only when a batch is due and
/// no runtime of any of its callers is left are those callers answered, with
/// `Cancelled { stage: Queued }`.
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
    ///
    /// # Examples
    ///
    /// ```
    /// use limitful::{AsyncAccumulator, Batch, Error};
    /// use std::time::Duration;
    ///
    /// async fn halve(numbers: Batch<u32>) -> Result<Vec<Result<u32, &'static str>>, &'static str> {
    ///     if numbers.contains(&0) {
    ///         return Err("the service is down"); // fails every caller of this batch
    ///     }
    ///     let one = |n: &u32| if n % 2 == 0 { Ok(n / 2) } else { Err("odd") }; // fails one caller
    ///     Ok(numbers.iter().map(one).collect())
    /// }
    ///
    /// # #[tokio::main(flavor = "current_thread", start_paused = true)]
    /// # async fn main() -> Result<(), limitful::ConfigError> {
    /// let halves = AsyncAccumulator::builder(halve)
    ///     .max_batch_size(2)
    ///     .accumulation_interval(Duration::from_millis(10))
    ///     .build()?;
    ///
    /// let (even, odd) = tokio::join!(halves.submit(8), halves.submit(3));
    /// assert_eq!(even, Ok(4));
    /// assert_eq!(odd, Err(Error::Task("odd")));
    ///
    /// let (zero, other) = tokio::join!(halves.submit(0), halves.submit(8));
    /// assert!(matches!(zero, Err(Error::BatchFailed { .. })));
    /// assert!(matches!(other, Err(Error::BatchFailed { .. })));
    /// # Ok(())
    /// # }
    /// ```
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
    ///
    /// # Errors
    ///
    /// The future resolves to the result the batch function returned for this
    /// item, with its error in [`Error::Task`](crate::Error::Task), or to:
    ///
    /// - [`Error::BatchFailed`](crate::Error::BatchFailed): the batch function
    ///   failed as a whole.
    /// - [`Error::ContractViolation`](crate::Error::ContractViolation): its
    ///   results did not match its inputs.
    /// - [`Error::QueueFull`](crate::Error::QueueFull),
    ///   [`Error::WaitingRoomFull`](crate::Error::WaitingRoomFull) or
    ///   [`Error::Closed`](crate::Error::Closed): the item was refused and
    ///   joined no batch.
    /// - [`Error::InvalidJobOptions`](crate::Error::InvalidJobOptions): the
    ///   item weighs zero, or more than the budget under
    ///   [`OverMaxPolicy::Reject`], or it was submitted outside a tokio
    ///   runtime.
    /// - [`Error::TimedOut`](crate::Error::TimedOut) or
    ///   [`Error::Cancelled`](crate::Error::Cancelled), with the stage the
    ///   item was in.
    ///
    /// # Panics
    ///
    /// A panic of the batch function is raised again in every caller of that
    /// batch, and so is a panic of a key function of the correlation or of
    /// `Clone` of an input; the message names the function. A panic of the
    /// weight function reaches the submitter, whose item is not queued. The
    /// destructor of an input that joined no batch runs in its own caller's
    /// task, so a panic in it stays there.
    ///
    /// A [`Submit`] that was accepted on one runtime and is then polled on a
    /// tokio runtime without a time driver panics there, as
    /// `tokio::time::sleep` does.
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
    ///
    /// # Errors
    ///
    /// Like [`submit`](Self::submit), and also:
    ///
    /// - [`Error::InvalidJobOptions`](crate::Error::InvalidJobOptions): the
    ///   options set a priority or a cost.
    /// - [`Error::DeadlineUnreachable`](crate::Error::DeadlineUnreachable): the
    ///   deadline had passed at submission.
    ///
    /// # Examples
    ///
    /// ```
    /// use limitful::{AsyncAccumulator, Batch, Error, JobOptions};
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread", start_paused = true)]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let echo = AsyncAccumulator::builder(|numbers: Batch<u32>| async move {
    ///     Ok::<_, std::io::Error>(numbers.iter().map(|n| Ok(*n)).collect())
    /// })
    /// .max_batch_size(100)
    /// .accumulation_interval(Duration::from_millis(10))
    /// .build()?;
    ///
    /// let named = echo.submit_with(7, JobOptions::new().id("order-7")).await?;
    /// assert_eq!(named, 7);
    ///
    /// let prioritized = echo.submit_with(8, JobOptions::new().priority(5)).await;
    /// assert!(matches!(prioritized, Err(Error::InvalidJobOptions { .. })));
    /// # Ok(())
    /// # }
    /// ```
    pub fn submit_with(&self, input: I, options: JobOptions) -> Submit<T, E> {
        let inner = Arc::clone(&self.0);
        Submit::new(move || inner.enter(input, options))
    }

    /// Closes the batches that hold everything handed over so far, without
    /// waiting for their windows, and resolves once those batches have ended.
    ///
    /// A full batch still closes on its bound, so a backlog becomes several
    /// batches. An injected controller still decides when each of them runs.
    ///
    /// It is a barrier for everything handed over before it: callers that
    /// still wait for queue room are covered, and a batch that already runs
    /// with such items is waited for too, also during a drain. It returns at
    /// once only when nothing handed over so far waits for room, is queued or
    /// is running, and on a closed accumulator.
    ///
    /// # Cancel safety
    ///
    /// Dropping the future stops the wait and nothing else: the batches it
    /// closed still run.
    ///
    /// # Examples
    ///
    /// ```
    /// use limitful::{AsyncAccumulator, Batch};
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread", start_paused = true)]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let echo = AsyncAccumulator::builder(|numbers: Batch<u32>| async move {
    ///     Ok::<_, std::io::Error>(numbers.iter().map(|n| Ok(*n)).collect())
    /// })
    /// .max_batch_size(100)
    /// .accumulation_interval(Duration::from_secs(60))
    /// .build()?;
    ///
    /// // `join!` polls the submission first, so the item is queued when `flush` looks.
    /// let (last, ()) = tokio::join!(echo.submit(7), echo.flush());
    /// assert_eq!(last?, 7); // the end of the input did not wait a minute
    /// # Ok(())
    /// # }
    /// ```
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
    ///
    /// It returns at once; [`closed`](Self::closed) waits. From now on every
    /// submission gets [`Error::Closed`](crate::Error::Closed).
    ///
    /// # Examples
    ///
    /// ```
    /// use limitful::{AsyncAccumulator, Batch, Error, Shutdown};
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread", start_paused = true)]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let echo = AsyncAccumulator::builder(|numbers: Batch<u32>| async move {
    ///     Ok::<_, std::io::Error>(numbers.iter().map(|n| Ok(*n)).collect())
    /// })
    /// .max_batch_size(100)
    /// .accumulation_interval(Duration::from_secs(60))
    /// .build()?;
    ///
    /// let shutdown = async {
    ///     echo.close(Shutdown::Drain);
    ///     echo.closed().await;
    /// };
    /// let (queued, ()) = tokio::join!(echo.submit(7), shutdown);
    /// assert_eq!(queued?, 7); // a drain runs what was queued
    ///
    /// let late = echo.submit(8).await;
    /// assert!(matches!(late, Err(Error::Closed)));
    /// # Ok(())
    /// # }
    /// ```
    pub fn close(&self, mode: Shutdown) {
        self.0.close(mode);
    }
}

impl<I, T, E> AsyncAccumulator<I, T, E> {
    /// Resolves once the accumulator is closed: nothing is queued, every batch
    /// function has returned and every compensation call has finished.
    ///
    /// One call can still come afterwards. A result that has reached its
    /// [`Submit`] is its caller's; if that future is dropped without having
    /// been polled again, nobody read the result and its compensation starts
    /// at that moment, also after this has resolved. Finish or drop every
    /// `Submit` first if the process ends after `closed`.
    ///
    /// # Cancel safety
    ///
    /// Dropping the future stops the wait and nothing else.
    pub async fn closed(&self) {
        self.0.closed().await;
    }

    /// Attaches a listener until the returned [`Subscription`] is dropped.
    ///
    /// Each thread calls the listeners for what it did, with no lock held, so
    /// calls may overlap and events may arrive out of order.
    pub fn subscribe(
        &self,
        listener: impl Fn(&AccumulatorEvent) + Send + Sync + 'static,
    ) -> Subscription {
        self.0.hub.subscribe(listener)
    }

    /// The accumulator's state now, as a value that never changes.
    ///
    /// # Examples
    ///
    /// ```
    /// use limitful::{AsyncAccumulator, Batch};
    /// use std::time::Duration;
    ///
    /// let echo = AsyncAccumulator::builder(|numbers: Batch<u32>| async move {
    ///     Ok::<_, std::io::Error>(numbers.iter().map(|n| Ok(*n)).collect())
    /// })
    /// .max_batch_size(100)
    /// .accumulation_interval(Duration::from_millis(10))
    /// .build()?;
    ///
    /// let now = echo.snapshot();
    /// assert_eq!((now.queued, now.current_batch_size, now.in_flight_batches), (0, 0, 0));
    /// assert_eq!(now.queued_weight, None); // no `weigh_by`
    /// # Ok::<(), limitful::ConfigError>(())
    /// ```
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
