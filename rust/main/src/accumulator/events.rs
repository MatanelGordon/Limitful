//! What an accumulator reports, and its state at one moment.

use std::time::Duration;

use crate::{JobId, JobOutcome, RejectReason};

/// Why a batch was closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum BatchReason {
    /// It holds `max_batch_size` items.
    Size,
    /// Its weight budget is used up, or the next item does not fit.
    Weight,
    /// The accumulation window of its first item ended.
    Interval,
    /// It waited for a free batching slot: what is queued while every slot is
    /// busy starts as soon as one is free, without a window of its own.
    Backlog,
    /// [`flush`](crate::AsyncAccumulator::flush) was called.
    Flush,
    /// The accumulator is draining.
    Shutdown,
}

/// One transition of an accumulator, as an owned value.
///
/// Listeners given to [`AccumulatorBuilder::on_event`](crate::AccumulatorBuilder::on_event)
/// or to [`AsyncAccumulator::subscribe`](crate::AsyncAccumulator::subscribe)
/// receive it. The enum is `#[non_exhaustive]`, so a `match` needs a
/// catch-all arm.
///
/// ```
/// use limitful::{AccumulatorEvent, AsyncAccumulator, Batch, BatchReason};
/// use std::{
///     sync::{Arc, Mutex},
///     time::Duration,
/// };
///
/// # #[tokio::main(flavor = "current_thread", start_paused = true)]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let started = Arc::new(Mutex::new(Vec::new()));
/// let sink = Arc::clone(&started);
/// let echo = AsyncAccumulator::builder(|numbers: Batch<u32>| async move {
///     Ok::<_, std::io::Error>(numbers.iter().map(|n| Ok(*n)).collect())
/// })
/// .max_batch_size(2)
/// .accumulation_interval(Duration::from_millis(10))
/// .on_event(move |event| {
///     if let AccumulatorEvent::BatchStarted { size, reason, .. } = event {
///         sink.lock().unwrap().push((*size, *reason));
///     }
/// })
/// .build()?;
///
/// let (one, two) = tokio::join!(echo.submit(1), echo.submit(2));
/// assert_eq!((one?, two?), (1, 2));
/// assert_eq!(*started.lock().unwrap(), [(2, BatchReason::Size)]);
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum AccumulatorEvent {
    /// A batch was formed and its batch function is about to be called.
    BatchStarted {
        /// The batch, as named in [`Error::BatchFailed`](crate::Error::BatchFailed).
        batch_id: String,
        /// Items in the batch.
        size: usize,
        /// What closed it.
        reason: BatchReason,
    },
    /// The batch function returned, or was stopped by the injected controller.
    BatchFinished {
        /// The batch.
        batch_id: String,
        /// Whether the function returned `Ok` with results that match its inputs.
        ok: bool,
        /// Time from the start of the batch.
        duration: Duration,
    },
    /// A queued item did not fit the batch that just closed. It leads the next one.
    BatchExceeded {
        /// The weight of the closed batch, with `weigh_by`.
        weight: Option<u32>,
        /// The item that stays queued.
        carried_over: JobId,
    },
    /// A batch closed because it reached its size or weight bound.
    MaxBatch {
        /// The weight of the batch, with `weigh_by`.
        weight: Option<u32>,
        /// Items in the batch.
        size: usize,
    },
    /// An item reached its one terminal outcome without being rejected: an
    /// accepted item, or one whose token had fired before it was handed over,
    /// which ends as `Cancelled` at `PreAdmission` and was never accepted.
    ItemFinished {
        /// The item.
        job_id: JobId,
        /// How it ended, as its caller saw it.
        outcome: JobOutcome,
    },
    /// An item was refused. It joined no batch.
    ItemRejected {
        /// The item.
        job_id: JobId,
        /// Why.
        reason: RejectReason,
    },
    /// The compensation function failed or panicked. It is not called again.
    CompensationFailed {
        /// The batch it was called for.
        batch_id: String,
        /// The items it was called for, in batch order.
        job_ids: Vec<JobId>,
        /// The failure, as text.
        error: String,
    },
}

/// An accumulator's state at one moment.
///
/// It is a plain value: reading it holds no lock, and it does not change when
/// the accumulator does.
/// [`AsyncAccumulator::snapshot`](crate::AsyncAccumulator::snapshot) returns
/// it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct AccumulatorSnapshot {
    /// Callers waiting for room in a full queue, under an
    /// [`Overflow`](crate::Overflow) mode that waits.
    pub waiting: usize,
    /// Items in the queue.
    pub queued: usize,
    /// The summed weight of the queued items, with `weigh_by`.
    pub queued_weight: Option<u64>,
    /// Items the next batch would take from the queue now.
    pub current_batch_size: usize,
    /// The weight of those items, with `weigh_by`.
    pub current_batch_weight: Option<u32>,
    /// Batches that are formed and whose batch function has not returned.
    pub in_flight_batches: usize,
    /// Listener calls that panicked.
    pub listener_panics: u64,
}
