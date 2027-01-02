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
    /// [`flush`](crate::AsyncAccumulator::flush) was called.
    Flush,
    /// The accumulator is draining.
    Shutdown,
}

/// One transition of an accumulator, as an owned value.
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
    /// An accepted item reached its one terminal outcome.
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
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct AccumulatorSnapshot {
    /// Items in the queue.
    pub queued: usize,
    /// The summed weight of the queued items, with `weigh_by`.
    pub queued_weight: Option<u64>,
    /// Items the next batch would take from the queue now.
    pub current_batch_size: usize,
    /// The weight of those items, with `weigh_by`.
    pub current_batch_weight: Option<u32>,
    /// Batches whose batch function is running.
    pub in_flight_batches: usize,
    /// Listener calls that panicked.
    pub listener_panics: u64,
}
