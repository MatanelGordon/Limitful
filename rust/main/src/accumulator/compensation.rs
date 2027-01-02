//! What a compensation function receives.

use std::{fmt, future::Future, sync::Arc};

use crate::{BoxFuture, JobId};

/// The error type of a compensation function. `?` converts any
/// `std::error::Error + Send + Sync + 'static` into it.
pub type CompensationError = Box<dyn std::error::Error + Send + Sync>;

/// Why a batch has items to compensate. When several apply, the last one listed
/// here is reported.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum CompensationReason {
    /// Some callers cancelled, were dropped, or reached `item_execution_timeout`
    /// after the batch started.
    CallersGaveUp,
    /// The batch ran longer than `batch_execution_timeout`, or the injected
    /// controller's execution timeout stopped it.
    BatchTimedOut,
    /// The accumulator was closed with `CancelPending`, or the injected
    /// controller cancelled the running batch.
    InstanceCancelled,
}

impl CompensationReason {
    /// The stronger of two reasons.
    pub(super) fn max(self, other: Self) -> Self {
        let rank = |reason| match reason {
            Self::CallersGaveUp => 0,
            Self::BatchTimedOut => 1,
            Self::InstanceCancelled => 2,
        };
        if rank(other) > rank(self) {
            other
        } else {
            self
        }
    }
}

/// What the batch produced for an item whose caller did not receive it.
#[derive(Debug)]
#[non_exhaustive]
pub enum ItemOutcome<T, E> {
    /// The batch returned this result for the item.
    Completed(Result<T, E>),
    /// The whole batch failed: the one error every caller of the batch received.
    BatchFailed(Arc<E>),
    /// The batch returned nothing usable for the item, or did not return.
    NoResult,
}

/// One item whose caller did not receive the batch's result.
#[derive(Debug)]
pub struct Affected<I, T, E> {
    /// The item, as named in events.
    pub job_id: JobId,
    /// A copy of the input the batch function consumed.
    pub input: I,
    /// What the batch produced for it.
    pub outcome: ItemOutcome<T, E>,
}

/// The items of one batch whose work may need to be undone. Callers that
/// received their result are not in it.
///
/// The function given to
/// [`AccumulatorBuilder::compensate`](crate::AccumulatorBuilder::compensate)
/// receives it, once for each affected batch.
///
/// ```
/// use limitful::accumulator::{Compensation, CompensationError, ItemOutcome};
///
/// /// Refunds the charges whose callers never saw their receipt.
/// async fn refund(undo: Compensation<u64, String, std::io::Error>) -> Result<(), CompensationError> {
///     for item in undo.affected {
///         if let ItemOutcome::Completed(Ok(receipt)) = item.outcome {
///             println!("{}: refunding order {} ({receipt})", undo.batch_id, item.input);
///         }
///     }
///     Ok(())
/// }
/// # let _ = refund;
/// ```
#[derive(Debug)]
pub struct Compensation<I, T, E> {
    /// The batch.
    pub batch_id: String,
    /// Why the batch has affected items.
    pub reason: CompensationReason,
    /// The affected items, in batch order.
    pub affected: Vec<Affected<I, T, E>>,
}

/// A configured compensation function, and how to copy the inputs it needs.
pub(super) struct Compensator<I, T, E> {
    pub(super) copy: Box<dyn Fn(&I) -> I + Send + Sync>,
    pub(super) run: CompensateFn<I, T, E>,
}

type CompensateFn<I, T, E> = Box<
    dyn Fn(Compensation<I, T, E>) -> BoxFuture<'static, Result<(), CompensationError>>
        + Send
        + Sync,
>;

impl<I: Clone + 'static, T: 'static, E: 'static> Compensator<I, T, E> {
    pub(super) fn new<Fut>(f: impl Fn(Compensation<I, T, E>) -> Fut + Send + Sync + 'static) -> Self
    where
        Fut: Future<Output = Result<(), CompensationError>> + Send + 'static,
    {
        Self {
            copy: Box::new(I::clone),
            run: Box::new(move |compensation| Box::pin(f(compensation))),
        }
    }
}

impl<I, T, E> fmt::Debug for Compensator<I, T, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Compensator").finish_non_exhaustive()
    }
}
