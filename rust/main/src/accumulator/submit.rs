//! The future one caller awaits, and the cell its outcome arrives in.

use std::{
    fmt,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    task::{Context, Poll, Waker},
};

use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};

use crate::{CancelStage, Error};

/// How an item ended for its caller.
pub(super) enum Settled<T, E> {
    Done(Result<T, Error<E>>),
    /// The batch function panicked, with its message if it had one.
    Panicked(Option<Arc<str>>),
}

/// Where the accumulator leaves one item's outcome for its caller.
///
/// Who settles an item is decided under the accumulator's lock; this small lock
/// only hands the outcome over, so a caller can poll without the big one.
pub(super) struct Slot<T, E>(Mutex<Cell<T, E>>);

struct Cell<T, E> {
    outcome: Option<Settled<T, E>>,
    waker: Option<Waker>,
}

impl<T, E> Slot<T, E> {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self(Mutex::new(Cell {
            outcome: None,
            waker: None,
        })))
    }

    /// Stores the outcome and returns who to wake once every lock is released.
    pub(super) fn settle(&self, outcome: Settled<T, E>) -> Option<Waker> {
        let mut cell = self.lock();
        cell.outcome = Some(outcome);
        cell.waker.take()
    }

    fn poll(&self, cx: &Context<'_>) -> Poll<Settled<T, E>> {
        let mut cell = self.lock();
        if let Some(outcome) = cell.outcome.take() {
            return Poll::Ready(outcome);
        }
        match &mut cell.waker {
            Some(waker) => waker.clone_from(cx.waker()),
            empty => *empty = Some(cx.waker().clone()),
        }
        Poll::Pending
    }

    fn take(&self) -> Option<Settled<T, E>> {
        self.lock().outcome.take()
    }

    fn lock(&self) -> MutexGuard<'_, Cell<T, E>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// What a [`Submit`] tells its accumulator when the caller stops waiting.
pub(super) trait Home: Send + Sync {
    /// The caller of item `seq` cancelled or went away.
    fn leave(&self, seq: u64);
}

/// An item that the accumulator accepted.
pub(super) struct Entered<T, E> {
    pub(super) seq: u64,
    pub(super) slot: Arc<Slot<T, E>>,
    pub(super) home: Arc<dyn Home>,
    pub(super) cancellation: Option<CancellationToken>,
}

type Enter<T, E> = Box<dyn FnOnce() -> Result<Entered<T, E>, Error<E>> + Send>;

/// One item on its way through an accumulator.
///
/// Nothing happens until the first poll, which hands the item over and decides
/// whether the queue has room.
///
/// # Cancel safety
///
/// Dropping a `Submit` withdraws its item. A queued item is removed and joins no
/// batch. An item in a running batch is abandoned: the batch runs on for its
/// other callers, and the item's result is discarded and offered to the
/// compensation function.
#[must_use = "futures do nothing unless awaited"]
pub struct Submit<T, E>(Stage<T, E>);

enum Stage<T, E> {
    New(Enter<T, E>),
    Waiting {
        entered: Entered<T, E>,
        cancelled: Option<Pin<Box<WaitForCancellationFutureOwned>>>,
    },
    Done,
}

impl<T, E> Submit<T, E> {
    pub(super) fn new(
        enter: impl FnOnce() -> Result<Entered<T, E>, Error<E>> + Send + 'static,
    ) -> Self {
        Self(Stage::New(Box::new(enter)))
    }
}

impl<T, E> Future for Submit<T, E> {
    type Output = Result<T, Error<E>>;

    /// A panic in the batch function is raised again here.
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        match std::mem::replace(&mut this.0, Stage::Done) {
            Stage::New(enter) => match enter() {
                Ok(mut entered) => {
                    let token = entered.cancellation.take();
                    this.0 = Stage::Waiting {
                        entered,
                        cancelled: token.map(|token| Box::pin(token.cancelled_owned())),
                    };
                }
                Err(refusal) => return Poll::Ready(Err(refusal)),
            },
            other => this.0 = other,
        }
        let Stage::Waiting { entered, cancelled } = &mut this.0 else {
            return polled_after_completion();
        };
        let settled = match entered.slot.poll(cx) {
            Poll::Ready(settled) => settled,
            Poll::Pending => {
                let fired = cancelled
                    .as_mut()
                    .is_some_and(|cancelled| cancelled.as_mut().poll(cx).is_ready());
                if !fired {
                    return Poll::Pending;
                }
                entered.home.leave(entered.seq);
                // Leaving settles the item unless its outcome arrived first.
                entered
                    .slot
                    .take()
                    .unwrap_or(Settled::Done(Err(Error::Cancelled {
                        stage: CancelStage::Executing,
                    })))
            }
        };
        this.0 = Stage::Done;
        match settled {
            Settled::Done(outcome) => Poll::Ready(outcome),
            Settled::Panicked(message) => repeat_panic(message.as_deref()),
        }
    }
}

impl<T, E> Drop for Submit<T, E> {
    fn drop(&mut self) {
        if let Stage::Waiting { entered, .. } = &self.0 {
            entered.home.leave(entered.seq);
        }
    }
}

impl<T, E> fmt::Debug for Submit<T, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let stage = match self.0 {
            Stage::New(_) => "new",
            Stage::Waiting { .. } => "waiting",
            Stage::Done => "done",
        };
        f.debug_struct("Submit")
            .field("stage", &stage)
            .finish_non_exhaustive()
    }
}

/// The batch function panicked for every caller of the batch, not only for the
/// task that ran it.
#[allow(clippy::panic)]
fn repeat_panic(message: Option<&str>) -> ! {
    panic!(
        "the batch function panicked: {}",
        message.unwrap_or("no message")
    )
}

/// The caller broke the `Future` contract, as with any `async` block.
#[allow(clippy::panic)]
fn polled_after_completion<T>() -> Poll<T> {
    panic!("`Submit` polled after completion")
}
