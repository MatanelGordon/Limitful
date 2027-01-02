//! The future one caller awaits, and the cell its outcome arrives in.

use std::{
    fmt,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    task::{Context, Poll, Waker},
};

use tokio::time::Instant;
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};

use crate::{BoxFuture, CancelStage, Error};

/// How an item ended for its caller.
pub(super) enum Settled<T, E> {
    Done(Result<T, Error<E>>),
    /// A function of the batch panicked: which one, and its message.
    Panicked(Arc<str>),
}

/// What happens to a result that arrived and was never read: called with it
/// when its `Submit` is dropped, so that it can be undone.
pub(super) type Late<T, E> = Box<dyn FnOnce(Settled<T, E>) + Send>;

/// Where the accumulator leaves one item's outcome for its caller, and the next
/// moment at which the caller has to look without being told.
///
/// Who settles an item is decided under the accumulator's lock; this small lock
/// only hands the outcome over, so a caller can poll without the big one.
pub(super) struct Slot<T, E>(Mutex<Cell<T, E>>);

struct Cell<T, E> {
    outcome: Option<Settled<T, E>>,
    waker: Option<Waker>,
    /// When time alone ends something for this item: its stage timeout, its
    /// start deadline, its accumulation window or its batch's timeout.
    due: Option<Instant>,
    /// The input of an item that joined no batch, on its way back to its caller.
    returned: Option<Box<dyn Send>>,
    late: Option<Late<T, E>>,
}

/// An outcome with what travels with it. Both extras are the caller's values,
/// so they are dropped by the caller's own task.
pub(super) struct Taken<T, E> {
    pub(super) settled: Settled<T, E>,
    returned: Option<Box<dyn Send>>,
    late: Option<Late<T, E>>,
}

impl<T, E> Slot<T, E> {
    pub(super) fn new() -> Arc<Self> {
        Arc::new(Self(Mutex::new(Cell {
            outcome: None,
            waker: None,
            due: None,
            returned: None,
            late: None,
        })))
    }

    /// Stores the outcome and returns who to wake once every lock is released.
    pub(super) fn settle(&self, outcome: Settled<T, E>) -> Option<Waker> {
        self.settle_keeping(outcome, None)
    }

    /// [`settle`](Self::settle) for a result of a batch, with what undoes it if
    /// nobody reads it.
    pub(super) fn settle_keeping(
        &self,
        outcome: Settled<T, E>,
        late: Option<Late<T, E>>,
    ) -> Option<Waker> {
        let mut cell = self.lock();
        cell.outcome = Some(outcome);
        cell.late = late;
        cell.due = None;
        cell.waker.take()
    }

    /// [`settle`](Self::settle) for an item that joined no batch: its input
    /// goes back with the outcome.
    pub(super) fn settle_returning(
        &self,
        outcome: Settled<T, E>,
        input: Box<dyn Send>,
    ) -> Option<Waker> {
        let mut cell = self.lock();
        cell.outcome = Some(outcome);
        cell.returned = Some(input);
        cell.due = None;
        cell.waker.take()
    }

    /// Sets the next moment the caller has to look at by itself. Returns who to
    /// wake when that is earlier than what the caller is waiting for.
    pub(super) fn schedule(&self, due: Option<Instant>) -> Option<Waker> {
        let mut cell = self.lock();
        let earlier = match (due, cell.due) {
            (Some(new), Some(old)) => new < old,
            (Some(_), None) => true,
            (None, _) => false,
        };
        cell.due = due;
        // The caller registers again when it is polled.
        earlier.then(|| cell.waker.take()).flatten()
    }

    /// The outcome if it has arrived. Otherwise the caller is registered, and
    /// the moment it has to wait for comes back.
    fn poll(&self, cx: &Context<'_>) -> Result<Taken<T, E>, Option<Instant>> {
        // The waker is the caller's code: it is cloned and dropped outside the lock.
        let waker = cx.waker().clone();
        let (replaced, due) = {
            let mut cell = self.lock();
            if let Some(taken) = take(&mut cell) {
                return Ok(taken);
            }
            (cell.waker.replace(waker), cell.due)
        };
        drop(replaced);
        Err(due)
    }

    fn take(&self) -> Option<Taken<T, E>> {
        take(&mut self.lock())
    }

    fn lock(&self) -> MutexGuard<'_, Cell<T, E>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

fn take<T, E>(cell: &mut Cell<T, E>) -> Option<Taken<T, E>> {
    let settled = cell.outcome.take()?;
    Some(Taken {
        settled,
        returned: cell.returned.take(),
        late: cell.late.take(),
    })
}

impl<T, E> Taken<T, E> {
    /// The caller has its outcome. Nothing needs to be undone.
    fn read(self) -> Settled<T, E> {
        let Self {
            settled,
            returned,
            late,
        } = self;
        drop(late);
        // Last: the destructor of an input is the caller's code and may panic.
        drop(returned);
        settled
    }

    /// The caller went away without reading its outcome.
    fn discard(self) {
        let Self {
            settled,
            returned,
            late,
        } = self;
        match late {
            Some(late) => late(settled),
            None => drop(settled),
        }
        drop(returned);
    }
}

/// What a [`Submit`] needs from its accumulator while its caller waits.
pub(super) trait Home: Send + Sync {
    /// The caller of item `seq` cancelled or went away.
    fn leave(&self, seq: u64);

    /// The moment `at`, which item `seq` was waiting for, has come.
    fn reached(&self, seq: u64, at: Instant);

    /// A wait for `at` that belongs to the runtime this is called on, or
    /// `None` outside a tokio runtime.
    fn sleep_until(&self, at: Instant) -> Option<BoxFuture<'static, ()>>;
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
/// While it waits, this future keeps the item's own time: its accumulation
/// window, its stage timeout, its start deadline and the timeouts of its
/// batch. It does so on the runtime that polls it, so an item's timing never
/// depends on another runtime, and a caller that is not polled is not timed.
///
/// # Cancel safety
///
/// Dropping a `Submit` withdraws its item. A queued item is removed and joins no
/// batch. An item in a running batch is abandoned: the batch runs on for its
/// other callers, and the item's result is discarded and offered to the
/// compensation function. That also holds for a result that had arrived and
/// was not read yet: it is offered in a compensation call of its own.
#[must_use = "futures do nothing unless awaited"]
pub struct Submit<T, E>(Stage<T, E>);

enum Stage<T, E> {
    New(Enter<T, E>),
    Waiting {
        entered: Entered<T, E>,
        cancelled: Option<Pin<Box<WaitForCancellationFutureOwned>>>,
        /// The wait for the item's next moment, made by the last poll.
        sleep: Option<BoxFuture<'static, ()>>,
    },
    Done,
}

/// How many of its own moments one poll acts on before it lets other tasks run.
const MOMENTS_PER_POLL: usize = 8;

impl<T, E> Submit<T, E> {
    pub(super) fn new(
        enter: impl FnOnce() -> Result<Entered<T, E>, Error<E>> + Send + 'static,
    ) -> Self {
        Self(Stage::New(Box::new(enter)))
    }

    /// Ends the wait with an outcome.
    fn finish(&mut self, taken: Taken<T, E>) -> Poll<Result<T, Error<E>>> {
        self.0 = Stage::Done;
        match taken.read() {
            Settled::Done(outcome) => Poll::Ready(outcome),
            Settled::Panicked(message) => repeat_panic(&message),
        }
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
                        sleep: None,
                    };
                }
                Err(refusal) => return Poll::Ready(Err(refusal)),
            },
            other => this.0 = other,
        }
        for _ in 0..MOMENTS_PER_POLL {
            let Stage::Waiting {
                entered,
                cancelled,
                sleep,
            } = &mut this.0
            else {
                return polled_after_completion();
            };
            // A wait made by an earlier poll may belong to another runtime.
            *sleep = None;
            let due = match entered.slot.poll(cx) {
                Ok(taken) => return this.finish(taken),
                Err(due) => due,
            };
            let fired = cancelled
                .as_mut()
                .is_some_and(|cancelled| cancelled.as_mut().poll(cx).is_ready());
            if fired {
                entered.home.leave(entered.seq);
                // Leaving settles the item unless its outcome arrived first.
                return match entered.slot.take() {
                    Some(taken) => this.finish(taken),
                    None => {
                        this.0 = Stage::Done;
                        Poll::Ready(Err(Error::Cancelled {
                            stage: CancelStage::Executing,
                        }))
                    }
                };
            }
            let Some(at) = due else {
                return Poll::Pending;
            };
            let Some(mut wait) = entered.home.sleep_until(at) else {
                return Poll::Pending;
            };
            if wait.as_mut().poll(cx).is_pending() {
                *sleep = Some(wait);
                return Poll::Pending;
            }
            entered.home.reached(entered.seq, at);
        }
        // Still not settled: give way, and look again at once.
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

impl<T, E> Drop for Submit<T, E> {
    fn drop(&mut self) {
        if let Stage::Waiting { entered, .. } = &self.0 {
            entered.home.leave(entered.seq);
            if let Some(taken) = entered.slot.take() {
                taken.discard();
            }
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

/// A function of the batch panicked for every caller of the batch, not only for
/// the task that ran it.
#[allow(clippy::panic)]
fn repeat_panic(message: &str) -> ! {
    panic!("{message}")
}

/// The caller broke the `Future` contract, as with any `async` block.
#[allow(clippy::panic)]
fn polled_after_completion<T>() -> Poll<T> {
    panic!("`Submit` polled after completion")
}
