//! The future that carries one job from submission to its outcome.

use std::{
    fmt,
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use pin_project_lite::pin_project;
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};

use crate::{
    Error, JobOutcome,
    engine::{Admission, Admitted, Request, Step, Watch},
    error::Refusal,
    events::drop_quietly,
};

pin_project! {
    /// One job, run inline by whichever task awaits it.
    ///
    /// Nothing happens until the first poll, which submits the job. Your future is
    /// polled for the first time once the job is admitted.
    ///
    /// # Cancel safety
    ///
    /// Dropping a `Run` cancels its job. A queued job is removed and never runs.
    /// Running work is dropped at its current `.await`, and its slot is released
    /// once it is gone.
    #[must_use = "futures do nothing unless awaited"]
    pub struct Run<F> {
        // Declared before `stage`, so that the work is dropped before its slot is released.
        #[pin]
        work: Option<F>,
        stage: Stage,
        cancelled: Option<Pin<Box<WaitForCancellationFutureOwned>>>,
    }
}

enum Stage {
    New(Box<Submission>),
    Admitted(Admitted),
    Done,
}

struct Submission {
    admission: Arc<dyn Admission>,
    request: Request,
}

impl<F> Run<F> {
    pub(crate) fn new(admission: Arc<dyn Admission>, request: Request, work: F) -> Self {
        Self {
            work: Some(work),
            stage: Stage::New(Box::new(Submission { admission, request })),
            cancelled: None,
        }
    }

    /// Runs work for a job that is already accepted.
    pub(crate) fn admitted(admitted: Admitted, token: CancellationToken, work: F) -> Self {
        Self {
            work: Some(work),
            stage: Stage::Admitted(admitted),
            cancelled: Some(Box::pin(token.cancelled_owned())),
        }
    }

    /// A look at the job from outside, once it is accepted.
    pub(crate) fn watch(&self) -> Option<Watch> {
        match &self.stage {
            Stage::Admitted(admitted) => admitted.watch(),
            Stage::New(_) | Stage::Done => None,
        }
    }

    /// Submits the job now instead of at the first poll.
    pub(crate) fn submit(self: Pin<&mut Self>) -> Result<(), Refusal> {
        let this = self.project();
        if let Stage::New(submission) = std::mem::replace(this.stage, Stage::Done) {
            let Submission { admission, request } = *submission;
            let token = request.options.cancellation.clone();
            *this.stage = Stage::Admitted(admission.admit(request)?);
            *this.cancelled = token.map(|token| Box::pin(token.cancelled_owned()));
        }
        Ok(())
    }
}

impl<F, T, E> Future for Run<F>
where
    F: Future<Output = Result<T, E>>,
{
    type Output = Result<T, Error<E>>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.poll_outcome(cx).map(|outcome| match outcome {
            Ok(result) => result.map_err(Error::Task),
            Err(refusal) => Err(refusal.widen()),
        })
    }
}

impl<F, T, E> Run<F>
where
    F: Future<Output = Result<T, E>>,
{
    /// The work's own result, or what stopped it.
    ///
    /// Unlike [`Error`], which can hold a shared `Arc<E>`, this is `Send` for any
    /// `E: Send`, so a task can return it.
    pub(crate) fn poll_outcome(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<Result<T, E>, Refusal>> {
        if matches!(self.stage, Stage::New(_)) {
            if let Err(refusal) = self.as_mut().submit() {
                self.project().work.set(None);
                return Poll::Ready(Err(refusal));
            }
        }
        let mut this = self.project();
        let Stage::Admitted(admitted) = this.stage else {
            return polled_after_completion();
        };
        let Some(ticket) = admitted.ticket() else {
            return polled_after_completion();
        };

        let refusal = match ticket.poll_step(cx) {
            Poll::Ready(Step::Return(refusal)) => {
                this.work.set(None);
                admitted.release();
                Some(refusal)
            }
            Poll::Ready(Step::Abort(refusal)) => {
                this.work.set(None);
                admitted.leave();
                Some(refusal)
            }
            step @ (Poll::Ready(Step::Work) | Poll::Pending) => {
                let fired = this
                    .cancelled
                    .as_mut()
                    .is_some_and(|cancelled| cancelled.as_mut().poll(cx).is_ready());
                if fired {
                    this.work.set(None);
                    admitted.leave()
                } else if step.is_pending() {
                    return Poll::Pending;
                } else {
                    None
                }
            }
        };
        if let Some(refusal) = refusal {
            *this.stage = Stage::Done;
            return Poll::Ready(Err(refusal));
        }

        if this.work.is_none() {
            return polled_after_completion();
        }
        admitted.polling = true;
        let mut polling = Polling {
            work: this.work.as_mut(),
            admitted: &mut *admitted,
            unwinding: true,
        };
        let polled = match polling.work.as_mut().as_pin_mut() {
            Some(work) => work.poll(cx),
            None => Poll::Pending,
        };
        let Poll::Ready(result) = polled else {
            polling.returned();
            admitted.polling = false;
            return Poll::Pending;
        };
        // Still the work's own code: a destructor that panics is a panic of the job.
        polling.work.set(None);
        polling.returned();
        admitted.polling = false;
        admitted.finish(match &result {
            Ok(_) => JobOutcome::Succeeded,
            Err(_) => JobOutcome::Failed,
        });
        *this.stage = Stage::Done;
        Poll::Ready(Ok(result))
    }
}

/// The work while it is polled, and while it is dropped after it finished.
///
/// A panic in there ends the job during the unwind: the work is dropped and the
/// slot released at once, also when the caller catches the panic and keeps the
/// `Run`, which would otherwise hold the slot for as long as it lives.
struct Polling<'a, F> {
    work: Pin<&'a mut Option<F>>,
    admitted: &'a mut Admitted,
    /// Cleared on every way out but a panic.
    unwinding: bool,
}

impl<F> Polling<'_, F> {
    /// Nothing panicked.
    fn returned(mut self) {
        self.unwinding = false;
    }
}

impl<F> Drop for Polling<'_, F> {
    fn drop(&mut self) {
        if !self.unwinding {
            return;
        }
        // The work goes before its slot. Its destructor is the caller's code
        // and may panic as well, which must not leave this destructor.
        let dropped = catch_unwind(AssertUnwindSafe(|| self.work.set(None)));
        if let Err(payload) = dropped {
            drop_quietly(payload);
        }
        self.admitted.finish(JobOutcome::Panicked);
    }
}

/// The caller broke the `Future` contract, as with any `async` block.
#[allow(clippy::panic)]
pub(crate) fn polled_after_completion<T>() -> Poll<T> {
    panic!("`Run` polled after completion")
}

impl<F> fmt::Debug for Run<F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let stage = match self.stage {
            Stage::New(_) => "new",
            Stage::Admitted(_) => "admitted",
            Stage::Done => "done",
        };
        f.debug_struct("Run")
            .field("stage", &stage)
            .finish_non_exhaustive()
    }
}
