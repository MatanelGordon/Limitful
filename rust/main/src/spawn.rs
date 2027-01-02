//! Jobs that outlive their caller.

use std::{
    fmt,
    future::{Future, poll_fn},
    panic::resume_unwind,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll, ready},
};

use tokio::{runtime::Handle, task::JoinHandle};
use tokio_util::sync::CancellationToken;

use crate::{
    CancelStage, Error, Run,
    engine::{Admission, Request, Watch},
    error::Refusal,
};

/// A job running as a task of its own.
///
/// Await it for the outcome. Dropping it detaches the job, which keeps running
/// and is still reported through events.
#[must_use = "dropping a JobHandle detaches the job; call `detach` to say so"]
pub struct JobHandle<T, E> {
    task: JoinHandle<Result<Result<T, E>, Refusal>>,
    cancellation: CancellationToken,
    /// Absent if the job was refused.
    watch: Option<Watch>,
    /// Why the job was refused at submission, if it was.
    refused: Option<Refusal>,
}

impl<T, E> JobHandle<T, E> {
    /// Cancels the job: a queued job never runs, and running work is dropped.
    /// The handle then resolves to [`Error::Cancelled`].
    ///
    /// A queued job leaves the queue before this returns, so its place is free
    /// for the next one.
    pub fn cancel(&self) {
        self.cancellation.cancel();
        if let Some(watch) = &self.watch {
            watch.review();
        }
    }

    /// Lets the job finish on its own.
    pub fn detach(self) {
        drop(self);
    }

    /// Whether the job has reached its outcome.
    #[must_use]
    pub fn is_finished(&self) -> bool {
        self.task.is_finished()
    }

    /// What became of a job whose task went away with its runtime.
    fn lost(&self) -> Refusal {
        match (&self.refused, &self.watch) {
            (Some(refusal), _) => refusal.clone(),
            (None, Some(watch)) => watch.left(),
            (None, None) => Refusal::Cancelled {
                stage: CancelStage::Executing,
            },
        }
    }
}

impl<T, E> Future for JobHandle<T, E> {
    type Output = Result<T, Error<E>>;

    /// A panic in the work is raised again here.
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match ready!(Pin::new(&mut self.task).poll(cx)) {
            Ok(Ok(result)) => Poll::Ready(result.map_err(Error::Task)),
            Ok(Err(refusal)) => Poll::Ready(Err(refusal.widen())),
            Err(error) => match error.try_into_panic() {
                Ok(panic) => resume_unwind(panic),
                // Only a runtime shutting down stops the task from outside. The
                // job was cancelled where it stood: a queued one never ran, and
                // one that was refused at submission stays refused.
                Err(_) => Poll::Ready(Err(self.lost().widen())),
            },
        }
    }
}

impl<T, E> fmt::Debug for JobHandle<T, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("JobHandle")
            .field("finished", &self.is_finished())
            .finish_non_exhaustive()
    }
}

/// Submits the job before returning, so jobs queue in the order they are spawned.
pub(crate) fn spawn<F, T, E>(
    admission: Arc<dyn Admission>,
    mut request: Request,
    work: F,
) -> JobHandle<T, E>
where
    F: Future<Output = Result<T, E>> + Send + 'static,
    T: Send + 'static,
    E: Send + 'static,
{
    let runtime = Handle::current();
    let cancellation = match &request.options.cancellation {
        Some(token) => token.child_token(),
        None => CancellationToken::new(),
    };
    request.options.cancellation = Some(cancellation.clone());
    let mut run = Box::pin(Run::new(admission, request, work));
    let submitted = run.as_mut().submit();
    let watch = run.watch();
    let refused = submitted.as_ref().err().cloned();
    let task = runtime.spawn(async move {
        match submitted {
            Ok(()) => poll_fn(|cx| run.as_mut().poll_outcome(cx)).await,
            Err(refusal) => Err(refusal),
        }
    });
    JobHandle {
        task,
        cancellation,
        watch,
        refused,
    }
}
