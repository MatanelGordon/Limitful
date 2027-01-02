//! Calling the compensation function, for a batch and for a single result that
//! nobody read, and containing the panics of the caller's code around a batch.

use std::{
    any::Any,
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use tokio::runtime::Handle;

use super::{
    AccumulatorEvent,
    compensation::{Affected, Compensation, CompensationReason, ItemOutcome},
    core::Inner,
    submit::{Late, Settled},
};
use crate::{Error, JobId};

/// What a compensation that could not run, or could not finish, reports.
pub(super) const LOST: &str = "the compensation was lost with the tokio runtime it had to run on";

/// Calls the compensation function once and reports a failure as an event.
/// It does not panic and changes no outcome.
pub(super) async fn call<I, T, E>(inner: &Inner<I, T, E>, compensation: Compensation<I, T, E>)
where
    I: Send + 'static,
    T: Send + 'static,
    E: Send + Sync + 'static,
{
    let Some(compensator) = &inner.parts.compensator else {
        return;
    };
    let batch_id = compensation.batch_id.clone();
    let job_ids: Vec<_> = compensation
        .affected
        .iter()
        .map(|each| each.job_id.clone())
        .collect();
    let panicked = |panic| describe("the compensation function", panic).to_string();
    let failure = match catch_unwind(AssertUnwindSafe(|| (compensator.run)(compensation))) {
        Err(panic) => Some(panicked(panic)),
        Ok(call) => match CatchUnwind::new(call).await {
            Ok(Ok(())) => None,
            // The error is the caller's value: printing and dropping it may panic.
            Ok(Err(error)) => Some(
                catch_unwind(AssertUnwindSafe(|| {
                    let text = error.to_string();
                    drop(error);
                    text
                }))
                .unwrap_or_else(|panic| {
                    discard(panic);
                    "the compensation failed with an error that cannot be printed".to_owned()
                }),
            ),
            Err(panic) => Some(panicked(panic)),
        },
    };
    if let Some(error) = failure {
        inner.hub.push(|| AccumulatorEvent::CompensationFailed {
            batch_id,
            job_ids,
            error,
        });
        // The thread that queued it delivers it, and nobody else would.
        inner.hub.deliver();
    }
}

/// Announces a compensation that will never finish.
pub(super) fn lost<I, T, E>(inner: &Inner<I, T, E>, batch_id: &str, job_ids: Vec<JobId>) {
    inner.hub.push(|| AccumulatorEvent::CompensationFailed {
        batch_id: batch_id.to_owned(),
        job_ids,
        error: LOST.to_owned(),
    });
}

/// What stays with a result on its way to a caller who still waits: if the
/// caller goes away without reading it, the result is offered for compensation
/// in a call of its own.
pub(super) fn late<I, T, E>(
    inner: Arc<Inner<I, T, E>>,
    batch_id: Arc<str>,
    job_id: JobId,
    copy: I,
) -> Late<T, E>
where
    I: Send + 'static,
    T: Send + 'static,
    E: Send + Sync + 'static,
{
    Box::new(move |settled| {
        let outcome = match settled {
            Settled::Done(Ok(value)) => ItemOutcome::Completed(Ok(value)),
            Settled::Done(Err(Error::Task(error))) => ItemOutcome::Completed(Err(error)),
            Settled::Done(Err(Error::BatchFailed { error, .. })) => ItemOutcome::BatchFailed(error),
            Settled::Done(Err(_)) | Settled::Panicked(_) => ItemOutcome::NoResult,
        };
        let compensation = Compensation {
            batch_id: batch_id.to_string(),
            reason: CompensationReason::CallersGaveUp,
            affected: vec![Affected {
                job_id: job_id.clone(),
                input: copy,
                outcome,
            }],
        };
        inner.commit(|state, _| state.compensations += 1);
        let unread = Unread {
            inner,
            batch_id,
            job_ids: vec![job_id],
            finished: false,
        };
        // The caller that dropped its future is on a runtime, or there is none.
        match Handle::try_current() {
            Ok(runtime) => drop(runtime.spawn(unread.compensate(compensation))),
            Err(_) => drop((unread, compensation)),
        }
    })
}

/// The compensation call for one result that nobody read. Dropped before it
/// has finished, as by a runtime that shuts down, it says so.
struct Unread<I, T, E>
where
    I: Send + 'static,
    T: Send + 'static,
    E: Send + Sync + 'static,
{
    inner: Arc<Inner<I, T, E>>,
    batch_id: Arc<str>,
    job_ids: Vec<JobId>,
    finished: bool,
}

impl<I, T, E> Unread<I, T, E>
where
    I: Send + 'static,
    T: Send + 'static,
    E: Send + Sync + 'static,
{
    async fn compensate(mut self, compensation: Compensation<I, T, E>) {
        call(&self.inner, compensation).await;
        self.finished = true;
        self.inner
            .commit(|state, _| state.compensations = state.compensations.saturating_sub(1));
    }
}

impl<I, T, E> Drop for Unread<I, T, E>
where
    I: Send + 'static,
    T: Send + 'static,
    E: Send + Sync + 'static,
{
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        lost(
            &self.inner,
            &self.batch_id,
            std::mem::take(&mut self.job_ids),
        );
        self.inner
            .commit(|state, _| state.compensations = state.compensations.saturating_sub(1));
    }
}

/// Names the function of the caller that panicked, with the panic's message.
pub(super) fn describe(who: &str, panic: Box<dyn Any + Send>) -> Arc<str> {
    let text = panic.downcast_ref::<&str>().map(|text| (*text).to_owned());
    let text = text.or_else(|| panic.downcast_ref::<String>().cloned());
    discard(panic);
    let message = text.as_deref().unwrap_or("no message");
    format!("{who} panicked: {message}").into()
}

/// Drops a value of the caller whose destructor may panic. Such a panic ends
/// here: the value's owner has been told already, or will be.
pub(super) fn discard<V>(value: V) {
    if let Err(panic) = catch_unwind(AssertUnwindSafe(move || drop(value))) {
        // A payload that panics when dropped is never dropped.
        std::mem::forget(panic);
    }
}

/// Turns a panic of the wrapped future, while it runs or when it is dropped
/// after it returned, into a value.
pub(super) struct CatchUnwind<F>(Option<F>);

impl<F> CatchUnwind<F> {
    pub(super) fn new(future: F) -> Self {
        Self(Some(future))
    }
}

impl<F: Future + Unpin> Future for CatchUnwind<F> {
    type Output = Result<F::Output, Box<dyn Any + Send>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Some(future) = self.0.as_mut() else {
            // Polled after it returned, which its only callers never do.
            return Poll::Pending;
        };
        let polled = catch_unwind(AssertUnwindSafe(|| Pin::new(future).poll(cx)));
        if matches!(polled, Ok(Poll::Pending)) {
            return Poll::Pending;
        }
        // The future's destructor is the caller's code as well.
        let future = self.0.take();
        let dropped = catch_unwind(AssertUnwindSafe(move || drop(future)));
        Poll::Ready(match (polled, dropped) {
            (Ok(Poll::Ready(output)), Ok(())) => Ok(output),
            (Ok(Poll::Ready(output)), Err(panic)) => {
                discard(output);
                Err(panic)
            }
            (Err(panic), dropped) => {
                dropped.unwrap_or_else(discard);
                Err(panic)
            }
            // Ruled out above; the arm keeps the match total.
            (Ok(Poll::Pending), _) => return Poll::Pending,
        })
    }
}
