//! One batch as a task: the wait for the injected controller, the call of the
//! batch function, the delivery of its results and the compensation.

use std::{
    any::Any,
    convert::Infallible,
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
};

use tokio::runtime::Handle;
use tokio_util::sync::CancellationToken;

use super::{
    AccumulatorEvent, Batch,
    batching::Leftover,
    compensation::{Affected, Compensation, ItemOutcome},
    core::Inner,
    correlate::Raw,
};
use crate::{JobOptions, error::Refusal};

/// What happened inside the controller's admission.
pub(super) enum Ran<T, E> {
    /// Nothing was due any more when the task's turn came.
    Nothing,
    Returned(Result<Vec<Result<T, E>>, E>),
    /// The batch function, or a function that prepares its call, panicked.
    Panicked(Option<Arc<str>>),
}

/// How far the task got. The work inside the controller and the task around it
/// both write it, and it decides what is owed when the task is dropped.
enum Stage<I> {
    /// It holds a batching slot and has formed no batch.
    Admitting,
    Formed(Formed<I>),
    /// Its batch is delivered and its compensation has not returned.
    Compensating,
    /// Nothing is owed.
    Done,
}

struct Formed<I> {
    batch: u64,
    size: usize,
    /// Copies of the inputs for compensation, made before the call consumed them.
    copies: Option<Vec<I>>,
    /// The inputs' keys, under a keyed correlation.
    keys: Option<Vec<String>>,
}

/// One batch task. Dropping it early, as a runtime that shuts down does, gives
/// back what it held and answers every caller of its batch and of the queue.
struct Task<I, T, E>
where
    I: Send + 'static,
    T: Send + 'static,
    E: Send + Sync + 'static,
{
    inner: Arc<Inner<I, T, E>>,
    id: u64,
    stage: Arc<Mutex<Stage<I>>>,
    /// Set when the task itself failed, so that its end is not mistaken for
    /// the end of its runtime.
    failed: Arc<AtomicBool>,
}

/// Starts the task that will form and run one batch.
pub(super) fn start<I, T, E>(
    inner: &Arc<Inner<I, T, E>>,
    runtime: &Handle,
    id: u64,
    admission: CancellationToken,
) where
    I: Send + 'static,
    T: Send + 'static,
    E: Send + Sync + 'static,
{
    let task = Task {
        inner: Arc::clone(inner),
        id,
        stage: Arc::new(Mutex::new(Stage::Admitting)),
        failed: Arc::new(AtomicBool::new(false)),
    };
    let failed = Arc::clone(&task.failed);
    // On a runtime that is shutting down, the future is dropped at once and
    // the task gives back what it holds.
    drop(runtime.spawn(async move {
        let mut run = CatchUnwind(Box::pin(task.run(admission)));
        if (&mut run).await.is_err() {
            failed.store(true, Ordering::Release);
        }
    }));
}

fn lock<I>(stage: &Mutex<Stage<I>>) -> MutexGuard<'_, Stage<I>> {
    stage.lock().unwrap_or_else(PoisonError::into_inner)
}

impl<I, T, E> Task<I, T, E>
where
    I: Send + 'static,
    T: Send + 'static,
    E: Send + Sync + 'static,
{
    async fn run(self, admission: CancellationToken) {
        let work = self.work();
        let ran = match &self.inner.parts.gate {
            None => work.await.map_err(|never| match never {}),
            Some(gate) => {
                let options = JobOptions::new().cancellation(admission);
                gate(options, Box::pin(work)).await
            }
        };
        let formed = match &mut *lock(&self.stage) {
            Stage::Formed(formed) => Some((
                formed.batch,
                formed.size,
                formed.copies.take(),
                formed.keys.take(),
            )),
            Stage::Admitting | Stage::Compensating | Stage::Done => None,
        };
        match (formed, ran) {
            (Some((batch, size, copies, keys)), ran) => {
                let (results, ok) = self.outcomes(size, keys, ran);
                let leftover = self.deliver(batch, results, ok);
                self.compensate(leftover, copies).await;
            }
            // The controller refused to run the batch at all.
            (None, Err(refusal)) => self.refused(&refusal),
            // Nothing was due; the slot went back when that was found.
            (None, Ok(_)) => {}
        }
    }

    /// What runs inside the controller's admission: form the batch, call the
    /// batch function, and wait for it.
    fn work(&self) -> impl Future<Output = Result<Ran<T, E>, Infallible>> + Send + 'static {
        let inner = Arc::clone(&self.inner);
        let stage = Arc::clone(&self.stage);
        let id = self.id;
        async move {
            // The batch is recorded in the same step that forms it, so that no
            // failure between the two can leave its callers unanswered.
            let claim = inner.commit(|state, effects| {
                let claim = state.claim(&inner.limits, id, effects);
                *lock(&stage) = match &claim {
                    Some(claim) => Stage::Formed(Formed {
                        batch: claim.batch,
                        size: claim.inputs.len(),
                        copies: None,
                        keys: None,
                    }),
                    None => Stage::Done,
                };
                claim
            });
            let Some(claim) = claim else {
                return Ok(Ran::Nothing);
            };
            // From here on it is the caller's code, and it may panic.
            let parts = &inner.parts;
            let prepared = catch_unwind(AssertUnwindSafe(|| {
                let copy = parts.compensator.as_ref().map(|each| &each.copy);
                let copies = copy.map(|copy| claim.inputs.iter().map(copy).collect::<Vec<I>>());
                (copies, parts.correlation.input_keys(&claim.inputs))
            }));
            match prepared {
                Ok((copies, keys)) => {
                    if let Stage::Formed(formed) = &mut *lock(&stage) {
                        formed.copies = copies;
                        formed.keys = keys;
                    }
                }
                Err(panic) => return Ok(Ran::Panicked(message(panic.as_ref()))),
            }
            let batch = Batch::new(claim.inputs, claim.token, claim.total_weight);
            let call = match catch_unwind(AssertUnwindSafe(|| (parts.batch)(batch))) {
                Ok(call) => call,
                Err(panic) => return Ok(Ran::Panicked(message(panic.as_ref()))),
            };
            Ok(match CatchUnwind(call).await {
                Ok(returned) => Ran::Returned(returned),
                Err(panic) => Ran::Panicked(message(panic.as_ref())),
            })
        }
    }

    /// One outcome per item of the batch, and whether the batch succeeded.
    fn outcomes(
        &self,
        size: usize,
        keys: Option<Vec<String>>,
        ran: Result<Ran<T, E>, Refusal>,
    ) -> (Vec<Raw<T, E>>, bool) {
        let every = |one: &dyn Fn() -> Raw<T, E>| ((0..size).map(|_| one()).collect(), false);
        match ran {
            Ok(Ran::Returned(Ok(results))) => {
                let correlation = &self.inner.parts.correlation;
                // The key function of a keyed correlation is the caller's code.
                catch_unwind(AssertUnwindSafe(|| correlation.assign(size, keys, results)))
                    .unwrap_or_else(|panic| {
                        let message = message(panic.as_ref());
                        every(&|| Raw::Panicked(message.clone()))
                    })
            }
            Ok(Ran::Returned(Err(error))) => {
                let error = Arc::new(error);
                every(&|| Raw::Failed(Arc::clone(&error)))
            }
            Ok(Ran::Panicked(message)) => every(&|| Raw::Panicked(message.clone())),
            // A formed batch always ran; this arm only keeps the match total.
            Ok(Ran::Nothing) => {
                let reason: Arc<str> = "the batch function was not called".into();
                every(&|| Raw::Violation(Arc::clone(&reason)))
            }
            // The controller stopped the batch while it ran.
            Err(refusal) => every(&|| Raw::Stopped(refusal.clone())),
        }
    }

    /// Answers the callers and frees the batching slot.
    fn deliver(&self, batch: u64, results: Vec<Raw<T, E>>, ok: bool) -> Leftover<T, E> {
        let compensates = self.inner.parts.compensator.is_some();
        self.inner.commit(|state, effects| {
            let leftover = state.finish_batch(batch, results, ok, effects);
            let owed = compensates && !leftover.items.is_empty();
            if owed {
                state.compensations += 1;
            }
            *lock(&self.stage) = if owed {
                Stage::Compensating
            } else {
                Stage::Done
            };
            leftover
        })
    }

    /// Offers what the batch produced for callers that did not receive it.
    async fn compensate(&self, leftover: Leftover<T, E>, copies: Option<Vec<I>>) {
        let (Some(compensator), false) = (&self.inner.parts.compensator, leftover.items.is_empty())
        else {
            return;
        };
        let mut copies: Vec<Option<I>> = copies.into_iter().flatten().map(Some).collect();
        let affected: Vec<_> = leftover
            .items
            .into_iter()
            .filter_map(|(position, job_id, raw)| {
                Some(Affected {
                    job_id,
                    input: copies.get_mut(position).and_then(Option::take)?,
                    outcome: match raw {
                        Raw::Completed(result) => ItemOutcome::Completed(result),
                        Raw::Failed(error) => ItemOutcome::BatchFailed(error),
                        Raw::Violation(_) | Raw::Stopped(_) | Raw::Panicked(_) => {
                            ItemOutcome::NoResult
                        }
                    },
                })
            })
            .collect();
        let batch_id = leftover.batch_id.to_string();
        let job_ids: Vec<_> = affected.iter().map(|each| each.job_id.clone()).collect();
        let failure = if affected.is_empty() {
            // The inputs could not be copied, so there is nothing to offer.
            None
        } else {
            let compensation = Compensation {
                batch_id: batch_id.clone(),
                reason: leftover.reason,
                affected,
            };
            let panicked = |panic: Box<dyn Any + Send>| {
                let message = message(panic.as_ref());
                format!("panicked: {}", message.as_deref().unwrap_or("no message"))
            };
            match catch_unwind(AssertUnwindSafe(|| (compensator.run)(compensation))) {
                Err(panic) => Some(panicked(panic)),
                Ok(call) => match CatchUnwind(call).await {
                    Ok(Ok(())) => None,
                    Ok(Err(error)) => Some(error.to_string()),
                    Err(panic) => Some(panicked(panic)),
                },
            }
        };
        if let Some(error) = failure {
            self.inner
                .hub
                .push(|| AccumulatorEvent::CompensationFailed {
                    batch_id,
                    job_ids,
                    error,
                });
        }
        self.inner.commit(|state, _| {
            state.compensations = state.compensations.saturating_sub(1);
            *lock(&self.stage) = Stage::Done;
        });
    }

    /// The controller refused the batch: its items fail with that refusal.
    fn refused(&self, refusal: &Refusal) {
        self.inner.commit(|state, effects| {
            state.release(self.id);
            state.refuse_batch(&self.inner.limits, refusal, effects);
            *lock(&self.stage) = Stage::Done;
        });
    }
}

impl<I, T, E> Drop for Task<I, T, E>
where
    I: Send + 'static,
    T: Send + 'static,
    E: Send + Sync + 'static,
{
    fn drop(&mut self) {
        let stage = std::mem::replace(&mut *lock(&self.stage), Stage::Done);
        if matches!(stage, Stage::Done) {
            return;
        }
        // An unfinished task that did not fail was dropped by its runtime.
        // Nothing can run there any more, and starting the next batch on it
        // would only be dropped again.
        let runtime_gone = !self.failed.load(Ordering::Acquire);
        self.inner.commit(|state, effects| {
            match &stage {
                Stage::Admitting => state.release(self.id),
                Stage::Formed(formed) => state.abandon(formed.batch, effects),
                Stage::Compensating => {
                    state.compensations = state.compensations.saturating_sub(1);
                }
                Stage::Done => {}
            }
            if runtime_gone {
                state.lose_runtime(effects);
            }
        });
    }
}

/// The text of a panic, if it has one.
fn message(panic: &(dyn Any + Send)) -> Option<Arc<str>> {
    let text = panic.downcast_ref::<&str>().map(|text| Arc::from(*text));
    text.or_else(|| {
        panic
            .downcast_ref::<String>()
            .map(|text| Arc::from(text.as_str()))
    })
}

/// Turns a panic of the wrapped future into a value.
struct CatchUnwind<F>(F);

impl<F: Future + Unpin> Future for CatchUnwind<F> {
    type Output = Result<F::Output, Box<dyn Any + Send>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let inner = Pin::new(&mut self.0);
        match catch_unwind(AssertUnwindSafe(|| inner.poll(cx))) {
            Ok(Poll::Pending) => Poll::Pending,
            Ok(Poll::Ready(output)) => Poll::Ready(Ok(output)),
            Err(panic) => Poll::Ready(Err(panic)),
        }
    }
}
