//! One batch as a task: the wait for the injected controller, the call of the
//! batch function, the delivery of its results and the compensation.
//!
//! A task lives on the runtime of a caller that waits for its batch. Until the
//! batch function is called nothing is lost with a runtime: the task starts
//! again on the runtime of another caller. A batch whose function was running
//! when its runtime shut down cannot be resumed, so its callers are told.

use std::{
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicBool, AtomicU8, Ordering},
    },
    task::{Context, Poll},
};

use tokio::runtime::Handle;
use tokio_util::sync::CancellationToken;

use super::{
    Batch,
    batching::{Claim, Leftover},
    compensation::{Affected, Compensation, ItemOutcome},
    core::Inner,
    correlate::Raw,
    state::{Effects, Launch, Work},
    submit::Late,
    undo::{self, CatchUnwind, describe, discard},
};
use crate::{CancelStage, JobId, JobOptions, error::Refusal};

/// What happened inside the controller's admission.
pub(super) enum Ran<T, E> {
    /// Nothing was due any more when the task's turn came.
    Nothing,
    Returned(Result<Vec<Result<T, E>>, E>),
    /// A function of the caller panicked: which one, and its message.
    Panicked(Arc<str>),
}

/// How far the task got. The work inside the controller and the task around it
/// both write it, and it decides what is owed when the task is dropped.
enum Stage<I> {
    /// It holds a batching slot and waits for the controller. `polled` once a
    /// runtime has run it.
    Admitting {
        polled: bool,
    },
    /// Its batch is formed and nothing of it has run.
    Ready(Claim<I>),
    Running(Formed<I>),
    /// Its batch is delivered and its compensation has not returned.
    Compensating {
        batch_id: Arc<str>,
        job_ids: Vec<JobId>,
    },
    /// Nothing is owed.
    Done,
}

struct Formed<I> {
    batch: u64,
    size: usize,
    /// Whether the batch function has been called.
    called: bool,
    /// Copies of the inputs for compensation, made before the call consumed them.
    copies: Option<Vec<I>>,
    /// The inputs' keys, under a keyed correlation.
    keys: Option<Vec<String>>,
}

/// `start` has not seen the task settle on its runtime yet.
const STARTING: u8 = 0;
/// The task is on a runtime and answers for itself when it is dropped.
const WATCHED: u8 = 1;
/// The runtime dropped the task before anything of it ran.
const LOST: u8 = 2;
/// The task has ended, or has answered for what it held.
const ENDED: u8 = 3;

/// One batch task.
struct Task<I, T, E>
where
    I: Send + 'static,
    T: Send + 'static,
    E: Send + Sync + 'static,
{
    inner: Arc<Inner<I, T, E>>,
    id: u64,
    stage: Arc<Mutex<Stage<I>>>,
    /// Tells `start` how the spawn went.
    watch: Arc<AtomicU8>,
    /// Set while the task is being polled: a task dropped then has failed
    /// itself, and was not dropped by its runtime.
    polling: Arc<AtomicBool>,
}

/// Starts a batch task on a runtime that is alive: the one `launch` names, or
/// else that of any caller of the batch.
///
/// Returns what is left to perform when no runtime could take the task.
pub(super) fn start<I, T, E>(inner: &Arc<Inner<I, T, E>>, launch: Launch<I>) -> Option<Effects<I>>
where
    I: Send + 'static,
    T: Send + 'static,
    E: Send + Sync + 'static,
{
    let (stage, admission) = match launch.work {
        Work::Admit(admission) => (Stage::Admitting { polled: false }, Some(admission)),
        Work::Run(claim) => (Stage::Ready(claim), None),
    };
    let stage = Arc::new(Mutex::new(stage));
    let first = Some(launch.runtime);
    place(inner, launch.task, &stage, admission.as_ref(), first)
}

/// Spawns the task on `first`, or on the runtime of a caller of its batch, and
/// gives up when none of them is alive.
fn place<I, T, E>(
    inner: &Arc<Inner<I, T, E>>,
    id: u64,
    stage: &Arc<Mutex<Stage<I>>>,
    admission: Option<&CancellationToken>,
    first: Option<Handle>,
) -> Option<Effects<I>>
where
    I: Send + 'static,
    T: Send + 'static,
    E: Send + Sync + 'static,
{
    let batch = match &*lock(stage) {
        Stage::Ready(claim) => Some(claim.batch),
        _ => None,
    };
    // The callers whose runtimes were tried, by the number of the last one.
    let mut tried = None;
    let mut elsewhere = (0..).map_while(|position| {
        let (seq, handle) = inner.elsewhere(batch, position)?;
        tried = Some(seq);
        Some(handle)
    });
    let mut runtime = first.or_else(|| elsewhere.next());
    while let Some(handle) = runtime {
        let task = Task {
            inner: Arc::clone(inner),
            id,
            stage: Arc::clone(stage),
            watch: Arc::new(AtomicU8::new(STARTING)),
            polling: Arc::new(AtomicBool::new(false)),
        };
        let (watch, polling) = (Arc::clone(&task.watch), Arc::clone(&task.polling));
        // The task is an argument of its future, so a runtime that has shut
        // down drops it inside `spawn`, and it says so through `watch`.
        let body = Box::pin(task.run(admission.cloned()));
        drop(handle.spawn(Polled { polling, body }));
        let settled =
            watch.compare_exchange(STARTING, WATCHED, Ordering::AcqRel, Ordering::Acquire);
        if settled != Err(LOST) {
            return None;
        }
        runtime = elsewhere.next();
    }
    drop(elsewhere);
    Some(stranded(inner, id, stage, tried))
}

/// No runtime is left on which the task could start: every caller of its batch
/// was on one that has shut down. They are told, and nothing of it runs. For
/// a batch that is not formed yet, those are the queued items up to `tried`.
fn stranded<I, T, E>(
    inner: &Arc<Inner<I, T, E>>,
    id: u64,
    stage: &Mutex<Stage<I>>,
    tried: Option<u64>,
) -> Effects<I>
where
    I: Send + 'static,
    T: Send + 'static,
    E: Send + Sync + 'static,
{
    let unplaced = Refusal::Cancelled {
        stage: CancelStage::Queued,
    };
    let stage = std::mem::replace(&mut *lock(stage), Stage::Done);
    let limits = &inner.limits;
    let (leftover, effects) = inner.change(None, |state, effects| {
        if let Stage::Ready(claim) = &stage {
            let outcome = || Raw::Stopped(unplaced.clone());
            Some(state.abandon(limits, claim.batch, &outcome, effects))
        } else {
            state.release(id);
            if let Some(upto) = tried {
                state.refuse_upto(upto, &unplaced, effects);
            }
            None
        }
    });
    // The inputs of a batch that never ran are dropped here, with no lock held.
    discard((stage, leftover));
    effects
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
    async fn run(self, admission: Option<CancellationToken>) {
        if let Stage::Admitting { polled } = &mut *lock(&self.stage) {
            *polled = true;
        }
        let work = self.work();
        let ran = match (&self.inner.parts.gate, admission) {
            (Some(gate), Some(admission)) => {
                let options = JobOptions::new().cancellation(admission);
                gate(options, Box::pin(work)).await
            }
            _ => Ok(work.await),
        };
        let formed = match &mut *lock(&self.stage) {
            Stage::Running(formed) => Some((
                formed.batch,
                formed.size,
                formed.copies.take(),
                formed.keys.take(),
            )),
            _ => None,
        };
        match (formed, ran) {
            (Some((batch, size, copies, keys)), ran) => {
                let (results, ok) = self.outcomes(size, keys, ran);
                let mut copies: Vec<Option<I>> = copies.into_iter().flatten().map(Some).collect();
                let leftover = self.deliver(batch, results, ok, &mut copies);
                self.compensate(leftover, copies).await;
            }
            // The controller refused to run the batch at all.
            (None, Err(refusal)) => self.refused(&refusal),
            // Nothing was due; the slot went back when that was found.
            (None, Ok(_)) => {}
        }
    }

    /// The batch of this task: formed when the task was started, or formed now
    /// that the controller has admitted it.
    fn take_batch(inner: &Inner<I, T, E>, stage: &Mutex<Stage<I>>, id: u64) -> Option<Claim<I>> {
        let running = |claim: &Claim<I>| {
            Stage::Running(Formed {
                batch: claim.batch,
                size: claim.inputs.len(),
                called: false,
                copies: None,
                keys: None,
            })
        };
        {
            let mut stage = lock(stage);
            if let Stage::Ready(claim) = &*stage {
                let begun = running(claim);
                if let Stage::Ready(claim) = std::mem::replace(&mut *stage, begun) {
                    return Some(claim);
                }
            }
        }
        // The batch is recorded in the same step that forms it, so that no
        // failure between the two can leave its callers unanswered.
        inner.commit_here(|state, effects| {
            let claim = state.claim(&inner.limits, id, effects);
            *lock(stage) = claim.as_ref().map_or(Stage::Done, running);
            claim
        })
    }

    /// What runs inside the controller's admission: take the batch, call the
    /// batch function, and wait for it.
    fn work(&self) -> impl Future<Output = Ran<T, E>> + Send + 'static {
        let inner = Arc::clone(&self.inner);
        let stage = Arc::clone(&self.stage);
        let id = self.id;
        async move {
            let Some(claim) = Self::take_batch(&inner, &stage, id) else {
                return Ran::Nothing;
            };
            // From here on it is the caller's code, and it may panic.
            let parts = &inner.parts;
            let copy = parts.compensator.as_ref().map(|each| &each.copy);
            let copies = catch_unwind(AssertUnwindSafe(|| {
                copy.map(|copy| claim.inputs.iter().map(copy).collect::<Vec<I>>())
            }));
            let copies = match copies {
                Ok(copies) => copies,
                Err(panic) => return Ran::Panicked(describe("`Clone` of an input", panic)),
            };
            let keys = catch_unwind(AssertUnwindSafe(|| {
                parts.correlation.input_keys(&claim.inputs)
            }));
            let keys = match keys {
                Ok(keys) => keys,
                Err(panic) => return Ran::Panicked(describe(KEY_FUNCTION, panic)),
            };
            if let Stage::Running(formed) = &mut *lock(&stage) {
                formed.copies = copies;
                formed.keys = keys;
                formed.called = true;
            }
            let batch = Batch::new(claim.inputs, claim.token, claim.total_weight);
            let call = match catch_unwind(AssertUnwindSafe(|| (parts.batch)(batch))) {
                Ok(call) => call,
                Err(panic) => return Ran::Panicked(describe(BATCH_FUNCTION, panic)),
            };
            match CatchUnwind::new(call).await {
                Ok(returned) => Ran::Returned(returned),
                Err(panic) => Ran::Panicked(describe(BATCH_FUNCTION, panic)),
            }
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
                        let message = describe(KEY_FUNCTION, panic);
                        every(&|| Raw::Panicked(Arc::clone(&message)))
                    })
            }
            Ok(Ran::Returned(Err(error))) => {
                let error = Arc::new(error);
                every(&|| Raw::Failed(Arc::clone(&error)))
            }
            Ok(Ran::Panicked(message)) => every(&|| Raw::Panicked(Arc::clone(&message))),
            // A formed batch always ran; this arm only keeps the match total.
            Ok(Ran::Nothing) => {
                let reason: Arc<str> = "the batch function was not called".into();
                every(&|| Raw::Violation(Arc::clone(&reason)))
            }
            // The controller stopped the batch while it ran.
            Err(refusal) => every(&|| Raw::Stopped(refusal.clone())),
        }
    }

    /// Answers the callers and frees the batching slot. A copy of the input
    /// stays with each result that a caller has yet to read.
    fn deliver(
        &self,
        batch: u64,
        results: Vec<Raw<T, E>>,
        ok: bool,
        copies: &mut [Option<I>],
    ) -> Leftover<T, E> {
        let inner = &self.inner;
        let compensates = inner.parts.compensator.is_some();
        let mut keep =
            |position: usize, job_id: &JobId, batch_id: &Arc<str>| -> Option<Late<T, E>> {
                let copy = copies.get_mut(position).and_then(Option::take)?;
                let (inner, batch_id) = (Arc::clone(inner), Arc::clone(batch_id));
                Some(undo::late(inner, batch_id, job_id.clone(), copy))
            };
        inner.commit_here(|state, effects| {
            let limits = &inner.limits;
            let leftover = state.finish_batch(limits, batch, results, ok, &mut keep, effects);
            let owed = compensates && !leftover.items.is_empty();
            if owed {
                state.compensations += 1;
            }
            *lock(&self.stage) = if owed {
                Stage::Compensating {
                    batch_id: Arc::clone(&leftover.batch_id),
                    job_ids: leftover.items.iter().map(|each| each.1.clone()).collect(),
                }
            } else {
                Stage::Done
            };
            leftover
        })
    }

    /// Offers what the batch produced for callers that did not receive it.
    async fn compensate(&self, leftover: Leftover<T, E>, mut copies: Vec<Option<I>>) {
        if self.inner.parts.compensator.is_none() || leftover.items.is_empty() {
            return;
        }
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
        // Without copies of the inputs there is nothing to offer.
        if !affected.is_empty() {
            let compensation = Compensation {
                batch_id: leftover.batch_id.to_string(),
                reason: leftover.reason,
                affected,
            };
            undo::call(&self.inner, compensation).await;
        }
        self.inner.commit(|state, _| {
            state.compensations = state.compensations.saturating_sub(1);
            *lock(&self.stage) = Stage::Done;
        });
    }

    /// The controller refused the batch: its items fail with that refusal.
    fn refused(&self, refusal: &Refusal) {
        let limits = &self.inner.limits;
        self.inner.commit_here(|state, effects| {
            // A wait that was withdrawn has no batch left to fail.
            if state.release(self.id) {
                state.refuse_batch(limits, refusal, effects);
            }
            *lock(&self.stage) = Stage::Done;
        });
    }

    /// The task is gone with something owed: settle it.
    fn give_up(&self, stage: Stage<I>, failed: bool) {
        let inner = &self.inner;
        let limits = &inner.limits;
        match stage {
            Stage::Done => {}
            // A new task would ask the controller again, and panic again.
            Stage::Admitting { .. } if failed => inner.commit(|state, effects| {
                let message = Arc::from(ADMISSION_PANICKED);
                state.panic_admission(limits, self.id, &message, effects);
            }),
            // Whatever is still due starts again, on a runtime that is left.
            Stage::Admitting { .. } => {
                inner.commit(|state, _| state.release(self.id));
            }
            // Nothing of the batch has run: it starts again elsewhere.
            Stage::Ready(claim) => {
                let stage = Arc::new(Mutex::new(Stage::Ready(claim)));
                if let Some(effects) = place(inner, self.id, &stage, None, None) {
                    inner.perform(effects);
                }
            }
            Stage::Running(formed) => {
                let outcome = || {
                    if failed {
                        return Raw::Panicked(Arc::from("the task of the batch panicked"));
                    }
                    // A batch function that was running cannot be resumed.
                    let stage = if formed.called {
                        CancelStage::Executing
                    } else {
                        CancelStage::Queued
                    };
                    Raw::Stopped(Refusal::Cancelled { stage })
                };
                let undoes = inner.parts.compensator.is_some() && formed.called;
                let leftover = inner.commit(|state, effects| {
                    let leftover = state.abandon(limits, formed.batch, &outcome, effects);
                    if undoes && !leftover.items.is_empty() {
                        let job_ids = leftover.items.iter().map(|each| each.1.clone());
                        undo::lost(inner, &leftover.batch_id, job_ids.collect());
                    }
                    leftover
                });
                discard((leftover, formed.copies));
            }
            Stage::Compensating { batch_id, job_ids } => {
                undo::lost(inner, &batch_id, job_ids);
                inner.commit(|state, _| {
                    state.compensations = state.compensations.saturating_sub(1);
                });
            }
        }
    }
}

const ADMISSION_PANICKED: &str =
    "a function behind the injected controller panicked while it admitted the batch";
const BATCH_FUNCTION: &str = "the batch function";
const KEY_FUNCTION: &str = "the key function of the correlation";

impl<I, T, E> Drop for Task<I, T, E>
where
    I: Send + 'static,
    T: Send + 'static,
    E: Send + Sync + 'static,
{
    fn drop(&mut self) {
        let stage = {
            let mut stage = lock(&self.stage);
            let untouched = matches!(*stage, Stage::Admitting { polled: false } | Stage::Ready(_));
            // Dropped inside `spawn`, or before `start` has looked: `start`
            // still holds the stage and moves the task to another runtime.
            let unseen = Ordering::AcqRel;
            if untouched
                && self
                    .watch
                    .compare_exchange(STARTING, LOST, unseen, Ordering::Acquire)
                    .is_ok()
            {
                return;
            }
            self.watch.store(ENDED, Ordering::Release);
            std::mem::replace(&mut *stage, Stage::Done)
        };
        // Unwinding out of its own poll, the task has failed; between polls,
        // its runtime has dropped it, whatever that runtime's thread is doing.
        let failed = self.polling.load(Ordering::Acquire);
        self.give_up(stage, failed);
    }
}

/// Marks a task as being polled for as long as its body is.
struct Polled<F> {
    polling: Arc<AtomicBool>,
    body: Pin<Box<F>>,
}

impl<F: Future> Future for Polled<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        self.polling.store(true, Ordering::Release);
        let polled = self.body.as_mut().poll(cx);
        // Not reached when the body panics: the task sees the mark in its drop.
        self.polling.store(false, Ordering::Release);
        polled
    }
}
