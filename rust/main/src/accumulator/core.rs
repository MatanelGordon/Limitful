//! The accumulator behind its handles: one lock, and everything that has to
//! happen outside it.

use std::{
    convert::Infallible,
    sync::{Arc, Mutex, MutexGuard, PoisonError, Weak},
};

use asyncband::completion::Completion;
use tokio::{runtime::Handle, sync::Notify, time::Instant};

use super::{
    AccumulatorEvent, AccumulatorSnapshot, Batch,
    batch_task::{self, Ran},
    compensation::Compensator,
    correlate::Correlation,
    state::{Effects, Entry, Limits, State},
    submit::{Entered, Home, Slot},
    timer::{self, Arm, Timed},
};
use crate::{
    BoxFuture, Clock, Error, JobId, JobOptions, RejectReason, Shutdown, error::Refusal, events::Hub,
};

pub(super) type BatchFn<I, T, E> =
    Box<dyn Fn(Batch<I>) -> BoxFuture<'static, Result<Vec<Result<T, E>>, E>> + Send + Sync>;

pub(super) type Weigh<I> = Box<dyn Fn(&I) -> u32 + Send + Sync>;

/// Runs one batch call as a job of the injected controller.
pub(super) type Gate<T, E> = Box<
    dyn Fn(
            JobOptions,
            BoxFuture<'static, Result<Ran<T, E>, Infallible>>,
        ) -> BoxFuture<'static, Result<Ran<T, E>, Refusal>>
        + Send
        + Sync,
>;

/// The caller's functions. They are only ever called with no lock held.
pub(super) struct Parts<I, T, E> {
    pub(super) batch: BatchFn<I, T, E>,
    pub(super) weigh: Option<Weigh<I>>,
    pub(super) correlation: Correlation<I, T, E>,
    pub(super) compensator: Option<Compensator<I, T, E>>,
    pub(super) gate: Option<Gate<T, E>>,
}

pub(super) struct Inner<I, T, E> {
    me: Weak<Self>,
    pub(super) limits: Limits,
    pub(super) parts: Parts<I, T, E>,
    clock: Arc<dyn Clock>,
    pub(super) hub: Arc<Hub<AccumulatorEvent>>,
    state: Mutex<State<I, T, E>>,
    closed: Completion<()>,
    /// Wakes the timer task when something is due earlier than it expects.
    wake: Arc<Notify>,
    /// Wakes `flush` callers when an item or a batch has ended.
    progress: Notify,
}

impl<I, T, E> Inner<I, T, E>
where
    I: Send + 'static,
    T: Send + 'static,
    E: Send + Sync + 'static,
{
    pub(super) fn new(
        limits: Limits,
        parts: Parts<I, T, E>,
        clock: Arc<dyn Clock>,
        hub: Arc<Hub<AccumulatorEvent>>,
    ) -> Arc<Self> {
        let (closer, closed) = asyncband::completion::new();
        let state = State::new(Arc::clone(&hub), clock.now(), closer);
        Arc::new_cyclic(|me| Self {
            me: me.clone(),
            limits,
            parts,
            clock,
            hub,
            state: Mutex::new(state),
            closed,
            wake: Arc::new(Notify::new()),
            progress: Notify::new(),
        })
    }

    /// Changes the state under the lock, lets time and the queue catch up, and
    /// runs the effects with the lock released.
    pub(super) fn commit<R>(
        &self,
        change: impl FnOnce(&mut State<I, T, E>, &mut Effects<I>) -> R,
    ) -> R {
        let now = self.clock.now();
        let mut effects = Effects::default();
        let result = {
            let mut state = self.lock();
            state.now = state.now.max(now);
            // What is already over must not take room from what arrives now.
            state.expire(&mut effects);
            let result = change(&mut state, &mut effects);
            self.settle(&mut state, &mut effects);
            let (due, can_start) = (state.next_due(), state.runtime.is_some());
            effects.arm = state.timer.arm(due, can_start);
            result
        };
        self.perform(effects);
        result
    }

    fn settle(&self, state: &mut State<I, T, E>, effects: &mut Effects<I>) {
        state.promote(&self.limits);
        state.launch(&self.limits, effects);
        state.close_if_done(effects);
        effects.runtime.clone_from(&state.runtime);
    }

    /// Everything that may call the caller's code or start a task.
    fn perform(&self, effects: Effects<I>) {
        for token in effects.tokens {
            token.cancel();
        }
        for waker in effects.wakers {
            waker.wake();
        }
        drop(effects.inputs);
        if let (Some(runtime), Some(me)) = (&effects.runtime, self.me.upgrade()) {
            for (task, admission) in effects.launches {
                batch_task::start(&me, runtime, task, admission);
            }
            if let Arm::Start(generation) = effects.arm {
                let home: Weak<dyn Timed> = self.me.clone();
                runtime.spawn(timer::drive(home, Arc::clone(&self.wake), generation));
            }
        }
        if effects.arm == Arm::Wake {
            self.wake.notify_one();
        }
        if effects.progress {
            self.progress.notify_waiters();
        }
        if let Some(closer) = effects.closed {
            // Behind the last event, so that `closed` resolves only once the
            // listeners have seen everything, whichever thread delivers.
            self.hub.push_then(move || {
                let _ = closer.complete(());
            });
        }
        self.hub.deliver();
    }

    /// Hands one item over. Runs on the first poll of its `Submit`.
    pub(super) fn enter(
        self: &Arc<Self>,
        input: I,
        options: JobOptions,
    ) -> Result<Entered<T, E>, Error<E>> {
        let job_id = options.id.unwrap_or_else(JobId::generate);
        let unsupported = if options.priority.is_some() {
            Some("an accumulator batches in arrival order and has no priorities".to_owned())
        } else if options.cost.is_some() {
            Some("an accumulator has no job cost; weigh items with `weigh_by`".to_owned())
        } else {
            None
        };
        if let Some(reason) = unsupported {
            return Err(self.refuse(job_id, Refusal::InvalidJobOptions { reason }));
        }
        // The weight function is the caller's code: it runs here, once, with no
        // lock held, and a panic in it stays with this submitter.
        let weight = self.parts.weigh.as_ref().map_or(1, |weigh| weigh(&input));
        if let Some(reason) = self.limits.bounds.refuses(weight) {
            return Err(self.refuse(job_id, Refusal::InvalidJobOptions { reason }));
        }
        let runtime = Handle::try_current().ok();
        let slot = Slot::new();
        let cancellation = options.cancellation;
        let admitted = self.commit(|state, effects| {
            let entry = Entry {
                job_id: job_id.clone(),
                input,
                weight,
                slot: Arc::clone(&slot),
                enqueued_at: state.now,
                start_by: options
                    .deadline
                    .and_then(|deadline| deadline.resolve(state.now)),
                expiry: None,
                cancellation: cancellation.clone(),
            };
            let admitted = state.admit(&self.limits, entry, runtime, effects);
            if let Err(refusal) = &admitted {
                self.hub.push(|| rejected(job_id, refusal));
            }
            admitted
        });
        match admitted {
            Ok(seq) => Ok(Entered {
                seq,
                slot,
                home: Arc::clone(self) as Arc<dyn Home>,
                cancellation,
            }),
            Err(refusal) => Err(refusal.widen()),
        }
    }

    /// Announces a refusal that needed no look at the queue.
    fn refuse(&self, job_id: JobId, refusal: Refusal) -> Error<E> {
        self.hub.push(|| rejected(job_id, &refusal));
        self.hub.deliver();
        refusal.widen()
    }

    pub(super) fn close(&self, mode: Shutdown) {
        self.commit(|state, effects| state.shut(mode, effects));
    }

    /// Closes what is queued now and waits until those batches have ended.
    pub(super) async fn flush(&self) {
        let Some(boundary) = self.commit(|state, _| state.flush()) else {
            return;
        };
        loop {
            let progress = self.progress.notified();
            tokio::pin!(progress);
            // Registered before the look at the state, so no end is missed.
            progress.as_mut().enable();
            if !self.lock().outstanding(boundary) {
                return;
            }
            progress.await;
        }
    }
}

impl<I, T, E> Inner<I, T, E> {
    fn lock(&self) -> MutexGuard<'_, State<I, T, E>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) async fn closed(&self) {
        // The completer lives in `self`, so it cannot be abandoned while we wait.
        let _ = self.closed.wait().await;
    }

    pub(super) fn snapshot(&self) -> AccumulatorSnapshot {
        let weighted = self.limits.bounds.weight.is_some();
        let state = self.lock();
        let planned = state
            .next_batch(&self.limits, None)
            .map(|next| next.planned);
        AccumulatorSnapshot {
            queued: state.queue.len(),
            queued_weight: weighted.then_some(state.queued_weight),
            current_batch_size: planned.map_or(0, |planned| planned.count),
            current_batch_weight: weighted.then(|| planned.map_or(0, |planned| planned.weight)),
            in_flight_batches: state.running.len(),
            listener_panics: self.hub.panics(),
        }
    }
}

fn rejected(job_id: JobId, refusal: &Refusal) -> AccumulatorEvent {
    AccumulatorEvent::ItemRejected {
        job_id,
        // Every refusal at submission has a reason; the fallback is never read.
        reason: RejectReason::of(refusal).unwrap_or(RejectReason::InvalidJobOptions),
    }
}

impl<I, T, E> Home for Inner<I, T, E>
where
    I: Send + 'static,
    T: Send + 'static,
    E: Send + Sync + 'static,
{
    fn leave(&self, seq: u64) {
        self.commit(|state, effects| state.withdraw(seq, effects));
    }
}

impl<I, T, E> Timed for Inner<I, T, E>
where
    I: Send + 'static,
    T: Send + 'static,
    E: Send + Sync + 'static,
{
    fn tick(&self) -> Option<Instant> {
        let now = self.clock.now();
        let mut effects = Effects::default();
        let next = {
            let mut state = self.lock();
            state.now = state.now.max(now);
            state.expire(&mut effects);
            self.settle(&mut state, &mut effects);
            let next = state.next_due();
            state.timer.set(next);
            next
        };
        self.perform(effects);
        next
    }

    fn sleep_until(&self, at: Instant) -> BoxFuture<'static, ()> {
        self.clock.sleep_until(at)
    }

    fn timer_ended(&self, generation: u64, lost: bool) {
        self.commit(|state, effects| {
            state.timer.ended(generation);
            if lost {
                state.lose_runtime(effects);
            }
        });
    }
}

impl<I, T, E> Drop for Inner<I, T, E> {
    fn drop(&mut self) {
        // The timer task holds no reference to this; it ends when it wakes.
        self.wake.notify_one();
    }
}
