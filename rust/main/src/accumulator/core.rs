//! The accumulator behind its handles: one lock, and everything that has to
//! happen outside it.
//!
//! No task of the accumulator keeps time. Each waiting caller's own future
//! waits for the moments that matter to its item, on the runtime that polls
//! it, and every change under the lock first catches up with what is over. So
//! a caller's outcome never depends on another runtime being alive or driven.

use std::{
    panic::resume_unwind,
    sync::{Arc, Mutex, MutexGuard, PoisonError, Weak},
};

use asyncband::completion::Completion;
use tokio::{runtime::Handle, sync::Notify, time::Instant};

use super::{
    AccumulatorEvent, AccumulatorSnapshot, Batch,
    batch_task::{self, Ran},
    compensation::Compensator,
    correlate::Correlation,
    state::{Admission, Arrival, Effects, Limits, State, announce},
    submit::{Entered, Home, Slot},
    undo::CatchUnwind,
};
use crate::{
    BoxFuture, CancelCause, Clock, Controller, Error, JobId, JobOptions, RejectReason, Shutdown,
    clock::SleepCheck, error::Refusal, events::Hub,
};

pub(super) type BatchFn<I, T, E> =
    Box<dyn Fn(Batch<I>) -> BoxFuture<'static, Result<Vec<Result<T, E>>, E>> + Send + Sync>;

pub(super) type Weigh<I> = Box<dyn Fn(&I) -> u32 + Send + Sync>;

/// Runs one batch call as a job of the injected controller.
pub(super) type Gate<T, E> = Box<
    dyn Fn(
            JobOptions,
            BoxFuture<'static, Ran<T, E>>,
        ) -> BoxFuture<'static, Result<Ran<T, E>, Refusal>>
        + Send
        + Sync,
>;

/// The panic of a batch, on its way through the controller.
struct BatchPanic(Arc<str>);

/// A [`Gate`] into `controller`. The controller sees how the call ended: a
/// batch that returned `Err` is a failed job, and one that panicked is a
/// panicked job.
pub(super) fn gate<T, E>(controller: impl Controller) -> Gate<T, E>
where
    T: Send + 'static,
    E: Send + Sync + 'static,
{
    Box::new(move |options, work| {
        let judged = async move {
            match work.await {
                // Raised again, without a second report from the panic hook.
                Ran::Panicked(message) => resume_unwind(Box::new(BatchPanic(message))),
                ran @ Ran::Returned(Err(_)) => Err(ran),
                ran => Ok(ran),
            }
        };
        let job = controller.run_with(options, judged);
        Box::pin(async move {
            match CatchUnwind::new(Box::pin(job)).await {
                Ok(Ok(ran) | Err(Error::Task(ran))) => Ok(ran),
                // Only `Task` carries the work's own value, and it is matched
                // above: what is left is the controller's refusal.
                Ok(Err(refusal)) => Err(refusal.map_task(&mut |_| Error::Closed)),
                Err(panic) => match panic.downcast::<BatchPanic>() {
                    Ok(batch) => Ok(Ran::Panicked(batch.0)),
                    // The controller's own: the task ends with it.
                    Err(panic) => resume_unwind(panic),
                },
            }
        })
    })
}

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
    /// Whether the clock can wait on a caller's runtime.
    sleeps: SleepCheck,
    pub(super) hub: Arc<Hub<AccumulatorEvent>>,
    state: Mutex<State<I, T, E>>,
    closed: Completion<()>,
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
        let state = State::new(Arc::clone(&hub), limits.bounds, clock.now(), closer);
        Arc::new_cyclic(|me| Self {
            me: me.clone(),
            limits,
            parts,
            clock,
            sleeps: SleepCheck::default(),
            hub,
            state: Mutex::new(state),
            closed,
            progress: Notify::new(),
        })
    }

    /// Changes the state under the lock, lets time and the queue catch up, and
    /// runs the effects with the lock released.
    pub(super) fn commit<R>(
        &self,
        change: impl FnOnce(&mut State<I, T, E>, &mut Effects<I>) -> R,
    ) -> R {
        self.commit_at(None, change)
    }

    /// [`commit`](Self::commit) from a task that a runtime is polling: what
    /// becomes due starts on that runtime, which is driven right now.
    pub(super) fn commit_here<R>(
        &self,
        change: impl FnOnce(&mut State<I, T, E>, &mut Effects<I>) -> R,
    ) -> R {
        let here = Handle::try_current().ok();
        self.commit(|state, effects| {
            effects.polled_on = here;
            change(state, effects)
        })
    }

    /// [`commit`](Self::commit) at a moment that a clock has reported: the
    /// change sees a time that is no earlier.
    fn commit_at<R>(
        &self,
        reached: Option<Instant>,
        change: impl FnOnce(&mut State<I, T, E>, &mut Effects<I>) -> R,
    ) -> R {
        let (result, effects) = self.change(reached, change);
        self.perform(effects);
        result
    }

    /// The part of a commit that runs under the lock. The caller owes the
    /// effects to [`perform`](Self::perform).
    pub(super) fn change<R>(
        &self,
        reached: Option<Instant>,
        change: impl FnOnce(&mut State<I, T, E>, &mut Effects<I>) -> R,
    ) -> (R, Effects<I>) {
        let now = self.clock.now();
        let mut effects = Effects::default();
        let result = {
            let mut state = self.lock();
            state.now = state.now.max(now);
            if let Some(at) = reached {
                state.now = state.now.max(at);
            }
            // What is already over must not take room from what arrives now.
            state.expire(false, &mut effects);
            let result = change(&mut state, &mut effects);
            self.settle(&mut state, &mut effects);
            result
        };
        (result, effects)
    }

    fn settle(&self, state: &mut State<I, T, E>, effects: &mut Effects<I>) {
        let polled_on = effects.polled_on.take();
        loop {
            state.promote(&self.limits, effects);
            state.launch(&self.limits, polled_on.as_ref(), effects);
            // What is due exactly now could still start now; what did not, ends
            // now. That makes room, and so does forming a batch or leaving out
            // its cancelled items: repeat while a caller waits for room that
            // is there. Each round takes someone out of the waiting room or out
            // of the queue.
            let expired = state.expire(true, effects);
            if !expired && !state.room_for_waiting(&self.limits) {
                break;
            }
        }
        state.withdraw_admission(effects);
        state.rearm_callers(&self.limits, effects);
        state.watch_room(effects);
        state.close_if_done(effects);
    }

    /// Everything that may call the caller's code or start a task.
    pub(super) fn perform(&self, effects: Effects<I>) {
        // This thread delivers what it committed, however it leaves from here.
        let _delivery = self.hub.delivery();
        let me = self.me.upgrade();
        let mut closed = None;
        // A batch that no runtime can run ends at once and may make the next
        // one due: a list, so that a long queue is not a deep recursion.
        let mut rounds = vec![effects];
        while let Some(effects) = rounds.pop() {
            // Batches first: nothing below can keep one from starting.
            for launch in effects.launches {
                if let Some(me) = &me {
                    rounds.extend(batch_task::start(me, launch));
                }
            }
            for token in effects.tokens {
                token.cancel();
            }
            for waker in effects.wakers {
                waker.wake();
            }
            if effects.progress {
                self.progress.notify_waiters();
            }
            closed = closed.or(effects.closed);
        }
        if let Some(closer) = closed {
            // Behind every event so far, so that `closed` resolves only once the
            // listeners have seen everything, whichever thread delivers it.
            self.hub.push_then(move || {
                let _ = closer.complete(());
            });
        }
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
        if runtime.is_some() && !self.sleeps.can_sleep(&*self.clock) {
            let reason = "this tokio runtime has no time driver, which the accumulation window \
                          and the timeouts need: build it with `enable_time`"
                .to_owned();
            return Err(self.refuse(job_id, Refusal::InvalidJobOptions { reason }));
        }
        let slot = Slot::new();
        let cancellation = options.cancellation;
        let admission = self.commit(|state, effects| {
            let polled_on = runtime.clone();
            let arrival = Arrival {
                job_id: job_id.clone(),
                input,
                weight,
                slot: Arc::clone(&slot),
                runtime,
                start_by: options
                    .deadline
                    .and_then(|deadline| deadline.resolve(state.now)),
                cancellation: cancellation.clone(),
            };
            let admission = state.admit(&self.limits, arrival, effects);
            match &admission {
                // This caller waits from now on, on a runtime that is driven.
                Admission::Accepted(_) => effects.polled_on = polled_on,
                // A token that had fired is an end of the item, not a rejection.
                Admission::Refused(refusal, _) => self
                    .hub
                    .push(|| announce(job_id, refusal, CancelCause::Caller)),
            }
            admission
        });
        match admission {
            Admission::Accepted(seq) => Ok(Entered {
                seq,
                slot,
                home: Arc::clone(self) as Arc<dyn Home>,
                cancellation,
            }),
            Admission::Refused(refusal, input) => {
                // The input is the caller's: it is dropped here, by its own
                // task, with no lock held.
                drop(input);
                Err(refusal.widen())
            }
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

    /// Another runtime on which the task of a batch can start: that of the
    /// batch's item at `position`, or of the queued item there when the batch
    /// is not formed yet. With the number of that item.
    pub(super) fn elsewhere(&self, batch: Option<u64>, position: usize) -> Option<(u64, Handle)> {
        let state = self.lock();
        match batch {
            Some(batch) => state.member_runtime(batch, position),
            None => state.queued_runtime(position),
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
}

impl<I, T, E> Inner<I, T, E> {
    pub(super) fn snapshot(&self) -> AccumulatorSnapshot {
        let weighted = self.limits.bounds.weight.is_some();
        let state = self.lock();
        let open = state.open_batch();
        AccumulatorSnapshot {
            waiting: state.waiting.len(),
            queued: state.queue.len(),
            queued_weight: weighted.then_some(state.queued_weight),
            current_batch_size: open.count,
            current_batch_weight: weighted.then_some(open.weight),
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

    fn reached(&self, seq: u64, at: Instant) {
        // Whoever is polled here is waiting on a runtime that is driven now.
        let polled_on = Handle::try_current().ok();
        self.commit_at(Some(at), |state, effects| {
            effects.polled_on = polled_on;
            state.woke(seq, effects);
        });
    }

    fn clock(&self) -> &dyn Clock {
        &*self.clock
    }
}
