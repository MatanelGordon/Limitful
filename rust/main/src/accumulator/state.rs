//! What an accumulator holds under its lock: the queue, the running batches and
//! the timers. Nothing here calls user code; what must happen outside the lock
//! is collected in [`Effects`].

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    sync::Arc,
    task::Waker,
    time::Duration,
};

use asyncband::completion::Completer;
use tokio::{runtime::Handle, time::Instant};
use tokio_util::sync::CancellationToken;

use super::{
    AccumulatorEvent,
    batching::Running,
    compensation::CompensationReason,
    plan::Bounds,
    submit::{Settled, Slot},
    timer::{Arm, Timer},
};
use crate::{
    CancelCause, CancelStage, ControllerState, Error, JobId, JobOutcome, Overflow, RejectReason,
    Shutdown, TimeoutStage, error::Refusal, events::Hub,
};

/// The plain numbers a builder decided, fixed for the accumulator's life.
pub(super) struct Limits {
    pub(super) name: Arc<str>,
    pub(super) bounds: Bounds,
    pub(super) interval: Duration,
    pub(super) max_queued: usize,
    pub(super) max_concurrent: usize,
    pub(super) overflow: Overflow,
    pub(super) pre_admission_timeout: Option<Duration>,
    pub(super) queue_wait_timeout: Option<Duration>,
    pub(super) item_execution_timeout: Option<Duration>,
    pub(super) batch_execution_timeout: Option<Duration>,
}

/// An item that waits: for room in the queue, or in the queue for a batch.
pub(super) struct Entry<I, T, E> {
    pub(super) job_id: JobId,
    pub(super) input: I,
    /// Computed once, at submission. `1` without a weight function.
    pub(super) weight: u32,
    pub(super) slot: Arc<Slot<T, E>>,
    /// When the item entered the queue. Its accumulation window starts here.
    pub(super) enqueued_at: Instant,
    pub(super) start_by: Option<Instant>,
    /// When the current stage times out, mirrored in `State::timers`.
    pub(super) expiry: Option<Instant>,
    pub(super) cancellation: Option<CancellationToken>,
}

/// What a timer is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Due {
    /// A waiting or queued item's stage timeout or start deadline.
    Item(u64),
    /// `item_execution_timeout` of a running batch's callers.
    Callers(u64),
    /// `batch_execution_timeout` of a running batch.
    Batch(u64),
}

/// What to do once the lock is released.
pub(super) struct Effects<I> {
    pub(super) wakers: Vec<Waker>,
    pub(super) tokens: Vec<CancellationToken>,
    /// Inputs of removed items. Dropping them is the caller's code.
    pub(super) inputs: Vec<I>,
    /// Batch tasks to start, each with the token that stops its wait for admission.
    pub(super) launches: Vec<(u64, CancellationToken)>,
    pub(super) runtime: Option<Handle>,
    pub(super) arm: Arm,
    /// Something a `flush` may be waiting for has moved.
    pub(super) progress: bool,
    pub(super) closed: Option<Completer<()>>,
}

impl<I> Default for Effects<I> {
    fn default() -> Self {
        Self {
            wakers: Vec::new(),
            tokens: Vec::new(),
            inputs: Vec::new(),
            launches: Vec::new(),
            runtime: None,
            arm: Arm::Nothing,
            progress: false,
            closed: None,
        }
    }
}

pub(super) struct State<I, T, E> {
    pub(super) hub: Arc<Hub<AccumulatorEvent>>,
    /// The latest time seen: it never goes back, whichever thread read the clock.
    pub(super) now: Instant,
    pub(super) phase: ControllerState,
    pub(super) next_seq: u64,
    /// Callers waiting outside a full queue, in arrival order.
    pub(super) waiting: BTreeMap<u64, Entry<I, T, E>>,
    /// Items waiting for a batch, in arrival order.
    pub(super) queue: BTreeMap<u64, Entry<I, T, E>>,
    pub(super) queued_weight: u64,
    pub(super) running: BTreeMap<u64, Running<T, E>>,
    /// Where each item of a running batch is: the batch and the position in it.
    pub(super) located: HashMap<u64, (u64, usize)>,
    pub(super) timers: BTreeSet<(Instant, Due)>,
    /// Batch tasks that have not formed their batch yet.
    pub(super) admitting: BTreeMap<u64, CancellationToken>,
    /// Batching slots taken, by tasks that wait for admission or run a batch.
    pub(super) slots_held: usize,
    /// Batches formed so far. The next one gets the next number.
    pub(super) batches_formed: u64,
    pub(super) tasks_started: u64,
    /// Items up to this number were handed over before a `flush`.
    pub(super) flush_upto: Option<u64>,
    pub(super) last_enqueued: Option<u64>,
    /// Compensation calls that have not returned.
    pub(super) compensations: usize,
    /// Where batches and the timer run: the runtime of the latest submission.
    pub(super) runtime: Option<Handle>,
    pub(super) timer: Timer,
    /// When the head item's window ends, if a batch could start then.
    pub(super) window_at: Option<Instant>,
    pub(super) closer: Option<Completer<()>>,
}

impl<I, T, E> State<I, T, E> {
    pub(super) fn new(
        hub: Arc<Hub<AccumulatorEvent>>,
        now: Instant,
        closer: Completer<()>,
    ) -> Self {
        Self {
            hub,
            now,
            phase: ControllerState::Created,
            next_seq: 0,
            waiting: BTreeMap::new(),
            queue: BTreeMap::new(),
            queued_weight: 0,
            running: BTreeMap::new(),
            located: HashMap::new(),
            timers: BTreeSet::new(),
            admitting: BTreeMap::new(),
            slots_held: 0,
            batches_formed: 0,
            tasks_started: 0,
            flush_upto: None,
            last_enqueued: None,
            compensations: 0,
            runtime: None,
            timer: Timer::default(),
            window_at: None,
            closer: Some(closer),
        }
    }

    /// Accepts an item or says why not. A refused item's input goes to `effects`.
    pub(super) fn admit(
        &mut self,
        limits: &Limits,
        entry: Entry<I, T, E>,
        runtime: Option<Handle>,
        effects: &mut Effects<I>,
    ) -> Result<u64, Refusal> {
        let open = matches!(
            self.phase,
            ControllerState::Created | ControllerState::Running
        );
        let refusal = if !open {
            Refusal::Closed
        } else if runtime.is_none() {
            Refusal::InvalidJobOptions {
                reason: "an accumulator runs its batches and timers on tokio; submit from inside a tokio runtime"
                    .to_owned(),
            }
        } else if entry.start_by.is_some_and(|start_by| start_by < self.now) {
            Refusal::DeadlineUnreachable
        } else if self.waiting.is_empty() && self.queue.len() < limits.max_queued {
            self.begin(runtime);
            return Ok(self.enqueue(limits, None, entry));
        } else {
            match limits.overflow {
                Overflow::Reject => Refusal::QueueFull,
                Overflow::Wait { max_waiting } if self.waiting.len() >= max_waiting => {
                    Refusal::WaitingRoomFull
                }
                Overflow::Wait { .. } | Overflow::UnboundedWait => {
                    self.begin(runtime);
                    return Ok(self.wait(limits, entry));
                }
            }
        };
        effects.inputs.push(entry.input);
        Err(refusal)
    }

    /// An item was accepted: batches and timers now run on its runtime.
    fn begin(&mut self, runtime: Option<Handle>) {
        self.phase = ControllerState::Running;
        self.runtime = runtime;
    }

    fn enqueue(&mut self, limits: &Limits, seq: Option<u64>, mut entry: Entry<I, T, E>) -> u64 {
        let seq = seq.unwrap_or_else(|| self.number());
        entry.enqueued_at = self.now;
        let timeout = limits
            .queue_wait_timeout
            .and_then(|limit| self.now.checked_add(limit));
        entry.expiry = earliest(timeout, entry.start_by);
        if let Some(at) = entry.expiry {
            self.timers.insert((at, Due::Item(seq)));
        }
        self.queued_weight += u64::from(entry.weight);
        self.last_enqueued = Some(seq);
        self.queue.insert(seq, entry);
        seq
    }

    fn wait(&mut self, limits: &Limits, mut entry: Entry<I, T, E>) -> u64 {
        let seq = self.number();
        let timeout = limits
            .pre_admission_timeout
            .and_then(|limit| self.now.checked_add(limit));
        entry.expiry = earliest(timeout, entry.start_by);
        if let Some(at) = entry.expiry {
            self.timers.insert((at, Due::Item(seq)));
        }
        self.waiting.insert(seq, entry);
        seq
    }

    fn number(&mut self) -> u64 {
        self.next_seq += 1;
        self.next_seq
    }

    /// Moves waiting callers into the queue while it has room, oldest first.
    pub(super) fn promote(&mut self, limits: &Limits) {
        while self.queue.len() < limits.max_queued {
            let Some((seq, entry)) = self.waiting.pop_first() else {
                return;
            };
            self.forget_timer(seq, &entry);
            self.enqueue(limits, Some(seq), entry);
        }
    }

    fn take_waiting(&mut self, seq: u64) -> Option<Entry<I, T, E>> {
        let entry = self.waiting.remove(&seq)?;
        self.forget_timer(seq, &entry);
        Some(entry)
    }

    pub(super) fn take_queued(&mut self, seq: u64) -> Option<Entry<I, T, E>> {
        let entry = self.queue.remove(&seq)?;
        self.forget_timer(seq, &entry);
        self.queued_weight -= u64::from(entry.weight);
        Some(entry)
    }

    /// Ends an item that never joined a batch.
    pub(super) fn answer(
        &self,
        entry: Entry<I, T, E>,
        refusal: Refusal,
        cause: CancelCause,
        effects: &mut Effects<I>,
    ) {
        self.hub.push(|| announce(entry.job_id, &refusal, cause));
        let settled = Settled::Done(Err(refusal.widen()));
        effects.wakers.extend(entry.slot.settle(settled));
        effects.inputs.push(entry.input);
        effects.progress = true;
    }

    /// Answers every caller of a running batch that is still waiting. The batch
    /// itself is not touched.
    fn dismiss(
        &mut self,
        batch: u64,
        refusal: &Refusal,
        cause: CancelCause,
        reason: CompensationReason,
        effects: &mut Effects<I>,
    ) {
        let Some(running) = self.running.get_mut(&batch) else {
            return;
        };
        for member in &mut running.members {
            let Some(slot) = member.slot.take() else {
                continue;
            };
            self.located.remove(&member.seq);
            self.hub
                .push(|| announce(member.job_id.clone(), refusal, cause));
            let settled = Settled::Done(Err(refusal.clone().widen()));
            effects.wakers.extend(slot.settle(settled));
        }
        running.reason = Some(running.reason.map_or(reason, |old| old.max(reason)));
    }

    /// The caller of item `seq` cancelled or went away, wherever the item is.
    pub(super) fn withdraw(&mut self, seq: u64, effects: &mut Effects<I>) {
        let cancelled = |stage| Refusal::Cancelled { stage };
        if let Some(entry) = self.take_waiting(seq) {
            let refusal = cancelled(CancelStage::PreAdmission);
            self.answer(entry, refusal, CancelCause::Caller, effects);
        } else if let Some(entry) = self.take_queued(seq) {
            let refusal = cancelled(CancelStage::Queued);
            self.answer(entry, refusal, CancelCause::Caller, effects);
        } else if let Some((batch, position)) = self.located.remove(&seq) {
            let Some(running) = self.running.get_mut(&batch) else {
                return;
            };
            let member = running.members.get_mut(position);
            let Some((slot, job_id)) =
                member.and_then(|member| Some((member.slot.take()?, member.job_id.clone())))
            else {
                return;
            };
            let refusal = cancelled(CancelStage::Executing);
            self.hub
                .push(|| announce(job_id, &refusal, CancelCause::Caller));
            effects
                .wakers
                .extend(slot.settle(Settled::Done(Err(refusal.widen()))));
            let gave_up = CompensationReason::CallersGaveUp;
            running.reason = Some(running.reason.map_or(gave_up, |old| old.max(gave_up)));
        }
    }

    /// Acts on every timer that is due.
    pub(super) fn expire(&mut self, effects: &mut Effects<I>) {
        let timed_out = |stage| Refusal::TimedOut { stage };
        while let Some(&(at, due)) = self.timers.first() {
            if at > self.now {
                return;
            }
            self.timers.remove(&(at, due));
            match due {
                Due::Item(seq) => {
                    // The timer is already gone, so the entries are taken directly.
                    if let Some(entry) = self.waiting.remove(&seq) {
                        let refusal = timed_out(TimeoutStage::PreAdmission);
                        self.answer(entry, refusal, CancelCause::Caller, effects);
                    } else if let Some(entry) = self.queue.remove(&seq) {
                        self.queued_weight -= u64::from(entry.weight);
                        let refusal = timed_out(TimeoutStage::QueueWait);
                        self.answer(entry, refusal, CancelCause::Caller, effects);
                    }
                }
                Due::Callers(batch) => {
                    let refusal = timed_out(TimeoutStage::Execution);
                    let reason = CompensationReason::CallersGaveUp;
                    self.dismiss(batch, &refusal, CancelCause::Caller, reason, effects);
                }
                Due::Batch(batch) => {
                    let refusal = timed_out(TimeoutStage::Execution);
                    let reason = CompensationReason::BatchTimedOut;
                    self.dismiss(batch, &refusal, CancelCause::Caller, reason, effects);
                }
            }
        }
    }

    /// Begins or escalates a shutdown.
    pub(super) fn shut(&mut self, mode: Shutdown, effects: &mut Effects<I>) {
        use ControllerState::{Cancelling, Created, Draining, Running};
        self.phase = match (self.phase, mode) {
            (Created | Running, Shutdown::Drain) => Draining,
            (Created | Running | Draining, Shutdown::CancelPending) => Cancelling,
            _ => return,
        };
        // Nobody waits for room in a queue that takes nothing more.
        for (seq, entry) in std::mem::take(&mut self.waiting) {
            self.forget_timer(seq, &entry);
            self.answer(entry, Refusal::Closed, CancelCause::Shutdown, effects);
        }
        if self.phase == Cancelling {
            self.cancel_everything(effects);
        }
    }

    /// The runtime that ran the batches and the timer is gone. Nothing queued
    /// could ever run on it, so every caller is told now.
    pub(super) fn lose_runtime(&mut self, effects: &mut Effects<I>) {
        self.runtime = None;
        for (seq, entry) in std::mem::take(&mut self.waiting) {
            self.forget_timer(seq, &entry);
            let refusal = Refusal::Cancelled {
                stage: CancelStage::PreAdmission,
            };
            self.answer(entry, refusal, CancelCause::Shutdown, effects);
        }
        self.cancel_queue(effects);
    }

    fn cancel_queue(&mut self, effects: &mut Effects<I>) {
        for (seq, entry) in std::mem::take(&mut self.queue) {
            self.forget_timer(seq, &entry);
            let refusal = Refusal::Cancelled {
                stage: CancelStage::Queued,
            };
            self.answer(entry, refusal, CancelCause::Shutdown, effects);
        }
        self.queued_weight = 0;
    }

    /// `CancelPending`: queued items are cancelled, and every running batch is
    /// signalled and its callers answered.
    fn cancel_everything(&mut self, effects: &mut Effects<I>) {
        self.cancel_queue(effects);
        let refusal = Refusal::Cancelled {
            stage: CancelStage::Executing,
        };
        let batches: Vec<u64> = self.running.keys().copied().collect();
        for batch in batches {
            let reason = CompensationReason::InstanceCancelled;
            self.dismiss(batch, &refusal, CancelCause::Shutdown, reason, effects);
        }
        let tokens = self.running.values().map(|running| running.token.clone());
        effects.tokens.extend(tokens);
        // A task still waiting for its controller has nothing left to run.
        effects.tokens.extend(self.admitting.values().cloned());
    }

    fn forget_timer(&mut self, seq: u64, entry: &Entry<I, T, E>) {
        if let Some(at) = entry.expiry {
            self.timers.remove(&(at, Due::Item(seq)));
        }
    }

    /// Whether anything handed over up to item `boundary` is still queued or running.
    pub(super) fn outstanding(&self, boundary: u64) -> bool {
        let queued = self.queue.first_key_value();
        queued.is_some_and(|(seq, _)| *seq <= boundary)
            || self
                .running
                .values()
                .any(|running| running.first_seq <= boundary)
    }

    /// Marks everything queued as flushed. Returns the boundary to wait for.
    pub(super) fn flush(&mut self) -> Option<u64> {
        let open = matches!(
            self.phase,
            ControllerState::Created | ControllerState::Running
        );
        let boundary = self.last_enqueued.filter(|_| open)?;
        if !self.outstanding(boundary) {
            return None;
        }
        self.flush_upto = Some(boundary);
        Some(boundary)
    }

    /// Closes the accumulator once a shutdown has nothing left to wait for.
    pub(super) fn close_if_done(&mut self, effects: &mut Effects<I>) {
        let closing = matches!(
            self.phase,
            ControllerState::Draining | ControllerState::Cancelling
        );
        let idle = self.waiting.is_empty()
            && self.queue.is_empty()
            && self.slots_held == 0
            && self.compensations == 0;
        if closing && idle {
            self.phase = ControllerState::Closed;
            effects.closed = self.closer.take();
            effects.progress = true;
        }
    }

    /// The next moment at which time alone changes something.
    pub(super) fn next_due(&self) -> Option<Instant> {
        if self.phase == ControllerState::Closed {
            return None;
        }
        earliest(self.timers.first().map(|&(at, _)| at), self.window_at)
    }
}

fn earliest(a: Option<Instant>, b: Option<Instant>) -> Option<Instant> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (one, other) => one.or(other),
    }
}

/// The event for an item that ends without a result of its own.
pub(super) fn announce(job_id: JobId, refusal: &Refusal, cause: CancelCause) -> AccumulatorEvent {
    match RejectReason::of(refusal) {
        Some(reason) => AccumulatorEvent::ItemRejected { job_id, reason },
        None => AccumulatorEvent::ItemFinished {
            job_id,
            outcome: outcome_of(refusal, cause),
        },
    }
}

pub(super) fn outcome_of(refusal: &Refusal, cause: CancelCause) -> JobOutcome {
    match refusal {
        Error::TimedOut { stage } => JobOutcome::TimedOut { stage: *stage },
        Error::Cancelled { stage } => JobOutcome::Cancelled {
            stage: *stage,
            cause,
        },
        _ => JobOutcome::Failed,
    }
}
