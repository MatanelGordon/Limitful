//! What an accumulator holds under its lock: the waiting room, the queue and
//! the running batches. Nothing here calls user code; what must happen outside
//! the lock is collected in [`Effects`].

use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    ops::Bound,
    sync::Arc,
    task::Waker,
    time::Duration,
};

use asyncband::completion::Completer;
use tokio::{runtime::Handle, time::Instant};
use tokio_util::sync::CancellationToken;

use super::{
    AccumulatorEvent,
    batching::{Claim, Running},
    plan::{Bounds, Open},
    submit::{Settled, Slot},
};
use crate::{
    CancelCause, CancelStage, ControllerState, Error, JobId, JobOutcome, Overflow, RejectReason,
    error::Refusal, events::Hub,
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
    /// Whether an injected controller admits each batch.
    pub(super) gated: bool,
}

/// An item that waits: for room in the queue, or in the queue for a batch.
pub(super) struct Entry<I, T, E> {
    pub(super) job_id: JobId,
    pub(super) input: I,
    /// Computed once, at submission. `1` without a weight function.
    pub(super) weight: u32,
    pub(super) slot: Arc<Slot<T, E>>,
    /// The runtime the item was handed over on. Its batch can run there.
    pub(super) runtime: Handle,
    /// When the item was handed over. Its accumulation window starts here, also
    /// when it has to wait for queue room first.
    pub(super) handed_over_at: Instant,
    /// When its own window ends, until its caller has seen that moment.
    pub(super) window_at: Option<Instant>,
    pub(super) start_by: Option<Instant>,
    /// When the current stage times out, mirrored in `State::timers`.
    pub(super) expiry: Option<Instant>,
    pub(super) cancellation: Option<CancellationToken>,
}

/// What a submission hands over, before it has a place.
pub(super) struct Arrival<I, T, E> {
    pub(super) job_id: JobId,
    pub(super) input: I,
    pub(super) weight: u32,
    pub(super) slot: Arc<Slot<T, E>>,
    pub(super) runtime: Option<Handle>,
    pub(super) start_by: Option<Instant>,
    pub(super) cancellation: Option<CancellationToken>,
}

/// What a moment that is stored under the lock is for.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) enum Due {
    /// A waiting or queued item's stage timeout or start deadline.
    Item(u64),
    /// `item_execution_timeout` of a running batch's callers.
    Callers(u64),
    /// `batch_execution_timeout` of a running batch.
    Batch(u64),
}

/// How a batch task starts.
pub(super) enum Work<I> {
    /// It asks the injected controller first and forms its batch when admitted.
    /// The token ends that wait.
    Admit(CancellationToken),
    /// Its batch is formed.
    Run(Claim<I>),
}

/// A batch task to start once the lock is released.
pub(super) struct Launch<I> {
    pub(super) task: u64,
    /// Where to start it first.
    pub(super) runtime: Handle,
    pub(super) work: Work<I>,
}

/// What to do once the lock is released.
pub(super) struct Effects<I> {
    pub(super) wakers: Vec<Waker>,
    pub(super) tokens: Vec<CancellationToken>,
    pub(super) launches: Vec<Launch<I>>,
    /// The runtime of a caller that is being polled in this step and goes on
    /// waiting: a runtime that is driven now. Batches start there first.
    pub(super) polled_on: Option<Handle>,
    /// Something a `flush` may be waiting for has moved.
    pub(super) progress: bool,
    pub(super) closed: Option<Completer<()>>,
}

impl<I> Default for Effects<I> {
    fn default() -> Self {
        Self {
            wakers: Vec::new(),
            tokens: Vec::new(),
            launches: Vec::new(),
            polled_on: None,
            progress: false,
            closed: None,
        }
    }
}

pub(super) struct State<I, T, E> {
    pub(super) hub: Arc<Hub<AccumulatorEvent>>,
    pub(super) bounds: Bounds,
    /// The latest time seen: it never goes back, whichever thread read the clock.
    pub(super) now: Instant,
    pub(super) phase: ControllerState,
    pub(super) next_seq: u64,
    /// Callers waiting outside a full queue, in arrival order.
    pub(super) waiting: BTreeMap<u64, Entry<I, T, E>>,
    /// Items waiting for a batch, in arrival order.
    pub(super) queue: BTreeMap<u64, Entry<I, T, E>>,
    pub(super) queued_weight: u64,
    /// The batch at the head of the queue.
    pub(super) open: Open,
    pub(super) running: BTreeMap<u64, Running<T, E>>,
    /// Where each item of a running batch is: the batch and the position in it.
    pub(super) located: HashMap<u64, (u64, usize)>,
    /// Every moment at which time alone ends something, for whoever looks next.
    pub(super) timers: BTreeSet<(Instant, Due)>,
    /// The batch task that waits for the injected controller, if one does.
    pub(super) admitting: Option<(u64, CancellationToken)>,
    /// Batching slots taken, by tasks that wait for admission or run a batch.
    pub(super) slots_held: usize,
    /// Batches formed so far. The next one gets the next number.
    pub(super) batches_formed: u64,
    pub(super) tasks_started: u64,
    /// Items up to this number were handed over before a `flush`.
    pub(super) flush_upto: Option<u64>,
    /// Items up to this number were queued while every batching slot was busy.
    pub(super) backlog_upto: Option<u64>,
    /// No window ends before this moment: a batch was refused.
    pub(super) window_floor: Option<Instant>,
    /// Items up to this number have been given such a window.
    pub(super) fresh_upto: u64,
    /// Callers have yet to be told of a fresh window.
    pub(super) rearm: bool,
    pub(super) last_enqueued: Option<u64>,
    /// Compensation calls that have not returned.
    pub(super) compensations: usize,
    pub(super) closer: Option<Completer<()>>,
}

/// What became of a submission.
pub(super) enum Admission<I> {
    Accepted(u64),
    /// The item joined nothing; its input goes back to its caller.
    Refused(Refusal, I),
}

impl<I, T, E> State<I, T, E>
where
    I: Send + 'static,
{
    pub(super) fn new(
        hub: Arc<Hub<AccumulatorEvent>>,
        bounds: Bounds,
        now: Instant,
        closer: Completer<()>,
    ) -> Self {
        Self {
            hub,
            bounds,
            now,
            phase: ControllerState::Created,
            next_seq: 0,
            waiting: BTreeMap::new(),
            queue: BTreeMap::new(),
            queued_weight: 0,
            open: Open::default(),
            running: BTreeMap::new(),
            located: HashMap::new(),
            timers: BTreeSet::new(),
            admitting: None,
            slots_held: 0,
            batches_formed: 0,
            tasks_started: 0,
            flush_upto: None,
            backlog_upto: None,
            window_floor: None,
            fresh_upto: 0,
            rearm: false,
            last_enqueued: None,
            compensations: 0,
            closer: Some(closer),
        }
    }

    /// Accepts an item or says why not.
    pub(super) fn admit(
        &mut self,
        limits: &Limits,
        arrival: Arrival<I, T, E>,
        effects: &mut Effects<I>,
    ) -> Admission<I> {
        // What has just expired may have left room: those who wait for it come
        // before the newcomer, which then finds their places free.
        self.promote(limits, effects);
        let open = matches!(
            self.phase,
            ControllerState::Created | ControllerState::Running
        );
        let refusal = if !open {
            Refusal::Closed
        } else if arrival.runtime.is_none() {
            Refusal::InvalidJobOptions {
                reason: "an accumulator runs its batches as tokio tasks; submit from inside a tokio runtime"
                    .to_owned(),
            }
        } else if fired(arrival.cancellation.as_ref()) {
            Refusal::Cancelled {
                stage: CancelStage::PreAdmission,
            }
        } else if arrival.start_by.is_some_and(|start_by| start_by < self.now) {
            Refusal::DeadlineUnreachable
        } else if self.waiting.is_empty() && self.queue.len() < limits.max_queued {
            return self.accept(limits, arrival, true, effects);
        } else {
            match limits.overflow {
                Overflow::Reject => Refusal::QueueFull,
                Overflow::Wait { max_waiting } if self.waiting.len() >= max_waiting => {
                    Refusal::WaitingRoomFull
                }
                Overflow::Wait { .. } | Overflow::UnboundedWait => {
                    return self.accept(limits, arrival, false, effects);
                }
            }
        };
        Admission::Refused(refusal, arrival.input)
    }

    fn accept(
        &mut self,
        limits: &Limits,
        arrival: Arrival<I, T, E>,
        room: bool,
        effects: &mut Effects<I>,
    ) -> Admission<I> {
        let Some(runtime) = arrival.runtime else {
            // `admit` refuses an arrival without a runtime before it gets here.
            let reason = "no tokio runtime".to_owned();
            return Admission::Refused(Refusal::InvalidJobOptions { reason }, arrival.input);
        };
        self.phase = ControllerState::Running;
        let entry = Entry {
            job_id: arrival.job_id,
            input: arrival.input,
            weight: arrival.weight,
            slot: arrival.slot,
            runtime,
            handed_over_at: self.now,
            window_at: self.now.checked_add(limits.interval),
            start_by: arrival.start_by,
            expiry: None,
            cancellation: arrival.cancellation,
        };
        Admission::Accepted(if room {
            self.enqueue(limits, None, entry, effects)
        } else {
            self.wait(limits, entry, effects)
        })
    }

    fn enqueue(
        &mut self,
        limits: &Limits,
        seq: Option<u64>,
        mut entry: Entry<I, T, E>,
        effects: &mut Effects<I>,
    ) -> u64 {
        let seq = seq.unwrap_or_else(|| self.number());
        let timeout = limits
            .queue_wait_timeout
            .and_then(|limit| self.now.checked_add(limit));
        entry.expiry = earliest(timeout, entry.start_by);
        if let Some(at) = entry.expiry {
            self.timers.insert((at, Due::Item(seq)));
        }
        self.queued_weight += u64::from(entry.weight);
        self.last_enqueued = Some(seq);
        self.open.arrive(&self.bounds, seq, entry.weight);
        // A flush that saw this item in the waiting room covers it here too.
        if self.flush_upto.is_some_and(|upto| seq <= upto) {
            self.open.seal();
        }
        let slot = Arc::clone(&entry.slot);
        self.queue.insert(seq, entry);
        effects.wakers.extend(slot.schedule(self.wake_at(seq)));
        seq
    }

    /// The next moment that matters to the caller of queued item `seq`: its own
    /// timeout, and the end of the window of the batch it would join. The
    /// window counts from the batch's first item, and every caller of the
    /// batch watches it, so that it ends on time when any of them is polled.
    pub(super) fn wake_at(&self, seq: u64) -> Option<Instant> {
        let entry = self.queue.get(&seq)?;
        let ahead = |at: &Instant| *at > self.now;
        let joined = self.open.last().is_some_and(|last| seq <= last);
        let window_of = |entry: &Entry<I, T, E>| self.window_of(entry).filter(ahead);
        let head = self.queue.first_key_value().map(|(_, head)| head);
        let shared = head.filter(|_| joined).and_then(window_of);
        let window = shared.or_else(|| window_of(entry));
        earliest(entry.expiry, window)
    }

    fn wait(
        &mut self,
        limits: &Limits,
        mut entry: Entry<I, T, E>,
        effects: &mut Effects<I>,
    ) -> u64 {
        let seq = self.number();
        let timeout = limits
            .pre_admission_timeout
            .and_then(|limit| self.now.checked_add(limit));
        entry.expiry = earliest(timeout, entry.start_by);
        if let Some(at) = entry.expiry {
            self.timers.insert((at, Due::Item(seq)));
        }
        effects
            .wakers
            .extend(entry.slot.schedule(self.waiting_due(&entry)));
        self.waiting.insert(seq, entry);
        seq
    }

    fn number(&mut self) -> u64 {
        self.next_seq += 1;
        self.next_seq
    }

    /// Moves waiting callers into the queue while it has room, oldest first.
    /// A caller whose token has fired gives up its place instead.
    pub(super) fn promote(&mut self, limits: &Limits, effects: &mut Effects<I>) {
        while self.queue.len() < limits.max_queued {
            let Some((seq, entry)) = self.waiting.pop_first() else {
                return;
            };
            self.forget_timer(seq, &entry);
            if fired(entry.cancellation.as_ref()) {
                let refusal = Refusal::Cancelled {
                    stage: CancelStage::PreAdmission,
                };
                self.answer(entry, refusal, CancelCause::Caller, effects);
            } else {
                self.enqueue(limits, Some(seq), entry, effects);
            }
        }
    }

    /// Whether a caller waits although the queue has room.
    pub(super) fn room_for_waiting(&self, limits: &Limits) -> bool {
        !self.waiting.is_empty() && self.queue.len() < limits.max_queued
    }

    /// When an item's window ends.
    fn window_of(&self, entry: &Entry<I, T, E>) -> Option<Instant> {
        entry.window_at.max(self.window_floor)
    }

    /// The next moment a caller that waits for room has to look by itself: its
    /// own timeout, and the end of its own window. Everything ahead of it was
    /// handed over earlier, so at that end the batch at the head of the queue
    /// is due too: no caller depends on the ones ahead of it being polled.
    pub(super) fn waiting_due(&self, entry: &Entry<I, T, E>) -> Option<Instant> {
        let window = self.window_of(entry).filter(|at| *at > self.now);
        earliest(entry.expiry, window)
    }

    /// The caller at the head of the waiting room also waits for the earliest
    /// moment at which anything ends: a queued item that times out makes room
    /// for it, and that item's own caller may not be polled.
    pub(super) fn watch_room(&self, effects: &mut Effects<I>) {
        let Some(first) = self.waiting.values().next() else {
            return;
        };
        let next = self.timers.first().map(|(at, _)| *at);
        let due = earliest(self.waiting_due(first), next);
        effects.wakers.extend(first.slot.schedule(due));
    }

    pub(super) fn take_waiting(&mut self, seq: u64) -> Option<Entry<I, T, E>> {
        let entry = self.waiting.remove(&seq)?;
        self.forget_timer(seq, &entry);
        Some(entry)
    }

    pub(super) fn take_queued(&mut self, seq: u64) -> Option<Entry<I, T, E>> {
        let entry = self.unqueue(seq)?;
        self.forget_timer(seq, &entry);
        Some(entry)
    }

    /// Removes a queued item and keeps the open batch current. The item's
    /// timer is the caller's business.
    pub(super) fn unqueue(&mut self, seq: u64) -> Option<Entry<I, T, E>> {
        let entry = self.queue.remove(&seq)?;
        self.queued_weight -= u64::from(entry.weight);
        let flushed = self.flush_upto.is_some_and(|upto| seq <= upto);
        if self.open.depart(&self.bounds, seq, entry.weight, flushed) {
            if self.open.last() == Some(seq) {
                let before = self.queue.range(..seq).next_back();
                self.open.ends_at(before.map(|(seq, _)| *seq));
            }
            self.refill();
        }
        Some(entry)
    }

    /// Takes the first `count` items out of the queue, in order.
    pub(super) fn take_head(&mut self, count: usize) -> Vec<(u64, Entry<I, T, E>)> {
        let mut taken = Vec::with_capacity(count);
        while taken.len() < count {
            let Some((seq, entry)) = self.queue.pop_first() else {
                break;
            };
            self.forget_timer(seq, &entry);
            self.queued_weight -= u64::from(entry.weight);
            taken.push((seq, entry));
        }
        self.open = Open::default();
        self.refill();
        taken
    }

    /// Fills the open batch up with the queued items behind it.
    fn refill(&mut self) {
        let behind = match self.open.last() {
            Some(last) => (Bound::Excluded(last), Bound::Unbounded),
            None => (Bound::Unbounded, Bound::Unbounded),
        };
        let rest = self.queue.range(behind);
        let rest = rest.map(|(seq, entry)| (*seq, entry.weight));
        self.open.refill(&self.bounds, rest, self.flush_upto);
    }

    /// Ends an item that never joined a batch. Its input goes back to its
    /// caller with the outcome, so that the caller's own task drops it.
    pub(super) fn answer(
        &self,
        entry: Entry<I, T, E>,
        refusal: Refusal,
        cause: CancelCause,
        effects: &mut Effects<I>,
    ) {
        self.hub.push(|| announce(entry.job_id, &refusal, cause));
        let settled = Settled::Done(Err(refusal.widen()));
        let waker = entry.slot.settle_returning(settled, Box::new(entry.input));
        effects.wakers.extend(waker);
        effects.progress = true;
    }

    pub(super) fn forget_timer(&mut self, seq: u64, entry: &Entry<I, T, E>) {
        if let Some(at) = entry.expiry {
            self.timers.remove(&(at, Due::Item(seq)));
        }
    }

    /// The caller of item `seq` saw a moment it was waiting for. Its window is
    /// over if that was it: from now on only a free batching slot is missing.
    pub(super) fn woke(&mut self, seq: u64, effects: &mut Effects<I>) {
        let now = self.now;
        if let Some(entry) = self.waiting.get(&seq) {
            // The moment it saw is over: left in place, it would be looked at
            // again and again.
            let due = self.waiting_due(entry);
            effects.wakers.extend(entry.slot.schedule(due));
            return;
        }
        let Some(entry) = self.queue.get_mut(&seq) else {
            return;
        };
        if entry.window_at.is_some_and(|at| at <= now) {
            entry.window_at = None;
        }
        let slot = Arc::clone(&entry.slot);
        effects.wakers.extend(slot.schedule(self.wake_at(seq)));
    }

    /// Whether anything handed over up to item `boundary` is still waiting for
    /// room, queued or running.
    pub(super) fn outstanding(&self, boundary: u64) -> bool {
        let queued = self.queue.first_key_value();
        let waiting = self.waiting.first_key_value();
        queued.is_some_and(|(seq, _)| *seq <= boundary)
            || waiting.is_some_and(|(seq, _)| *seq <= boundary)
            || self
                .running
                .values()
                .any(|running| running.first_seq <= boundary)
    }

    /// Marks everything handed over so far as flushed, the callers in the
    /// waiting room included. Returns the boundary to wait for.
    pub(super) fn flush(&mut self) -> Option<u64> {
        let waiting = self.waiting.keys().next_back().copied();
        let boundary = waiting
            .max(self.last_enqueued)
            .filter(|_| self.phase != ControllerState::Closed)?;
        if !self.outstanding(boundary) {
            return None;
        }
        // A shutdown has made everything due already, and says so in its events.
        if matches!(
            self.phase,
            ControllerState::Created | ControllerState::Running
        ) {
            self.flush_upto = Some(boundary);
            self.open.seal();
        }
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
}

/// Whether an item's own token has fired.
pub(super) fn fired(token: Option<&CancellationToken>) -> bool {
    token.is_some_and(CancellationToken::is_cancelled)
}

pub(super) fn earliest(a: Option<Instant>, b: Option<Instant>) -> Option<Instant> {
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
