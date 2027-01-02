//! Who still wants a job that several callers share.

use std::sync::{Mutex, MutexGuard, OnceLock, PoisonError};

use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::{Effects, Engine, Job, Place, State, Watch, schedule::earliest};
use crate::{CancelCause, Error, JobOutcome, TimeoutStage};

/// The callers attached to one shared job, each with a deadline and a token of
/// its own.
///
/// The engine reads it under its own lock, so nothing here calls out, and no
/// lock of the engine is ever taken while this one is held.
#[derive(Default)]
pub(crate) struct Callers {
    inner: Mutex<Inner>,
    /// A look at the job, once the engine took it in.
    watch: OnceLock<Watch>,
}

#[derive(Default)]
struct Inner {
    next: u64,
    attached: Vec<(u64, Caller)>,
    /// Callers with neither a deadline nor a token: they want the job whenever
    /// it starts, so with one of them nobody else needs a look.
    patient: usize,
    /// The engine took the job out. Nobody joins it any more.
    over: bool,
    /// The first caller's deadline was refused while others had joined.
    first_turned_away: bool,
}

struct Caller {
    start_by: Option<Instant>,
    cancellation: Option<CancellationToken>,
}

/// What the callers of a job make of a start.
pub(super) enum Wanted {
    /// Somebody wants it, if it starts by then. `None` is at any time.
    Until(Option<Instant>),
    /// Somebody is left, but it is too late for each of them.
    TooLate,
    /// Everybody cancelled or left.
    ByNobody,
}

impl Callers {
    /// A look at the job, if the engine took it in.
    pub(crate) fn watch(&self) -> Option<&Watch> {
        self.watch.get()
    }

    /// Notes the accepted job. The engine calls it before any listener hears
    /// of the job, so that a call made on hearing of it finds where it is.
    pub(super) fn accepted(&self, watch: Watch) {
        let _ = self.watch.set(watch);
    }

    /// Adds a caller and returns its number, or `None` if the job is over.
    pub(crate) fn attach(
        &self,
        start_by: Option<Instant>,
        cancellation: Option<CancellationToken>,
    ) -> Option<u64> {
        let mut inner = self.lock();
        if inner.over {
            return None;
        }
        let number = inner.next;
        inner.next += 1;
        let caller = Caller {
            start_by,
            cancellation,
        };
        inner.patient += usize::from(caller.is_patient());
        inner.attached.push((number, caller));
        Some(number)
    }

    /// The engine resolves the first caller's deadline as it takes the job in,
    /// so that `within` counts from the submission, as for a plain call.
    pub(super) fn submitted(&self, start_by: Instant) {
        let mut inner = self.lock();
        let first = inner.attached.iter_mut().find(|(number, _)| *number == 0);
        // It attached with a deadline, so it was never among the patient ones.
        if let Some((_, caller)) = first {
            caller.start_by = Some(start_by);
        }
    }

    /// The deadline of an attached caller.
    pub(crate) fn start_by(&self, number: u64) -> Option<Instant> {
        let inner = self.lock();
        let caller = inner.attached.iter().find(|(each, _)| *each == number);
        caller.and_then(|(_, caller)| caller.start_by)
    }

    /// Takes a caller off. Returns whether it was the last one, or `None` if the
    /// job is over and nobody needs to hear of it.
    pub(crate) fn detach(&self, number: u64) -> Option<bool> {
        let mut inner = self.lock();
        if let Some(at) = inner.attached.iter().position(|(each, _)| *each == number) {
            let (_, caller) = inner.attached.swap_remove(at);
            inner.patient -= usize::from(caller.is_patient());
        }
        (!inner.over).then(|| inner.attached.is_empty())
    }

    /// What the callers make of a start at `now`, or of one later than `now` if
    /// `passed` says that this moment is used up. A job that nobody wants is over
    /// from this call on, so that nobody can join it in between.
    pub(super) fn settle(&self, now: Instant, passed: bool) -> Wanted {
        let mut inner = self.lock();
        if inner.patient > 0 {
            return Wanted::Until(None);
        }
        let in_time = |at: Instant| if passed { at > now } else { at >= now };
        let (mut anybody, mut latest) = (false, None);
        for (_, caller) in &inner.attached {
            let cancelled = caller.cancellation.as_ref();
            if cancelled.is_some_and(CancellationToken::is_cancelled) {
                continue;
            }
            anybody = true;
            match caller.start_by {
                None => return Wanted::Until(None),
                Some(at) if in_time(at) => latest = latest.max(Some(at)),
                Some(_) => {}
            }
        }
        if latest.is_some() {
            return Wanted::Until(latest);
        }
        inner.over = true;
        if anybody {
            Wanted::TooLate
        } else {
            Wanted::ByNobody
        }
    }

    /// The first caller's deadline cannot be met. With others attached, that
    /// caller alone leaves and this returns true: the job is then taken in
    /// without its deadline. With nobody else, the job is over as it is
    /// refused, decided at once so that nobody joins in between.
    pub(super) fn turn_first_away(&self) -> bool {
        let mut inner = self.lock();
        if inner.attached.iter().all(|(number, _)| *number == 0) {
            inner.over = true;
            return false;
        }
        // It attached with a deadline, so it was never among the patient ones.
        inner.attached.retain(|(number, _)| *number != 0);
        inner.first_turned_away = true;
        true
    }

    /// Whether the first caller was turned away for its deadline.
    pub(crate) fn first_turned_away(&self) -> bool {
        self.lock().first_turned_away
    }

    /// The engine took the job out, or refused it. Call it before that is
    /// announced, so that a call made on hearing of it does not join.
    pub(crate) fn end(&self) {
        self.lock().over = true;
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Caller {
    fn is_patient(&self) -> bool {
        self.start_by.is_none() && self.cancellation.is_none()
    }
}

impl Engine {
    /// Something changed for a job that may not have started: its callers, or
    /// its token. Acts on it now, not only when the job reaches the head of the
    /// queue.
    pub(super) fn review(&self, state: &mut State, effects: &mut Effects, seq: u64) {
        let waits = |job: &Job| !matches!(job.place, Place::Running { .. });
        if state.jobs.get(&seq).is_some_and(waits) && self.drop_if_stale(state, effects, seq) {
            self.pump(state, effects);
        }
    }

    /// Removes every job that must not start any more but still holds a place,
    /// in the queue or outside it. Returns whether there was one.
    pub(super) fn drop_stale(&self, state: &mut State, effects: &mut Effects) -> bool {
        // A refusal at a full queue costs no walk through it for nothing.
        if !state.may_hold_stale_jobs() {
            return false;
        }
        let outside = state.waiting.iter();
        let places: Vec<u64> = state.queue.iter().chain(outside).collect();
        let mut any = false;
        for seq in places {
            any |= self.drop_if_stale(state, effects, seq);
        }
        any
    }

    /// Asks the callers of a shared job that has not started whether any of them
    /// still wants it. If so, its deadline becomes the latest among them, and
    /// this returns `false`. If not, the job is removed.
    pub(super) fn settle_callers(
        &self,
        state: &mut State,
        effects: &mut Effects,
        seq: u64,
        passed: bool,
    ) -> bool {
        let now = state.now;
        let Some(job) = state.jobs.get_mut(&seq) else {
            return false;
        };
        let (Some(callers), false) = (&job.callers, matches!(job.place, Place::Running { .. }))
        else {
            return false;
        };
        let (refusal, outcome) = match callers.settle(now, passed) {
            Wanted::Until(latest) => {
                job.start_by = latest;
                let expiry = earliest(job.timeout, latest);
                state.set_expiry(effects, seq, expiry);
                return false;
            }
            // A caller's deadline is a queue-wait limit wherever the job waits.
            Wanted::TooLate => {
                let stage = TimeoutStage::QueueWait;
                (Error::TimedOut { stage }, JobOutcome::TimedOut { stage })
            }
            Wanted::ByNobody => {
                let (stage, cause) = (job.place.cancel_stage(), CancelCause::Caller);
                let outcome = JobOutcome::Cancelled { stage, cause };
                (Error::Cancelled { stage }, outcome)
            }
        };
        self.remove_unstarted(state, effects, seq, refusal, outcome);
        true
    }
}

impl State {
    /// Whether a job that holds a place may be one that must not start any
    /// more: its time is up, or it can have been given up without a word.
    fn may_hold_stale_jobs(&self) -> bool {
        let overdue = |&(at, _): &(Instant, u64)| at < self.now;
        !self.revocable.is_empty() || self.expiries.first().is_some_and(overdue)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::{
        JobOptions, ManualClock,
        builder::QueueOptions,
        controller::request,
        engine::{Admission, Gate},
        events::Hub,
    };

    // QA-006: a full queue of jobs that nothing can take away is not searched
    // for stale ones, and one with a token makes it worth a look until it leaves
    #[test]
    fn only_jobs_that_can_go_stale_are_worth_a_search() {
        let settings = QueueOptions::new(4).settings("owner".into(), None);
        let gate = Gate::Slots {
            limit: 1,
            effective: 1,
        };
        let clock = Arc::new(ManualClock::new());
        let engine = Engine::new(settings, gate, clock, Hub::new(None), None, None);
        let admit = |options| Arc::clone(&engine).admit(request(options));
        let searched = || engine.lock().may_hold_stale_jobs();
        let token = CancellationToken::new();
        let with_token = || JobOptions::new().cancellation(token.clone());
        let running = admit(with_token()).ok();
        assert!(!searched(), "running work is not in the queue");
        let plain = admit(JobOptions::new()).ok();
        assert!(!searched());
        let revocable = admit(with_token()).ok();
        assert!(searched());
        drop(revocable);
        assert!(!searched(), "it left");
        drop((plain, running));
    }

    // QA-006: dropping stale jobs asks first and walks the queue only if one can
    // be there. A cancelled job that is left out of that record stays
    #[test]
    fn a_queue_with_nothing_revocable_is_not_walked() {
        let settings = QueueOptions::new(1).settings("owner".into(), None);
        let gate = Gate::Slots {
            limit: 1,
            effective: 1,
        };
        let clock = Arc::new(ManualClock::new());
        let engine = Engine::new(settings, gate, clock, Hub::new(None), None, None);
        let admit = |options| Arc::clone(&engine).admit(request(options));
        let _running = admit(JobOptions::new()).ok();
        let token = CancellationToken::new();
        let _queued = admit(JobOptions::new().cancellation(token.clone())).ok();
        token.cancel();
        let mut effects = Effects::default();
        let mut state = engine.lock();
        let seq = state.queue.head().expect("one job is queued");
        state.revocable.remove(&seq);
        assert!(!engine.drop_stale(&mut state, &mut effects));
        assert_eq!(state.queue.len(), 1);
        state.revocable.insert(seq);
        assert!(engine.drop_stale(&mut state, &mut effects));
        assert_eq!(state.queue.len(), 0);
    }
}
