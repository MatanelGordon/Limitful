//! What a job's future and the engine share.

use std::{
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    task::{Context, Poll, Waker},
};

use tokio::time::Instant;

use crate::{CancelStage, JobId, error::Refusal, events::Start};

/// One submitted job, seen from its future.
///
/// The phase changes only while the engine's lock is held, so races between a
/// timeout, a cancellation and a start have one winner. The small lock here lets
/// running work be polled without touching the engine.
pub(crate) struct Ticket {
    pub(crate) seq: u64,
    pub(crate) job_id: JobId,
    pub(crate) task_name: Option<Arc<str>>,
    cell: Mutex<Cell>,
}

struct Cell {
    phase: Phase,
    started: Option<Instant>,
    /// The listeners have still to be told of the start: until then the work of
    /// a job that had to wait is not polled.
    untold: bool,
    /// When the job's current stage runs out of time. The job's future waits
    /// for that moment itself, and then asks the engine.
    due: Option<Instant>,
    waker: Option<Waker>,
    /// Where the job was when the engine took it out, if it never started.
    taken_from: Option<CancelStage>,
}

/// What the job's future should do next.
#[derive(Clone)]
pub(super) enum Phase {
    /// Keep waiting for a start.
    Pending,
    /// Poll the work.
    Running,
    /// Drop the work, tell the engine, and return this.
    Aborted(Refusal),
    /// The engine already removed the job. Return this.
    Ended(Refusal),
}

/// The next step for a job that has something to do.
pub(crate) enum Step {
    Work,
    Abort(Refusal),
    Return(Refusal),
}

/// What a job's future sees when it looks at its ticket.
pub(super) struct Look {
    pub(super) step: Poll<Step>,
    /// When to ask the engine, if nothing happens before.
    pub(super) due: Option<Instant>,
}

impl Ticket {
    pub(super) fn new(seq: u64, job_id: JobId, task_name: Option<Arc<str>>) -> Arc<Self> {
        Arc::new(Self {
            seq,
            job_id,
            task_name,
            cell: Mutex::new(Cell {
                phase: Phase::Pending,
                started: None,
                untold: false,
                due: None,
                waker: None,
                taken_from: None,
            }),
        })
    }

    /// Reads the phase and arranges a wake-up for the next change.
    ///
    /// A waker is the caller's code: it is cloned and dropped with the lock
    /// released, because either may run anything, a call into this engine
    /// included.
    pub(super) fn look(&self, cx: &Context<'_>) -> Look {
        let mut fresh: Option<Waker> = None;
        loop {
            let mut cell = self.lock();
            let step = match &cell.phase {
                Phase::Running if !cell.untold => Poll::Ready(Step::Work),
                Phase::Pending | Phase::Running => Poll::Pending,
                Phase::Aborted(refusal) => Poll::Ready(Step::Abort(refusal.clone())),
                Phase::Ended(refusal) => Poll::Ready(Step::Return(refusal.clone())),
            };
            let look = Look {
                step,
                due: cell.due,
            };
            let over = matches!(cell.phase, Phase::Aborted(_) | Phase::Ended(_));
            let known = |waker: &Waker| waker.will_wake(cx.waker());
            if over || cell.waker.as_ref().is_some_and(known) {
                return look;
            }
            let Some(waker) = fresh.take() else {
                drop(cell);
                // The phase may change meanwhile: look again with the clone in hand.
                fresh = Some(cx.waker().clone());
                continue;
            };
            let replaced = cell.waker.replace(waker);
            drop(cell);
            drop(replaced);
            return look;
        }
    }

    /// When the job started, if it did.
    pub(super) fn started(&self) -> Option<Instant> {
        self.lock().started
    }

    /// Records the start. With `untold`, the work waits for
    /// [`release`](Start::release); without it the job's own submission is still
    /// under way, and nothing waits to be woken.
    pub(super) fn start(&self, now: Instant, untold: bool) {
        let mut cell = self.lock();
        cell.started = Some(now);
        cell.phase = Phase::Running;
        cell.untold = untold;
    }

    /// What the caller gets when it leaves now: the engine's verdict if there is one.
    pub(super) fn refusal(&self) -> Refusal {
        match &self.lock().phase {
            Phase::Aborted(refusal) | Phase::Ended(refusal) => refusal.clone(),
            Phase::Pending | Phase::Running => Refusal::Cancelled {
                stage: crate::CancelStage::Executing,
            },
        }
    }

    /// Notes where a job that never started was when it was taken out.
    pub(super) fn take_from(&self, stage: CancelStage) {
        self.lock().taken_from = Some(stage);
    }

    pub(super) fn taken_from(&self) -> Option<CancelStage> {
        self.lock().taken_from
    }

    /// Moves to `phase` and returns who to wake once the engine is unlocked.
    pub(super) fn set(&self, phase: Phase) -> Option<Waker> {
        let mut cell = self.lock();
        cell.phase = phase;
        cell.waker.take()
    }

    /// Records when the job's current stage runs out of time. Returns who to
    /// wake once the engine is unlocked: the future of running work, if the
    /// moment it waits for comes too late now. A wait that ends too early
    /// corrects itself, and a job that does not run yet waits for none.
    pub(super) fn set_due(&self, due: Option<Instant>) -> Option<Waker> {
        let mut cell = self.lock();
        let before = std::mem::replace(&mut cell.due, due);
        let sooner = due.is_some_and(|due| before.is_none_or(|before| due < before));
        let timing = matches!(cell.phase, Phase::Running) && !cell.untold;
        if sooner && timing {
            cell.waker.take()
        } else {
            None
        }
    }

    fn lock(&self) -> MutexGuard<'_, Cell> {
        self.cell.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Start for Ticket {
    fn release(&self) -> Option<Waker> {
        let mut cell = self.lock();
        cell.untold = false;
        cell.waker.take()
    }
}
