//! What a job's future and the engine share.

use std::{
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    task::{Context, Poll, Waker},
};

use tokio::time::Instant;

use crate::{JobId, error::Refusal};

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
    waker: Option<Waker>,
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

impl Ticket {
    pub(super) fn new(seq: u64, job_id: JobId, task_name: Option<Arc<str>>) -> Arc<Self> {
        Arc::new(Self {
            seq,
            job_id,
            task_name,
            cell: Mutex::new(Cell {
                phase: Phase::Pending,
                started: None,
                waker: None,
            }),
        })
    }

    /// Reads the phase and arranges a wake-up for the next change.
    pub(crate) fn poll_step(&self, cx: &Context<'_>) -> Poll<Step> {
        let mut cell = self.lock();
        let step = match &cell.phase {
            Phase::Pending => Poll::Pending,
            Phase::Running => Poll::Ready(Step::Work),
            Phase::Aborted(refusal) => return Poll::Ready(Step::Abort(refusal.clone())),
            Phase::Ended(refusal) => return Poll::Ready(Step::Return(refusal.clone())),
        };
        match &mut cell.waker {
            Some(waker) => waker.clone_from(cx.waker()),
            empty => *empty = Some(cx.waker().clone()),
        }
        step
    }

    /// When the job started, if it did.
    pub(super) fn started(&self) -> Option<Instant> {
        self.lock().started
    }

    /// Records the start and returns who to wake once the engine is unlocked.
    pub(super) fn start(&self, now: Instant) -> Option<Waker> {
        self.lock().started = Some(now);
        self.set(Phase::Running)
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

    /// Moves to `phase` and returns who to wake once the engine is unlocked.
    pub(super) fn set(&self, phase: Phase) -> Option<Waker> {
        let mut cell = self.lock();
        cell.phase = phase;
        cell.waker.take()
    }

    fn lock(&self) -> MutexGuard<'_, Cell> {
        self.cell.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
