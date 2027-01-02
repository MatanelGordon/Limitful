//! Closing an engine: what each mode does to queued and to running jobs.

use super::{Effects, Engine, State, ticket::Phase};
use crate::{CancelCause, CancelStage, ControllerState, Error, JobOutcome, Shutdown};

impl Engine {
    pub(super) fn shut_down(&self, state: &mut State, effects: &mut Effects, mode: Shutdown) {
        let target = match (state.phase, mode) {
            (ControllerState::Created | ControllerState::Running, Shutdown::Drain) => {
                ControllerState::Draining
            }
            (
                ControllerState::Created | ControllerState::Running | ControllerState::Draining,
                Shutdown::CancelPending,
            ) => ControllerState::Cancelling,
            _ => return,
        };
        let period = self.settings.graceful_shutdown_period;
        // The period counts from the first call, so escalating does not extend it.
        if state.phase != ControllerState::Draining {
            state.abort_at = period.and_then(|period| state.now.checked_add(period));
        }
        self.enter(state, target);
        effects.closing = true;
        // Callers outside the queue were never admitted: refuse them.
        let outside = std::mem::take(&mut state.waiting);
        for seq in outside.iter() {
            let Some(job) = state.take(seq) else { continue };
            effects
                .wakers
                .extend(job.ticket.set(Phase::Ended(Error::Closed)));
            let (id, name) = (job.ticket.job_id.clone(), job.ticket.task_name.clone());
            self.reject(state, id, name, Error::Closed);
        }
        if target == ControllerState::Cancelling {
            self.cancel_queued(state, effects);
            if period.is_none() {
                self.abort_everything(state, effects);
            }
        }
        self.pump(state, effects);
    }

    /// Shutdown has waited long enough.
    pub(super) fn abort_everything(&self, state: &mut State, effects: &mut Effects) {
        state.abort_at = None;
        self.cancel_queued(state, effects);
        let stage = CancelStage::Executing;
        let outcome = JobOutcome::Cancelled {
            stage,
            cause: CancelCause::Shutdown,
        };
        let running: Vec<u64> = state.jobs.keys().copied().collect();
        for seq in running {
            state.abort(effects, seq, Error::Cancelled { stage }, outcome);
        }
    }

    fn cancel_queued(&self, state: &mut State, effects: &mut Effects) {
        let stage = CancelStage::Queued;
        let outcome = JobOutcome::Cancelled {
            stage,
            cause: CancelCause::Shutdown,
        };
        let queued: Vec<u64> = state.queue.iter().collect();
        for seq in queued {
            self.remove_unstarted(state, effects, seq, Error::Cancelled { stage }, outcome);
        }
    }

    pub(super) fn close_if_done(&self, state: &mut State, effects: &mut Effects) {
        let closing = matches!(
            state.phase,
            ControllerState::Draining | ControllerState::Cancelling
        );
        if closing && state.jobs.is_empty() {
            self.enter(state, ControllerState::Closed);
            state.abort_at = None;
            effects.closed = state.closer.take();
        }
    }
}
