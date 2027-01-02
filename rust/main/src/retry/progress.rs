//! What a retried operation knows after each attempt, and what that makes of a failure.

use tokio::time::Instant;

use crate::{CancelStage, CancellationToken, Error, JobId, TimeoutStage};

/// What stays the same for every attempt of one operation.
pub(super) struct Call<'a> {
    /// The caller's id for the operation, or a generated one. Every event carries it.
    pub(super) id: &'a JobId,
    /// When the first attempt began.
    pub(super) began: Instant,
    pub(super) token: &'a CancellationToken,
    /// The moment given to `StartDeadline::at`, after which no attempt starts.
    pub(super) last_start: Option<Instant>,
}

/// An attempt that ended without a value.
pub(super) struct Failed<E> {
    pub(super) attempt: u32,
    /// The attempt's own deadline.
    pub(super) deadline: Option<Instant>,
    pub(super) error: Error<E>,
}

/// What an operation has gathered so far.
pub(super) struct Progress<E> {
    /// The failures that were repeated, oldest first.
    pub(super) errors: Vec<Error<E>>,
    /// Whether some attempt may have run. From then on no result may say that
    /// nothing started.
    pub(super) ran: bool,
}

impl<E> Default for Progress<E> {
    fn default() -> Self {
        Self {
            errors: Vec::new(),
            ran: false,
        }
    }
}

impl<E> Progress<E> {
    /// The cancellation that ends the operation. `own_stage` is the stage of the
    /// attempt that was cancelled itself, which counts while nothing may have run.
    pub(super) fn cancelled(&self, own_stage: Option<CancelStage>) -> Error<E> {
        let stage = match own_stage {
            _ if self.ran => CancelStage::Executing,
            Some(stage) => stage,
            None => CancelStage::PreAdmission,
        };
        Error::Cancelled { stage }
    }

    /// What the caller receives when `ending` ends the operation and says that its
    /// own job never started: `ending` itself, or, once an attempt may have run,
    /// the error of every attempt with `ending` as what ended them.
    pub(super) fn unstarted(&mut self, ending: Error<E>) -> Error<E> {
        if !self.ran {
            return ending;
        }
        let errors = std::mem::take(&mut self.errors);
        let ended_by = Some(Box::new(ending));
        Error::RetryExhausted { errors, ended_by }
    }

    /// The error of every attempt, as the result of an operation that nothing
    /// else ended.
    pub(super) fn exhausted(&mut self) -> Error<E> {
        let errors = std::mem::take(&mut self.errors);
        let ended_by = None;
        Error::RetryExhausted { errors, ended_by }
    }
}

/// Whether the attempt that ended in `error` may have begun its work.
pub(super) fn may_have_run<E>(error: &Error<E>) -> bool {
    match error {
        Error::QueueFull
        | Error::WaitingRoomFull
        | Error::DeadlineUnreachable
        | Error::AlreadyQueued { .. }
        | Error::InvalidJobOptions { .. }
        | Error::Closed
        | Error::UnmatchedGroup { .. }
        | Error::GroupCapacityReached { .. }
        | Error::InvalidGroupConfiguration { .. }
        | Error::TimedOut {
            stage: TimeoutStage::PreAdmission | TimeoutStage::QueueWait,
        }
        | Error::Cancelled {
            stage: CancelStage::PreAdmission | CancelStage::Queued,
        } => false,
        Error::RetryExhausted { errors, ended_by } => {
            errors.iter().chain(ended_by.as_deref()).any(may_have_run)
        }
        Error::TimedOut {
            stage: TimeoutStage::Execution,
        }
        | Error::Cancelled {
            stage: CancelStage::Executing,
        }
        | Error::ContractViolation { .. }
        | Error::BatchFailed { .. }
        | Error::Task(_) => true,
    }
}

/// Whether a failure always ends the operation, unseen by `classify`.
/// `missed_deadline`: the attempt's own deadline had passed when it failed.
pub(super) fn is_terminal<E>(error: &Error<E>, missed_deadline: bool) -> bool {
    match error {
        Error::Cancelled { .. }
        | Error::Closed
        | Error::DeadlineUnreachable
        | Error::InvalidJobOptions { .. }
        | Error::InvalidGroupConfiguration { .. }
        | Error::ContractViolation { .. } => true,
        // A controller reports a missed deadline like its own queue timeouts.
        Error::TimedOut {
            stage: TimeoutStage::PreAdmission | TimeoutStage::QueueWait,
        } => missed_deadline,
        Error::TimedOut {
            stage: TimeoutStage::Execution,
        }
        | Error::QueueFull
        | Error::WaitingRoomFull
        | Error::AlreadyQueued { .. }
        | Error::UnmatchedGroup { .. }
        | Error::GroupCapacityReached { .. }
        | Error::BatchFailed { .. }
        | Error::Task(_) => false,
        // An inner retry that only ran out of attempts may be opted in. One that
        // a terminal failure ended is as terminal one level up. A waiting-stage
        // timeout is there only as the deadline the inner retry had missed.
        Error::RetryExhausted { ended_by, .. } => ended_by
            .as_deref()
            .is_some_and(|ending| is_terminal(ending, true)),
    }
}
