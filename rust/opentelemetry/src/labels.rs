//! Attribute values for outcomes and rejection reasons: a small, fixed set.

use limitful::{CancelStage, JobOutcome, RejectReason, TimeoutStage};

/// The value for anything newer than this crate.
const OTHER: &str = "other";

pub(crate) fn outcome(outcome: JobOutcome) -> &'static str {
    match outcome {
        JobOutcome::Succeeded => "succeeded",
        JobOutcome::Failed => "failed",
        JobOutcome::Panicked => "panicked",
        JobOutcome::Cancelled { .. } => "cancelled",
        JobOutcome::TimedOut { .. } => "timed_out",
        _ => OTHER,
    }
}

/// Whether the work began, so that its duration is a running time.
pub(crate) fn started(outcome: JobOutcome) -> bool {
    match outcome {
        JobOutcome::Succeeded | JobOutcome::Failed | JobOutcome::Panicked => true,
        JobOutcome::Cancelled { stage, .. } => stage == CancelStage::Executing,
        JobOutcome::TimedOut { stage } => stage == TimeoutStage::Execution,
        // An outcome newer than this crate: nothing says that the work ran.
        _ => false,
    }
}

pub(crate) fn reason(reason: RejectReason) -> &'static str {
    match reason {
        RejectReason::QueueFull => "queue_full",
        RejectReason::WaitingRoomFull => "waiting_room_full",
        RejectReason::DeadlineUnreachable => "deadline_unreachable",
        RejectReason::AlreadyQueued => "already_queued",
        RejectReason::InvalidJobOptions => "invalid_job_options",
        RejectReason::Closed => "closed",
        RejectReason::UnmatchedGroup => "unmatched_group",
        RejectReason::GroupCapacityReached => "group_capacity_reached",
        RejectReason::InvalidGroupConfiguration => "invalid_group_configuration",
        _ => OTHER,
    }
}
