//! Every outcome a caller can receive other than its value.

use std::{convert::Infallible, error::Error as StdError, fmt, sync::Arc};

/// Where a job was when it was cancelled.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CancelStage {
    /// Waiting for room in a full queue. The work never started.
    PreAdmission,
    /// In the queue. The work never started.
    Queued,
    /// Running. The work future was dropped and is never polled again.
    ///
    /// From [`Retry`](crate::Retry) it is about the whole operation: some attempt
    /// may have run, also when the cancellation came during a wait or while a
    /// later attempt was queued.
    Executing,
}

/// Which stage timeout expired.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TimeoutStage {
    /// Waiting for room in a full queue.
    PreAdmission,
    /// In the queue, including a start deadline that passed before launch.
    QueueWait,
    /// Running. The work future was dropped; effects it already caused remain.
    Execution,
}

/// Why a job has no value.
///
/// `E` is your own error type. It arrives unchanged in [`Error::Task`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Error<E> {
    /// The queue is full and the overflow policy rejects.
    QueueFull,
    /// The queue and its bounded waiting room are both full.
    WaitingRoomFull,
    /// The start deadline cannot be met, so the job was refused at submission.
    DeadlineUnreachable,
    /// A stage timeout expired.
    TimedOut {
        /// The stage that expired.
        stage: TimeoutStage,
    },
    /// The caller or a shutdown cancelled the job.
    Cancelled {
        /// Where the job was.
        stage: CancelStage,
    },
    /// A job with the same deduplication key is already queued.
    AlreadyQueued {
        /// The duplicate key.
        key: String,
    },
    /// The [`JobOptions`](crate::JobOptions) are invalid or unsupported here.
    InvalidJobOptions {
        /// What is wrong, and with which option.
        reason: String,
    },
    /// A batch function returned results that do not match its inputs.
    ContractViolation {
        /// What did not match.
        reason: String,
    },
    /// The utility is shutting down or closed.
    Closed,
    /// The group configuration refuses this key.
    UnmatchedGroup {
        /// The refused key.
        group: String,
    },
    /// Every group slot is taken by a group that is still in use.
    GroupCapacityReached {
        /// The configured maximum.
        max_active_groups: usize,
    },
    /// The configuration returned for this group is invalid.
    InvalidGroupConfiguration {
        /// The group's key.
        group: String,
        /// What is wrong.
        reason: String,
    },
    /// The whole batch failed. Every caller in it receives the same error.
    BatchFailed {
        /// The batch, as named in events.
        batch_id: String,
        /// The batch function's error.
        error: Arc<E>,
    },
    /// Retrying ended after these failures: no attempt was left,
    /// [`Retry`](crate::Retry) declined to repeat the last one, or a refusal or a
    /// deadline ended it after an attempt may have run.
    RetryExhausted {
        /// One error per attempt, oldest first. A deadline that ended retrying
        /// between two attempts is one more at the end.
        errors: Vec<Error<E>>,
    },
    /// Your work returned an error.
    Task(E),
}

/// An outcome the library produced itself, before it knows the caller's `E`.
pub(crate) type Refusal = Error<Infallible>;

impl<E> Error<E> {
    /// `true` when the job was refused at admission: it never entered the queue
    /// and its work never started.
    ///
    /// A job that timed out or was cancelled while waiting also never started,
    /// but it is not a rejection.
    ///
    /// This is about one job. The result of a retried operation is a rejection
    /// only if no attempt started: once one may have run,
    /// [`Retry`](crate::Retry) returns [`RetryExhausted`](Self::RetryExhausted)
    /// or [`Cancelled`](Self::Cancelled) instead, and neither is one.
    #[must_use]
    pub fn is_rejection(&self) -> bool {
        match self {
            Self::QueueFull
            | Self::WaitingRoomFull
            | Self::DeadlineUnreachable
            | Self::AlreadyQueued { .. }
            | Self::InvalidJobOptions { .. }
            | Self::Closed
            | Self::UnmatchedGroup { .. }
            | Self::GroupCapacityReached { .. }
            | Self::InvalidGroupConfiguration { .. } => true,
            Self::TimedOut { .. }
            | Self::Cancelled { .. }
            | Self::ContractViolation { .. }
            | Self::BatchFailed { .. }
            | Self::RetryExhausted { .. }
            | Self::Task(_) => false,
        }
    }

    /// Converts the task error, sharing what is already shared.
    pub(crate) fn map_task<F>(self, map: &mut impl FnMut(TaskError<E>) -> Error<F>) -> Error<F> {
        match self {
            Self::QueueFull => Error::QueueFull,
            Self::WaitingRoomFull => Error::WaitingRoomFull,
            Self::DeadlineUnreachable => Error::DeadlineUnreachable,
            Self::TimedOut { stage } => Error::TimedOut { stage },
            Self::Cancelled { stage } => Error::Cancelled { stage },
            Self::AlreadyQueued { key } => Error::AlreadyQueued { key },
            Self::InvalidJobOptions { reason } => Error::InvalidJobOptions { reason },
            Self::ContractViolation { reason } => Error::ContractViolation { reason },
            Self::Closed => Error::Closed,
            Self::UnmatchedGroup { group } => Error::UnmatchedGroup { group },
            Self::GroupCapacityReached { max_active_groups } => {
                Error::GroupCapacityReached { max_active_groups }
            }
            Self::InvalidGroupConfiguration { group, reason } => {
                Error::InvalidGroupConfiguration { group, reason }
            }
            Self::BatchFailed { batch_id, error } => map(TaskError::Batch { batch_id, error }),
            Self::RetryExhausted { errors } => Error::RetryExhausted {
                errors: errors.into_iter().map(|e| e.map_task(map)).collect(),
            },
            Self::Task(error) => map(TaskError::Own(error)),
        }
    }
}

/// The two places an `E` can sit inside an [`Error`].
pub(crate) enum TaskError<E> {
    Own(E),
    Batch { batch_id: String, error: Arc<E> },
}

impl Refusal {
    /// A refusal holds no task error, so it fits any `E`.
    pub(crate) fn widen<E>(self) -> Error<E> {
        self.map_task(&mut |error| match error {
            TaskError::Own(never) => match never {},
            TaskError::Batch { error, .. } => match *error {},
        })
    }
}

impl<E> Error<Error<E>> {
    /// Removes one level after nesting two controllers.
    ///
    /// The inner error wins. A batch error shared by several callers cannot be
    /// moved out of its `Arc`; it becomes a [`Error::ContractViolation`] only if
    /// it is still shared, which nesting two controllers never produces.
    #[must_use]
    pub fn flatten(self) -> Error<E> {
        self.map_task(&mut |error| match error {
            TaskError::Own(inner) => inner,
            TaskError::Batch { batch_id, error } => match Arc::try_unwrap(error) {
                Ok(inner) => inner,
                Err(_) => Error::ContractViolation {
                    reason: format!(
                        "the error of batch {batch_id} is shared and cannot be flattened"
                    ),
                },
            },
        })
    }
}

impl<E: fmt::Display> fmt::Display for Error<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::QueueFull => f.write_str("the queue is full"),
            Self::WaitingRoomFull => f.write_str("the queue and its waiting room are full"),
            Self::DeadlineUnreachable => f.write_str("the start deadline cannot be met"),
            Self::TimedOut { stage } => f.write_str(match stage {
                TimeoutStage::PreAdmission => "timed out waiting for room in the queue",
                TimeoutStage::QueueWait => "timed out in the queue",
                TimeoutStage::Execution => "timed out while running; its effects are unknown",
            }),
            Self::Cancelled { stage } => f.write_str(match stage {
                CancelStage::PreAdmission => "cancelled while waiting for room in the queue",
                CancelStage::Queued => "cancelled in the queue",
                CancelStage::Executing => "cancelled while running",
            }),
            Self::AlreadyQueued { key } => write!(f, "a job with key {key:?} is already queued"),
            Self::InvalidJobOptions { reason } => write!(f, "invalid job options: {reason}"),
            Self::ContractViolation { reason } => {
                write!(f, "the batch function broke its contract: {reason}")
            }
            Self::Closed => f.write_str("closed: no new work is accepted"),
            Self::UnmatchedGroup { group } => write!(f, "group {group:?} is not accepted"),
            Self::GroupCapacityReached { max_active_groups } => {
                write!(f, "all {max_active_groups} groups are in use")
            }
            Self::InvalidGroupConfiguration { group, reason } => {
                write!(f, "invalid configuration for group {group:?}: {reason}")
            }
            Self::BatchFailed { batch_id, error } => write!(f, "batch {batch_id} failed: {error}"),
            Self::RetryExhausted { errors } => {
                write!(f, "all {} attempts failed", errors.len())?;
                match errors.last() {
                    Some(last) => write!(f, "; the last: {last}"),
                    None => Ok(()),
                }
            }
            Self::Task(error) => write!(f, "the task failed: {error}"),
        }
    }
}

impl<E: StdError + 'static> StdError for Error<E> {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            Self::Task(error) => Some(error),
            Self::BatchFailed { error, .. } => Some(error.as_ref()),
            Self::RetryExhausted { errors } => {
                errors.last().map(|last| last as &(dyn StdError + 'static))
            }
            _ => None,
        }
    }
}

/// A builder was given a value it cannot use.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum ConfigError {
    /// The named option has an invalid value, or conflicts with another option.
    Invalid {
        /// The builder option.
        option: &'static str,
        /// What is wrong and what is accepted.
        reason: String,
    },
}

impl ConfigError {
    pub(crate) fn invalid(option: &'static str, reason: impl Into<String>) -> Self {
        Self::Invalid {
            option,
            reason: reason.into(),
        }
    }
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Invalid { option, reason } => write!(f, "invalid `{option}`: {reason}"),
        }
    }
}

impl StdError for ConfigError {}
