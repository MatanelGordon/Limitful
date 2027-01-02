//! Every outcome a caller can receive other than its value.

use std::{convert::Infallible, error::Error as StdError, fmt, sync::Arc};

/// Where a job was when it was cancelled.
///
/// Only [`Executing`](Self::Executing) means that the work had started, so only
/// then may it have had an effect.
///
/// ```
/// use limitful::{CancelStage, CancellationToken, Error, JobOptions, RateController};
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), limitful::ConfigError> {
/// let limit = RateController::builder(1).build()?;
/// let token = CancellationToken::new();
/// token.cancel(); // fired before the job is submitted
/// let options = JobOptions::new().cancellation(token);
/// let outcome = limit.run_with(options, async { Ok::<_, std::io::Error>(()) }).await;
/// let stage = CancelStage::PreAdmission;
/// assert!(matches!(outcome, Err(Error::Cancelled { stage: s }) if s == stage));
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CancelStage {
    /// Before the job entered the queue: its token had already fired when it
    /// was submitted, or its caller was waiting for room in a full queue. The
    /// work never started.
    ///
    /// From [`Retry`](crate::Retry) it also stands for a token that fired
    /// before the first attempt or during a wait between attempts, while every
    /// attempt so far had been refused.
    PreAdmission,
    /// In the queue. The work never started.
    Queued,
    /// Running. The work future was dropped and is never polled again. Effects
    /// it already caused remain.
    ///
    /// From [`Retry`](crate::Retry) it is about the whole operation: some attempt
    /// may have run, also when the cancellation came during a wait or while a
    /// later attempt was queued.
    Executing,
}

/// Which stage ran out of time.
///
/// Each stage has its own timeout on a controller's builder. Only
/// [`Execution`](Self::Execution) means that the work had started.
///
/// ```
/// use limitful::{Error, RateController, TimeoutStage};
/// use std::time::Duration;
///
/// # #[tokio::main(flavor = "current_thread", start_paused = true)]
/// # async fn main() -> Result<(), limitful::ConfigError> {
/// let limit = RateController::builder(1)
///     .execution_timeout(Duration::from_secs(5))
///     .build()?;
/// let stuck = limit.run(std::future::pending::<Result<(), std::io::Error>>()).await;
/// let stage = TimeoutStage::Execution;
/// assert!(matches!(stuck, Err(Error::TimedOut { stage: s }) if s == stage));
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TimeoutStage {
    /// The `pre_admission_timeout` passed while the caller waited for room in
    /// a full queue. The job never entered the queue.
    ///
    /// [`Retry`](crate::Retry) returns it too, with no queue and no such
    /// timeout involved: the timer of a wait between two attempts fired after
    /// the caller's deadline, so the next attempt was never made. Its message
    /// still reads "timed out waiting for room in the queue".
    PreAdmission,
    /// The `queue_wait_timeout` passed in the queue, or the job's start
    /// deadline passed before it could start. The work never started.
    QueueWait,
    /// The `execution_timeout` passed while the work ran. The work future was
    /// dropped; effects it already caused remain.
    Execution,
}

/// Why a job has no value.
///
/// `E` is your own error type. It arrives unchanged in [`Error::Task`]. Every
/// other variant is an outcome the library produced.
///
/// The enum is `#[non_exhaustive]`, so a `match` needs a catch-all arm.
/// `Error<E>` implements [`std::error::Error`] when `E` does, so `?` converts
/// it into `Box<dyn Error>`. A boxed error and `anyhow::Error` do not
/// implement that trait, so with one of them as `E`, `?` alone does not
/// compile. Convert with a function of your own that hands your error back:
///
/// ```
/// use limitful::Error;
/// use std::sync::Arc;
///
/// type BoxError = Box<dyn std::error::Error + Send + Sync>;
///
/// fn boxed(error: Error<BoxError>) -> BoxError {
///     match error {
///         Error::Task(e) => e,
///         Error::RetryExhausted { mut errors, .. } => match errors.pop() {
///             Some(last) => boxed(last),
///             None => "no attempt was made".into(),
///         },
///         // The message of a failed batch leaves your error out, so add it.
///         Error::BatchFailed { batch_id, error } => {
///             format!("batch {batch_id} failed: {error}").into()
///         }
///         other => other.to_string().into(),
///     }
/// }
///
/// // After retries, you get the last attempt's error itself.
/// let down: BoxError = std::io::Error::other("card network down").into();
/// let retried = boxed(Error::RetryExhausted {
///     errors: vec![Error::Task(down)],
///     ended_by: None,
/// });
/// assert!(retried.downcast_ref::<std::io::Error>().is_some());
/// assert_eq!(retried.to_string(), "card network down");
///
/// // A batch's error is shared by all its callers, so it comes out as text.
/// let shared = Arc::new(BoxError::from("connection refused"));
/// let batched = boxed(Error::BatchFailed {
///     batch_id: "b1".to_owned(),
///     error: shared,
/// });
/// assert_eq!(batched.to_string(), "batch b1 failed: connection refused");
/// ```
///
/// Use it as `.map_err(boxed)?`. The
/// [controller guide](https://github.com/MatanelGordon/Limitful/blob/master/docs/rust/v1/controller.md#when-your-error-is-boxed-or-anyhowerror)
/// has the same function for `anyhow`.
///
/// A message never repeats what [`source`](std::error::Error::source) returns,
/// so a report of the whole chain, as `anyhow` prints one, names each cause
/// once. [`Error::Task`] shows your error's own message and passes on your
/// error's source. A variant that wraps a cause, such as
/// [`Error::BatchFailed`], says only what it adds and returns the cause from
/// `source`.
///
/// # Examples
///
/// ```
/// use limitful::{Error, RateController, TimeoutStage};
///
/// #[derive(Debug)]
/// struct Declined;
///
/// async fn charge(limit: &RateController) -> &'static str {
///     match limit.run(async { Err::<(), _>(Declined) }).await {
///         Ok(()) => "charged",
///         Err(Error::Task(Declined)) => "card declined",
///         // The work started and its answer never arrived: it may have succeeded.
///         Err(Error::TimedOut { stage: TimeoutStage::Execution }) => "unknown, reconcile",
///         // Refused at admission: the work never started.
///         Err(error) if error.is_rejection() => "busy, try again later",
///         Err(_) => "not charged",
///     }
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), limitful::ConfigError> {
/// let limit = RateController::builder(4).build()?;
/// assert_eq!(charge(&limit).await, "card declined");
/// # Ok(())
/// # }
/// ```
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
    ///
    /// [`Error::flatten`] returns it too, for a shared batch error that it
    /// cannot hand over.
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
    /// [`Retry`](crate::Retry) declined to repeat the last one, or a deadline
    /// or a refusal that is never repeated ended it after an attempt may have
    /// run.
    ///
    /// Its message counts the attempts and says what ended them early, and its
    /// [`source`](std::error::Error::source) is the error of the last attempt.
    ///
    /// ```
    /// use limitful::Error;
    ///
    /// // One attempt failed, and the next wait would have ended after the deadline.
    /// let late = Error::RetryExhausted {
    ///     errors: vec![Error::Task("gateway unavailable")],
    ///     ended_by: Some(Box::new(Error::DeadlineUnreachable)),
    /// };
    /// assert_eq!(
    ///     late.to_string(),
    ///     "gave up after 1 attempt: the start deadline cannot be met"
    /// );
    /// ```
    RetryExhausted {
        /// One error per attempt, oldest first, so its length is the number of
        /// attempts that were made. An attempt that `ended_by` refused is not
        /// among them: it never started.
        errors: Vec<Error<E>>,
        /// What ended retrying early, between two attempts or by refusing the
        /// next one: the caller's deadline, a closed controller, or another
        /// refusal that is never repeated. `None` when no attempt was left or
        /// the last failure was declined.
        ended_by: Option<Box<Error<E>>>,
    },
    /// Your work returned an error. Its message and its source are those of
    /// your error.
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
    /// or [`Cancelled`](Self::Cancelled) instead, and neither is one. After
    /// [`flatten`](Error::flatten) it is about the inner job only.
    ///
    /// # Examples
    ///
    /// ```
    /// use limitful::{Error, TimeoutStage};
    ///
    /// assert!(Error::<std::io::Error>::QueueFull.is_rejection());
    /// assert!(Error::<std::io::Error>::Closed.is_rejection());
    /// let timed_out = Error::<std::io::Error>::TimedOut { stage: TimeoutStage::QueueWait };
    /// assert!(!timed_out.is_rejection());
    /// ```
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

    /// The same error again, unless it holds a task error by value: `E` need
    /// not be `Clone`.
    fn duplicate(&self) -> Option<Self> {
        Some(match self {
            Self::QueueFull => Self::QueueFull,
            Self::WaitingRoomFull => Self::WaitingRoomFull,
            Self::DeadlineUnreachable => Self::DeadlineUnreachable,
            Self::TimedOut { stage } => Self::TimedOut { stage: *stage },
            Self::Cancelled { stage } => Self::Cancelled { stage: *stage },
            Self::AlreadyQueued { key } => Self::AlreadyQueued { key: key.clone() },
            Self::InvalidJobOptions { reason } => Self::InvalidJobOptions {
                reason: reason.clone(),
            },
            Self::ContractViolation { reason } => Self::ContractViolation {
                reason: reason.clone(),
            },
            Self::Closed => Self::Closed,
            Self::UnmatchedGroup { group } => Self::UnmatchedGroup {
                group: group.clone(),
            },
            Self::GroupCapacityReached { max_active_groups } => Self::GroupCapacityReached {
                max_active_groups: *max_active_groups,
            },
            Self::InvalidGroupConfiguration { group, reason } => Self::InvalidGroupConfiguration {
                group: group.clone(),
                reason: reason.clone(),
            },
            Self::BatchFailed { batch_id, error } => Self::BatchFailed {
                batch_id: batch_id.clone(),
                error: Arc::clone(error),
            },
            Self::RetryExhausted { errors, ended_by } => Self::RetryExhausted {
                errors: errors.iter().map(Self::duplicate).collect::<Option<_>>()?,
                ended_by: match ended_by {
                    Some(ending) => Some(Box::new(ending.duplicate()?)),
                    None => None,
                },
            },
            Self::Task(_) => return None,
        })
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
            Self::RetryExhausted { errors, ended_by } => Error::RetryExhausted {
                errors: errors.into_iter().map(|e| e.map_task(map)).collect(),
                ended_by: ended_by.map(|ending| Box::new(ending.map_task(map))),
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
    /// The inner error wins. That also holds for a whole-batch failure whose
    /// own error is an `Error`, as when a batch function calls a controller:
    /// every caller of the batch holds the same `Arc`, and each of them gets
    /// the same cause out of it. A refusal, a timeout or a cancellation comes
    /// out as itself, and an inner [`Error::BatchFailed`] keeps its batch and
    /// its shared error.
    ///
    /// One cause cannot be handed to every caller: your own `E` held by value
    /// (an inner [`Error::Task`], or the attempts of an inner
    /// [`Error::RetryExhausted`]), because `E` need not be `Clone`. The last
    /// caller to hold the batch error gets it. A caller that flattens while
    /// others still hold it gets an [`Error::ContractViolation`] that names the
    /// batch; match the [`Error::BatchFailed`] before flattening to read the
    /// cause through its `Arc`.
    ///
    /// # Examples
    ///
    /// ```
    /// use limitful::{Error, RateController};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), limitful::ConfigError> {
    /// let per_host = RateController::builder(2).build()?;
    /// let overall = RateController::builder(16).build()?;
    /// // The outer controller admits first. Each layer adds one `Error` level.
    /// let nested: Result<u8, Error<Error<&str>>> =
    ///     overall.run(per_host.run(async { Err("refused") })).await;
    /// let flat: Result<u8, Error<&str>> = nested.map_err(Error::flatten);
    /// assert_eq!(flat, Err(Error::Task("refused")));
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # What a flattened refusal says
    ///
    /// The flattened error speaks for the inner job. A refusal of the inner
    /// controller stays a refusal, and [`is_rejection`](Error::is_rejection)
    /// is `true` for it, although the outer job had started by then. Flatten
    /// only where the outer job does nothing but call the inner controller, as
    /// above. If it does work of its own first, match the nested error before
    /// you flatten it.
    #[must_use]
    pub fn flatten(self) -> Error<E> {
        self.map_task(&mut |error| match error {
            TaskError::Own(inner) => inner,
            TaskError::Batch { batch_id, error } => match Arc::try_unwrap(error) {
                Ok(inner) => inner,
                Err(shared) => shared.duplicate().unwrap_or_else(|| Error::ContractViolation {
                    reason: format!(
                        "the error of batch {batch_id} holds a task error that other callers still share, so it cannot be flattened"
                    ),
                }),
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
                CancelStage::PreAdmission => "cancelled before entering the queue",
                CancelStage::Queued => "cancelled in the queue",
                CancelStage::Executing => "cancelled while running",
            }),
            Self::AlreadyQueued { key } => write!(f, "a job with key {key:?} is already queued"),
            Self::InvalidJobOptions { reason } => write!(f, "invalid job options: {reason}"),
            // `flatten` makes one too, so the prefix must not name a culprit.
            Self::ContractViolation { reason } => write!(f, "contract violation: {reason}"),
            Self::Closed => f.write_str("closed: no new work is accepted"),
            Self::UnmatchedGroup { group } => write!(f, "group {group:?} is not accepted"),
            Self::GroupCapacityReached { max_active_groups } => {
                write!(f, "all {max_active_groups} groups are in use")
            }
            Self::InvalidGroupConfiguration { group, reason } => {
                write!(f, "invalid configuration for group {group:?}: {reason}")
            }
            // A cause that `source` returns is not repeated here.
            Self::BatchFailed { batch_id, .. } => write!(f, "batch {batch_id} failed"),
            // It counts attempts only, and does not repeat the last attempt's
            // error, which `source` returns.
            Self::RetryExhausted { errors, ended_by } => {
                let attempts = errors.len();
                let plural = if attempts == 1 { "" } else { "s" };
                match ended_by {
                    Some(ending) => {
                        write!(f, "gave up after {attempts} attempt{plural}: {ending}")
                    }
                    None => write!(f, "failed after {attempts} attempt{plural}"),
                }
            }
            Self::Task(error) => fmt::Display::fmt(error, f),
        }
    }
}

impl<E: StdError + 'static> StdError for Error<E> {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        match self {
            // The message is the task error's own, so its source follows it.
            Self::Task(error) => error.source(),
            Self::BatchFailed { error, .. } => Some(error.as_ref()),
            // The last attempt's error is the cause, also when `ended_by`
            // says what came after it.
            Self::RetryExhausted { errors, .. } => {
                errors.last().map(|last| last as &(dyn StdError + 'static))
            }
            _ => None,
        }
    }
}

/// A builder was given a value it cannot use.
///
/// `build` returns it before anything runs, and its message names the option
/// and says what is accepted.
///
/// ```
/// use limitful::{ConfigError, RateController};
///
/// let error = RateController::builder(0).build().unwrap_err();
/// assert!(matches!(error, ConfigError::Invalid { option: "concurrency", .. }));
/// assert_eq!(error.to_string(), "invalid `concurrency`: must be at least 1");
/// ```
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
