//! Values a caller passes with a job or a controller.

use std::{
    fmt,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

/// What a full queue does with a new job.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Overflow {
    /// Refuse it at once with [`Error::QueueFull`](crate::Error::QueueFull).
    Reject,
    /// Let the caller wait for room, with at most `max_waiting` callers waiting.
    Wait {
        /// How many callers may wait. One more gets
        /// [`Error::WaitingRoomFull`](crate::Error::WaitingRoomFull).
        max_waiting: usize,
    },
    /// Let any number of callers wait. Memory use is then unbounded.
    UnboundedWait,
}

/// How a utility shuts down.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Shutdown {
    /// Refuse new work and finish everything already accepted.
    Drain,
    /// Refuse new work, cancel everything still queued, and stop running work
    /// once the graceful shutdown period ends (at once if none is configured).
    CancelPending,
}

/// Identifies a job in events.
///
/// It is for correlation only: two jobs may carry the same id.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct JobId(Id);

#[derive(Clone, PartialEq, Eq, Hash)]
enum Id {
    Given(Arc<str>),
    Generated(u64),
}

impl JobId {
    /// An id no other generated id in this process has.
    pub(crate) fn generate() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self(Id::Generated(NEXT.fetch_add(1, Ordering::Relaxed)))
    }
}

impl From<String> for JobId {
    fn from(id: String) -> Self {
        Self(Id::Given(id.into()))
    }
}

impl From<&str> for JobId {
    fn from(id: &str) -> Self {
        Self(Id::Given(id.into()))
    }
}

impl fmt::Display for JobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Id::Given(id) => f.write_str(id),
            Id::Generated(n) => write!(f, "job-{n}"),
        }
    }
}

impl fmt::Debug for JobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "JobId({self})")
    }
}

/// The latest acceptable moment for a job to **start**.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StartDeadline(Limit);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Limit {
    Within(Duration),
    At(Instant),
}

impl StartDeadline {
    /// Start within `limit` of each submission. A cloned [`JobOptions`] restarts
    /// it for every job or retry attempt.
    #[must_use]
    pub fn within(limit: Duration) -> Self {
        Self(Limit::Within(limit))
    }

    /// Start no later than `instant`: one budget shared by every job carrying it.
    #[must_use]
    pub fn at(instant: Instant) -> Self {
        Self(Limit::At(instant))
    }

    /// The moment given to [`at`](Self::at), which no attempt may restart.
    pub(crate) fn instant(self) -> Option<Instant> {
        match self.0 {
            Limit::Within(_) => None,
            Limit::At(instant) => Some(instant),
        }
    }

    /// The absolute deadline, or `None` if it is too far away to represent.
    pub(crate) fn resolve(self, now: Instant) -> Option<Instant> {
        match self.0 {
            Limit::Within(limit) => now.checked_add(limit),
            Limit::At(instant) => Some(instant),
        }
    }
}

/// Optional metadata for one job.
///
/// ```
/// use limitful::{JobOptions, StartDeadline};
/// use std::time::Duration;
///
/// let options = JobOptions::new()
///     .id("report-42")
///     .priority(5)
///     .deadline(StartDeadline::within(Duration::from_millis(500)));
/// # let _ = options;
/// ```
#[derive(Debug, Clone, Default)]
pub struct JobOptions {
    pub(crate) id: Option<JobId>,
    pub(crate) priority: Option<i32>,
    pub(crate) cost: Option<u32>,
    pub(crate) deadline: Option<StartDeadline>,
    pub(crate) cancellation: Option<CancellationToken>,
}

impl JobOptions {
    /// No options set.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Names the job in events. Generated when not set.
    #[must_use]
    pub fn id(mut self, id: impl Into<JobId>) -> Self {
        self.id = Some(id.into());
        self
    }

    /// Orders queued work: a higher number starts first, and equal priorities
    /// start in submission order. The default is `0`.
    ///
    /// Lower priorities do not starve: after eight consecutive starts that
    /// overtook the oldest queued job, that job starts next.
    #[must_use]
    pub fn priority(mut self, priority: i32) -> Self {
        self.priority = Some(priority);
        self
    }

    /// Credits the job spends on a
    /// [`ThroughputController`](crate::ThroughputController). Counts as `1` when
    /// not set. A `RateController` refuses any explicit cost.
    #[must_use]
    pub fn cost(mut self, cost: u32) -> Self {
        self.cost = Some(cost);
        self
    }

    /// The latest acceptable start. A job that misses it never runs.
    #[must_use]
    pub fn deadline(mut self, deadline: StartDeadline) -> Self {
        self.deadline = Some(deadline);
        self
    }

    /// Cancels the job when `token` fires: queued work is removed, and running
    /// work is dropped.
    #[must_use]
    pub fn cancellation(mut self, token: CancellationToken) -> Self {
        self.cancellation = Some(token);
        self
    }
}

/// How a [`StartEstimate`] was obtained.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum EstimateBasis {
    /// Follows from the schedule.
    Computed,
    /// Derived from past behavior.
    Statistical,
}

/// When a job submitted now would probably start. It reserves nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct StartEstimate {
    /// How the estimate was obtained.
    pub basis: EstimateBasis,
    starts_in: Duration,
}

impl StartEstimate {
    pub(crate) fn computed(starts_in: Duration) -> Self {
        Self {
            basis: EstimateBasis::Computed,
            starts_in,
        }
    }

    /// The expected wait, measured from the moment of the query.
    #[must_use]
    pub fn starts_in(&self) -> Duration {
        self.starts_in
    }
}
