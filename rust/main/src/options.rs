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
///
/// Rejecting is the default, because it keeps memory bounded and tells the
/// caller at once.
///
/// ```
/// use limitful::{Overflow, RateController};
/// use std::time::Duration;
///
/// // Up to 100 jobs queue, and up to 20 more callers wait for room, for 2 s at most.
/// let limit = RateController::builder(8)
///     .max_queued(100)
///     .overflow(Overflow::Wait { max_waiting: 20 })
///     .pre_admission_timeout(Duration::from_secs(2))
///     .build()?;
/// # let _ = limit;
/// # Ok::<(), limitful::ConfigError>(())
/// ```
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
///
/// Either mode refuses new work with [`Error::Closed`](crate::Error::Closed)
/// from the first `close` on. A later `CancelPending` escalates a drain; no
/// other repeat changes anything.
///
/// ```
/// use limitful::{ControllerState, RateController, Shutdown};
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), limitful::ConfigError> {
/// let limit = RateController::builder(8).build()?;
/// limit.close(Shutdown::Drain); // returns at once
/// limit.closed().await; // waits for the work that was accepted
/// assert_eq!(limit.snapshot().state, ControllerState::Closed);
/// # Ok(())
/// # }
/// ```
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
/// It is for correlation only: two jobs may carry the same id. Make one from a
/// string with [`JobOptions::id`]. A job without one gets a generated id of
/// the form `job-N`, which no other generated id in the process has.
///
/// Ids are equal exactly when their text is, so a generated id that went
/// through a log line or a message compares equal to itself again.
///
/// ```
/// use limitful::JobId;
///
/// let id = JobId::from("report-42");
/// assert_eq!(id.to_string(), "report-42");
/// assert_eq!(id, JobId::from(String::from("report-42")));
/// ```
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct JobId(Id);

/// Every text has one form here, so the derived equality is equality of text.
#[derive(Clone, PartialEq, Eq, Hash)]
enum Id {
    /// Any text that is not the text of a generated id.
    Given(Arc<str>),
    /// Shown as `job-N`.
    Generated(u64),
}

impl Id {
    /// `job-N` as the number it was generated from, any other text as it is.
    fn of(text: &str) -> Option<Self> {
        let digits = text.strip_prefix("job-")?;
        let n: u64 = digits.parse().ok()?;
        // `parse` also takes `+7` and `007`, which are other texts.
        (n.to_string() == digits).then_some(Self::Generated(n))
    }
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
        Self(Id::of(&id).unwrap_or_else(|| Id::Given(id.into())))
    }
}

impl From<&str> for JobId {
    fn from(id: &str) -> Self {
        Self(Id::of(id).unwrap_or_else(|| Id::Given(id.into())))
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
///
/// It bounds the wait, not the work: a job that started in time may run for
/// as long as it needs. A job is refused at submission with
/// [`Error::DeadlineUnreachable`](crate::Error::DeadlineUnreachable) when the
/// controller can prove that it would start too late. A queued job whose
/// deadline passes is removed, never runs, and resolves to
/// [`Error::TimedOut`](crate::Error::TimedOut).
///
/// ```
/// use limitful::{Error, JobOptions, RateController, StartDeadline};
/// use std::time::Duration;
///
/// # #[tokio::main(flavor = "current_thread", start_paused = true)]
/// # async fn main() -> Result<(), limitful::ConfigError> {
/// let limit = RateController::builder(1).build()?;
/// let _busy = limit.spawn(std::future::pending::<Result<(), std::io::Error>>());
///
/// // The one slot never frees, so this job cannot start within 300 ms.
/// let deadline = StartDeadline::within(Duration::from_millis(300));
/// let late = limit
///     .run_with(JobOptions::new().deadline(deadline), async { Ok::<_, std::io::Error>(()) })
///     .await;
/// assert!(matches!(late, Err(Error::TimedOut { .. })));
/// # Ok(())
/// # }
/// ```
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
    ///
    /// ```
    /// use limitful::{JobOptions, StartDeadline};
    /// use std::time::Duration;
    ///
    /// // Every job submitted with these options gets its own 200 ms.
    /// let deadline = StartDeadline::within(Duration::from_millis(200));
    /// let options = JobOptions::new().deadline(deadline);
    /// # let _ = options;
    /// ```
    #[must_use]
    pub fn within(limit: Duration) -> Self {
        Self(Limit::Within(limit))
    }

    /// Start no later than `instant`: one budget shared by every job carrying it.
    ///
    /// The instant is tokio's, so it follows paused time in tests.
    ///
    /// ```
    /// use limitful::{JobOptions, StartDeadline};
    /// use std::time::Duration;
    /// use tokio::time::Instant;
    ///
    /// // One budget for a whole request: each of its jobs must start by then.
    /// let start_by = StartDeadline::at(Instant::now() + Duration::from_secs(2));
    /// let lookup = JobOptions::new().deadline(start_by);
    /// let render = JobOptions::new().deadline(start_by);
    /// # let _ = (lookup, render);
    /// ```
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
/// Pass it to `run_with`, `spawn_with` or `call_with`. Every option is
/// optional, and an option a utility cannot honor is refused with
/// [`Error::InvalidJobOptions`](crate::Error::InvalidJobOptions) when the job
/// is submitted; it is never ignored.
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
    ///
    /// A cost of zero, and a cost above what the controller ever has available
    /// at once, are refused with
    /// [`Error::InvalidJobOptions`](crate::Error::InvalidJobOptions) when the
    /// job is submitted.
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
    /// work is dropped. The job then resolves to
    /// [`Error::Cancelled`](crate::Error::Cancelled) with the stage it was in.
    ///
    /// ```
    /// use limitful::{CancellationToken, JobOptions};
    ///
    /// let shutdown = CancellationToken::new();
    /// // One child token per job: cancelling `shutdown` cancels them all.
    /// let options = JobOptions::new().cancellation(shutdown.child_token());
    /// # let _ = options;
    /// ```
    #[must_use]
    pub fn cancellation(mut self, token: CancellationToken) -> Self {
        self.cancellation = Some(token);
        self
    }
}

/// How a [`StartEstimate`] was obtained.
///
/// Act on a `Computed` estimate, and treat a `Statistical` one as a hint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum EstimateBasis {
    /// Follows from the schedule.
    Computed,
    /// Derived from past behavior.
    Statistical,
}

/// When a job submitted now would probably start. It reserves nothing.
///
/// A controller's `estimated_start_at` returns it, or `None` when no honest
/// estimate exists.
///
/// ```
/// use limitful::{EstimateBasis, JobOptions, ThroughputController, ThroughputStrategy};
/// use std::time::Duration;
///
/// # #[tokio::main(flavor = "current_thread", start_paused = true)]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let strategy = ThroughputStrategy::FixedWindow;
/// let pace = ThroughputController::builder(1, Duration::from_secs(10), strategy).build()?;
/// pace.run(async { Ok::<_, std::io::Error>(()) }).await?; // spends this window's credit
///
/// let estimate = pace.estimated_start_at(&JobOptions::new()).expect("the schedule is known");
/// assert_eq!(estimate.basis, EstimateBasis::Computed);
/// assert_eq!(estimate.starts_in(), Duration::from_secs(10));
/// # Ok(())
/// # }
/// ```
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
