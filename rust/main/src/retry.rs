//! Running an operation again when it fails.

use std::{
    fmt,
    future::{Future, poll_fn},
    hash::{BuildHasher, RandomState},
    sync::Arc,
    task::Poll,
    time::Duration,
};

use tokio::time::Instant;

use crate::{
    CancelStage, CancellationToken, Clock, ConfigError, Error, JobOptions, StartDeadline,
    TimeoutStage, TokioClock,
};

/// What a failure means for whoever decides to repeat or slow down.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OutcomeClass {
    /// Not a failure after all. Not repeated.
    Success,
    /// The other side asked for fewer calls. Repeated.
    Throttled,
    /// The other side cannot keep up. Repeated.
    Overloaded,
    /// A failure that may pass by itself. Repeated.
    TransientFailure,
    /// The request is wrong, so repeating it cannot help. Not repeated.
    CallerError,
    /// Says nothing about the other side. Not repeated.
    Ignore,
}

impl OutcomeClass {
    fn repeats(self) -> bool {
        matches!(
            self,
            Self::Throttled | Self::Overloaded | Self::TransientFailure
        )
    }
}

/// What a backoff function sees after a failed attempt.
#[non_exhaustive]
pub struct RetryContext<'a, E> {
    /// The attempt that failed. The first one is `1`.
    pub attempt: u32,
    /// Why it failed.
    pub error: &'a Error<E>,
    /// Time since the first attempt began.
    pub elapsed: Duration,
    random: Option<&'a RandomFn>,
}

impl<E> RetryContext<'_, E> {
    /// A random number from `0.0` up to, but not including, `1.0`, for spreading
    /// waits out (jitter). Every call draws a new one.
    ///
    /// It comes from [`Retry::random`] when that is set, so a test can fix it.
    /// It is in that range whatever the source returns.
    ///
    /// ```
    /// use limitful::Retry;
    /// use std::time::Duration;
    ///
    /// // 100 ms, then 200 ms, each shortened by up to half.
    /// let policy = Retry::<std::io::Error>::with_backoff(|context| {
    ///     let full = Duration::from_millis(100) * context.attempt;
    ///     full.mul_f64(1.0 - context.random() / 2.0)
    /// });
    /// # let _ = policy;
    /// ```
    #[must_use]
    pub fn random(&self) -> f64 {
        in_range(self.random.map_or_else(random, |draw| draw()))
    }
}

impl<E: fmt::Debug> fmt::Debug for RetryContext<'_, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RetryContext")
            .field("attempt", &self.attempt)
            .field("error", &self.error)
            .field("elapsed", &self.elapsed)
            .finish_non_exhaustive()
    }
}

/// One execution of the operation.
#[derive(Debug, Clone)]
pub struct Attempt {
    /// The number of this attempt. The first one is `1`.
    pub attempt: u32,
    options: JobOptions,
}

impl Attempt {
    /// The options given to [`Retry::run_with`]. Pass them on to the controller, so
    /// that the token and the deadline reach this attempt.
    #[must_use]
    pub fn job_options(&self) -> JobOptions {
        self.options.clone()
    }
}

/// Something that happened during a retried operation.
#[derive(Debug)]
#[non_exhaustive]
pub enum RetryEvent<'a, E> {
    /// An attempt failed.
    AttemptFailed {
        /// The attempt. The first one is `1`.
        attempt: u32,
        /// How the failure was classified. It is [`OutcomeClass::Ignore`] when
        /// `classify` was not asked, because the failure is terminal or the
        /// operation was cancelled.
        class: OutcomeClass,
        /// The wait before the next attempt, or `None` if none follows.
        next_delay: Option<Duration>,
        /// The failure.
        error: &'a Error<E>,
        /// Time since the first attempt began.
        elapsed: Duration,
    },
    /// An attempt succeeded.
    Succeeded {
        /// How many attempts it took.
        attempts: u32,
        /// Time since the first attempt began.
        elapsed: Duration,
    },
    /// No attempt is left: the attempts or the schedule ran out.
    Exhausted {
        /// How many attempts were made.
        attempts: u32,
        /// Time since the first attempt began.
        elapsed: Duration,
    },
    /// Retrying ended on a failure that is not repeated, on a cancellation, or on
    /// the caller's deadline.
    Stopped {
        /// What ended the operation. The caller receives it as it is, or as the
        /// last of [`Error::RetryExhausted`]: a declined failure after earlier
        /// ones, and a refusal or a deadline once an attempt may have run.
        error: &'a Error<E>,
    },
}

impl<E> Clone for RetryEvent<'_, E> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<E> Copy for RetryEvent<'_, E> {}

type BackoffFn<E> = Arc<dyn Fn(&RetryContext<'_, E>) -> Duration + Send + Sync>;
type Schedule = Box<dyn Iterator<Item = Duration> + Send>;
type ClassifyFn<E> = Arc<dyn Fn(&Error<E>) -> OutcomeClass + Send + Sync>;
type HookFn<E> = Arc<dyn Fn(&RetryEvent<'_, E>) + Send + Sync>;
type RandomFn = dyn Fn() -> f64 + Send + Sync;

enum Backoff<E> {
    Fixed(Duration),
    Computed(BackoffFn<E>),
    Scheduled(Arc<dyn Fn() -> Schedule + Send + Sync>),
}

impl<E> Clone for Backoff<E> {
    fn clone(&self) -> Self {
        match self {
            Self::Fixed(delay) => Self::Fixed(*delay),
            Self::Computed(f) => Self::Computed(Arc::clone(f)),
            Self::Scheduled(f) => Self::Scheduled(Arc::clone(f)),
        }
    }
}

/// A policy for repeating an operation that fails.
///
/// Put it outside the controller, so that every attempt is admitted again and no
/// slot is held during a wait:
///
/// ```
/// use limitful::{Error, RateController, Retry};
///
/// # #[tokio::main(flavor = "current_thread", start_paused = true)]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let limit = RateController::builder(4).build()?;
/// let calls = std::cell::Cell::new(0);
/// let answer = Retry::new() // three attempts, 100 ms apart
///     .run(|| {
///         calls.set(calls.get() + 1);
///         let call = calls.get();
///         limit.run(async move { if call < 3 { Err("busy") } else { Ok(call) } })
///     })
///     .await;
/// assert_eq!(answer, Ok(3));
/// # Ok(())
/// # }
/// ```
///
/// By default only your own failure, [`Error::Task`], is repeated.
/// [`classify`](Self::classify) replaces that rule, and may also repeat a refusal
/// or a timeout of a controller. Some outcomes are terminal: they always end the
/// operation, and `classify` never sees them. These are
/// [`Cancelled`](Error::Cancelled), [`Closed`](Error::Closed),
/// [`DeadlineUnreachable`](Error::DeadlineUnreachable),
/// [`InvalidJobOptions`](Error::InvalidJobOptions),
/// [`InvalidGroupConfiguration`](Error::InvalidGroupConfiguration),
/// [`ContractViolation`](Error::ContractViolation), and an attempt that timed out
/// waiting when the deadline given to [`run_with`](Self::run_with) had passed.
///
/// `Retry` sees only the error an attempt returns. When you nest two controllers
/// inside an attempt, [`flatten`](Error::flatten) their errors there: left
/// nested, the inner controller's `Closed` arrives as your own failure,
/// `Task(Closed)`, and is repeated.
///
/// # What the operation returns
///
/// An attempt *may have run* unless it was refused, timed out waiting or was
/// cancelled before it started.
///
/// - A single failure that is not repeated is returned as it is.
/// - [`Error::RetryExhausted`] holds the error of every attempt, oldest first,
///   when no attempt is left, and when a declined failure follows earlier ones.
/// - A terminal failure is returned as it is while no attempt may have run.
///   After that, one that says "nothing started" (`Closed`, a refusal, a
///   deadline) is the last of `RetryExhausted`, behind the errors of the
///   attempts that ran. So [`Error::is_rejection`] is `true` for the result only
///   if no attempt started.
/// - A cancellation is always a plain [`Error::Cancelled`]. Its stage is
///   [`Executing`](CancelStage::Executing) once an attempt may have run.
///
/// Your `classify`, backoff, random and event functions run on the task that
/// awaits the operation, and a panic in one of them unwinds into it.
pub struct Retry<E> {
    attempts: u32,
    backoff: Backoff<E>,
    classify: Option<ClassifyFn<E>>,
    random: Option<Arc<RandomFn>>,
    clock: Arc<dyn Clock>,
    hook: Option<HookFn<E>>,
}

impl<E> Retry<E> {
    /// Three attempts in total with a fixed wait of 100 ms between them.
    #[must_use]
    pub fn new() -> Self {
        Self::with_delay(Duration::from_millis(100))
    }

    /// Three attempts in total with this wait between them.
    ///
    /// With a wait of zero the next attempt follows at once, after other tasks
    /// had one turn to run.
    #[must_use]
    pub fn with_delay(delay: Duration) -> Self {
        Self::waiting(Backoff::Fixed(delay))
    }

    /// Three attempts in total. `backoff` computes each wait.
    #[must_use]
    pub fn with_backoff(
        backoff: impl Fn(&RetryContext<'_, E>) -> Duration + Send + Sync + 'static,
    ) -> Self {
        Self::waiting(Backoff::Computed(Arc::new(backoff)))
    }

    /// Three attempts in total. `schedule` makes a new iterator for each operation,
    /// which yields its waits, as the builders of the `backon` crate do.
    ///
    /// When the iterator ends before the attempts do, no more are made.
    #[must_use]
    pub fn with_backoff_schedule<S>(schedule: impl Fn() -> S + Send + Sync + 'static) -> Self
    where
        S: Iterator<Item = Duration> + Send + 'static,
    {
        Self::waiting(Backoff::Scheduled(Arc::new(move || Box::new(schedule()))))
    }

    fn waiting(backoff: Backoff<E>) -> Self {
        Self {
            attempts: 3,
            backoff,
            classify: None,
            random: None,
            clock: Arc::new(TokioClock),
            hook: None,
        }
    }

    /// Sets how often the operation runs in total, the first time included.
    ///
    /// # Panics
    ///
    /// If `attempts` is zero. Use [`try_attempts`](Self::try_attempts) for a number
    /// that comes from configuration.
    #[must_use]
    pub fn attempts(mut self, attempts: u32) -> Self {
        assert!(attempts > 0, "`attempts` must be at least 1");
        self.attempts = attempts;
        self
    }

    /// Sets how often the operation runs in total, the first time included.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Invalid`] if `attempts` is zero.
    pub fn try_attempts(mut self, attempts: u32) -> Result<Self, ConfigError> {
        if attempts == 0 {
            return Err(ConfigError::invalid("attempts", "must be at least 1"));
        }
        self.attempts = attempts;
        Ok(self)
    }

    /// Decides which failures to repeat, instead of only [`Error::Task`].
    #[must_use]
    pub fn classify(
        mut self,
        classify: impl Fn(&Error<E>) -> OutcomeClass + Send + Sync + 'static,
    ) -> Self {
        self.classify = Some(Arc::new(classify));
        self
    }

    /// Replaces the source of [`RetryContext::random`]. `random` returns numbers
    /// from `0.0` up to, but not including, `1.0`; a test gives fixed ones to make
    /// jitter exact.
    ///
    /// A number outside that range is moved to its nearest end, and one that is
    /// not finite becomes `0.0`, so a wrong source cannot break a backoff.
    ///
    /// It does not reach a [schedule](Self::with_backoff_schedule), which draws
    /// its own numbers.
    #[must_use]
    pub fn random(mut self, random: impl Fn() -> f64 + Send + Sync + 'static) -> Self {
        self.random = Some(Arc::new(random));
        self
    }

    /// Reads the time and waits on `clock` instead of tokio's.
    #[must_use]
    pub fn clock(mut self, clock: impl Clock) -> Self {
        self.clock = Arc::new(clock);
        self
    }

    /// Calls `hook` for every [`RetryEvent`], before the next attempt.
    #[must_use]
    pub fn on_event(mut self, hook: impl Fn(&RetryEvent<'_, E>) + Send + Sync + 'static) -> Self {
        self.hook = Some(Arc::new(hook));
        self
    }

    /// Runs the operation until it succeeds, fails for good, or no attempt is left.
    ///
    /// `work` makes a new future for every attempt.
    ///
    /// The returned future is `Send` when `work`, its futures and `T` are `Send` and
    /// `E` is `Send + Sync`. It needs `Sync` because the errors kept between
    /// attempts can share the error of a batch ([`Error::BatchFailed`]).
    ///
    /// # Errors
    ///
    /// [`Error::RetryExhausted`] holds the error of every attempt, oldest first,
    /// once no attempt is left, and also when a declined failure follows earlier
    /// ones. A single failure that is not repeated is returned as it is. For
    /// terminal failures see [what the operation returns](Self#what-the-operation-returns).
    ///
    /// # Panics
    ///
    /// If a wait begins outside a tokio runtime with time enabled, because the
    /// default clock waits on tokio's timer. A clock given to
    /// [`clock`](Self::clock) is used instead, and a policy that never waits needs
    /// neither.
    ///
    /// A panic in `work` or in your `classify`, backoff, random or event function
    /// unwinds into the caller.
    ///
    /// # Cancel safety
    ///
    /// Dropping the future drops the attempt or the wait it is in.
    pub async fn run<T, Fut>(&self, mut work: impl FnMut() -> Fut) -> Result<T, Error<E>>
    where
        Fut: Future<Output = Result<T, Error<E>>>,
    {
        self.run_with(JobOptions::new(), |_| work()).await
    }

    /// [`run`](Self::run) with options for the whole operation.
    ///
    /// The cancellation token ends a wait at once, and with
    /// [`Attempt::job_options`] it reaches the running attempt too. Once it has
    /// fired, a failed attempt is not repeated and `classify` is not asked about
    /// it. An attempt that succeeds all the same returns its value.
    ///
    /// A [`StartDeadline::at`] is one budget: no attempt starts after it, and a
    /// wait that would end after it is not begun. A
    /// [`within`](StartDeadline::within) counts for each attempt by itself. The
    /// deadline is about the start: an attempt that began in time and fails later
    /// is a failure like any other. An attempt that timed out waiting, in a queue
    /// or for room in one, at or after its deadline has missed it, and that is
    /// terminal.
    ///
    /// `Retry` reads the deadline on its own [`clock`](Self::clock), for `within`
    /// from the moment it calls `work`, and it cannot see which limit expired. So
    /// the queue timeout of a controller is taken for the missed deadline when it
    /// arrives that late, also from a second controller inside the attempt.
    ///
    /// # Errors
    ///
    /// Like [`run`](Self::run), and:
    ///
    /// - [`Error::Cancelled`] when the token fires or an attempt was cancelled.
    ///   The stage is [`Executing`](CancelStage::Executing) once an attempt may
    ///   have run, whatever the cancelled attempt itself was doing. The errors of
    ///   earlier attempts are then in the events only.
    /// - [`Error::DeadlineUnreachable`] when an `at` deadline has passed before
    ///   the first attempt, so that nothing runs, or when the next wait would end
    ///   after it.
    /// - [`Error::TimedOut`] of an attempt that missed its deadline, and with
    ///   [`PreAdmission`](TimeoutStage::PreAdmission) when a wait ended late,
    ///   after the `at` deadline.
    ///
    /// The last two come alone while no attempt may have run. After that they are
    /// the last of [`Error::RetryExhausted`].
    ///
    /// # Panics
    ///
    /// Like [`run`](Self::run).
    ///
    /// # Cancel safety
    ///
    /// Dropping the future drops the attempt or the wait it is in.
    pub async fn run_with<T, Fut>(
        &self,
        options: JobOptions,
        mut work: impl FnMut(Attempt) -> Fut,
    ) -> Result<T, Error<E>>
    where
        Fut: Future<Output = Result<T, Error<E>>>,
    {
        let token = options.cancellation.clone().unwrap_or_default();
        let call = Call {
            began: self.clock.now(),
            token: &token,
            last_start: options.deadline.and_then(StartDeadline::instant),
        };
        let mut schedule = match &self.backoff {
            Backoff::Scheduled(schedule) => Some(schedule()),
            Backoff::Fixed(_) | Backoff::Computed(_) => None,
        };
        let mut progress = Progress::default();
        let mut attempt = 1_u32;
        loop {
            if token.is_cancelled() {
                return Err(self.stopped(progress.cancelled(None)));
            }
            let now = self.clock.now();
            if call.last_start.is_some_and(|last_start| now > last_start) {
                // A later attempt gets here only when the timer of its wait was late.
                let stage = TimeoutStage::PreAdmission;
                let late = match attempt {
                    1 => Error::DeadlineUnreachable,
                    _ => Error::TimedOut { stage },
                };
                return Err(progress.unstarted(self.stopped(late)));
            }
            // This attempt's own deadline: the budget, or a new `within`.
            let deadline = options.deadline.and_then(|deadline| deadline.resolve(now));
            let options = options.clone();
            let error = match work(Attempt { attempt, options }).await {
                Ok(value) => {
                    let elapsed = self.clock.now().saturating_duration_since(call.began);
                    self.emit(RetryEvent::Succeeded {
                        attempts: attempt,
                        elapsed,
                    });
                    return Ok(value);
                }
                Err(error) => error,
            };
            let failed = Failed {
                attempt,
                deadline,
                error,
            };
            let wait = self.after(&call, &mut progress, schedule.as_mut(), failed)?;
            token.run_until_cancelled(self.sleep(wait)).await;
            attempt = attempt.saturating_add(1);
        }
    }

    /// Decides what follows a failed attempt: the wait before the next one, or the
    /// end of the operation. Announces both.
    fn after(
        &self,
        call: &Call<'_>,
        progress: &mut Progress<E>,
        schedule: Option<&mut Schedule>,
        failed: Failed<E>,
    ) -> Result<Duration, Error<E>> {
        let Failed {
            attempt,
            deadline,
            error,
        } = failed;
        let now = self.clock.now();
        let elapsed = now.saturating_duration_since(call.began);
        progress.ran |= may_have_run(&error);
        let unasked = RetryEvent::AttemptFailed {
            attempt,
            class: OutcomeClass::Ignore,
            next_delay: None,
            error: &error,
            elapsed,
        };
        // Cancellation is terminal: it comes before everything else a failure could mean.
        let own_stage = match error {
            Error::Cancelled { stage } => Some(stage),
            _ => None,
        };
        if own_stage.is_some() || call.token.is_cancelled() {
            self.emit(unasked);
            return Err(self.stopped(progress.cancelled(own_stage)));
        }
        if is_terminal(&error, deadline.is_some_and(|deadline| now >= deadline)) {
            self.emit(unasked);
            self.emit(RetryEvent::Stopped { error: &error });
            // One that says its own job never started must not hide work that ran.
            return Err(if may_have_run(&error) {
                error
            } else {
                progress.unstarted(error)
            });
        }
        let class = self.class_of(&error);
        let wait = if class.repeats() && attempt < self.attempts {
            let context = RetryContext {
                attempt,
                error: &error,
                elapsed,
                random: self.random.as_deref(),
            };
            self.wait_after(&context, schedule)
        } else {
            None
        };
        // The budget refuses a wait that would end after it.
        let too_late = wait.is_some_and(|wait| {
            let next = now.checked_add(wait);
            let late = |last_start| next.is_none_or(|next| next > last_start);
            call.last_start.is_some_and(late)
        });
        self.emit(RetryEvent::AttemptFailed {
            attempt,
            class,
            next_delay: wait.filter(|_| !too_late),
            error: &error,
            elapsed,
        });
        if !class.repeats() {
            self.emit(RetryEvent::Stopped { error: &error });
            if progress.errors.is_empty() {
                return Err(error);
            }
            progress.errors.push(error);
            return Err(progress.exhausted());
        }
        progress.errors.push(error);
        if too_late {
            return Err(progress.unstarted(self.stopped(Error::DeadlineUnreachable)));
        }
        let Some(wait) = wait else {
            self.emit(RetryEvent::Exhausted {
                attempts: attempt,
                elapsed,
            });
            return Err(progress.exhausted());
        };
        Ok(wait)
    }

    /// Announces and returns what ended the operation without an attempt of its own.
    fn stopped(&self, error: Error<E>) -> Error<E> {
        self.emit(RetryEvent::Stopped { error: &error });
        error
    }

    fn class_of(&self, error: &Error<E>) -> OutcomeClass {
        match (&self.classify, error) {
            (Some(classify), error) => classify(error),
            (None, Error::Task(_)) => OutcomeClass::TransientFailure,
            (None, _) => OutcomeClass::Ignore,
        }
    }

    /// The wait the policy asks for, or `None` when its schedule has ended.
    fn wait_after(
        &self,
        context: &RetryContext<'_, E>,
        schedule: Option<&mut Schedule>,
    ) -> Option<Duration> {
        Some(match &self.backoff {
            Backoff::Fixed(delay) => *delay,
            Backoff::Computed(backoff) => backoff(context),
            Backoff::Scheduled(_) => schedule?.next()?,
        })
    }

    async fn sleep(&self, wait: Duration) {
        if wait.is_zero() {
            // Nothing to wait for, but other tasks get their turn between two attempts.
            return give_way().await;
        }
        match self.clock.now().checked_add(wait) {
            Some(until) => self.clock.sleep_until(until).await,
            None => std::future::pending().await,
        }
    }

    fn emit(&self, event: RetryEvent<'_, E>) {
        if let Some(hook) = &self.hook {
            hook(&event);
        }
    }
}

/// What stays the same for every attempt of one operation.
struct Call<'a> {
    /// When the first attempt began.
    began: Instant,
    token: &'a CancellationToken,
    /// The moment given to [`StartDeadline::at`], after which no attempt starts.
    last_start: Option<Instant>,
}

/// An attempt that ended without a value.
struct Failed<E> {
    attempt: u32,
    /// The attempt's own deadline.
    deadline: Option<Instant>,
    error: Error<E>,
}

/// What an operation has gathered so far.
struct Progress<E> {
    /// The failures that were repeated, oldest first.
    errors: Vec<Error<E>>,
    /// Whether some attempt may have run. From then on no result may say that
    /// nothing started.
    ran: bool,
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
    fn cancelled(&self, own_stage: Option<CancelStage>) -> Error<E> {
        let stage = match own_stage {
            _ if self.ran => CancelStage::Executing,
            Some(stage) => stage,
            None => CancelStage::PreAdmission,
        };
        Error::Cancelled { stage }
    }

    /// What the caller receives when `ending` ends the operation and says that its
    /// own job never started: `ending` itself, or, once an attempt may have run,
    /// every error with `ending` last.
    fn unstarted(&mut self, ending: Error<E>) -> Error<E> {
        if !self.ran {
            return ending;
        }
        self.errors.push(ending);
        self.exhausted()
    }

    /// Every error so far, as the result of the operation.
    fn exhausted(&mut self) -> Error<E> {
        let errors = std::mem::take(&mut self.errors);
        Error::RetryExhausted { errors }
    }
}

/// Whether the attempt that ended in `error` may have begun its work.
fn may_have_run<E>(error: &Error<E>) -> bool {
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
        Error::RetryExhausted { errors } => errors.iter().any(may_have_run),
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
fn is_terminal<E>(error: &Error<E>, missed_deadline: bool) -> bool {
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
        | Error::RetryExhausted { .. }
        | Error::Task(_) => false,
    }
}

/// Lets other tasks run once. It needs no runtime of a certain kind.
async fn give_way() {
    let mut gave_way = false;
    poll_fn(|context| {
        if std::mem::replace(&mut gave_way, true) {
            return Poll::Ready(());
        }
        context.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

/// Brings what a random source returned into `0.0..1.0`.
fn in_range(draw: f64) -> f64 {
    /// The largest `f64` below one.
    const BELOW_ONE: f64 = 1.0 - f64::EPSILON / 2.0;
    if draw.is_finite() {
        draw.clamp(0.0, BELOW_ONE)
    } else {
        0.0
    }
}

/// A number from `0.0` up to `1.0`. Good enough to spread retries; not for secrets.
#[allow(clippy::cast_precision_loss)]
fn random() -> f64 {
    const BITS: u32 = 53;
    let bits = RandomState::new().hash_one(0_u8) >> (u64::BITS - BITS);
    bits as f64 / (1_u64 << BITS) as f64
}

impl<E> Default for Retry<E> {
    fn default() -> Self {
        Self::new()
    }
}

impl<E> Clone for Retry<E> {
    fn clone(&self) -> Self {
        Self {
            attempts: self.attempts,
            backoff: self.backoff.clone(),
            classify: self.classify.clone(),
            random: self.random.clone(),
            clock: Arc::clone(&self.clock),
            hook: self.hook.clone(),
        }
    }
}

impl<E> fmt::Debug for Retry<E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let backoff: &dyn fmt::Debug = match &self.backoff {
            Backoff::Fixed(delay) => delay,
            Backoff::Computed(_) => &"computed",
            Backoff::Scheduled(_) => &"scheduled",
        };
        f.debug_struct("Retry")
            .field("attempts", &self.attempts)
            .field("backoff", backoff)
            .finish_non_exhaustive()
    }
}
