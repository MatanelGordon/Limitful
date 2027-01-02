//! Running an operation again when it fails.

use std::{
    fmt,
    future::Future,
    hash::{BuildHasher, RandomState},
    sync::Arc,
    time::Duration,
};

use tokio::time::Instant;

use crate::{CancelStage, Clock, ConfigError, Error, JobOptions, TokioClock};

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

/// Where a repeated attempt goes in a controller's queue.
///
/// It takes effect through [`Attempt::job_options`]. Jobs that wait are never
/// starved: the queue's own rule still holds ([`JobOptions::priority`]).
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum RetryPriority {
    /// Ahead of other queued work.
    Full,
    /// Behind other queued work.
    None,
    /// Ahead with this probability, from `0.0` to `1.0`, and behind otherwise.
    Probabilistic(f64),
}

/// What a backoff function sees after a failed attempt.
#[derive(Debug)]
#[non_exhaustive]
pub struct RetryContext<'a, E> {
    /// The attempt that failed. The first one is `1`.
    pub attempt: u32,
    /// Why it failed.
    pub error: &'a Error<E>,
    /// Time since the first attempt began.
    pub elapsed: Duration,
}

/// One execution of the operation.
#[derive(Debug, Clone)]
pub struct Attempt {
    /// The number of this attempt. The first one is `1`.
    pub attempt: u32,
    options: JobOptions,
}

impl Attempt {
    /// The options given to [`Retry::run_with`], with the priority this attempt has
    /// by [`Retry::retry_priority`]. Pass them on to the controller.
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
        /// How the failure was classified.
        class: OutcomeClass,
        /// The wait before the next attempt, or `None` if there is none.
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
    /// Every attempt that could be made failed.
    Exhausted {
        /// How many attempts were made.
        attempts: u32,
        /// Time since the first attempt began.
        elapsed: Duration,
    },
    /// The last failure is one that is not repeated.
    Stopped {
        /// The failure, which the caller receives.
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
/// [`classify`](Self::classify) replaces that rule. Some outcomes always end the
/// operation, and `classify` never sees them: [`Cancelled`](Error::Cancelled),
/// [`Closed`](Error::Closed), [`DeadlineUnreachable`](Error::DeadlineUnreachable),
/// [`InvalidJobOptions`](Error::InvalidJobOptions),
/// [`InvalidGroupConfiguration`](Error::InvalidGroupConfiguration),
/// [`UnmatchedGroup`](Error::UnmatchedGroup), [`AlreadyQueued`](Error::AlreadyQueued)
/// and [`ContractViolation`](Error::ContractViolation).
///
/// Your `classify`, backoff and event functions run on the task that awaits the
/// operation, and a panic in one of them unwinds into it.
pub struct Retry<E> {
    attempts: u32,
    backoff: Backoff<E>,
    classify: Option<ClassifyFn<E>>,
    priority: Option<RetryPriority>,
    random: Option<Arc<dyn Fn() -> f64 + Send + Sync>>,
    clock: Arc<dyn Clock>,
    hooks: Vec<HookFn<E>>,
}

impl<E> Retry<E> {
    /// Three attempts in total with a fixed wait of 100 ms between them.
    #[must_use]
    pub fn new() -> Self {
        Self::with_delay(Duration::from_millis(100))
    }

    /// Three attempts in total with this wait between them.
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
            priority: None,
            random: None,
            clock: Arc::new(TokioClock),
            hooks: Vec::new(),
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

    /// Gives repeated attempts a place in the queue of their own. When not set, they
    /// queue like the first one.
    #[must_use]
    pub fn retry_priority(mut self, priority: RetryPriority) -> Self {
        self.priority = Some(priority);
        self
    }

    /// Replaces the random numbers, from `0.0` up to `1.0`, behind
    /// [`RetryPriority::Probabilistic`].
    #[must_use]
    pub fn random(mut self, random: impl Fn() -> f64 + Send + Sync + 'static) -> Self {
        self.random = Some(Arc::new(random));
        self
    }

    /// Waits on `clock` instead of tokio's.
    #[must_use]
    pub fn clock(mut self, clock: impl Clock) -> Self {
        self.clock = Arc::new(clock);
        self
    }

    /// Calls `hook` for every [`RetryEvent`], before the next attempt.
    ///
    /// Call it once per hook: each call adds one, and they run in the order
    /// they were added.
    #[must_use]
    pub fn on_event(mut self, hook: impl Fn(&RetryEvent<'_, E>) + Send + Sync + 'static) -> Self {
        self.hooks.push(Arc::new(hook));
        self
    }

    /// Runs the operation until it succeeds, fails for good, or the attempts run out.
    ///
    /// `work` makes a new future for every attempt.
    ///
    /// # Errors
    ///
    /// [`Error::RetryExhausted`] holds the error of every attempt once no attempt is
    /// left. A failure that is not repeated is returned as it is.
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
    /// [`Attempt::job_options`] it reaches the running attempt too. A
    /// [`StartDeadline::at`](crate::StartDeadline::at) is one budget: no attempt
    /// starts after it, and a wait that would end after it is not begun. A
    /// [`within`](crate::StartDeadline::within) counts for each attempt by itself.
    ///
    /// # Errors
    ///
    /// Like [`run`](Self::run), and [`Error::Cancelled`] when the token fires.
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
        let began = self.clock.now();
        let elapsed = || self.clock.now().saturating_duration_since(began);
        let token = options.cancellation.clone().unwrap_or_default();
        let last_start = options.deadline.and_then(crate::StartDeadline::instant);
        let mut schedule = match &self.backoff {
            Backoff::Scheduled(schedule) => Some(schedule()),
            Backoff::Fixed(_) | Backoff::Computed(_) => None,
        };
        let mut errors = Vec::new();
        for attempt in 1.. {
            if token.is_cancelled() {
                break;
            }
            let options = self.options_for(attempt, &options);
            let error = match work(Attempt { attempt, options }).await {
                Ok(value) => {
                    self.emit(RetryEvent::Succeeded {
                        attempts: attempt,
                        elapsed: elapsed(),
                    });
                    return Ok(value);
                }
                Err(error) => error,
            };
            let class = self.class_of(&error);
            let context = RetryContext {
                attempt,
                error: &error,
                elapsed: elapsed(),
            };
            let elapsed = context.elapsed;
            let wait = if class.repeats() && attempt < self.attempts {
                self.wait_after(&context, schedule.as_mut(), last_start)
            } else {
                None
            };
            self.emit(RetryEvent::AttemptFailed {
                attempt,
                class,
                next_delay: wait,
                error: &error,
                elapsed,
            });
            if !class.repeats() {
                self.emit(RetryEvent::Stopped { error: &error });
                return Err(error);
            }
            errors.push(error);
            let Some(wait) = wait else {
                self.emit(RetryEvent::Exhausted {
                    attempts: attempt,
                    elapsed,
                });
                return Err(Error::RetryExhausted { errors });
            };
            token.run_until_cancelled(self.sleep(wait)).await;
        }
        let error = Error::Cancelled {
            stage: CancelStage::PreAdmission,
        };
        self.emit(RetryEvent::Stopped { error: &error });
        Err(error)
    }

    fn options_for(&self, attempt: u32, options: &JobOptions) -> JobOptions {
        let options = options.clone();
        let ahead = match self.priority {
            Some(_) if attempt == 1 => return options,
            None => return options,
            Some(RetryPriority::Full) => true,
            Some(RetryPriority::None) => false,
            Some(RetryPriority::Probabilistic(chance)) => self.draw() < chance,
        };
        options.priority(if ahead { i32::MAX } else { i32::MIN })
    }

    fn draw(&self) -> f64 {
        self.random.as_ref().map_or_else(random, |random| random())
    }

    fn class_of(&self, error: &Error<E>) -> OutcomeClass {
        match (error, &self.classify) {
            (
                Error::Cancelled { .. }
                | Error::Closed
                | Error::DeadlineUnreachable
                | Error::InvalidJobOptions { .. }
                | Error::InvalidGroupConfiguration { .. }
                | Error::UnmatchedGroup { .. }
                | Error::AlreadyQueued { .. }
                | Error::ContractViolation { .. },
                _,
            ) => OutcomeClass::Ignore,
            (error, Some(classify)) => classify(error),
            (Error::Task(_), None) => OutcomeClass::TransientFailure,
            (_, None) => OutcomeClass::Ignore,
        }
    }

    /// The wait before the next attempt, or `None` if there is none to wait for.
    fn wait_after(
        &self,
        context: &RetryContext<'_, E>,
        schedule: Option<&mut Schedule>,
        last_start: Option<Instant>,
    ) -> Option<Duration> {
        let wait = match &self.backoff {
            Backoff::Fixed(delay) => *delay,
            Backoff::Computed(backoff) => backoff(context),
            Backoff::Scheduled(_) => schedule?.next()?,
        };
        let too_late = last_start.is_some_and(|last_start| {
            let next = self.clock.now().checked_add(wait);
            next.is_none_or(|next| next > last_start)
        });
        (!too_late).then_some(wait)
    }

    async fn sleep(&self, wait: Duration) {
        if wait.is_zero() {
            return;
        }
        match self.clock.now().checked_add(wait) {
            Some(until) => self.clock.sleep_until(until).await,
            None => std::future::pending().await,
        }
    }

    fn emit(&self, event: RetryEvent<'_, E>) {
        for hook in &self.hooks {
            hook(&event);
        }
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
            priority: self.priority,
            random: self.random.clone(),
            clock: Arc::clone(&self.clock),
            hooks: self.hooks.clone(),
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
            .field("retry_priority", &self.priority)
            .finish_non_exhaustive()
    }
}
