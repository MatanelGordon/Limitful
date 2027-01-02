//! Running an operation again when it fails.

mod progress;
mod types;

use std::{
    fmt,
    future::{Future, poll_fn},
    sync::Arc,
    task::Poll,
    time::Duration,
};

use progress::{Call, Failed, Progress, is_terminal, may_have_run};
use types::RandomFn;
pub use types::{Attempt, OutcomeClass, RetryContext, RetryEvent};

use crate::{
    Clock, ConfigError, Error, JobId, JobOptions, StartDeadline, TimeoutStage, TokioClock,
};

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
/// [`classify`](Self::classify) replaces that rule, and may also repeat a refusal
/// or a timeout of a controller. Some outcomes are terminal: they always end the
/// operation, and `classify` never sees them. These are
/// [`Cancelled`](Error::Cancelled), [`Closed`](Error::Closed),
/// [`DeadlineUnreachable`](Error::DeadlineUnreachable),
/// [`InvalidJobOptions`](Error::InvalidJobOptions),
/// [`InvalidGroupConfiguration`](Error::InvalidGroupConfiguration),
/// [`ContractViolation`](Error::ContractViolation), and an attempt that timed out
/// waiting when the deadline given to [`run_with`](Self::run_with) had passed.
/// The [`RetryExhausted`](Error::RetryExhausted) of a retry inside the attempt
/// is terminal too when one of these ended it (its `ended_by`); one that only
/// ran out of attempts can be repeated by `classify`.
///
/// `Retry` sees only the error an attempt returns. When you nest two controllers
/// inside an attempt, [`flatten`](Error::flatten) their errors there: left
/// nested, the inner controller's `Closed` arrives as your own failure,
/// `Task(Closed)`, and is repeated. The flattened error speaks for the inner
/// job alone, so let the outer job do nothing of its own before the inner call:
/// otherwise an inner refusal says "nothing started" after work ran.
///
/// # What the operation returns
///
/// An attempt *may have run* unless it was refused, timed out waiting or was
/// cancelled before it started.
///
/// - A single failure that is not repeated is returned as it is.
/// - [`Error::RetryExhausted`] holds the error of every attempt in `errors`,
///   oldest first, when no attempt is left, and when a declined failure follows
///   earlier ones. `errors.len()` is the number of attempts that were made.
/// - A terminal failure is returned as it is while no attempt may have run.
///   After that, one that says "nothing started" (`Closed`, a refusal, a
///   deadline) is the `ended_by` of `RetryExhausted`, beside the errors of the
///   attempts before it. It is not an attempt and is not in `errors`. So
///   [`Error::is_rejection`] is `true` for the result only if no attempt
///   started, as far as the errors of the attempts tell.
/// - A [`ContractViolation`](Error::ContractViolation) is returned as it is,
///   also after earlier attempts: it is a bug in a batch function and not an
///   exhausted retry, and it says by itself that work ran. The errors before it
///   are then in the events only. The same holds for the terminal
///   `RetryExhausted` of a retry inside the attempt.
/// - A cancellation is always a plain [`Error::Cancelled`]. Its stage is
///   [`Executing`](crate::CancelStage::Executing) once an attempt may have run.
///
/// Your `classify`, backoff, random and event functions run on the task that
/// awaits the operation, and a panic in one of them unwinds into it.
pub struct Retry<E> {
    attempts: u32,
    backoff: Backoff<E>,
    classify: Option<ClassifyFn<E>>,
    random: Option<Arc<RandomFn>>,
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
            hooks: Vec::new(),
        }
    }

    /// Sets how often the operation runs in total, the first time included.
    ///
    /// The error of every attempt is kept for the result, so memory grows with
    /// the attempts that fail. To retry until a deadline, give a number the
    /// operation can afford, not `u32::MAX`.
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
    ///
    /// Call it once per hook: each call adds one, and they run in the order
    /// they were added.
    #[must_use]
    pub fn on_event(mut self, hook: impl Fn(&RetryEvent<'_, E>) + Send + Sync + 'static) -> Self {
        self.hooks.push(Arc::new(hook));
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
    /// The `id` names the operation in every [`RetryEvent`], as its
    /// `operation_id`. Without one, as with `run`, a generated id does.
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
    ///   The stage is [`Executing`](crate::CancelStage::Executing) once an attempt may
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
    /// the `ended_by` of [`Error::RetryExhausted`].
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
        let id = options.id.clone().unwrap_or_else(JobId::generate);
        let call = Call {
            id: &id,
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
                return Err(self.stopped(&call, progress.cancelled(None)));
            }
            let now = self.clock.now();
            if call.last_start.is_some_and(|last_start| now > last_start) {
                // A later attempt gets here only when the timer of its wait was late.
                let stage = TimeoutStage::PreAdmission;
                let late = match attempt {
                    1 => Error::DeadlineUnreachable,
                    _ => Error::TimedOut { stage },
                };
                return Err(progress.unstarted(self.stopped(&call, late)));
            }
            // This attempt's own deadline: the budget, or a new `within`.
            let deadline = options.deadline.and_then(|deadline| deadline.resolve(now));
            let options = options.clone();
            let error = match work(Attempt { attempt, options }).await {
                Ok(value) => {
                    let elapsed = self.clock.now().saturating_duration_since(call.began);
                    self.emit(RetryEvent::Succeeded {
                        operation_id: call.id,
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
            operation_id: call.id,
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
            return Err(self.stopped(call, progress.cancelled(own_stage)));
        }
        if is_terminal(&error, deadline.is_some_and(|deadline| now >= deadline)) {
            self.emit(unasked);
            let error = self.stopped(call, error);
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
            operation_id: call.id,
            attempt,
            class,
            next_delay: wait.filter(|_| !too_late),
            error: &error,
            elapsed,
        });
        if !class.repeats() {
            let error = self.stopped(call, error);
            if progress.errors.is_empty() {
                return Err(error);
            }
            progress.errors.push(error);
            return Err(progress.exhausted());
        }
        progress.errors.push(error);
        if too_late {
            let late = self.stopped(call, Error::DeadlineUnreachable);
            return Err(progress.unstarted(late));
        }
        let Some(wait) = wait else {
            self.emit(RetryEvent::Exhausted {
                operation_id: call.id,
                attempts: attempt,
                elapsed,
            });
            return Err(progress.exhausted());
        };
        Ok(wait)
    }

    /// Announces and returns what ended the operation before its attempts ran out.
    fn stopped(&self, call: &Call<'_>, error: Error<E>) -> Error<E> {
        self.emit(RetryEvent::Stopped {
            operation_id: call.id,
            error: &error,
        });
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
        for hook in &self.hooks {
            hook(&event);
        }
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
            .finish_non_exhaustive()
    }
}
