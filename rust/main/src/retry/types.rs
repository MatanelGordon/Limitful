//! What a retry policy hands to the caller's functions.

use std::{
    fmt,
    hash::{BuildHasher, RandomState},
    time::Duration,
};

use crate::{Error, JobId, JobOptions};

/// What a failure means for whoever decides to repeat or slow down.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum OutcomeClass {
    /// Not a failure after all. Not repeated: the operation ends, and it still
    /// returns the attempt's `Err`, because a class cannot make a value of it.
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
    pub(super) fn repeats(self) -> bool {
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
    pub(super) random: Option<&'a RandomFn>,
}

impl<E> RetryContext<'_, E> {
    /// A random number from `0.0` up to, but not including, `1.0`, for spreading
    /// waits out (jitter). Every call draws a new one.
    ///
    /// It comes from [`Retry::random`](crate::Retry::random) when that is set, so
    /// a test can fix it. It is in that range whatever the source returns.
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
    pub(super) options: JobOptions,
}

impl Attempt {
    /// The options given to [`Retry::run_with`](crate::Retry::run_with). Pass them
    /// on to the controller, so that the token and the deadline reach this attempt.
    #[must_use]
    pub fn job_options(&self) -> JobOptions {
        self.options.clone()
    }
}

/// Something that happened during a retried operation.
///
/// Every event carries `operation_id`: the [`JobOptions::id`] given to
/// [`Retry::run_with`](crate::Retry::run_with), or a generated one. It is the
/// same in all events of one operation, so a hook of a policy that several
/// operations share can tell them apart. The enum is `#[non_exhaustive]`, so
/// a `match` needs a catch-all arm.
///
/// ```
/// use limitful::{Error, JobOptions, Retry, RetryEvent};
/// use std::sync::{Arc, Mutex};
///
/// # #[tokio::main(flavor = "current_thread", start_paused = true)]
/// # async fn main() {
/// let failures = Arc::new(Mutex::new(Vec::new()));
/// let sink = Arc::clone(&failures);
/// let policy = Retry::new().attempts(2).on_event(move |event| {
///     if let RetryEvent::AttemptFailed { operation_id, attempt, .. } = event {
///         sink.lock().unwrap().push(format!("{operation_id}: attempt {attempt}"));
///     }
/// });
/// let options = JobOptions::new().id("invoice-7");
/// let sent = policy.run_with(options, |_| async { Err::<(), _>(Error::Task("down")) }).await;
/// assert!(sent.is_err());
/// assert_eq!(*failures.lock().unwrap(), ["invoice-7: attempt 1", "invoice-7: attempt 2"]);
/// # }
/// ```
#[derive(Debug)]
#[non_exhaustive]
pub enum RetryEvent<'a, E> {
    /// An attempt failed.
    AttemptFailed {
        /// The operation this attempt belongs to.
        operation_id: &'a JobId,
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
        /// The operation that succeeded.
        operation_id: &'a JobId,
        /// How many attempts it took.
        attempts: u32,
        /// Time since the first attempt began.
        elapsed: Duration,
    },
    /// No attempt is left: the attempts or the schedule ran out.
    Exhausted {
        /// The operation that ran out of attempts.
        operation_id: &'a JobId,
        /// How many attempts were made.
        attempts: u32,
        /// Time since the first attempt began.
        elapsed: Duration,
    },
    /// Retrying ended on a failure that is not repeated, on a cancellation, or on
    /// the caller's deadline.
    Stopped {
        /// The operation that ended.
        operation_id: &'a JobId,
        /// What ended the operation. The caller receives it as it is, or in
        /// [`Error::RetryExhausted`]: a declined failure after earlier ones as
        /// the last of `errors`, and a refusal or a deadline once an attempt
        /// may have run as `ended_by`.
        error: &'a Error<E>,
    },
}

impl<E> Clone for RetryEvent<'_, E> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<E> Copy for RetryEvent<'_, E> {}

/// A source of random numbers for jitter.
pub(super) type RandomFn = dyn Fn() -> f64 + Send + Sync;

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
