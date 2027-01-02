use super::*;

#[non_exhaustive]
pub struct RetryContext<'a, E> {
    pub attempt: u32,
    pub error: &'a Error<E>,
    pub elapsed: Duration,
}
impl<E> RetryContext<'_, E> {
    /// From `0.0` up to, not including, `1.0`; from `Retry::random` when that is set,
    /// and brought into that range whatever the source returns.
    pub fn random(&self) -> f64 {
        todo!()
    }
}
pub struct Attempt {
    pub attempt: u32,
}
impl Attempt {
    pub fn job_options(&self) -> JobOptions {
        todo!()
    }
}
#[derive(Debug)]
#[non_exhaustive]
pub enum RetryEvent<'a, E> {
    AttemptFailed {
        operation_id: &'a JobId,
        attempt: u32,
        class: OutcomeClass,
        next_delay: Option<Duration>,
        error: &'a Error<E>,
        elapsed: Duration,
    },
    Succeeded {
        operation_id: &'a JobId,
        attempts: u32,
        elapsed: Duration,
    },
    Exhausted {
        operation_id: &'a JobId,
        attempts: u32,
        elapsed: Duration,
    },
    Stopped {
        operation_id: &'a JobId,
        error: &'a Error<E>,
    },
}
impl<E> Clone for RetryEvent<'_, E> {
    fn clone(&self) -> Self {
        todo!()
    }
}
pub struct Retry<E>(PhantomData<fn(E)>);
impl<E> Clone for Retry<E> {
    fn clone(&self) -> Self {
        todo!()
    }
}
/// `new()`: 3 attempts, a fixed 100 ms delay, no jitter (D-249).
impl<E> Default for Retry<E> {
    fn default() -> Self {
        todo!()
    }
}
impl<E> Retry<E> {
    pub fn new() -> Self {
        todo!()
    }
    pub fn with_delay(delay: Duration) -> Self {
        todo!()
    }
    pub fn with_backoff(
        f: impl Fn(&RetryContext<'_, E>) -> Duration + Send + Sync + 'static,
    ) -> Self {
        todo!()
    }
    pub fn with_backoff_schedule<S: Iterator<Item = Duration> + Send + 'static>(
        f: impl Fn() -> S + Send + Sync + 'static,
    ) -> Self {
        todo!()
    }
    /// Total executions, the first included. Panics when `n == 0`, like
    /// `slice::chunks(0)`; use `try_attempts` for runtime values.
    pub fn attempts(self, n: u32) -> Self {
        todo!()
    }
    pub fn try_attempts(self, n: u32) -> Result<Self, ConfigError> {
        todo!()
    }
    options!(classify: impl Fn(&Error<E>) -> OutcomeClass + Send + Sync + 'static,
        random: impl Fn() -> f64 + Send + Sync + 'static,
        clock: impl Clock, on_event: impl Fn(&RetryEvent<'_,E>) + Send + Sync + 'static);
    pub async fn run<T, Fut>(&self, work: impl FnMut() -> Fut) -> Result<T, Error<E>>
    where
        Fut: Future<Output = Result<T, Error<E>>>,
    {
        todo!()
    }
    /// Per-call options: the cancellation token interrupts backoff and stops retry (D-012);
    /// `attempt.job_options()` copies these options into every attempt. Once an attempt may
    /// have run, the result is never a rejection and a cancellation is `Executing`.
    pub async fn run_with<T, Fut>(
        &self,
        options: JobOptions,
        work: impl FnMut(Attempt) -> Fut,
    ) -> Result<T, Error<E>>
    where
        Fut: Future<Output = Result<T, Error<E>>>,
    {
        todo!()
    }
}
