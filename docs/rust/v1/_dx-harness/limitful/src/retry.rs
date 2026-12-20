use super::*;

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum RetryPriority {
    Full,
    None,
    Probabilistic(f64),
}
pub struct RetryContext<'a, E> {
    pub attempt: u32,
    pub error: &'a Error<E>,
    pub elapsed: Duration,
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
        attempt: u32,
        class: OutcomeClass,
        next_delay: Option<Duration>,
        error: &'a Error<E>,
        elapsed: Duration,
    },
    Succeeded {
        attempts: u32,
        elapsed: Duration,
    },
    Exhausted {
        attempts: u32,
        elapsed: Duration,
    },
    Stopped {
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
pub struct NeedsDelay<E>(PhantomData<fn(E)>);
impl<E> NeedsDelay<E> {
    pub fn delay(self, d: Duration) -> Retry<E> {
        todo!()
    }
    pub fn backoff(
        self,
        f: impl Fn(&RetryContext<'_, E>) -> Duration + Send + Sync + 'static,
    ) -> Retry<E> {
        todo!()
    }
    pub fn backoff_schedule<S: Iterator<Item = Duration>>(
        self,
        f: impl Fn() -> S + Send + Sync + 'static,
    ) -> Retry<E> {
        todo!()
    }
}
impl<E> Retry<E> {
    /// Panics when `n == 0`, like `slice::chunks(0)`; use `try_attempts` for runtime values.
    pub fn attempts(n: u32) -> NeedsDelay<E> {
        todo!()
    }
    pub fn try_attempts(n: u32) -> Result<NeedsDelay<E>, ConfigError> {
        todo!()
    }
    options!(classify: impl Fn(&Error<E>) -> OutcomeClass + Send + Sync + 'static,
        retry_priority: RetryPriority, random: impl Fn() -> f64 + Send + Sync + 'static,
        clock: impl Clock, on_event: impl Fn(&RetryEvent<'_,E>) + Send + Sync + 'static);
    pub async fn run<T, Fut>(&self, work: impl FnMut() -> Fut) -> Result<T, Error<E>>
    where
        Fut: Future<Output = Result<T, Error<E>>>,
    {
        todo!()
    }
    /// Per-call options: the cancellation token interrupts backoff and stops retry (D-012);
    /// `attempt.job_options()` copies these options into every attempt.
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
#[derive(Debug)]
#[non_exhaustive]
pub enum DeferredRetryEvent<'a, E> {
    Accepted {
        job_id: JobId,
    },
    AttemptFailed {
        job_id: JobId,
        attempt: u32,
        error: &'a Error<E>,
    },
    Finished {
        job_id: JobId,
        attempts: u32,
        outcome: Result<(), &'a Error<E>>,
    },
}
impl<E> Clone for DeferredRetryEvent<'_, E> {
    fn clone(&self) -> Self {
        todo!()
    }
}
pub struct DeferredRetrySnapshot {
    /// Accepted and not yet finished: counts against `max_queued`.
    pub accepted: usize,
    pub delayed: usize,
    pub running: usize,
    pub succeeded: u64,
    pub failed: u64,
    pub cancelled: u64,
    pub listener_panics: u64,
}
pub struct DeferredRetryQueue<I, E>(PhantomData<fn(I, E)>);
impl<I, E> Clone for DeferredRetryQueue<I, E> {
    fn clone(&self) -> Self {
        todo!()
    }
}
impl<I: Clone + Send + 'static, E: Send + 'static> DeferredRetryQueue<I, E> {
    /// `attempts`, `backoff`, and `max_queued` are required named options.
    pub fn builder<Fut>(task: impl Fn(I) -> Fut + Send + Sync + 'static) -> DeferredBuilder<I, E>
    where
        Fut: Future<Output = Result<(), Error<E>>> + Send + 'static,
    {
        todo!()
    }
    pub fn submit(&self, item: I) -> Result<JobId, Error<E>> {
        todo!()
    }
    pub fn snapshot(&self) -> DeferredRetrySnapshot {
        todo!()
    }
    lifecycle!(mode);
}
pub struct DeferredBuilder<I, E>(PhantomData<fn(I, E)>);
impl<I, E> DeferredBuilder<I, E> {
    options!(attempts: u32, max_queued: usize, clock: impl Clock,
        backoff: impl Fn(&RetryContext<'_,E>) -> Duration + Send + Sync + 'static,
        classify: impl Fn(&Error<E>) -> OutcomeClass + Send + Sync + 'static,
        on_event: impl Fn(&DeferredRetryEvent<'_,E>) + Send + Sync + 'static);
    pub fn build(self) -> Result<DeferredRetryQueue<I, E>, ConfigError> {
        todo!()
    }
}
