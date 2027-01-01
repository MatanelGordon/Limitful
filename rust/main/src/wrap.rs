//! Functions bound to a controller's budget.

use std::{fmt, future::Future, marker::PhantomData, sync::Arc};

use crate::{
    JobHandle, JobOptions, Run,
    engine::{Admission, Request},
    spawn::spawn,
};

pub(crate) type KeyFn<I> = Arc<dyn Fn(&I) -> String + Send + Sync>;

/// Marks a wrapper without a duplicate policy.
#[derive(Debug, Clone, Copy)]
pub enum Plain {}

/// Marks a wrapper that rejects queued duplicates.
#[derive(Debug, Clone, Copy)]
pub enum Deduplicating {}

/// A function that runs under a controller's limits.
///
/// Made by a controller's `wrap`. Clones share the function.
pub struct Controlled<I, F, D = Plain> {
    pub(crate) admission: Arc<dyn Admission>,
    pub(crate) name: Option<Arc<str>>,
    pub(crate) f: Arc<F>,
    key: Option<KeyFn<I>>,
    policy: PhantomData<fn() -> D>,
}

impl<I, F> Controlled<I, F> {
    pub(crate) fn new(admission: Arc<dyn Admission>, f: F) -> Self {
        Self {
            admission,
            name: None,
            f: Arc::new(f),
            key: None,
            policy: PhantomData,
        }
    }

    /// Refuses a call with [`Error::AlreadyQueued`](crate::Error::AlreadyQueued)
    /// while a job with the same key is queued. A running job does not count.
    ///
    /// Wrappers with the same [`name`](Self::name) on one controller share their keys.
    #[must_use]
    pub fn deduplicate_by(
        self,
        key: impl Fn(&I) -> String + Send + Sync + 'static,
    ) -> Controlled<I, F, Deduplicating> {
        Controlled {
            admission: self.admission,
            name: self.name,
            f: self.f,
            key: Some(Arc::new(key)),
            policy: PhantomData,
        }
    }
}

impl<I, F, D> Controlled<I, F, D> {
    /// Names the operation in events.
    #[must_use]
    pub fn name(mut self, name: impl Into<Arc<str>>) -> Self {
        self.name = Some(name.into());
        self
    }

    fn request(&self, input: &I, options: JobOptions) -> Request {
        Request {
            options,
            task_name: self.name.clone(),
            dedupe: self.key.as_ref().map(|key| key(input)),
        }
    }
}

impl<I, F, D, Fut, T, E> Controlled<I, F, D>
where
    F: Fn(I) -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    /// Calls the function as one job. See [`RateController::run`](crate::RateController::run).
    pub fn call(&self, input: I) -> Run<Fut> {
        self.call_with(input, JobOptions::new())
    }

    /// [`call`](Self::call) with job options.
    pub fn call_with(&self, input: I, options: JobOptions) -> Run<Fut> {
        let request = self.request(&input, options);
        Run::new(Arc::clone(&self.admission), request, (self.f)(input))
    }

    /// Calls the function as a task of its own.
    ///
    /// # Panics
    ///
    /// Outside a tokio runtime, like `tokio::spawn`.
    pub fn spawn(&self, input: I) -> JobHandle<T, E>
    where
        Fut: Send + 'static,
        T: Send + 'static,
        E: Send + 'static,
    {
        self.spawn_with(input, JobOptions::new())
    }

    /// [`spawn`](Self::spawn) with job options.
    ///
    /// # Panics
    ///
    /// Outside a tokio runtime, like `tokio::spawn`.
    pub fn spawn_with(&self, input: I, options: JobOptions) -> JobHandle<T, E>
    where
        Fut: Send + 'static,
        T: Send + 'static,
        E: Send + 'static,
    {
        let request = self.request(&input, options);
        spawn(Arc::clone(&self.admission), request, (self.f)(input))
    }
}

impl<I, F, D> Clone for Controlled<I, F, D> {
    fn clone(&self) -> Self {
        Self {
            admission: Arc::clone(&self.admission),
            name: self.name.clone(),
            f: Arc::clone(&self.f),
            key: self.key.clone(),
            policy: PhantomData,
        }
    }
}

impl<I, F, D> fmt::Debug for Controlled<I, F, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Controlled")
            .field("name", &self.name)
            .field("deduplicates", &self.key.is_some())
            .finish_non_exhaustive()
    }
}
