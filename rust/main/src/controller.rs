//! The submission surface every controller shares.

use std::{future::Future, sync::Arc, time::Duration};

use crate::{
    Controlled, JobHandle, JobOptions, Run, StartEstimate,
    engine::{Admission, Request},
    spawn::spawn,
};

pub(crate) mod sealed {
    use super::{Admission, Arc, Duration, JobOptions};

    /// The half of a controller that only Limitful may use. Its methods take a
    /// [`Token`], which no other crate can name, so they cannot be called from
    /// outside even though a supertrait's methods are in scope there.
    pub trait Sealed {
        #[allow(private_interfaces)]
        fn admission(&self, _: Token) -> Arc<dyn Admission>;
        /// How long a job with these options would wait, if that is known.
        fn estimate(&self, options: &JobOptions, _: Token) -> Option<Duration>;
    }

    /// Proof that the caller is Limitful.
    #[derive(Debug, Clone, Copy)]
    pub struct Token;
}

pub(crate) fn request(options: JobOptions) -> Request {
    Request {
        options,
        task_name: None,
        dedupe: None,
        deadline_only_checked: false,
    }
}

/// Anything that admits jobs, for code that accepts any controller.
///
/// Every controller has the same methods of its own, so ordinary calls do not
/// need this trait in scope. It is sealed: only Limitful implements it.
///
/// ```
/// use limitful::{Controller, JobOptions, RateController};
///
/// fn busy<C: Controller>(limit: &C) -> bool {
///     !limit.can_start_now(&JobOptions::new())
/// }
///
/// # fn main() -> Result<(), limitful::ConfigError> {
/// assert!(!busy(&RateController::builder(1).build()?));
/// # Ok(())
/// # }
/// ```
///
/// What the trait does not document is not there to be called:
///
/// ```compile_fail
/// use limitful::{Controller, JobOptions};
///
/// fn private_half<C: Controller>(limit: &C) {
///     let _ = limit.estimate(&JobOptions::new());
/// }
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a Limitful controller",
    label = "pass a `RateController`, a `ThroughputController` or another Limitful controller",
    note = "`Controller` is sealed: only Limitful's own controllers implement it"
)]
pub trait Controller: sealed::Sealed + Clone + Send + Sync + 'static {
    /// Runs one job inline. See [`RateController::run`](crate::RateController::run).
    fn run<F, T, E>(&self, work: F) -> Run<F>
    where
        F: Future<Output = Result<T, E>>,
    {
        self.run_with(JobOptions::new(), work)
    }

    /// Runs one job inline, with options.
    fn run_with<F, T, E>(&self, options: JobOptions, work: F) -> Run<F>
    where
        F: Future<Output = Result<T, E>>,
    {
        Run::new(self.admission(sealed::Token), request(options), work)
    }

    /// Runs one job as a task of its own.
    fn spawn<F, T, E>(&self, work: F) -> JobHandle<T, E>
    where
        F: Future<Output = Result<T, E>> + Send + 'static,
        T: Send + 'static,
        E: Send + 'static,
    {
        self.spawn_with(JobOptions::new(), work)
    }

    /// Runs one job as a task of its own, with options.
    fn spawn_with<F, T, E>(&self, options: JobOptions, work: F) -> JobHandle<T, E>
    where
        F: Future<Output = Result<T, E>> + Send + 'static,
        T: Send + 'static,
        E: Send + 'static,
    {
        spawn(self.admission(sealed::Token), request(options), work)
    }

    /// Binds a function to this controller's budget.
    fn wrap<I, F, Fut, T, E>(&self, f: F) -> Controlled<I, F>
    where
        F: Fn(I) -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        Controlled::new(self.admission(sealed::Token), f)
    }

    /// Whether a job with these options would start at once. Reserves nothing.
    fn can_start_now(&self, options: &JobOptions) -> bool {
        // A deadline already passed or a token already fired refuses the job.
        let now = self.admission(sealed::Token).clock().now();
        let start_by = options.deadline.and_then(|deadline| deadline.resolve(now));
        let cancelled = options.cancellation.as_ref();
        self.estimate(options, sealed::Token) == Some(Duration::ZERO)
            && start_by.is_none_or(|start_by| start_by >= now)
            && !cancelled.is_some_and(crate::CancellationToken::is_cancelled)
    }

    /// When a job with these options would start, if that can be said honestly.
    fn estimated_start_at(&self, options: &JobOptions) -> Option<StartEstimate> {
        self.estimate(options, sealed::Token)
            .map(StartEstimate::computed)
    }
}

/// Gives a controller the methods of [`Controller`] as its own.
macro_rules! admission_methods {
    () => {
        /// Runs `work` once the controller admits it, in the task that awaits
        /// the returned future.
        ///
        /// Nothing happens before the first poll, which submits the job. `work`
        /// may borrow: it needs neither `Send` nor `'static`. Build the whole
        /// operation inside it, because a function called to make the future runs
        /// before admission.
        ///
        /// Dropping the returned future cancels the job.
        pub fn run<F, T, E>(&self, work: F) -> $crate::Run<F>
        where
            F: ::std::future::Future<Output = Result<T, E>>,
        {
            $crate::Controller::run(self, work)
        }

        /// [`run`](Self::run) with an id, a priority, a cost, a start deadline or
        /// a cancellation token.
        pub fn run_with<F, T, E>(&self, options: $crate::JobOptions, work: F) -> $crate::Run<F>
        where
            F: ::std::future::Future<Output = Result<T, E>>,
        {
            $crate::Controller::run_with(self, options, work)
        }

        /// Runs `work` as a tokio task, so it finishes even if nobody waits for it.
        /// The job is submitted before this returns.
        ///
        /// # Panics
        ///
        /// Outside a tokio runtime, like `tokio::spawn`.
        pub fn spawn<F, T, E>(&self, work: F) -> $crate::JobHandle<T, E>
        where
            F: ::std::future::Future<Output = Result<T, E>> + Send + 'static,
            T: Send + 'static,
            E: Send + 'static,
        {
            $crate::Controller::spawn(self, work)
        }

        /// [`spawn`](Self::spawn) with job options.
        ///
        /// # Panics
        ///
        /// Outside a tokio runtime, like `tokio::spawn`.
        pub fn spawn_with<F, T, E>(
            &self,
            options: $crate::JobOptions,
            work: F,
        ) -> $crate::JobHandle<T, E>
        where
            F: ::std::future::Future<Output = Result<T, E>> + Send + 'static,
            T: Send + 'static,
            E: Send + 'static,
        {
            $crate::Controller::spawn_with(self, options, work)
        }

        /// Binds `f` to this controller's budget, so it can be named, stored and
        /// called from many places. Wrapping never creates a budget of its own.
        pub fn wrap<I, F, Fut, T, E>(&self, f: F) -> $crate::Controlled<I, F>
        where
            F: Fn(I) -> Fut,
            Fut: ::std::future::Future<Output = Result<T, E>>,
        {
            $crate::Controller::wrap(self, f)
        }

        /// Whether a job with these options would start at once. A job whose
        /// deadline has passed or whose token has fired would not.
        ///
        /// It reserves nothing, so the answer may be out of date when you act on it.
        #[must_use]
        pub fn can_start_now(&self, options: &$crate::JobOptions) -> bool {
            $crate::Controller::can_start_now(self, options)
        }

        /// When a job with these options would start, or `None` when no honest
        /// estimate exists. It reserves nothing.
        ///
        /// The estimate does not look at `deadline`: a start after it is still
        /// reported, so that you can tell a client how long to wait.
        #[must_use]
        pub fn estimated_start_at(
            &self,
            options: &$crate::JobOptions,
        ) -> Option<$crate::StartEstimate> {
            $crate::Controller::estimated_start_at(self, options)
        }
    };
}
pub(crate) use admission_methods;
