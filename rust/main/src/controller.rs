//! The submission surface every controller shares.

use std::{future::Future, sync::Arc, time::Duration};

use crate::{
    Controlled, JobHandle, JobOptions, Run, StartEstimate,
    engine::{Admission, Request},
    spawn::spawn,
};

pub(crate) mod sealed {
    use super::{Admission, Arc, Duration, JobOptions};

    pub trait Sealed {
        #[allow(private_interfaces)]
        fn admission(&self) -> Arc<dyn Admission>;
        /// How long a job with these options would wait, if that is known.
        fn estimate(&self, options: &JobOptions) -> Option<Duration>;
    }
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
        Run::new(self.admission(), request(options), work)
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
        spawn(self.admission(), request(options), work)
    }

    /// Binds a function to this controller's budget.
    fn wrap<I, F, Fut, T, E>(&self, f: F) -> Controlled<I, F>
    where
        F: Fn(I) -> Fut,
        Fut: Future<Output = Result<T, E>>,
    {
        Controlled::new(self.admission(), f)
    }

    /// Whether a job with these options would start at once. Reserves nothing.
    fn can_start_now(&self, options: &JobOptions) -> bool {
        // A deadline already passed or a token already fired refuses the job.
        let now = self.admission().clock().now();
        let start_by = options.deadline.and_then(|deadline| deadline.resolve(now));
        let cancelled = options.cancellation.as_ref();
        self.estimate(options) == Some(Duration::ZERO)
            && start_by.is_none_or(|start_by| start_by >= now)
            && !cancelled.is_some_and(crate::CancellationToken::is_cancelled)
    }

    /// When a job with these options would start, if that can be said honestly.
    fn estimated_start_at(&self, options: &JobOptions) -> Option<StartEstimate> {
        self.estimate(options).map(StartEstimate::computed)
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
        /// The controller counts the start when it grants it, and `work` begins
        /// when this future is next polled. A caller that does not poll for a
        /// while (a `buffer_unordered` stream whose consumer is busy between
        /// items) lets jobs that were granted one by one begin together. When
        /// a limit on starts per period must hold at the moment the work
        /// begins, use [`spawn`](Self::spawn), or poll from a task of its own.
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
        /// reported, so that you can tell a client how long to wait. Jobs ahead
        /// count unless their token has fired or their own waiting time runs out
        /// before their turn. A job that would be refused has no estimate.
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
