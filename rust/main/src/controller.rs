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
        callers: None,
    }
}

/// Anything that admits jobs, for code that accepts any controller.
///
/// Every controller has the same methods of its own, so ordinary calls do not
/// need this trait in scope. It is sealed: only Limitful implements it. Its
/// methods are generic, so it cannot be used as `dyn Controller`; store the
/// concrete handle, or be generic over `C: Controller`.
///
/// # Examples
///
/// ```
/// use limitful::{Controller, Error, RateController};
///
/// /// Works with any controller.
/// async fn double<C: Controller>(limit: &C, n: u32) -> Result<u32, Error<std::io::Error>> {
///     limit.run(async move { Ok(n * 2) }).await
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let limit = RateController::builder(4).build()?;
/// assert_eq!(double(&limit, 21).await?, 42);
/// # Ok(())
/// # }
/// ```
///
/// What the trait does not document is not there to be called:
///
/// ```compile_fail,E0061
/// # // RS-018: the sealed half of a controller is out of reach
/// use limitful::{Controller, JobOptions};
///
/// fn private_half<C: Controller>(limit: &C) {
///     let _ = limit.estimate(&JobOptions::new());
/// }
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a Limitful controller",
    label = "pass a `RateController`, a `ThroughputController` or a `DynamicGroup`",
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

    /// Runs one job inline, with options. See
    /// [`RateController::run_with`](crate::RateController::run_with).
    fn run_with<F, T, E>(&self, options: JobOptions, work: F) -> Run<F>
    where
        F: Future<Output = Result<T, E>>,
    {
        Run::new(self.admission(sealed::Token), request(options), work)
    }

    /// Runs one job as a task of its own. See
    /// [`RateController::spawn`](crate::RateController::spawn).
    ///
    /// # Panics
    ///
    /// Outside a tokio runtime, like `tokio::spawn`.
    fn spawn<F, T, E>(&self, work: F) -> JobHandle<T, E>
    where
        F: Future<Output = Result<T, E>> + Send + 'static,
        T: Send + 'static,
        E: Send + 'static,
    {
        self.spawn_with(JobOptions::new(), work)
    }

    /// Runs one job as a task of its own, with options.
    ///
    /// # Panics
    ///
    /// Outside a tokio runtime, like `tokio::spawn`.
    fn spawn_with<F, T, E>(&self, options: JobOptions, work: F) -> JobHandle<T, E>
    where
        F: Future<Output = Result<T, E>> + Send + 'static,
        T: Send + 'static,
        E: Send + 'static,
    {
        spawn(self.admission(sealed::Token), request(options), work)
    }

    /// Binds a function to this controller's budget. See
    /// [`RateController::wrap`](crate::RateController::wrap).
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
        // Only a deadline that names a moment can have passed, so only then is
        // the clock asked for.
        let cancelled = options.cancellation.as_ref();
        let moment = options.deadline.and_then(crate::StartDeadline::instant);
        self.estimate(options, sealed::Token) == Some(Duration::ZERO)
            && !cancelled.is_some_and(crate::CancellationToken::is_cancelled)
            && moment.is_none_or(|by| by >= self.admission(sealed::Token).clock().now())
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
        /// The controller counts the start when it grants it, and `work` begins
        /// when this future is next polled. A caller that does not poll for a
        /// while (a `buffer_unordered` stream whose consumer is busy between
        /// items) lets jobs that were granted one by one begin together. When
        /// a limit on starts per period must hold at the moment the work
        /// begins, use [`spawn`](Self::spawn), or poll from a task of its own.
        ///
        /// Dropping the returned future cancels the job. Until then the job
        /// holds its place, polled or not: running work keeps its slot, and a
        /// timeout is noticed when the future is next polled. Drop a future
        /// you have stopped polling (the losing branch of a `select!` over a
        /// pinned future) before you ask the same controller again, or the
        /// new call may wait for the slot the old one still holds.
        ///
        /// The job's deadline and timeouts are timed by the task that awaits
        /// this future, on that task's runtime.
        ///
        /// # Errors
        ///
        /// The future resolves to [`Error::Task`](crate::Error::Task) with the
        /// error `work` returned, or to what kept `work` from finishing: a
        /// refusal at admission (see
        /// [`Error::is_rejection`](crate::Error::is_rejection)),
        /// [`Error::TimedOut`](crate::Error::TimedOut) or
        /// [`Error::Cancelled`](crate::Error::Cancelled).
        ///
        /// # Panics
        ///
        /// A panic in `work` unwinds through the returned future into the task
        /// that awaits it. The job's place is released all the same.
        ///
        /// # Examples
        ///
        /// Every controller runs a job the same way. With a
        /// [`RateController`](crate::RateController):
        ///
        /// ```
        /// use limitful::RateController;
        ///
        /// # #[tokio::main(flavor = "current_thread")]
        /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
        /// let limit = RateController::builder(8).build()?;
        /// let greeting = String::from("hello");
        /// // The work borrows `greeting`, and starts once it is admitted.
        /// let length = limit.run(async { Ok::<_, std::io::Error>(greeting.len()) }).await?;
        /// assert_eq!(length, 5);
        /// # Ok(())
        /// # }
        /// ```
        pub fn run<F, T, E>(&self, work: F) -> $crate::Run<F>
        where
            F: ::std::future::Future<Output = Result<T, E>>,
        {
            $crate::Controller::run(self, work)
        }

        /// [`run`](Self::run) with an id, a priority, a cost, a start deadline or
        /// a cancellation token.
        ///
        /// # Errors
        ///
        /// Like [`run`](Self::run). Options this controller cannot honor resolve
        /// to [`Error::InvalidJobOptions`](crate::Error::InvalidJobOptions), and
        /// a deadline that cannot be met to
        /// [`Error::DeadlineUnreachable`](crate::Error::DeadlineUnreachable).
        ///
        /// # Examples
        ///
        /// With a [`RateController`](crate::RateController):
        ///
        /// ```
        /// use limitful::{JobOptions, RateController, StartDeadline};
        /// use std::time::Duration;
        ///
        /// # #[tokio::main(flavor = "current_thread")]
        /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
        /// let limit = RateController::builder(8).build()?;
        /// let options = JobOptions::new()
        ///     .id("invoice-42")
        ///     .priority(5)
        ///     .deadline(StartDeadline::within(Duration::from_millis(500)));
        /// let total = limit.run_with(options, async { Ok::<_, std::io::Error>(1_250) }).await?;
        /// assert_eq!(total, 1_250);
        /// # Ok(())
        /// # }
        /// ```
        pub fn run_with<F, T, E>(&self, options: $crate::JobOptions, work: F) -> $crate::Run<F>
        where
            F: ::std::future::Future<Output = Result<T, E>>,
        {
            $crate::Controller::run_with(self, options, work)
        }

        /// Runs `work` as a tokio task, so it finishes even if nobody waits for it.
        /// The job is submitted before this returns.
        ///
        /// Await the [`JobHandle`](crate::JobHandle) for the outcome, which is
        /// the one [`run`](Self::run) gives. Dropping the handle detaches the
        /// job; it does not cancel it.
        ///
        /// # Panics
        ///
        /// Outside a tokio runtime, like `tokio::spawn`.
        ///
        /// # Examples
        ///
        /// With a [`RateController`](crate::RateController):
        ///
        /// ```
        /// use limitful::RateController;
        ///
        /// # #[tokio::main(flavor = "current_thread")]
        /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
        /// let limit = RateController::builder(8).build()?;
        /// let receipt = limit.spawn(async { Ok::<_, std::io::Error>("sent") });
        /// assert_eq!(receipt.await?, "sent");
        ///
        /// // Fire and forget: the job still runs, and events still report it.
        /// limit.spawn(async { Ok::<_, std::io::Error>(()) }).detach();
        /// # Ok(())
        /// # }
        /// ```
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
        ///
        /// `f` takes one input. Use a tuple or a struct for several.
        ///
        /// # Examples
        ///
        /// With a [`RateController`](crate::RateController):
        ///
        /// ```
        /// use limitful::RateController;
        ///
        /// # #[tokio::main(flavor = "current_thread")]
        /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
        /// let limit = RateController::builder(8).build()?;
        /// let square = limit
        ///     .wrap(|n: u32| async move { Ok::<_, std::io::Error>(n * n) })
        ///     .name("square"); // the name appears in events as `task_name`
        /// assert_eq!(square.call(7).await?, 49);
        /// # Ok(())
        /// # }
        /// ```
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
        ///
        /// # Examples
        ///
        /// Shedding load before submitting, with a
        /// [`RateController`](crate::RateController):
        ///
        /// ```
        /// use limitful::{JobOptions, RateController};
        ///
        /// # #[tokio::main(flavor = "current_thread")]
        /// # async fn main() -> Result<(), limitful::ConfigError> {
        /// let limit = RateController::builder(1).build()?;
        /// let options = JobOptions::new();
        /// assert!(limit.can_start_now(&options));
        ///
        /// let _busy = limit.spawn(std::future::pending::<Result<(), std::io::Error>>());
        /// assert!(!limit.can_start_now(&options));
        /// // A slot frees when the work ends, which nobody can compute.
        /// assert!(limit.estimated_start_at(&options).is_none());
        /// # Ok(())
        /// # }
        /// ```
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
