//! Functions bound to a controller's budget.

use std::{
    fmt,
    future::Future,
    marker::PhantomData,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
};

use pin_project_lite::pin_project;

use crate::{
    Coalesced, JobHandle, JobOptions, Run,
    engine::{Admission, Request},
    run::polled_after_completion,
    spawn::spawn,
};

pub(crate) type KeyFn<I> = Arc<dyn Fn(&I) -> String + Send + Sync>;

/// Whose deduplication keys a key belongs to. Equal keys in different
/// namespaces are different jobs.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum Namespace {
    /// Every wrapper of this name on the controller.
    Named(Arc<str>),
    /// One wrapper without a name, and its clones.
    Own(u64),
}

/// A number no other wrapper in this process has.
fn own_namespace() -> u64 {
    static NEXT: AtomicU64 = AtomicU64::new(0);
    NEXT.fetch_add(1, Ordering::Relaxed)
}

/// Marks a wrapper without a duplicate policy.
#[derive(Debug, Clone, Copy)]
pub enum Plain {}

/// Marks a wrapper that rejects queued duplicates.
#[derive(Debug, Clone, Copy)]
pub enum Deduplicating {}

pin_project! {
    /// The work of one call of a [`Controlled`] function: the function, its
    /// input, and then the future the function returned.
    ///
    /// The function is called when the job starts, at the first poll after
    /// admission. A call that is refused, that times out in the queue or that is
    /// cancelled there drops the input and never calls the function.
    ///
    /// You meet this type only in the return type of
    /// [`Controlled::call`], as `Run<Call<I, F, Fut>>`.
    #[must_use = "futures do nothing unless polled"]
    pub struct Call<I, F, Fut> {
        start: Option<(Arc<F>, I)>,
        #[pin]
        work: Option<Fut>,
    }
}

impl<I, F, Fut> Call<I, F, Fut> {
    fn new(f: Arc<F>, input: I) -> Self {
        Self {
            start: Some((f, input)),
            work: None,
        }
    }
}

impl<I, F, Fut> Future for Call<I, F, Fut>
where
    F: Fn(I) -> Fut,
    Fut: Future,
{
    type Output = Fut::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut this = self.project();
        if let Some((f, input)) = this.start.take() {
            this.work.set(Some(f(input)));
        }
        let Some(work) = this.work.as_mut().as_pin_mut() else {
            return polled_after_completion();
        };
        let output = std::task::ready!(work.poll(cx));
        this.work.set(None);
        Poll::Ready(output)
    }
}

impl<I, F, Fut> fmt::Debug for Call<I, F, Fut> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Call")
            .field("started", &self.start.is_none())
            .finish_non_exhaustive()
    }
}

/// A function that runs under a controller's limits.
///
/// Made by a controller's `wrap`. Clones share the function.
///
/// The function is called when a job starts, not when the call is made: a
/// job that is refused, or that leaves the queue without starting, has run
/// none of it. A plain function that returns a future (one that sends a
/// request or spawns a task when it is called) is therefore as safe to wrap
/// as an `async fn`.
///
/// ```
/// use limitful::{Error, RateController};
/// use std::sync::atomic::{AtomicU32, Ordering};
///
/// static SENT: AtomicU32 = AtomicU32::new(0);
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), limitful::ConfigError> {
/// let limit = RateController::builder(1).max_queued(0).build()?;
/// let send = limit.wrap(|message: &'static str| {
///     SENT.fetch_add(1, Ordering::Relaxed); // runs when the function is called
///     async move { Ok::<_, std::io::Error>(message.len()) }
/// });
///
/// let _busy = limit.spawn(std::future::pending::<Result<(), std::io::Error>>());
/// assert!(matches!(send.call("hello").await, Err(Error::QueueFull)));
/// assert_eq!(SENT.load(Ordering::Relaxed), 0); // refused: nothing of it ran
/// # Ok(())
/// # }
/// ```
pub struct Controlled<I, F, D = Plain> {
    pub(crate) admission: Arc<dyn Admission>,
    pub(crate) name: Option<Arc<str>>,
    pub(crate) f: Arc<F>,
    /// The key function, and the namespace of its keys while the wrapper has
    /// no name. Clones share both.
    key: Option<(KeyFn<I>, u64)>,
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
    /// Keys belong to the wrapper. Wrappers with the same [`name`](Self::name)
    /// on one controller share their keys, so a wrapper that is made anew for
    /// every call needs a name to find its duplicates. A wrapper without a
    /// name shares its keys with its clones only: two unnamed wrappers never
    /// refuse each other's jobs, whatever their keys.
    ///
    /// ```
    /// use limitful::{Error, RateController};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), limitful::ConfigError> {
    /// let limit = RateController::builder(1).build()?;
    /// let _busy = limit.spawn(std::future::pending::<Result<(), std::io::Error>>());
    /// let charge = limit
    ///     .wrap(|order: u32| async move { Ok::<_, std::io::Error>(order) })
    ///     .deduplicate_by(|order| order.to_string());
    /// let refund = limit
    ///     .wrap(|order: u32| async move { Ok::<_, std::io::Error>(order) })
    ///     .deduplicate_by(|order| order.to_string());
    ///
    /// let _queued = charge.spawn(7);
    /// let again = charge.call(7).await; // the same wrapper, the same key
    /// assert!(matches!(again, Err(Error::AlreadyQueued { .. })));
    /// let _other = refund.spawn(7); // another wrapper: not a duplicate
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// A wrapper has one duplicate policy. The wrapper returned here has no
    /// [`share_job_by`](Self::share_job_by), so refusing duplicates and answering
    /// them cannot be mixed:
    ///
    /// ```compile_fail,E0599
    /// # // JO-035: deduplication and sharing cannot both be set
    /// use limitful::RateController;
    ///
    /// let limit = RateController::builder(4).build().unwrap();
    /// let load = limit
    ///     .wrap(|id: u32| async move { Ok::<_, std::io::Error>(id) })
    ///     .deduplicate_by(|id| id.to_string())
    ///     .share_job_by(|id| id.to_string()); // no such method
    /// ```
    #[must_use]
    pub fn deduplicate_by(
        self,
        key: impl Fn(&I) -> String + Send + Sync + 'static,
    ) -> Controlled<I, F, Deduplicating> {
        Controlled {
            admission: self.admission,
            name: self.name,
            f: self.f,
            key: Some((Arc::new(key), own_namespace())),
            policy: PhantomData,
        }
    }
}

impl<I, F, Fut, T, E> Controlled<I, F>
where
    F: Fn(I) -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    /// Lets concurrent calls with the same key share one job and its outcome.
    ///
    /// Use it for reads that may be repeated, such as loading settings. The outcome
    /// is not cached: once the job has ended, a call starts a new job, even a call
    /// made by a listener that hears the job finish. Your error reaches every
    /// caller as `Error::Task(Arc<E>)`.
    ///
    /// The function must not call its own wrapper with its own key: that call
    /// joins the job that is waiting for it, so neither ever ends, however many
    /// slots are free, unless an `execution_timeout` stops the job.
    ///
    /// The number of callers on one job is not bounded. `max_queued` and
    /// `Overflow::Wait` count jobs, not callers, and no snapshot counts the
    /// callers: bound them where requests enter.
    ///
    /// ```
    /// use limitful::RateController;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), limitful::ConfigError> {
    /// let limit = RateController::builder(4).build()?;
    /// let load = limit
    ///     .wrap(|id: u32| async move {
    ///         tokio::task::yield_now().await; // ask the database
    ///         Ok::<_, std::io::Error>(format!("user {id}"))
    ///     })
    ///     .share_job_by(|id| id.to_string());
    /// let (a, b) = tokio::join!(load.call(7), load.call(7)); // one job
    /// assert_eq!(a.unwrap(), b.unwrap());
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn share_job_by(self, key: impl Fn(&I) -> String + Send + Sync + 'static) -> Coalesced<I, F>
    where
        F: Send + Sync + 'static,
        I: Send + 'static,
        Fut: Send + 'static,
        T: Clone + Send + Sync + 'static,
        E: Send + Sync + 'static,
    {
        Coalesced::new::<T, E>(self.admission, self.name, self.f, Arc::new(key))
    }
}

impl<I, F, D> Controlled<I, F, D> {
    /// Names the operation in events. The name is also the namespace of the
    /// wrapper's [`deduplicate_by`](Controlled::deduplicate_by) keys, whether
    /// it is given before the key function or after it.
    #[must_use]
    pub fn name(mut self, name: impl Into<Arc<str>>) -> Self {
        self.name = Some(name.into());
        self
    }

    fn request(&self, input: &I, options: JobOptions) -> Request {
        Request {
            options,
            task_name: self.name.clone(),
            dedupe: self.key.as_ref().map(|(key, own)| {
                let namespace = match &self.name {
                    Some(name) => Namespace::Named(Arc::clone(name)),
                    None => Namespace::Own(*own),
                };
                (namespace, key(input))
            }),
            callers: None,
        }
    }
}

impl<I, F, D, Fut, T, E> Controlled<I, F, D>
where
    F: Fn(I) -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    /// Calls the function as one job, run by the task that awaits the returned
    /// future. See [`RateController::run`](crate::RateController::run).
    ///
    /// Nothing happens before the first poll, which submits the job. The
    /// function is called with `input` when the job starts. If the job never
    /// starts, `input` is dropped and the function is not called.
    ///
    /// # Errors
    ///
    /// The future resolves to what the controller's `run` resolves to. After
    /// [`deduplicate_by`](Self::deduplicate_by) it also resolves to
    /// [`Error::AlreadyQueued`](crate::Error::AlreadyQueued) while a job with
    /// the same key is queued.
    pub fn call(&self, input: I) -> Run<Call<I, F, Fut>> {
        self.call_with(input, JobOptions::new())
    }

    /// [`call`](Self::call) with job options.
    ///
    /// # Errors
    ///
    /// Like [`call`](Self::call). Options the controller cannot honor resolve
    /// to [`Error::InvalidJobOptions`](crate::Error::InvalidJobOptions), and a
    /// deadline that cannot be met to
    /// [`Error::DeadlineUnreachable`](crate::Error::DeadlineUnreachable).
    pub fn call_with(&self, input: I, options: JobOptions) -> Run<Call<I, F, Fut>> {
        let request = self.request(&input, options);
        let work = Call::new(Arc::clone(&self.f), input);
        Run::new(Arc::clone(&self.admission), request, work)
    }

    /// Calls the function as a task of its own. The job is submitted before
    /// this returns, and the function is called in that task when the job
    /// starts, so the function and its input must be `Send + 'static`.
    ///
    /// # Errors
    ///
    /// The [`JobHandle`] resolves to what [`call`](Self::call) resolves to.
    ///
    /// # Panics
    ///
    /// Outside a tokio runtime, like `tokio::spawn`.
    pub fn spawn(&self, input: I) -> JobHandle<T, E>
    where
        I: Send + 'static,
        F: Send + Sync + 'static,
        Fut: Send + 'static,
        T: Send + 'static,
        E: Send + 'static,
    {
        self.spawn_with(input, JobOptions::new())
    }

    /// [`spawn`](Self::spawn) with job options.
    ///
    /// # Errors
    ///
    /// The [`JobHandle`] resolves to what [`call_with`](Self::call_with)
    /// resolves to.
    ///
    /// # Panics
    ///
    /// Outside a tokio runtime, like `tokio::spawn`.
    pub fn spawn_with(&self, input: I, options: JobOptions) -> JobHandle<T, E>
    where
        I: Send + 'static,
        F: Send + Sync + 'static,
        Fut: Send + 'static,
        T: Send + 'static,
        E: Send + 'static,
    {
        let request = self.request(&input, options);
        let work = Call::new(Arc::clone(&self.f), input);
        spawn(Arc::clone(&self.admission), request, work)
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
