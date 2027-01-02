//! One job for many identical concurrent calls.

use std::{
    any::Any,
    collections::HashMap,
    fmt,
    future::{Future, poll_fn},
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    pin::Pin,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    task::{Context, Poll},
};

use asyncband::completion::{self, Completer, Completion};
use tokio::{runtime::Handle, time::Instant};
use tokio_util::sync::{CancellationToken, WaitForCancellationFutureOwned};

use crate::{
    BoxFuture, CancelStage, Clock, Error, JobId, JobOptions, Run, StartDeadline, TimeoutStage,
    clock::SleepCheck,
    engine::{Admission, Callers, Request, Watch},
    error::Refusal,
    wrap::KeyFn,
};

/// A function whose concurrent calls with the same key share one job.
///
/// Made by [`Controlled::share_job_by`](crate::Controlled::share_job_by). Calls meet
/// only through one `Coalesced` and its clones, so build it once and keep it.
pub struct Coalesced<I, F> {
    admission: Arc<dyn Admission>,
    name: Option<Arc<str>>,
    f: Arc<F>,
    key: KeyFn<I>,
    /// A `Jobs<T, E>`. The outcome types follow from `F`, but cannot be named here.
    jobs: Arc<dyn Any + Send + Sync>,
    /// Whether the clock can wait on a caller's runtime, for a caller's deadline.
    sleeps: Arc<SleepCheck>,
}

/// What everyone attached to a job receives.
type Outcome<T, E> = Result<T, Error<Arc<E>>>;

/// How the shared job ended.
enum Ending<T, E> {
    Outcome(Outcome<T, E>),
    Panicked(Option<String>),
}

/// The jobs in flight, by key. No user code runs while it is locked.
struct Jobs<T, E>(Mutex<HashMap<String, Arc<Shared<T, E>>>>);

struct Shared<T, E> {
    id: JobId,
    ending: Completion<Ending<T, E>>,
    /// Fired when the last caller leaves, which drops running work.
    cancellation: CancellationToken,
    /// Who is attached. The engine reads it before it starts the job.
    callers: Arc<Callers>,
}

impl<I, F> Coalesced<I, F> {
    pub(crate) fn new<T, E>(
        admission: Arc<dyn Admission>,
        name: Option<Arc<str>>,
        f: Arc<F>,
        key: KeyFn<I>,
    ) -> Self
    where
        T: Send + Sync + 'static,
        E: Send + Sync + 'static,
    {
        Self {
            admission,
            name,
            f,
            key,
            jobs: Arc::new(Jobs::<T, E>(Mutex::default())),
            sleeps: Arc::default(),
        }
    }

    /// Names the operation in events.
    #[must_use]
    pub fn name(mut self, name: impl Into<Arc<str>>) -> Self {
        self.name = Some(name.into());
        self
    }
}

impl<I, F, Fut, T, E> Coalesced<I, F>
where
    F: Fn(I) -> Fut + Send + Sync + 'static,
    I: Send + 'static,
    Fut: Future<Output = Result<T, E>> + Send + 'static,
    T: Clone + Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    /// Joins the job in flight for this input's key, or starts one.
    ///
    /// Nothing happens before the first poll. The job runs as a tokio task, and
    /// the function is called once it is admitted.
    ///
    /// # Errors
    ///
    /// The returned future resolves to the outcome that every caller of the job
    /// shares: the function's error as [`Error::Task`] holding an `Arc<E>`, or
    /// what kept the job from finishing, such as [`Error::QueueFull`],
    /// [`Error::TimedOut`] or [`Error::Closed`]. Polled outside a tokio runtime,
    /// it resolves to [`Error::InvalidJobOptions`], because there is nowhere to
    /// run the job.
    ///
    /// # Panics
    ///
    /// The returned future panics if the function panicked: the panic is raised
    /// again in every caller. So is a panic in your code while the job was
    /// submitted, such as in `configure_group`. It also panics if it is polled
    /// after completion.
    pub fn call(&self, input: I) -> CoalescedCall<T, E> {
        self.call_with(input, JobOptions::new())
    }

    /// [`call`](Self::call) with an id, a start deadline and a cancellation token
    /// of this caller's own.
    ///
    /// # Errors
    ///
    /// As for [`call`](Self::call), and these are this caller's alone, while the
    /// job stays for the others:
    ///
    /// - [`Error::InvalidJobOptions`] for a priority or a cost: one job cannot
    ///   have two of either. Also for a deadline where nothing can time it: on
    ///   a runtime built without `enable_time`, unless the controller's clock
    ///   is one of your own that needs no tokio timer.
    /// - [`Error::DeadlineUnreachable`] if the job provably starts after this
    ///   caller's deadline. A job that has already started meets every deadline.
    /// - [`Error::TimedOut`] if the deadline passes before the job starts.
    /// - [`Error::Cancelled`] once this caller's token fires, with the stage the
    ///   job is in.
    ///
    /// # Panics
    ///
    /// As for [`call`](Self::call).
    pub fn call_with(&self, input: I, options: JobOptions) -> CoalescedCall<T, E> {
        let this = self.clone();
        CoalescedCall {
            state: State::New(Box::new(move || this.attach(input, options))),
        }
    }

    fn attach(self, input: I, options: JobOptions) -> Result<Attached<T, E>, Refusal> {
        let JobOptions {
            id,
            priority,
            cost,
            deadline,
            cancellation,
        } = options;
        let caller_id = id.unwrap_or_else(JobId::generate);
        let refuse = |refusal| {
            let (id, name) = (caller_id.clone(), self.name.clone());
            Err(self.admission.refuse(id, name, refusal))
        };
        if priority.is_some() || cost.is_some() {
            return refuse(Error::InvalidJobOptions {
                reason: "calls that share a job cannot set `priority` or `cost`".into(),
            });
        }
        let Ok(runtime) = Handle::try_current() else {
            return refuse(Error::InvalidJobOptions {
                reason: "a shared job runs as a task; call it from inside a tokio runtime".into(),
            });
        };
        if let Some(token) = cancellation.as_ref().filter(|token| token.is_cancelled()) {
            return Err(self.cancelled_before(caller_id, token.clone()));
        }
        let key = (self.key)(&input);
        let Ok(jobs) = Arc::clone(&self.jobs).downcast::<Jobs<T, E>>() else {
            unreachable!("`new` fixed the outcome types of this function")
        };

        // Without a deadline no clock is needed, and none is asked for: a
        // dynamic group would have to be made to know its clock.
        let clock = match deadline {
            Some(_) => Some(self.admission.timeline(&caller_id, self.name.as_ref())?),
            None => None,
        };
        // Each caller waits for its own deadline, so each one's runtime must be
        // able to: the engine sees only the call that starts the job.
        if clock
            .as_ref()
            .is_some_and(|clock| !self.sleeps.can_sleep(&**clock))
        {
            return refuse(Error::InvalidJobOptions {
                reason: "a deadline needs a tokio runtime with time enabled; call from inside one"
                    .into(),
            });
        }
        let mut start_by = deadline
            .zip(clock.as_ref())
            .and_then(|(deadline, clock)| deadline.resolve(clock.now()));
        let (caller, completer) = jobs.sit(&key, &caller_id, start_by, cancellation.as_ref());
        let job = Arc::clone(&caller.seat.job);
        if let Some(completer) = completer {
            let publisher = Publisher {
                seat: caller.seat.again(),
                completer: Some(completer),
            };
            let mut caller = Some(caller);
            let f = self.f;
            let work = async move { f(input).await };
            let start = Start {
                admission: self.admission.clone(),
                name: self.name,
                runtime,
            };
            start.run(publisher, &mut caller, work, deadline);
            let Some(caller) = caller else {
                return Err(Error::DeadlineUnreachable);
            };
            // As the engine resolved it when it took the job in.
            let start_by = job.callers.start_by(caller.number);
            return Ok(Attached::new(
                caller,
                cancellation,
                start_by,
                clock.as_deref(),
            ));
        }
        let watch = job.callers.watch();
        let waits = watch.filter(|watch| watch.started().is_none());
        if watch.is_some() && waits.is_none() {
            // A job that has started meets every deadline, even one already past.
            start_by = None;
        }
        let hopeless =
            start_by.is_some_and(|start_by| waits.is_some_and(|job| !job.may_start_by(start_by)));
        if hopeless {
            drop(caller);
            return refuse(Error::DeadlineUnreachable);
        }
        self.admission
            .announce_coalesced(self.name.clone(), job.id.clone(), caller_id);
        // The job's deadline is now the latest among its callers, this one included.
        if let Some(job) = waits {
            job.review();
        }
        Ok(Attached::new(
            caller,
            cancellation,
            start_by,
            clock.as_deref(),
        ))
    }

    /// Refuses a call whose token had fired before it began. The engine announces
    /// it as it announces a plain call: a job that ended before it was admitted.
    fn cancelled_before(self, caller_id: JobId, token: CancellationToken) -> Refusal {
        let stage = CancelStage::PreAdmission;
        let request = Request {
            options: JobOptions {
                id: Some(caller_id),
                cancellation: Some(token),
                ..JobOptions::new()
            },
            task_name: self.name,
            dedupe: None,
            callers: None,
        };
        // A job whose token has fired is never accepted; if it were, dropping it
        // here would take it out again.
        match self.admission.admit(request) {
            Err(refusal) => refusal,
            Ok(_) => Error::Cancelled { stage },
        }
    }
}

/// What it takes to start a shared job.
struct Start {
    admission: Arc<dyn Admission>,
    name: Option<Arc<str>>,
    runtime: Handle,
}

impl Start {
    /// Submits the job and runs it as a task. A refusal is published to every
    /// caller, except that an unreachable deadline only sends the first one away.
    fn run<T, E>(
        self,
        mut publisher: Publisher<T, E>,
        first: &mut Option<Caller<T, E>>,
        work: impl Future<Output = Result<T, E>> + Send + 'static,
        deadline: Option<StartDeadline>,
    ) where
        T: Send + Sync + 'static,
        E: Send + Sync + 'static,
    {
        let job = Arc::clone(&publisher.seat.job);
        let request = Request {
            options: JobOptions {
                id: Some(job.id.clone()),
                deadline,
                cancellation: Some(job.cancellation.clone()),
                ..JobOptions::new()
            },
            task_name: self.name.clone(),
            dedupe: None,
            callers: Some(Arc::clone(&job.callers)),
        };
        // Admission runs the caller's code, such as `configure_group`. If that
        // panics, those who joined hear of it as of a panic in the work.
        let admit = AssertUnwindSafe(|| self.admission.clone().admit(request));
        let admitted = match catch_unwind(admit) {
            Ok(admitted) => admitted,
            Err(panic) => {
                publisher.publish(Ending::Panicked(message(&*panic)));
                resume_unwind(panic);
            }
        };
        // The engine refuses the first caller's deadline alone if others have
        // joined, and the whole job if not.
        let refused = matches!(admitted, Err(Error::DeadlineUnreachable));
        if refused || job.callers.first_turned_away() {
            *first = None;
        }
        match admitted {
            Err(refusal) => publisher.publish(Ending::Outcome(Err(refusal.widen()))),
            Ok(admitted) => {
                // Whoever joined before the engine took the job in could not tell it.
                let watch = job.callers.watch();
                if let Some(watch) = watch.filter(|job| job.started().is_none()) {
                    watch.review();
                }
                let token = job.cancellation.clone();
                self.runtime.spawn(async move {
                    let mut run = Box::pin(Run::admitted(admitted, token, work));
                    let ending = poll_fn(|cx| {
                        let poll = AssertUnwindSafe(|| run.as_mut().poll_outcome(cx));
                        match catch_unwind(poll) {
                            Ok(polled) => polled.map(|outcome| Ending::Outcome(share(outcome))),
                            Err(panic) => Poll::Ready(Ending::Panicked(message(&*panic))),
                        }
                    })
                    .await;
                    // The slot is free again before anyone hears the outcome.
                    drop(run);
                    publisher.publish(ending);
                });
            }
        }
    }
}

fn share<T, E>(outcome: Result<Result<T, E>, Refusal>) -> Outcome<T, E> {
    match outcome {
        Ok(result) => result.map_err(|error| Error::Task(Arc::new(error))),
        Err(refusal) => Err(refusal.widen()),
    }
}

fn message(panic: &(dyn Any + Send)) -> Option<String> {
    let text = panic.downcast_ref::<&str>().map(ToString::to_string);
    text.or_else(|| panic.downcast_ref::<String>().cloned())
}

impl<T, E> Jobs<T, E> {
    /// Joins the job for `key`. With none in flight, adds one and returns the
    /// completer that its starter must use.
    #[allow(clippy::type_complexity)]
    fn sit(
        self: &Arc<Self>,
        key: &str,
        caller_id: &JobId,
        start_by: Option<Instant>,
        cancellation: Option<&CancellationToken>,
    ) -> (Caller<T, E>, Option<Completer<Ending<T, E>>>) {
        let mut jobs = self.lock();
        let seat = |job: &Arc<Shared<T, E>>| Seat {
            jobs: Arc::clone(self),
            key: key.to_owned(),
            job: Arc::clone(job),
        };
        // A job that the engine took out is over, even if it is still listed: the
        // engine says so before it announces the end, so nobody joins it after.
        let joined = jobs.get(key).and_then(|job| {
            let number = job.callers.attach(start_by, cancellation.cloned())?;
            Some((seat(job), number))
        });
        if let Some((seat, number)) = joined {
            return (Caller { seat, number }, None);
        }
        let (completer, ending) = completion::new();
        let job = Arc::new(Shared {
            id: caller_id.clone(),
            ending,
            cancellation: CancellationToken::new(),
            callers: Arc::default(),
        });
        let first = job.callers.attach(start_by, cancellation.cloned());
        let caller = Caller {
            seat: seat(&job),
            number: first.unwrap_or_default(),
        };
        jobs.insert(key.to_owned(), job);
        (caller, Some(completer))
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<String, Arc<Shared<T, E>>>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// A job's place in the map.
struct Seat<T, E> {
    jobs: Arc<Jobs<T, E>>,
    key: String,
    job: Arc<Shared<T, E>>,
}

impl<T, E> Seat<T, E> {
    /// The same place once more, for another holder.
    fn again(&self) -> Self {
        Self {
            jobs: Arc::clone(&self.jobs),
            key: self.key.clone(),
            job: Arc::clone(&self.job),
        }
    }

    /// Takes one caller off the job. The last one cancels it.
    fn leave(&self, number: u64) {
        let last = {
            let mut jobs = self.jobs.lock();
            let left = self.job.callers.detach(number);
            // Nobody can join a job that is over, or one that its last caller left.
            if left != Some(false) && jobs.get(&self.key).is_some_and(|job| self.is(job)) {
                jobs.remove(&self.key);
            }
            let Some(last) = left else { return };
            last
        };
        // A job that has not started hears of it now: it leaves the queue at once
        // if nobody wants it any more, and otherwise its deadline follows those
        // who are left.
        let watch = self.job.callers.watch();
        if let Some(job) = watch.filter(|job| job.started().is_none()) {
            job.review();
        }
        if last {
            self.job.cancellation.cancel();
        }
    }

    /// Takes the job off the map, so that the next call starts a new one.
    fn remove(&self) {
        let mut jobs = self.jobs.lock();
        if jobs.get(&self.key).is_some_and(|job| self.is(job)) {
            jobs.remove(&self.key);
        }
    }

    fn is(&self, job: &Arc<Shared<T, E>>) -> bool {
        Arc::ptr_eq(job, &self.job)
    }
}

/// Ends the shared job exactly once. Dropping it unpublished, as when the runtime
/// shuts down, leaves every caller with a cancellation.
struct Publisher<T, E> {
    seat: Seat<T, E>,
    completer: Option<Completer<Ending<T, E>>>,
}

impl<T, E> Publisher<T, E> {
    fn publish(&mut self, ending: Ending<T, E>) {
        // The job is over for the engine, so nobody can join it any more. Its
        // place in the map goes before the outcome does.
        self.seat.remove();
        if let Some(completer) = self.completer.take() {
            let _ = completer.complete(ending);
        }
    }
}

impl<T, E> Drop for Publisher<T, E> {
    fn drop(&mut self) {
        self.seat.remove();
    }
}

impl<T: Clone, E> Shared<T, E> {
    async fn outcome(&self) -> Outcome<T, E> {
        match self.ending.wait().await {
            Ok(Ending::Outcome(outcome)) => outcome.clone(),
            Ok(Ending::Panicked(message)) => repeat_panic(message.as_deref()),
            // The task went away with its runtime, in whatever stage the job was.
            Err(_) => Err(Error::Cancelled {
                stage: self.stage(),
            }),
        }
    }
}

impl<T, E> Shared<T, E> {
    /// The stage that a caller leaving now is in.
    fn stage(&self) -> CancelStage {
        let watch = self.callers.watch();
        watch.map_or(CancelStage::PreAdmission, Watch::stage)
    }
}

/// The work panicked for every caller, not only for the task that ran it.
#[allow(clippy::panic)]
fn repeat_panic(message: Option<&str>) -> ! {
    panic!(
        "the shared job panicked: {}",
        message.unwrap_or("no message")
    )
}

/// One caller's view of a shared job.
///
/// Dropping it detaches this caller only. When the last caller is gone, the job is
/// cancelled: removed at once if it has not started. A job never starts once
/// every caller has left, has a fired token or has a deadline that passed,
/// whether or not any of them was polled since.
///
/// Running work is not dropped by the caller that leaves last. It lives in a task
/// on the runtime of the call that started the job, and only that task can drop
/// it: the work is dropped, and its slot freed, when that runtime next runs the
/// task. So keep that runtime running, and expect a call made right after the
/// drop to find the slot still taken.
///
/// If the runtime that runs the job shuts down, the callers that remain get
/// [`Error::Cancelled`] with the stage the job was in.
#[must_use = "futures do nothing unless awaited"]
pub struct CoalescedCall<T, E> {
    state: State<T, E>,
}

enum State<T, E> {
    #[allow(clippy::type_complexity)]
    New(Box<dyn FnOnce() -> Result<Attached<T, E>, Refusal> + Send>),
    Attached(Attached<T, E>),
    Done,
}

struct Attached<T, E> {
    ending: BoxFuture<'static, Outcome<T, E>>,
    cancelled: Option<Pin<Box<WaitForCancellationFutureOwned>>>,
    deadline: Option<(Instant, BoxFuture<'static, ()>)>,
    caller: Caller<T, E>,
}

/// One attached caller, for as long as it exists.
struct Caller<T, E> {
    seat: Seat<T, E>,
    /// Its number among the job's callers.
    number: u64,
}

impl<T, E> Drop for Caller<T, E> {
    fn drop(&mut self) {
        self.seat.leave(self.number);
    }
}

impl<T: Clone + Send + Sync + 'static, E: Send + Sync + 'static> Attached<T, E> {
    fn new(
        caller: Caller<T, E>,
        cancellation: Option<CancellationToken>,
        start_by: Option<Instant>,
        clock: Option<&dyn Clock>,
    ) -> Self {
        let job = Arc::clone(&caller.seat.job);
        Self {
            ending: Box::pin(async move { job.outcome().await }),
            cancelled: cancellation.map(|token| Box::pin(token.cancelled_owned())),
            deadline: start_by
                .zip(clock)
                .map(|(at, clock)| (at, clock.sleep_until(at))),
            caller,
        }
    }
}

impl<T, E> Attached<T, E> {
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Outcome<T, E>> {
        let job = &self.caller.seat.job;
        let watch = job.callers.watch();
        if let Some((start_by, sleep)) = &mut self.deadline {
            let mut started = watch.and_then(Watch::started);
            let due = started.is_none() && sleep.as_mut().poll(cx).is_ready();
            if due {
                // A start at this very moment is still in time: let it happen first.
                // The engine starts the job only if a caller is in time for it.
                started = watch
                    .filter(|job| job.starts_now())
                    .and_then(Watch::started);
            }
            // A start after the deadline is somebody else's.
            let missed = started.map_or(due, |started| started > *start_by);
            if missed {
                let stage = TimeoutStage::QueueWait;
                // Unless the job ended before it ever started: then that is the outcome.
                return match self.ending.as_mut().poll(cx) {
                    Poll::Ready(outcome) if started.is_none() => Poll::Ready(outcome),
                    _ => Poll::Ready(Err(Error::TimedOut { stage })),
                };
            }
        }
        let ending = self.ending.as_mut().poll(cx);
        let cancelled = self.cancelled.as_mut();
        let cancelled = cancelled.is_some_and(|cancelled| cancelled.as_mut().poll(cx).is_ready());
        // Accepted, and never started: a job refused at submission keeps its
        // refusal, as a plain call does.
        let never_ran = watch.is_some_and(|job| job.started().is_none());
        match ending {
            // A token is its caller's own: if the job never started, what became
            // of it for the others does not answer a caller who cancelled.
            Poll::Ready(outcome) if !(cancelled && never_ran) => Poll::Ready(outcome),
            _ if cancelled => {
                let stage = job.stage();
                Poll::Ready(Err(Error::Cancelled { stage }))
            }
            _ => Poll::Pending,
        }
    }
}

impl<T, E> Future for CoalescedCall<T, E> {
    type Output = Result<T, Error<Arc<E>>>;

    /// Panics if the shared job panicked.
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        if matches!(self.state, State::New(_)) {
            if let State::New(attach) = std::mem::replace(&mut self.state, State::Done) {
                match attach() {
                    Ok(attached) => self.state = State::Attached(attached),
                    Err(refusal) => return Poll::Ready(Err(refusal.widen())),
                }
            }
        }
        let State::Attached(attached) = &mut self.state else {
            polled_after_completion()
        };
        let polled = attached.poll(cx);
        if polled.is_ready() {
            self.state = State::Done;
        }
        polled
    }
}

/// The caller broke the `Future` contract, as with any `async` block.
#[allow(clippy::panic)]
fn polled_after_completion() -> ! {
    panic!("`CoalescedCall` polled after completion")
}

impl<T, E> fmt::Debug for CoalescedCall<T, E> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = match &self.state {
            State::New(_) => "new",
            State::Attached(_) => "attached",
            State::Done => "done",
        };
        f.debug_struct("CoalescedCall")
            .field("state", &state)
            .finish()
    }
}

impl<I, F> Clone for Coalesced<I, F> {
    fn clone(&self) -> Self {
        Self {
            admission: Arc::clone(&self.admission),
            name: self.name.clone(),
            f: Arc::clone(&self.f),
            key: self.key.clone(),
            jobs: Arc::clone(&self.jobs),
            sleeps: Arc::clone(&self.sleeps),
        }
    }
}

impl<I, F> fmt::Debug for Coalesced<I, F> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Coalesced")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}
