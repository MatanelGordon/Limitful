//! Gates and recorders shared by the behavior tests. Nothing here sleeps: the
//! only real time is the watchdog of [`within`], which no passing test reaches.
#![allow(
    dead_code,
    unreachable_pub,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic
)]

use std::{
    convert::Infallible,
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    task::{Context, Poll},
    thread,
    time::Duration,
};

use limitful::{
    Clock, Controller, ControllerEvent, DynamicGroupController, DynamicKey, JobHandle, JobOutcome,
    RateController, Subscription, ThroughputController,
};
use tokio::{sync::oneshot, time::Instant};

pub const MS: std::time::Duration = std::time::Duration::from_millis(1);

/// A job held open until the test releases it.
pub struct Held<T = ()> {
    pub job: JobHandle<T, Infallible>,
    release: Option<oneshot::Sender<T>>,
}

impl<T: Send + 'static> Held<T> {
    pub fn release(&mut self, value: T) {
        let _ = self.release.take().expect("released once").send(value);
    }

    pub async fn finish(mut self, value: T) -> T {
        self.release(value);
        self.job.await.expect("the held job succeeds")
    }
}

/// Starts a job and returns once it is running.
pub async fn hold(limit: &RateController) -> Held {
    let (started, running) = oneshot::channel();
    let (release, held) = oneshot::channel();
    let job = limit.spawn(async move {
        let _ = started.send(());
        let _ = held.await;
        Ok(())
    });
    running.await.expect("the job starts");
    Held {
        job,
        release: Some(release),
    }
}

/// [`hold`] for any controller, such as one group of a dynamic controller.
pub async fn hold_in(limit: &impl Controller) -> Held {
    let (started, running) = oneshot::channel();
    let (release, held) = oneshot::channel();
    let job = limit.spawn(async move {
        let _ = started.send(());
        let _ = held.await;
        Ok(())
    });
    running.await.expect("the job starts");
    Held {
        job,
        release: Some(release),
    }
}

/// Counts how many jobs are inside the work function at once.
#[derive(Clone, Default)]
pub struct Meter(Arc<(AtomicUsize, AtomicUsize)>);

impl Meter {
    pub async fn measure<T>(&self, work: impl Future<Output = T>) -> T {
        struct Leave<'a>(&'a AtomicUsize);
        impl Drop for Leave<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        let now = self.0.0.fetch_add(1, Ordering::SeqCst) + 1;
        let _leave = Leave(&self.0.0);
        self.0.1.fetch_max(now, Ordering::SeqCst);
        work.await
    }

    pub fn current(&self) -> usize {
        self.0.0.load(Ordering::SeqCst)
    }

    pub fn peak(&self) -> usize {
        self.0.1.load(Ordering::SeqCst)
    }
}

/// A list tests append to from anywhere.
#[derive(Debug)]
pub struct Log<T>(Arc<Mutex<Vec<T>>>);

impl<T> Clone for Log<T> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T> Default for Log<T> {
    fn default() -> Self {
        Self(Arc::default())
    }
}

impl<T: Clone> Log<T> {
    pub fn push(&self, value: T) {
        self.0.lock().unwrap().push(value);
    }

    pub fn all(&self) -> Vec<T> {
        self.0.lock().unwrap().clone()
    }
}

/// Every event of a controller, in order.
pub fn record(limit: &impl Observed) -> Log<ControllerEvent> {
    let log = Log::default();
    let sink = log.clone();
    limit.listen(move |event| sink.push(event.clone())).detach();
    log
}

pub trait Observed {
    fn listen(&self, listener: impl Fn(&ControllerEvent) + Send + Sync + 'static) -> Subscription;
}

impl Observed for RateController {
    fn listen(&self, listener: impl Fn(&ControllerEvent) + Send + Sync + 'static) -> Subscription {
        self.subscribe(listener)
    }
}

impl Observed for ThroughputController {
    fn listen(&self, listener: impl Fn(&ControllerEvent) + Send + Sync + 'static) -> Subscription {
        self.subscribe(listener)
    }
}

impl<K: DynamicKey> Observed for DynamicGroupController<K> {
    fn listen(&self, listener: impl Fn(&ControllerEvent) + Send + Sync + 'static) -> Subscription {
        self.subscribe(listener)
    }
}

impl Log<ControllerEvent> {
    /// The outcome of each finished job, by id.
    pub fn outcomes(&self) -> Vec<(String, JobOutcome)> {
        let finished = |event| match event {
            ControllerEvent::JobFinished {
                job_id, outcome, ..
            } => Some((job_id.to_string(), outcome)),
            _ => None,
        };
        self.all().into_iter().filter_map(finished).collect()
    }
}

// Awaited by most test files; the lint fires in those that do not use it.
#[allow(clippy::unused_async)]
pub async fn ok() -> Result<(), Infallible> {
    Ok(())
}

/// Work that never ends by itself.
pub async fn forever() -> Result<(), Infallible> {
    std::future::pending().await
}

/// A runtime of its own, for tests about what happens when one goes away.
pub fn runtime(paused: bool) -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(paused)
        .build()
        .expect("a runtime")
}

/// A clock that a test moves without waking anybody, so that the engine's timer
/// is late and only the time of the next submission or completion counts.
#[derive(Clone)]
pub struct LateClock(Arc<Mutex<Instant>>);

impl LateClock {
    pub fn new() -> Self {
        Self(Arc::new(Mutex::new(Instant::now())))
    }

    pub fn jump(&self, by: std::time::Duration) {
        *self.0.lock().unwrap() += by;
    }
}

impl Clock for LateClock {
    fn now(&self) -> Instant {
        *self.0.lock().unwrap()
    }

    fn sleep_until(&self, _: Instant) -> limitful::BoxFuture<'static, ()> {
        Box::pin(std::future::pending())
    }
}

/// Lets every task that is ready run, the engine's timer among them.
pub async fn settle() {
    for _ in 0..32 {
        tokio::task::yield_now().await;
    }
}

/// Whether the job with this id was ever put in the queue.
pub fn was_queued(events: &Log<ControllerEvent>, id: &str) -> bool {
    events.all().iter().any(|event| {
        matches!(event, ControllerEvent::JobQueued { job_id, .. } if job_id.to_string() == id)
    })
}

/// Panics when it is dropped, unless its thread is unwinding already.
pub struct Bomb;

impl Drop for Bomb {
    fn drop(&mut self) {
        assert!(std::thread::panicking(), "a destructor panics");
    }
}

/// Work that succeeds at once, and panics when it is dropped afterwards.
pub struct ExplodesWhenDropped(pub Bomb);

impl Future for ExplodesWhenDropped {
    type Output = Result<(), Infallible>;

    fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
        Poll::Ready(Ok(()))
    }
}

/// Attaches a listener that detaches itself at its first event. The hub then
/// holds the last reference to it, and dropping it panics.
pub fn listen_once_then_explode(limit: &impl Observed) {
    let slot: Arc<Mutex<Option<Subscription>>> = Arc::default();
    let (mine, bomb) = (Arc::clone(&slot), Bomb);
    let subscription = limit.listen(move |_| {
        let _bomb = &bomb;
        drop(mine.lock().unwrap().take());
    });
    *slot.lock().unwrap() = Some(subscription);
}

/// Work that fails the test if it is ever polled.
#[allow(clippy::unused_async)]
pub async fn must_not_run() -> Result<(), ()> {
    panic!("this job must never run")
}

/// How long a test that may hang is given. Far more than any of them needs.
pub const PATIENCE: Duration = Duration::from_secs(120);

/// Runs `test` on a thread of its own and fails if it has not ended in time, so
/// that a hang fails one test instead of blocking the whole run.
pub fn within<T: Send + 'static>(limit: Duration, test: impl FnOnce() -> T + Send + 'static) -> T {
    within_on(thread::Builder::new(), limit, test)
}

/// [`within`] on a thread the caller describes, for a test that needs a stack
/// of a certain size.
pub fn within_on<T: Send + 'static>(
    thread: thread::Builder,
    limit: Duration,
    test: impl FnOnce() -> T + Send + 'static,
) -> T {
    let (done, finished) = mpsc::channel();
    let run = move || {
        let _ = done.send(catch_unwind(AssertUnwindSafe(test)));
    };
    drop(thread.spawn(run).expect("a thread"));
    let ended = finished.recv_timeout(limit);
    match ended.unwrap_or_else(|_| panic!("still running after {limit:?}")) {
        Ok(value) => value,
        Err(panic) => resume_unwind(panic),
    }
}

/// A runtime with several worker threads, for tests that race on purpose.
pub fn threads(workers: usize) -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .build()
        .expect("a runtime")
}
