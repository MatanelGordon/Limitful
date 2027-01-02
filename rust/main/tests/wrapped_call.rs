//! When a wrapped function is called: once the job starts, and never for a job
//! that does not start.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    future::{Future, Ready, ready},
    panic::AssertUnwindSafe,
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};

use common::{hold, record};
use futures::{FutureExt, poll};
use limitful::{
    CancelStage, CancellationToken, Error, JobOptions, JobOutcome, ManualClock, RateController,
    Shutdown, TimeoutStage,
};

const SECOND: Duration = Duration::from_secs(1);

/// Counts the calls of a wrapped function's own body.
#[derive(Clone, Default)]
struct Calls(Arc<AtomicU32>);

impl Calls {
    fn count(&self) -> u32 {
        self.0.load(Ordering::SeqCst)
    }

    /// A plain function that returns a future: its body is the part that runs
    /// when the function is called, before anything is awaited.
    fn counted(&self) -> impl Fn(u32) -> Ready<Result<u32, &'static str>> + Send + Sync + 'static {
        let calls = self.clone();
        move |n| {
            calls.0.fetch_add(1, Ordering::SeqCst);
            ready(Ok(n * 2))
        }
    }
}

fn no_queue() -> RateController {
    RateController::builder(1).max_queued(0).build().unwrap()
}

// QA-001, R10-6: a job that is refused never ran any of the caller's code, in
// whichever way it was submitted
#[tokio::test]
async fn a_refused_call_never_calls_the_function() {
    let limit = no_queue();
    let held = hold(&limit).await;
    let calls = Calls::default();
    let send = limit.wrap(calls.counted());
    let options = || JobOptions::new().id("refused");

    assert_eq!(send.call(1).await, Err(Error::QueueFull));
    assert_eq!(send.call_with(1, options()).await, Err(Error::QueueFull));
    assert_eq!(send.spawn(1).await, Err(Error::QueueFull));
    assert_eq!(send.spawn_with(1, options()).await, Err(Error::QueueFull));
    let invalid = send.call_with(1, options().cost(2)).await;
    assert!(matches!(invalid, Err(Error::InvalidJobOptions { .. })));
    let keyed = send.clone().deduplicate_by(u32::to_string);
    assert_eq!(keyed.call(1).await, Err(Error::QueueFull));
    assert_eq!(calls.count(), 0, "a refused job ran the function's body");

    held.finish(()).await;
    limit.close(Shutdown::Drain);
    assert_eq!(send.call(1).await, Err(Error::Closed));
    assert_eq!(send.spawn(1).await, Err(Error::Closed));
    assert_eq!(calls.count(), 0);
}

// QA-008, QA-009, R10-6: a queued job that is cancelled or runs out of time
// never ran any of the caller's code
#[tokio::test]
async fn a_job_that_leaves_the_queue_never_calls_the_function() {
    let clock = ManualClock::new();
    let limit = RateController::builder(1)
        .queue_wait_timeout(SECOND)
        .clock(clock.clone())
        .build()
        .unwrap();
    let events = record(&limit);
    let held = hold(&limit).await;
    let calls = Calls::default();
    let send = limit.wrap(calls.counted());

    // The caller drops the future of a queued call.
    {
        let mut dropped = pin!(send.call(1));
        assert!(poll!(dropped.as_mut()).is_pending());
    }
    // A handle is cancelled.
    let handle = send.spawn(2);
    handle.cancel();
    let stage = CancelStage::Queued;
    assert_eq!(handle.await, Err(Error::Cancelled { stage }));
    // A token fires.
    let token = CancellationToken::new();
    let by_token = send.spawn_with(3, JobOptions::new().cancellation(token.clone()));
    token.cancel();
    assert_eq!(by_token.await, Err(Error::Cancelled { stage }));
    // The queue wait ends.
    let late = send.spawn(4);
    clock.advance(SECOND).await;
    let stage = TimeoutStage::QueueWait;
    assert_eq!(late.await, Err(Error::TimedOut { stage }));
    // Shutdown cancels what is queued.
    let pending = send.spawn(5);
    limit.close(Shutdown::CancelPending);
    assert!(matches!(pending.await, Err(Error::Cancelled { .. })));

    assert_eq!(calls.count(), 0, "a job that never started ran the body");
    drop(held);
    limit.closed().await;
    let started = events
        .outcomes()
        .iter()
        .filter(|(_, outcome)| *outcome == JobOutcome::Succeeded)
        .count();
    assert_eq!(started, 0);
}

// RC-012, R10-6: the function is called once per job, when the job starts: not
// when the call is made, and not while the job waits
#[tokio::test]
async fn the_function_is_called_when_the_job_starts() {
    let limit = RateController::builder(1).build().unwrap();
    let calls = Calls::default();
    let send = limit.wrap(calls.counted());

    // Making the call runs nothing, like an `async fn`.
    let idle = send.call(1);
    assert_eq!(calls.count(), 0);
    assert_eq!(idle.await, Ok(2));
    assert_eq!(calls.count(), 1);

    let held = hold(&limit).await;
    let mut inline = pin!(send.call(2));
    assert!(poll!(inline.as_mut()).is_pending());
    let spawned = send.spawn(3);
    tokio::task::yield_now().await;
    assert_eq!(calls.count(), 1, "a queued job ran the function's body");
    held.finish(()).await;
    assert_eq!(inline.await, Ok(4));
    assert_eq!(spawned.await, Ok(6));
    assert_eq!(calls.count(), 3);
}

// RC-012: the input of a job that never starts is dropped, not used
#[tokio::test]
async fn the_input_of_a_refused_call_is_dropped() {
    let limit = no_queue();
    let held = hold(&limit).await;
    let input = Arc::new(());
    let send = limit.wrap(|_: Arc<()>| ready(Ok::<_, &str>(())));
    assert_eq!(send.call(Arc::clone(&input)).await, Err(Error::QueueFull));
    assert_eq!(send.spawn(Arc::clone(&input)).await, Err(Error::QueueFull));
    assert_eq!(Arc::strong_count(&input), 1);
    held.finish(()).await;
}

// RC-007: a function that panics when it is called is a job that panicked: the
// slot is released and the outcome announced
#[tokio::test]
async fn a_function_that_panics_is_a_job_that_panicked() {
    fn explode(_: u32) -> Ready<Result<u32, &'static str>> {
        panic!("no future today")
    }
    fn assert_future<F: Future>(future: F) -> F {
        future
    }
    let limit = RateController::builder(1).build().unwrap();
    let events = record(&limit);
    let send = limit.wrap(explode);
    let job = assert_future(send.call(1));
    assert!(AssertUnwindSafe(job).catch_unwind().await.is_err());
    assert!(tokio::spawn(send.spawn(1)).await.unwrap_err().is_panic());
    let outcomes: Vec<_> = events.outcomes().into_iter().map(|(_, o)| o).collect();
    assert_eq!(outcomes, [JobOutcome::Panicked, JobOutcome::Panicked]);
    assert_eq!(limit.snapshot().in_flight, 0);
}
