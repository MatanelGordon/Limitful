//! Timers across runtimes. A job's own timers run where its future is polled,
//! and what the engine times for everybody never depends on a runtime that is
//! idle, blocked or gone.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{pin::pin, sync::mpsc, time::Duration};

use common::{Log, forever, ok, record, runtime};
use futures::poll;
use limitful::{
    CancelStage, Error, ManualClock, RateController, Shutdown, ThroughputController,
    ThroughputStrategy, TimeoutStage,
};

const SECOND: Duration = Duration::from_secs(1);
const HOUR: Duration = Duration::from_secs(3600);

fn timed_out<T, E>(stage: TimeoutStage) -> Result<T, Error<E>> {
    Err(Error::TimedOut { stage })
}

fn timed(concurrency: usize) -> RateController {
    RateController::builder(concurrency)
        .execution_timeout(SECOND)
        .build()
        .unwrap()
}

// QA-014 across runtimes (INV-12): a job's timeout is timed by the task that
// awaits it. A runtime that is alive but that nobody drives cannot delay it
#[test]
fn a_timeout_fires_while_another_runtime_is_idle() {
    let limit = timed(4);
    let idle = runtime(false);
    // As a synchronous wrapper does: one call, then the runtime is kept.
    idle.block_on(limit.run(ok())).unwrap();
    let busy = runtime(true);
    let outcome = busy.block_on(async { tokio::time::timeout(HOUR, limit.run(forever())).await });
    assert_eq!(outcome, Ok(timed_out(TimeoutStage::Execution)));
    drop(idle);
}

// QA-014 across runtimes: a runtime that goes away because its thread panics
// takes nobody else's timeout with it
#[test]
fn a_timeout_survives_a_runtime_dropped_by_a_panic() {
    let limit = timed(4);
    let (ready, is_ready) = mpsc::channel();
    let (go, gone) = mpsc::channel::<()>();
    let doomed = std::thread::spawn({
        let limit = limit.clone();
        move || {
            let first = runtime(false);
            first.block_on(async {
                limit.spawn(forever()).detach();
                tokio::task::yield_now().await;
                ready.send(()).unwrap();
                gone.recv().unwrap();
                panic!("unrelated");
            });
        }
    });
    is_ready
        .recv_timeout(Duration::from_secs(20))
        .expect("the first job runs");
    let healthy = runtime(true);
    let mut job = Box::pin(limit.run(forever()));
    healthy.block_on(async { assert!(poll!(job.as_mut()).is_pending()) });
    go.send(()).unwrap();
    assert!(doomed.join().is_err(), "the thread panicked");
    let outcome = healthy.block_on(async { tokio::time::timeout(HOUR, job).await });
    assert_eq!(outcome, Ok(timed_out(TimeoutStage::Execution)));
}

// QA-014 across runtimes: a job keeps its timeout when its future moves to
// another runtime and the one it was submitted on goes away
#[test]
fn a_job_polled_on_another_runtime_keeps_its_timeout() {
    let limit = timed(1);
    let (first, second) = (runtime(false), runtime(true));
    let mut job = Box::pin(limit.run(forever()));
    first.block_on(async { assert!(poll!(job.as_mut()).is_pending()) });
    drop(first);
    let outcome = second.block_on(async { tokio::time::timeout(HOUR, job).await });
    assert_eq!(outcome, Ok(timed_out(TimeoutStage::Execution)));
}

// D-116 for timers: a job whose timeout nothing can time is refused, also when
// an earlier call came from a runtime, which is gone by now
#[test]
fn a_timeout_is_refused_when_the_only_runtime_is_gone() {
    let limit = timed(1);
    let gone = runtime(false);
    gone.block_on(limit.run(ok())).unwrap();
    drop(gone);
    let outcome = futures::executor::block_on(limit.run(ok()));
    assert!(
        matches!(outcome, Err(Error::InvalidJobOptions { .. })),
        "accepted with a timeout that nothing can time: {outcome:?}"
    );
    assert_eq!(limit.snapshot().totals.rejected, 1);
}

// TC-001 across runtimes (INV-1): a paced job starts when its credits are back,
// though a runtime that used the controller before is alive and idle
#[test]
fn a_paced_job_starts_while_another_runtime_is_idle() {
    let clock = ManualClock::new();
    let pace = ThroughputController::builder(1, SECOND, ThroughputStrategy::FixedWindow)
        .clock(clock.clone())
        .build()
        .unwrap();
    let idle = runtime(false);
    idle.block_on(async {
        pace.run(ok()).await.unwrap();
        // This one waits for the next window, on a runtime that nobody drives:
        // the engine's timer for it is a task of `idle`.
        pace.spawn(ok()).detach();
        tokio::task::yield_now().await;
    });
    let busy = runtime(false);
    let started = busy.block_on(async {
        let mut job = pin!(pace.run(ok()));
        assert!(poll!(job.as_mut()).is_pending());
        // Two windows later both waiting jobs have had their turn.
        clock.advance(SECOND * 2).await;
        poll!(job.as_mut())
    });
    assert_eq!(started, std::task::Poll::Ready(Ok(())));
    drop(idle);
}

// D-248 across runtimes: the grace period ends on time for work on a runtime
// that is driven, though the engine's timer was first a task of an idle one
#[test]
fn a_grace_period_ends_while_another_runtime_is_idle() {
    let limit = RateController::builder(4)
        .execution_timeout(HOUR * 2)
        .graceful_shutdown_period(SECOND * 5)
        .build()
        .unwrap();
    let events: Log<_> = record(&limit);
    let idle = runtime(false);
    idle.block_on(async {
        let mut job = pin!(limit.run(forever()));
        assert!(poll!(job.as_mut()).is_pending());
        tokio::task::yield_now().await;
    });
    let busy = runtime(true);
    let outcome = busy.block_on(async {
        let job = limit.spawn(forever());
        tokio::task::yield_now().await;
        limit.close(Shutdown::CancelPending);
        let closed = tokio::time::timeout(HOUR, limit.closed()).await;
        assert_eq!(
            closed,
            Ok(()),
            "not closed an hour after a 5 s grace period"
        );
        job.await
    });
    let stage = CancelStage::Executing;
    assert_eq!(outcome, Err(Error::Cancelled { stage }));
    assert_eq!(events.outcomes().len(), 2);
    drop(idle);
}
