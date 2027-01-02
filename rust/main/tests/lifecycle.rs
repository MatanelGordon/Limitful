//! LC: shutdown, in both modes and with a grace period.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{pin::pin, task::Poll, time::Duration};

use common::{LateClock, Log, MS, hold, must_not_run, ok, record, settle};
use futures::{future::join_all, poll};
use limitful::{
    CancelCause, CancelStage, ControllerEvent, ControllerState, Error, JobOutcome, ManualClock,
    Overflow, RateController, Shutdown,
};

const SECOND: Duration = Duration::from_secs(1);

fn cancelled<T, E>(stage: CancelStage) -> Result<T, Error<E>> {
    Err(Error::Cancelled { stage })
}

// LC-001, LC-005: a drain finishes everything accepted, then `closed` resolves
#[tokio::test]
async fn a_drain_finishes_queued_work() {
    let limit = RateController::builder(1).build().unwrap();
    let held = hold(&limit).await;
    let queued = [limit.spawn(ok()), limit.spawn(ok())];
    limit.close(Shutdown::Drain);
    {
        let mut closed = pin!(limit.closed());
        assert!(poll!(closed.as_mut()).is_pending());
    }
    held.finish(()).await;
    assert!(join_all(queued).await.iter().all(Result::is_ok));
    limit.closed().await;
    assert_eq!(limit.snapshot().state, ControllerState::Closed);
}

// LC-002, and LC-003 and LC-006 as D-248 changed them: cancel-pending cancels
// queued jobs, and without a grace period it drops running work at once
#[tokio::test]
async fn cancel_pending_stops_everything_without_a_grace_period() {
    let limit = RateController::builder(1).build().unwrap();
    let events = record(&limit);
    let held = hold(&limit).await;
    let queued = limit.spawn(must_not_run());
    limit.close(Shutdown::CancelPending);
    assert_eq!(queued.await, cancelled(CancelStage::Queued));
    assert_eq!(held.job.await, cancelled(CancelStage::Executing));
    limit.closed().await;
    let causes: Vec<_> = events
        .outcomes()
        .into_iter()
        .map(|(_, each)| each)
        .collect();
    let by_shutdown = |stage| JobOutcome::Cancelled {
        stage,
        cause: CancelCause::Shutdown,
    };
    assert_eq!(
        causes,
        [
            by_shutdown(CancelStage::Queued),
            by_shutdown(CancelStage::Executing)
        ]
    );
}

// D-248: running work gets the grace period, and not a moment more
#[tokio::test]
async fn running_work_gets_the_grace_period() {
    for finishes_in_time in [true, false] {
        let clock = ManualClock::new();
        let limit = RateController::builder(1)
            .graceful_shutdown_period(SECOND)
            .clock(clock.clone())
            .build()
            .unwrap();
        let held = hold(&limit).await;
        limit.close(Shutdown::CancelPending);
        clock.advance(SECOND.saturating_sub(MS)).await;
        assert!(!held.job.is_finished());
        if finishes_in_time {
            held.finish(()).await;
        } else {
            clock.advance(MS).await;
            assert_eq!(held.job.await, cancelled(CancelStage::Executing));
        }
        limit.closed().await;
    }
}

// D-248: when a drain's grace period ends, running work is dropped and the rest cancelled
#[tokio::test]
async fn a_drain_ends_with_its_grace_period() {
    let clock = ManualClock::new();
    let limit = RateController::builder(1)
        .graceful_shutdown_period(SECOND)
        .clock(clock.clone())
        .build()
        .unwrap();
    let held = hold(&limit).await;
    let queued = limit.spawn(ok());
    limit.close(Shutdown::Drain);
    clock.advance(SECOND.saturating_sub(MS)).await;
    assert_eq!(limit.snapshot().queued, 1);
    clock.advance(MS).await;
    assert_eq!(queued.await, cancelled(CancelStage::Queued));
    assert_eq!(held.job.await, cancelled(CancelStage::Executing));
    limit.closed().await;
}

// D-248 with a late timer: once the grace period is over nothing queued starts,
// whether or not the timer has run
#[tokio::test]
async fn nothing_starts_after_the_grace_period() {
    let clock = LateClock::new();
    let limit = RateController::builder(1)
        .graceful_shutdown_period(SECOND)
        .clock(clock.clone())
        .build()
        .unwrap();
    let held = hold(&limit).await;
    let mut queued = pin!(limit.run(must_not_run()));
    assert!(poll!(queued.as_mut()).is_pending());
    limit.close(Shutdown::Drain);
    settle().await; // the timer has looked, and sleeps
    clock.jump(SECOND * 10); // the period is over, and nothing wakes the timer
    held.finish(()).await;
    assert_eq!(limit.snapshot().in_flight, 0, "started after the period");
    let outcome = poll!(queued.as_mut());
    assert_eq!(outcome, Poll::Ready(cancelled(CancelStage::Queued)));
}

// D-248 with a late timer, for paced work: a job whose credits came back only
// after the grace period had ended does not start either
#[tokio::test]
async fn a_paced_job_does_not_start_after_the_grace_period() {
    let clock = LateClock::new();
    let strategy = limitful::ThroughputStrategy::FixedWindow;
    let pace = limitful::ThroughputController::builder(1, SECOND * 10, strategy)
        .graceful_shutdown_period(SECOND)
        .clock(clock.clone())
        .build()
        .unwrap();
    pace.run(ok()).await.unwrap(); // this window is used up
    let mut queued = pin!(pace.run(must_not_run()));
    assert!(poll!(queued.as_mut()).is_pending());
    pace.close(Shutdown::Drain);
    settle().await;
    clock.jump(SECOND * 30); // the period is over, and so is the window
    assert_eq!(pace.run(ok()).await, Err(Error::Closed)); // the controller looks
    let outcome = poll!(queued.as_mut());
    assert_eq!(outcome, Poll::Ready(cancelled(CancelStage::Queued)));
    pace.closed().await;
}

// D-248 without a runtime: a grace period that nothing can time is refused
// like a timeout, instead of letting work run on after it
#[test]
fn a_grace_period_without_a_runtime_is_refused_not_ignored() {
    let limit = RateController::builder(1)
        .graceful_shutdown_period(SECOND)
        .build()
        .unwrap();
    let outcome = futures::executor::block_on(limit.run(ok()));
    assert!(matches!(outcome, Err(Error::InvalidJobOptions { .. })));
    assert_eq!(limit.snapshot().totals.rejected, 1);
}

// LC-004: both modes refuse new work at once
#[tokio::test]
async fn both_modes_refuse_new_work() {
    for mode in [Shutdown::Drain, Shutdown::CancelPending] {
        let limit = RateController::builder(1).build().unwrap();
        limit.run(ok()).await.unwrap();
        limit.close(mode);
        assert_eq!(limit.run(ok()).await, Err(Error::Closed));
        assert_eq!(limit.spawn(ok()).await, Err(Error::Closed));
        assert!(!limit.can_start_now(&limitful::JobOptions::new()));
    }
}

// LC-010: cancel-pending during a drain cancels the queue, and the grace period
// still counts from the first call
#[tokio::test]
async fn a_drain_escalates() {
    let clock = ManualClock::new();
    let limit = RateController::builder(1)
        .graceful_shutdown_period(SECOND)
        .clock(clock.clone())
        .build()
        .unwrap();
    let states = Log::default();
    let sink = states.clone();
    limit
        .subscribe(move |event| {
            if let ControllerEvent::ControllerStateChanged { to, .. } = event {
                sink.push(*to);
            }
        })
        .detach();
    let held = hold(&limit).await;
    let queued = limit.spawn(ok());
    limit.close(Shutdown::Drain);
    clock.advance(SECOND / 2).await;
    limit.close(Shutdown::CancelPending);
    assert_eq!(queued.await, cancelled(CancelStage::Queued));
    assert!(!held.job.is_finished());
    clock.advance(SECOND / 2).await;
    assert_eq!(held.job.await, cancelled(CancelStage::Executing));
    limit.closed().await;
    assert_eq!(
        states.all(),
        [
            ControllerState::Running,
            ControllerState::Draining,
            ControllerState::Cancelling,
            ControllerState::Closed,
        ]
    );
}

// LC-011: a drain after cancel-pending restores nothing; repeats are harmless
#[tokio::test]
async fn a_later_drain_changes_nothing() {
    let limit = RateController::builder(1).build().unwrap();
    let held = hold(&limit).await;
    let queued = limit.spawn(ok());
    limit.close(Shutdown::CancelPending);
    limit.close(Shutdown::Drain);
    limit.close(Shutdown::CancelPending);
    assert_eq!(queued.await, cancelled(CancelStage::Queued));
    assert_eq!(held.job.await, cancelled(CancelStage::Executing));
    limit.closed().await;
    limit.close(Shutdown::Drain);
    limit.closed().await;
}

// The shutdown half of QA-019: callers outside the queue were never admitted
#[tokio::test]
async fn callers_outside_the_queue_are_refused_at_shutdown() {
    let limit = RateController::builder(1)
        .max_queued(1)
        .overflow(Overflow::Wait { max_waiting: 1 })
        .build()
        .unwrap();
    let held = hold(&limit).await;
    let queued = limit.spawn(ok());
    let waiting = limit.spawn(ok());
    limit.close(Shutdown::Drain);
    assert_eq!(waiting.await, Err(Error::Closed));
    held.finish(()).await;
    queued.await.unwrap();
}

#[tokio::test]
async fn an_unused_controller_closes_at_once_and_wakes_every_waiter() {
    let limit = RateController::builder(1).build().unwrap();
    let waiters: Vec<_> = (0..3)
        .map(|_| {
            let limit = limit.clone();
            tokio::spawn(async move { limit.closed().await })
        })
        .collect();
    limit.close(Shutdown::Drain);
    assert!(join_all(waiters).await.iter().all(Result::is_ok));
}
