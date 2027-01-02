//! What a job can count on from the runtime it is submitted on, and what its
//! caller learns when that runtime goes away.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    task::{Context, Waker},
    time::Duration,
};

use common::{forever, must_not_run, ok, record, runtime};
use limitful::{
    CancelCause, CancelStage, Error, JobOptions, JobOutcome, ManualClock, Overflow, RateController,
    StartDeadline, ThroughputController, ThroughputStrategy, TimeoutStage,
};

const SECOND: Duration = Duration::from_secs(1);

/// A runtime that can run tasks and cannot tell the time.
fn without_time() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
}

fn needs_time<T: std::fmt::Debug>(outcome: &Result<T, Error<std::convert::Infallible>>) -> bool {
    matches!(outcome, Err(Error::InvalidJobOptions { reason }) if reason.contains("time enabled"))
}

// QA-014, JO-008's rule (D-116): a timeout that the runtime cannot keep is
// refused at submission, as it is with no runtime at all, and never ignored
#[test]
fn a_timeout_on_a_runtime_without_time_is_refused_not_ignored() {
    without_time().block_on(async {
        let limit = RateController::builder(1)
            .execution_timeout(SECOND)
            .build()
            .unwrap();
        let events = record(&limit);
        assert!(needs_time(&limit.run(forever()).await));
        assert!(needs_time(&limit.spawn(forever()).await));
        assert_eq!(limit.snapshot().totals.rejected, 2);
        assert_eq!(events.outcomes(), [], "nothing was accepted");

        let timed = |build: fn(limitful::RateBuilder) -> limitful::RateBuilder| {
            build(RateController::builder(1)).build().unwrap()
        };
        let every_timed_option = [
            timed(|builder| builder.queue_wait_timeout(SECOND)),
            timed(|builder| builder.graceful_shutdown_period(SECOND)),
            timed(|builder| builder.concurrency_sampler(|_| None)),
            timed(|builder| {
                let wait = Overflow::UnboundedWait;
                builder.overflow(wait).pre_admission_timeout(SECOND)
            }),
        ];
        for limit in every_timed_option {
            assert!(needs_time(&limit.run(ok()).await), "{limit:?}");
        }
        let pace = ThroughputController::builder(5, SECOND, ThroughputStrategy::FixedWindow)
            .build()
            .unwrap();
        assert!(needs_time(&pace.run(ok()).await));

        // Nothing is timed here until a job brings a deadline.
        let untimed = RateController::builder(1).build().unwrap();
        untimed.run(ok()).await.unwrap();
        let deadline = JobOptions::new().deadline(StartDeadline::within(SECOND));
        assert!(needs_time(&untimed.run_with(deadline, ok()).await));
    });
}

// QA-014: a clock of your own needs no tokio timer, so its timeouts work on a
// runtime without time
#[test]
fn a_clock_of_its_own_needs_no_tokio_time() {
    without_time().block_on(async {
        let clock = ManualClock::new();
        let limit = RateController::builder(1)
            .execution_timeout(SECOND)
            .clock(clock.clone())
            .build()
            .unwrap();
        let job = limit.spawn(forever());
        clock.advance(SECOND).await;
        let stage = TimeoutStage::Execution;
        assert_eq!(job.await, Err(Error::TimedOut { stage }));
    });
}

// QA-009, QA-007: a job that was lost with its runtime reports the stage it was
// in, which for a job that was still waiting means that it never ran
#[test]
fn a_job_lost_with_its_runtime_reports_its_own_stage() {
    let mut cx = Context::from_waker(Waker::noop());
    let id = |id: &str| JobOptions::new().id(id);
    let cause = CancelCause::Caller;
    let other = runtime(false);

    let limit = RateController::builder(1).build().unwrap();
    let events = record(&limit);
    let mut holder = Box::pin(limit.run(forever()));
    assert!(holder.as_mut().poll(&mut cx).is_pending());
    let lost = runtime(false);
    let queued = lost.block_on(async { limit.spawn_with(id("queued"), must_not_run()) });
    drop(lost);
    let stage = CancelStage::Queued;
    assert_eq!(other.block_on(queued), Err(Error::Cancelled { stage }));
    let outcome = JobOutcome::Cancelled { stage, cause };
    assert_eq!(events.outcomes(), [("queued".to_owned(), outcome)]);

    // Work that had started is the one whose outcome nobody knows.
    drop(holder);
    let lost = runtime(false);
    let running = lost.block_on(async { limit.spawn_with(id("running"), forever()) });
    assert_eq!(limit.snapshot().in_flight, 1);
    drop(lost);
    let stage = CancelStage::Executing;
    assert_eq!(other.block_on(running), Err(Error::Cancelled { stage }));

    // A caller outside a full queue was never admitted, and a refusal stays one.
    let narrow = RateController::builder(1)
        .max_queued(0)
        .overflow(Overflow::Wait { max_waiting: 1 })
        .build()
        .unwrap();
    let events = record(&narrow);
    let mut holder = Box::pin(narrow.run(forever()));
    assert!(holder.as_mut().poll(&mut cx).is_pending());
    let lost = runtime(false);
    let (waiting, refused) = lost.block_on(async {
        let waiting = narrow.spawn_with(id("waiting"), must_not_run());
        (waiting, narrow.spawn(must_not_run()))
    });
    drop(lost);
    let stage = CancelStage::PreAdmission;
    assert_eq!(other.block_on(waiting), Err(Error::Cancelled { stage }));
    assert_eq!(other.block_on(refused), Err(Error::WaitingRoomFull));
    let outcome = JobOutcome::Cancelled { stage, cause };
    assert_eq!(events.outcomes(), [("waiting".to_owned(), outcome)]);
}
