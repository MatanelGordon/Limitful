//! What a job can count on from the runtime it is submitted on, and what its
//! caller learns when that runtime goes away.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    future::Future,
    sync::mpsc,
    task::{Context, Waker},
    time::Duration,
};

use common::{forever, must_not_run, ok, record, runtime};
use limitful::{
    CancelCause, CancelStage, DynamicGroupController, Error, GroupPolicy, JobOptions, JobOutcome,
    ManualClock, Overflow, RateController, StartDeadline, ThroughputController, ThroughputStrategy,
    TimeoutStage,
};

const SECOND: Duration = Duration::from_secs(1);

/// Runs `test` on a runtime that can run tasks and cannot tell the time.
///
/// A timeout that is silently off would leave the test waiting for ever, and
/// this runtime has no timer to stop it with: it runs on a thread of its own,
/// and the wait for that thread is what ends.
fn without_time<F>(test: impl FnOnce() -> F + Send + 'static)
where
    F: Future<Output = ()>,
{
    let (done, finished) = mpsc::channel();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(test());
        let _ = done.send(());
    });
    let finished = finished.recv_timeout(SECOND * 20);
    assert!(finished.is_ok(), "the test panicked or never ended");
}

fn needs_time<T, E>(outcome: &Result<T, Error<E>>) -> bool {
    matches!(outcome, Err(Error::InvalidJobOptions { reason }) if reason.contains("time enabled"))
}

// QA-014, JO-008's rule (D-116): a timeout that the runtime cannot keep is
// refused at submission, as it is with no runtime at all, and never ignored
#[test]
fn a_timeout_on_a_runtime_without_time_is_refused_not_ignored() {
    without_time(|| async {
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
        // A group of a dynamic controller is timed like a controller of its own.
        let paced = |_: &u8| {
            GroupPolicy::throughput(5, SECOND, ThroughputStrategy::FixedWindow).max_queued(10)
        };
        let tenants = DynamicGroupController::builder(paced)
            .idle_time_to_live(SECOND * 60)
            .max_active_groups(4)
            .build()
            .unwrap();
        assert!(needs_time(&tenants.run(1, ok()).await));

        // Nothing is timed here until a job brings a deadline.
        let untimed = RateController::builder(1).build().unwrap();
        untimed.run(ok()).await.unwrap();
        let deadline = JobOptions::new().deadline(StartDeadline::within(SECOND));
        assert!(needs_time(&untimed.run_with(deadline, ok()).await));
    });
}

// QA-014, D-252 (R05b-8): a call that shares a job is refused like a plain one
// when its deadline cannot be timed where it is made, whether it would start
// the job or join one
#[test]
fn a_shared_call_with_a_deadline_needs_time_too() {
    let within = || JobOptions::new().deadline(StartDeadline::within(SECOND));
    let share = |limit: &RateController| {
        limit
            .wrap(|n: u32| async move {
                std::future::pending::<()>().await;
                Ok::<_, std::convert::Infallible>(n)
            })
            .share_job_by(u32::to_string)
    };

    // The first caller, which would start the job.
    without_time(move || async move {
        let limit = RateController::builder(1).build().unwrap();
        let events = record(&limit);
        let load = share(&limit);
        assert!(needs_time(&load.call_with(1, within()).await));
        assert_eq!(limit.snapshot().totals.rejected, 1);
        assert_eq!(limit.snapshot().in_flight, 0);
        assert_eq!(events.outcomes(), [], "no job was made");
    });

    // A caller that joins: the job lives on a runtime that has time, and only
    // the joiner's has none.
    for queued in [false, true] {
        let timed = runtime(false);
        let limit = RateController::builder(1).build().unwrap();
        let mut cx = Context::from_waker(Waker::noop());
        let mut holder = Box::pin(limit.run(forever()));
        if queued {
            assert!(holder.as_mut().poll(&mut cx).is_pending());
        }
        let load = share(&limit);
        let mut job = Box::pin(load.call(1));
        timed.block_on(async { assert!(futures::poll!(job.as_mut()).is_pending()) });
        assert_eq!(limit.snapshot().queued, usize::from(queued));
        let joiner = load.clone();
        without_time(move || async move {
            assert!(needs_time(&joiner.call_with(1, within()).await));
            // Without a deadline there is nothing to time, and the caller joins.
            let mut joined = std::pin::pin!(joiner.call(1));
            assert!(futures::poll!(joined.as_mut()).is_pending());
        });
        assert_eq!(limit.snapshot().totals.rejected, 1);
        drop((job, holder));
    }
}

// QA-014: a clock of your own needs no tokio timer, so its timeouts work on a
// runtime without time
#[test]
fn a_clock_of_its_own_needs_no_tokio_time() {
    without_time(|| async {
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
    let queued = {
        let _inside = lost.enter();
        limit.spawn_with(id("queued"), must_not_run())
    };
    drop(lost);
    let stage = CancelStage::Queued;
    assert_eq!(other.block_on(queued), Err(Error::Cancelled { stage }));
    let outcome = JobOutcome::Cancelled { stage, cause };
    assert_eq!(events.outcomes(), [("queued".to_owned(), outcome)]);

    // Work that had started is the one whose outcome nobody knows.
    drop(holder);
    let lost = runtime(false);
    let running = {
        let _inside = lost.enter();
        limit.spawn_with(id("running"), forever())
    };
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
    let mut holder = std::pin::pin!(narrow.run(forever()));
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
