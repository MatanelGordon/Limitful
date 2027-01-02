//! What the engine's timer tasks apply for jobs that nobody times themselves: a
//! queued or waiting job whose future is not polled, or has moved to another
//! runtime.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Wake, Waker},
    time::Duration,
};

use common::{MS, PATIENCE, forever, hold, ok, record, runtime, settle, threads, within};
use futures::poll;
use limitful::{
    BoxFuture, CancelStage, Clock, DynamicGroupController, Error, GroupPolicy, JobOptions,
    JobOutcome, ManualClock, Overflow, Quota, RateController, Shutdown, StartDeadline,
    ThroughputController, ThroughputStrategy, TimeoutStage,
};
use std::future::Future as _;
use tokio::time::{Instant, timeout};

const SECOND: Duration = Duration::from_secs(1);
const HOUR: Duration = Duration::from_secs(3600);
const FIXED: ThroughputStrategy = ThroughputStrategy::FixedWindow;

// QA-004, QA-013: a queued job whose time is up frees its place for the caller
// that waits outside, though nobody polls the job
#[tokio::test(start_paused = true)]
async fn an_overdue_job_nobody_polls_lets_the_waiting_caller_in() {
    let limit = RateController::builder(1)
        .max_queued(2)
        .overflow(Overflow::Wait { max_waiting: 1 })
        .pre_admission_timeout(SECOND * 5)
        .build()
        .unwrap();
    let held = hold(&limit).await;
    let ahead = limit.spawn(ok());
    let by_one_second = JobOptions::new().deadline(StartDeadline::within(SECOND));
    let mut overdue = pin!(limit.run_with(by_one_second, ok()));
    assert!(poll!(overdue.as_mut()).is_pending());
    let waiter = limit.spawn(ok());
    settle().await;
    assert_eq!(limit.snapshot().waiting_for_queue, 1);
    tokio::time::sleep(SECOND * 10).await;
    held.finish(()).await;
    ahead.await.unwrap();
    assert_eq!(waiter.await, Ok(()), "a place was free after 1 s of 5 s");
}

// QA-008, LC-001: a drain does not wait for a job whose limit passed and that
// nobody polls
#[tokio::test(start_paused = true)]
async fn a_drain_ends_although_nobody_polls_the_overdue_job() {
    let quota = Quota::Manual {
        capacity: 5,
        initial_credits: 1,
    };
    let pace = ThroughputController::builder(100, SECOND, FIXED)
        .quota(quota)
        .queue_wait_timeout(SECOND)
        .build()
        .unwrap();
    pace.run(ok()).await.unwrap();
    let events = record(&pace);
    let mut overdue = pin!(pace.run_with(JobOptions::new().id("late"), ok()));
    assert!(poll!(overdue.as_mut()).is_pending());
    pace.close(Shutdown::Drain);
    assert_eq!(timeout(HOUR, pace.closed()).await, Ok(()), "still draining");
    let stage = TimeoutStage::QueueWait;
    assert_eq!(
        events.outcomes(),
        [("late".to_owned(), JobOutcome::TimedOut { stage })]
    );
    assert_eq!(overdue.await, Err(Error::TimedOut { stage }));
}

// DGC-009: a group whose only job ran out of time is idle, though nobody polls
// that job
#[tokio::test(start_paused = true)]
async fn an_overdue_job_nobody_polls_does_not_keep_its_group() {
    let tenants = DynamicGroupController::builder(|_: &&'static str| {
        GroupPolicy::throughput(1, HOUR * 24, FIXED)
            .max_queued(4)
            .queue_wait_timeout(SECOND)
    })
    .idle_time_to_live(SECOND * 60)
    .max_active_groups(1)
    .build()
    .unwrap();
    tenants.run("acme", ok()).await.unwrap();
    let mut overdue = pin!(tenants.run("acme", ok()));
    assert!(poll!(overdue.as_mut()).is_pending());
    tokio::time::sleep(HOUR).await;
    assert_eq!(tenants.run("globex", ok()).await, Ok(()));
}

/// A paced job is submitted on one runtime and awaited on another.
fn a_moved_paced_job(drop_the_first: bool) {
    let pace = ThroughputController::builder(1, SECOND, FIXED)
        .build()
        .unwrap();
    let (first, second) = (runtime(false), runtime(true));
    let mut job = Box::pin(pace.run(ok()));
    first.block_on(async {
        pace.run(ok()).await.unwrap();
        assert!(poll!(job.as_mut()).is_pending());
        settle().await;
    });
    let kept = (!drop_the_first).then_some(first);
    let outcome = second.block_on(async { timeout(HOUR, job).await });
    drop(kept);
    assert_eq!(outcome, Ok(Ok(())), "its credit was back after 1 s");
}

// TC-001 across runtimes: a paced job that moved starts, though the runtime it
// came from is gone
#[test]
fn a_moved_paced_job_starts_when_its_first_runtime_is_gone() {
    within(PATIENCE, || a_moved_paced_job(true));
}

// TC-001 across runtimes: a paced job that moved starts, though the runtime it
// came from is alive and idle
#[test]
fn a_moved_paced_job_starts_while_its_first_runtime_is_idle() {
    within(PATIENCE, || a_moved_paced_job(false));
}

// D-248 across runtimes: the grace period ends for a job that moved to another
// runtime
#[test]
fn a_grace_period_ends_for_a_moved_job() {
    within(PATIENCE, || {
        let limit = RateController::builder(1)
            .graceful_shutdown_period(SECOND * 5)
            .build()
            .unwrap();
        let (first, second) = (runtime(false), runtime(true));
        let mut job = Box::pin(limit.run(forever()));
        first.block_on(async { assert!(poll!(job.as_mut()).is_pending()) });
        drop(first);
        let outcome = second.block_on(async {
            limit.close(Shutdown::CancelPending);
            timeout(HOUR, job).await
        });
        let stage = CancelStage::Executing;
        assert_eq!(outcome, Ok(Err(Error::Cancelled { stage })));
    });
}

// QA-008 across runtimes: a queued job whose own runtime is idle is taken out on
// time while another runtime has a job of the controller
#[test]
fn a_queued_job_of_an_idle_runtime_times_out_while_another_has_work() {
    within(PATIENCE, || {
        let limit = RateController::builder(1)
            .queue_wait_timeout(SECOND)
            .build()
            .unwrap();
        let events = record(&limit);
        let (idle, busy) = (runtime(false), runtime(true));
        let held = busy.block_on(hold(&limit));
        let mut job = Box::pin(limit.run_with(JobOptions::new().id("late"), ok()));
        idle.block_on(async { assert!(poll!(job.as_mut()).is_pending()) });
        busy.block_on(async {
            tokio::time::sleep(HOUR).await;
            assert_eq!(limit.snapshot().queued, 0, "taken out by the busy runtime");
            let stage = TimeoutStage::QueueWait;
            let told = ("late".to_owned(), JobOutcome::TimedOut { stage });
            assert!(events.outcomes().contains(&told));
            held.finish(()).await;
        });
        drop(idle);
    });
}

// QA-014 across runtimes: a timeout is not lost when the future that was
// accepted inside a runtime is awaited outside one
#[test]
fn a_timeout_fires_when_the_future_is_awaited_outside_a_runtime() {
    within(PATIENCE, || {
        let driven = threads(1);
        let limit = RateController::builder(1)
            .execution_timeout(MS * 50)
            .build()
            .unwrap();
        let mut job = Box::pin(limit.run(forever()));
        driven.block_on(async { assert!(poll!(job.as_mut()).is_pending()) });
        let outcome = futures::executor::block_on(job);
        let stage = TimeoutStage::Execution;
        assert_eq!(outcome, Err(Error::TimedOut { stage }));
    });
}

/// Counts the sleeps of its clock that are alive.
struct Counting(ManualClock, Arc<AtomicUsize>);
struct Alive(BoxFuture<'static, ()>, Arc<AtomicUsize>);

impl Clock for Counting {
    fn now(&self) -> Instant {
        self.0.now()
    }

    fn sleep_until(&self, until: Instant) -> BoxFuture<'static, ()> {
        self.1.fetch_add(1, Ordering::SeqCst);
        let mut alive = Alive(self.0.sleep_until(until), Arc::clone(&self.1));
        Box::pin(std::future::poll_fn(move |cx| alive.0.as_mut().poll(cx)))
    }
}

impl Drop for Alive {
    fn drop(&mut self) {
        self.1.fetch_sub(1, Ordering::SeqCst);
    }
}

// TC-024, D-166: queued jobs with a limit do not have a sleep each
#[tokio::test]
async fn queued_jobs_with_a_limit_share_one_sleep() {
    let alive = Arc::new(AtomicUsize::new(0));
    let pace = ThroughputController::builder(1, HOUR, FIXED)
        .clock(Counting(ManualClock::new(), Arc::clone(&alive)))
        .queue_wait_timeout(SECOND)
        .build()
        .unwrap();
    let jobs: Vec<_> = (0..101).map(|_| pace.spawn(ok())).collect();
    settle().await;
    assert_eq!(pace.snapshot().queued, 100);
    assert_eq!(alive.load(Ordering::SeqCst), 1, "for 100 queued jobs");
    drop(jobs);
}

/// A drain that is asked for on one runtime while the only queued job sits on
/// another one, which nobody drives.
fn a_drain_with_jobs_on_an_idle_runtime(grace: Option<Duration>, wait_first: bool) {
    let mut pace = ThroughputController::builder(1, HOUR * 24, FIXED);
    pace = match grace {
        Some(period) => pace.graceful_shutdown_period(period),
        None => pace.queue_wait_timeout(SECOND),
    };
    a_drain_of_an_idle_runtimes_job(&pace.build().unwrap(), wait_first);
}

/// `pace` starts one job a day: the second job of an idle runtime is queued
/// when another runtime drains.
fn a_drain_of_an_idle_runtimes_job(pace: &ThroughputController, wait_first: bool) {
    let (idle, main) = (runtime(false), runtime(true));
    let queued = idle.block_on(async {
        pace.run(ok()).await.unwrap();
        let job = pace.spawn(ok());
        settle().await;
        Some(job)
    });
    main.block_on(async {
        let mut closed = pin!(pace.closed());
        if wait_first {
            assert!(poll!(closed.as_mut()).is_pending());
        }
        pace.close(Shutdown::Drain);
        assert_eq!(timeout(HOUR, closed).await, Ok(()), "never closed");
    });
    assert_eq!(pace.snapshot().queued, 0);
    drop((queued, idle));
}

// D-248, LC-001 across runtimes: `closed` times the grace period itself, so an
// idle runtime cannot keep it waiting
#[test]
fn a_grace_period_ends_when_only_an_idle_runtime_has_jobs() {
    within(PATIENCE, || {
        a_drain_with_jobs_on_an_idle_runtime(Some(SECOND * 5), false);
    });
}

// D-248 across runtimes: also for a caller that asked for `closed` before the
// shutdown began
#[test]
fn a_grace_period_ends_for_a_caller_that_waited_before_the_shutdown() {
    within(PATIENCE, || {
        a_drain_with_jobs_on_an_idle_runtime(Some(SECOND * 5), true);
    });
}

// QA-008, D-248 across runtimes: a grace period does not keep `closed` from
// applying a limit that is due before the period ends
#[test]
fn a_limit_due_within_the_grace_period_is_applied_in_time() {
    within(PATIENCE, || {
        let pace = ThroughputController::builder(1, HOUR * 24, FIXED)
            .queue_wait_timeout(SECOND)
            .graceful_shutdown_period(HOUR * 2)
            .build()
            .unwrap();
        a_drain_of_an_idle_runtimes_job(&pace, false);
    });
}

// QA-008, LC-001 across runtimes: without a grace period, `closed` applies the
// queue-wait limit of a job on an idle runtime
#[test]
fn a_drain_applies_the_limit_of_a_job_on_an_idle_runtime() {
    within(PATIENCE, || {
        a_drain_with_jobs_on_an_idle_runtime(None, false);
    });
}

/// `closed` can be awaited in a task that moves between threads.
fn sendable(_: &impl Send) {}

// D-248: `closed` on a runtime without timers waits, and does not panic
#[test]
fn closed_can_be_awaited_without_a_time_driver() {
    within(PATIENCE, || {
        let limit = RateController::builder(1)
            .graceful_shutdown_period(SECOND * 5)
            .build()
            .unwrap();
        let (timed, mut job) = (runtime(false), Box::pin(limit.run(forever())));
        timed.block_on(async { assert!(poll!(job.as_mut()).is_pending()) });
        let bare = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        limit.close(Shutdown::Drain);
        bare.block_on(async {
            let mut closed = pin!(limit.closed());
            sendable(&closed);
            assert!(poll!(closed.as_mut()).is_pending());
            drop(job);
            closed.await;
        });
    });
}

// RC-004: sampling goes on while the only runtime with a job is a busy one,
// though an idle one still has its timer task
#[test]
fn sampling_goes_on_while_another_runtime_is_idle() {
    within(PATIENCE, || {
        let taken = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&taken);
        let limit = RateController::builder(8)
            .concurrency_sampler(move |_| {
                count.fetch_add(1, Ordering::SeqCst);
                Some(8)
            })
            .sample_interval(SECOND)
            .build()
            .unwrap();
        let (idle, busy) = (runtime(false), runtime(true));
        idle.block_on(async {
            limit.run(ok()).await.unwrap();
            settle().await;
        });
        let during = busy.block_on(async {
            limit.run(ok()).await.unwrap();
            settle().await;
            let before = taken.load(Ordering::SeqCst);
            tokio::time::sleep(SECOND * 60).await;
            taken.load(Ordering::SeqCst) - before
        });
        assert!(during >= 55, "{during} samples in 60 s");
        drop(idle);
    });
}

// D-116: where every submission is refused, nothing can start now
#[test]
fn nothing_can_start_now_where_every_job_is_refused() {
    let limit = RateController::builder(1)
        .execution_timeout(SECOND)
        .build()
        .unwrap();
    let options = JobOptions::new();
    assert!(!limit.can_start_now(&options));
    assert!(limit.estimated_start_at(&options).is_none());
    let refused = futures::executor::block_on(limit.run(ok()));
    assert!(matches!(refused, Err(Error::InvalidJobOptions { .. })));
    runtime(false).block_on(async { assert!(limit.can_start_now(&options)) });
}

/// A waker of a caller's own executor that panics.
struct Explodes;

impl Wake for Explodes {
    fn wake(self: Arc<Self>) {
        panic!("a waker of the caller panics");
    }
}

#[derive(Default)]
struct Noticed(AtomicUsize);

impl Wake for Noticed {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

// D-005: a waker that panics fails nobody else, and the other callers are woken
#[test]
fn a_waker_that_panics_leaves_no_other_caller_asleep() {
    let limit = RateController::builder(1).build().unwrap();
    let mut running = pin!(limit.run(forever()));
    let mut one = pin!(limit.run(ok()));
    let mut two = pin!(limit.run(ok()));
    let noticed = Arc::new(Noticed::default());
    let (bad, good) = (
        Waker::from(Arc::new(Explodes)),
        Waker::from(noticed.clone()),
    );
    let idle = &mut Context::from_waker(Waker::noop());
    assert!(running.as_mut().poll(idle).is_pending());
    assert!(
        one.as_mut()
            .poll(&mut Context::from_waker(&bad))
            .is_pending()
    );
    assert!(
        two.as_mut()
            .poll(&mut Context::from_waker(&good))
            .is_pending()
    );
    limit.close(Shutdown::CancelPending);
    assert_eq!(noticed.0.load(Ordering::SeqCst), 1);
}
