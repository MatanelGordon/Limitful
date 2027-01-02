//! TC: what `ThroughputController` promises about starts over time.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{convert::Infallible, future::pending, pin::pin, time::Duration};

use common::{LateClock, Log, MS, must_not_run, ok, record, runtime, was_queued};
use futures::{FutureExt, future::join_all, poll};
use limitful::{
    CancelStage, CancellationToken, ConfigError, ControllerEvent, ControllerState, Error,
    EstimateBasis, JobOptions, ManualClock, Overflow, Pacing, Quota, QuotaAdjustment,
    QuotaAdjustmentError, Shutdown, Start, StartDeadline, ThroughputBuilder, ThroughputController,
    ThroughputStrategy, ThroughputUpdate, TimeoutStage, UpdateError,
};
use tokio::time::Instant;

const SECOND: Duration = Duration::from_secs(1);
const FIXED: ThroughputStrategy = ThroughputStrategy::FixedWindow;
const SLIDING: ThroughputStrategy = ThroughputStrategy::SlidingWindow;

fn per_second(limit: u32, strategy: ThroughputStrategy) -> ThroughputBuilder {
    ThroughputController::builder(limit, SECOND, strategy)
}

fn cost(cost: u32) -> JobOptions {
    JobOptions::new().cost(cost)
}

/// Submits one job per cost at once and returns when each started, in ms.
async fn starts(pace: &ThroughputController, costs: &[u32]) -> Vec<u128> {
    let zero = Instant::now();
    let now = || async move { Ok::<_, Infallible>(zero.elapsed().as_millis()) };
    let jobs = costs.iter().map(|&each| pace.run_with(cost(each), now()));
    join_all(jobs)
        .await
        .into_iter()
        .map(Result::unwrap)
        .collect()
}

// TC-001
#[tokio::test(start_paused = true)]
async fn a_fixed_window_fills_and_resets() {
    let pace = per_second(2, FIXED).build().unwrap();
    assert_eq!(starts(&pace, &[1; 5]).await, [0, 0, 1000, 1000, 2000]);
}

// TC-002
#[tokio::test(start_paused = true)]
async fn a_sliding_window_waits_for_old_starts_to_leave() {
    let pace = per_second(2, SLIDING).build().unwrap();
    pace.run(ok()).await.unwrap();
    tokio::time::advance(MS * 600).await;
    assert_eq!(starts(&pace, &[1; 4]).await, [0, 400, 1000, 1400]);
}

// TC-003
#[tokio::test(start_paused = true)]
async fn a_token_bucket_bursts_then_refills() {
    let bucket = |start| ThroughputStrategy::token_bucket(3, start);
    let full = per_second(2, bucket(Start::Full)).build().unwrap();
    assert_eq!(starts(&full, &[1; 5]).await, [0, 0, 0, 500, 1000]);
    let one = per_second(2, bucket(Start::Tokens(1))).build().unwrap();
    assert_eq!(starts(&one, &[1; 2]).await, [0, 500]);
    let empty = per_second(2, bucket(Start::Empty)).build().unwrap();
    assert_eq!(starts(&empty, &[3]).await, [1500]);
}

// TC-005, TC-016's order half: cost defaults to one, and a cheap job does not
// overtake an expensive one
#[tokio::test(start_paused = true)]
async fn costs_are_spent_in_queue_order() {
    let pace = per_second(10, FIXED).build().unwrap();
    assert_eq!(starts(&pace, &[7, 6, 1]).await, [0, 1000, 1000]);
}

// TC-006: nothing refunds a started job
#[tokio::test(start_paused = true)]
async fn a_started_job_is_never_refunded() {
    let pace = per_second(3, FIXED).build().unwrap();
    pace.run(ok()).await.unwrap();
    pace.run(async { Err::<(), _>("failed") })
        .await
        .unwrap_err();
    {
        let mut dropped = pin!(pace.run(pending::<Result<(), Infallible>>()));
        assert!(poll!(dropped.as_mut()).is_pending());
    }
    assert_eq!(pace.snapshot().credits_available, 0);
    assert_eq!(starts(&pace, &[1]).await, [1000]);
}

// TC-007, TC-008: impossible costs never enter the queue
#[tokio::test]
async fn impossible_costs_are_refused() {
    let bucket = ThroughputStrategy::token_bucket(3, Start::Empty);
    let quota = Quota::Manual {
        capacity: 2,
        initial_credits: 0,
    };
    for (pace, most) in [
        (per_second(5, FIXED), 5),
        (per_second(5, SLIDING), 5),
        (per_second(5, bucket), 3),
        (per_second(5, FIXED).quota(quota), 2),
    ] {
        let pace = pace.build().unwrap();
        for impossible in [0, most + 1, u32::MAX] {
            let refused = pace.run_with(cost(impossible), ok()).await;
            assert!(matches!(refused, Err(Error::InvalidJobOptions { .. })));
            assert!(pace.estimated_start_at(&cost(impossible)).is_none());
        }
        assert_eq!(pace.snapshot().queued, 0);
    }
}

// TC-009 and TC-010 are blocked; this is Rust's documented choice for them
#[tokio::test(start_paused = true)]
async fn smooth_pacing_spaces_starts_by_cost_from_the_real_start() {
    let pace = per_second(10, FIXED)
        .pacing(Pacing::Smooth)
        .build()
        .unwrap();
    assert_eq!(starts(&pace, &[1, 3, 1]).await, [0, 100, 400]);
    tokio::time::advance(SECOND * 5).await;
    // The idle time is not made up for with a burst.
    assert_eq!(starts(&pace, &[1, 1]).await, [0, 100]);
}

// TC-011: the stricter of pacing and minimum spacing wins
#[tokio::test(start_paused = true)]
async fn minimum_spacing_is_its_own_gate() {
    let pace = per_second(10, SLIDING)
        .pacing(Pacing::Smooth)
        .minimum_start_spacing(MS * 250)
        .build()
        .unwrap();
    assert_eq!(starts(&pace, &[1, 4, 1]).await, [0, 250, 650]);
}

// TC-012: refill is lazy, per whole interval, and capped
#[tokio::test(start_paused = true)]
async fn a_refill_quota_adds_up_to_its_capacity() {
    let quota = Quota::Refill {
        capacity: 5,
        initial_credits: 1,
        credits: 2,
        every: SECOND,
    };
    let pace = per_second(100, FIXED).quota(quota).build().unwrap();
    let balance = || pace.snapshot().quota_balance.unwrap();
    assert_eq!(starts(&pace, &[1, 4]).await, [0, 2000]);
    assert_eq!(balance(), 0);
    tokio::time::advance(MS * 999).await;
    assert_eq!(balance(), 0);
    tokio::time::advance(MS).await;
    assert_eq!(balance(), 2);
    tokio::time::advance(SECOND * 1000).await;
    assert_eq!(balance(), 5);
}

// TC-013: a reset replaces the balance and discards what was left
#[tokio::test(start_paused = true)]
async fn a_reset_quota_replaces_the_balance() {
    let quota = Quota::Reset {
        capacity: 10,
        credits: 3,
        every: SECOND,
    };
    let pace = per_second(100, FIXED).quota(quota).build().unwrap();
    assert_eq!(starts(&pace, &[2, 2]).await, [0, 1000]);
    pace.adjust_quota(QuotaAdjustment::Set(9)).await.unwrap();
    tokio::time::advance(SECOND).await;
    assert_eq!(pace.snapshot().quota_balance, Some(3));
}

// TC-014, TC-015: a job that leaves the queue spends nothing
#[tokio::test]
async fn jobs_that_never_start_spend_nothing() {
    let clock = ManualClock::new();
    let pace = per_second(1, FIXED)
        .queue_wait_timeout(MS * 500)
        .clock(clock.clone())
        .build()
        .unwrap();
    pace.run(ok()).await.unwrap();
    let token = CancellationToken::new();
    let options = JobOptions::new().cancellation(token.clone());
    let cancelled = pace.spawn_with(options, must_not_run());
    let expired = pace.spawn(must_not_run());
    token.cancel();
    let stage = CancelStage::Queued;
    assert_eq!(cancelled.await, Err(Error::Cancelled { stage }));
    clock.advance(MS * 500).await;
    let stage = TimeoutStage::QueueWait;
    assert_eq!(expired.await, Err(Error::TimedOut { stage }));
    clock.advance(MS * 500).await;
    assert_eq!(pace.snapshot().credits_available, 1);
}

// TC-016: priority changes the order and nothing else
#[tokio::test(start_paused = true)]
async fn priority_does_not_bypass_the_limit() {
    let pace = per_second(1, FIXED).build().unwrap();
    pace.run(ok()).await.unwrap();
    let order = Log::default();
    let zero = Instant::now();
    let submit = |priority: i32| {
        let order = order.clone();
        pace.spawn_with(JobOptions::new().priority(priority), async move {
            order.push((priority, zero.elapsed()));
            ok().await
        })
    };
    join_all([submit(0), submit(5)]).await;
    assert_eq!(order.all(), [(5, SECOND), (0, SECOND * 2)]);
}

/// A clock that records every wake-up asked of it.
#[derive(Clone)]
struct Counting(ManualClock, Log<Instant>);

impl limitful::Clock for Counting {
    fn now(&self) -> Instant {
        self.0.now()
    }

    fn sleep_until(&self, until: Instant) -> limitful::BoxFuture<'static, ()> {
        self.1.push(until);
        self.0.sleep_until(until)
    }
}

// TC-019: many queued jobs share one timer at a time, set for the earliest
// eligibility, and one event announces each wait
#[tokio::test]
async fn one_timer_serves_the_whole_queue() {
    let clock = Counting(ManualClock::new(), Log::default());
    let zero = limitful::Clock::now(&clock);
    let pace = per_second(1, FIXED).clock(clock.clone()).build().unwrap();
    let events = record(&pace);
    let jobs: Vec<_> = (0..50).map(|_| pace.spawn(ok())).collect();
    let delayed =
        |event: &ControllerEvent| matches!(event, ControllerEvent::EligibilityDelayed { .. });
    for windows in 1..=5 {
        for _ in 0..10 {
            tokio::task::yield_now().await;
        }
        // One wake-up for each window so far, at the moment the next one begins.
        let boundaries: Vec<_> = (1..=windows).map(|n| zero + SECOND * n).collect();
        assert_eq!(clock.1.all(), boundaries);
        let announced = events.all().iter().filter(|each| delayed(each)).count();
        assert_eq!(announced, boundaries.len());
        clock.0.advance(SECOND).await;
    }
    assert_eq!(pace.snapshot().queued, 44, "one start per window");
    drop(jobs);
}

// TC-019 across runtimes: the one timer is a task of one runtime, and a job
// queued on another runtime still starts once the first is gone
#[test]
fn a_queued_job_starts_after_the_timers_runtime_is_dropped() {
    let hour = SECOND * 3600;
    let pace = ThroughputController::builder(1, hour, FIXED)
        .build()
        .unwrap();
    let first = runtime(false);
    first.block_on(async {
        pace.run(ok()).await.unwrap();
        let mut queued = pin!(pace.run(ok()));
        assert!(poll!(queued.as_mut()).is_pending()); // the timer now belongs to `first`
    });
    let second = runtime(true);
    let mut waiting = Box::pin(pace.run(ok()));
    second.block_on(async { assert!(poll!(waiting.as_mut()).is_pending()) });
    drop(first);
    let outcome = second.block_on(async { tokio::time::timeout(hour * 3, waiting).await });
    assert_eq!(outcome, Ok(Ok(())));
}

// TC-019 across runtimes: with a credit gate only time starts a job, so a timer
// that went with its runtime is replaced at once, not at the next commit
#[test]
fn queued_jobs_survive_the_runtime_that_owned_the_timer() {
    let clock = ManualClock::new();
    let pace = per_second(1, FIXED).clock(clock.clone()).build().unwrap();
    // One thread each, so that `advance` returns only after the woken tasks ran.
    let (first, second) = (runtime(false), runtime(false));
    let mut older = Box::pin(pace.run(ok()));
    first.block_on(async {
        pace.run(ok()).await.unwrap();
        assert!(poll!(older.as_mut()).is_pending()); // waits for the next window
        common::settle().await; // the timer runs as a task of `first`, and sleeps
    });
    let queued = {
        let _inside = second.enter();
        pace.spawn(ok())
    };
    // Nothing is submitted or finished from here on: only a timer starts jobs.
    drop(first);
    let started = second.block_on(async {
        clock.advance(SECOND * 2).await; // one window for each waiting job
        queued.now_or_never()
    });
    assert_eq!(
        started,
        Some(Ok(())),
        "still queued after its window opened"
    );
    assert_eq!(pace.snapshot().queued, 0);
}

// TC-020: a listener may read the controller while the scheduler is at work
#[tokio::test(start_paused = true)]
async fn listeners_may_read_the_controller() {
    let pace = per_second(2, SLIDING).build().unwrap();
    let (seen, reader) = (Log::default(), pace.clone());
    let sink = seen.clone();
    pace.subscribe(move |event| {
        if let ControllerEvent::CreditsSpent {
            cost, remaining, ..
        } = event
        {
            sink.push((*cost, *remaining, reader.snapshot().credits_available));
        }
    })
    .detach();
    pace.run(ok()).await.unwrap();
    pace.run(ok()).await.unwrap();
    assert_eq!(seen.all(), [(1, None, 1), (1, None, 0)]);
}

// OB-003 for throughput limits: a listener whose destructor panics when it
// detaches itself harms neither the job nor delivery
#[tokio::test(start_paused = true)]
async fn a_listener_whose_destructor_panics_is_isolated() {
    let pace = per_second(5, FIXED).build().unwrap();
    common::listen_once_then_explode(&pace);
    let job = tokio::spawn({
        let pace = pace.clone();
        async move { pace.run(ok()).await }
    });
    assert!(matches!(job.await, Ok(Ok(()))), "the job is not harmed");
    assert_eq!(pace.snapshot().listener_panics, 1);
    let events = record(&pace);
    pace.run(ok()).await.unwrap();
    assert_eq!(events.outcomes().len(), 1, "events are still delivered");
}

// RC-007 for throughput limits: work that panics in its destructor after it
// finished is reported as a panic
#[tokio::test(start_paused = true)]
async fn work_that_panics_in_its_destructor_is_reported_as_panicked() {
    let pace = per_second(5, FIXED).build().unwrap();
    let events = record(&pace);
    let job = pace.spawn(common::ExplodesWhenDropped(common::Bomb));
    assert!(tokio::spawn(job).await.unwrap_err().is_panic());
    assert_eq!(events.outcomes()[0].1, limitful::JobOutcome::Panicked);
    assert_eq!(pace.snapshot().in_flight, 0);
}

// QA-007 for throughput limits: a caller cancelled outside the queue does not
// enter it when room appears
#[tokio::test]
async fn a_cancelled_waiter_never_enters_the_queue() {
    let clock = ManualClock::new();
    let pace = per_second(1, FIXED)
        .max_queued(2)
        .overflow(Overflow::Wait { max_waiting: 1 })
        .clock(clock.clone())
        .build()
        .unwrap();
    let events = record(&pace);
    pace.run(ok()).await.unwrap(); // spends this window's credit
    let queued = [pace.spawn(ok()), pace.spawn(ok())];
    let token = CancellationToken::new();
    let options = JobOptions::new().id("waiter").cancellation(token.clone());
    let mut waiter = pin!(pace.run_with(options, must_not_run()));
    assert!(poll!(waiter.as_mut()).is_pending());
    assert_eq!(pace.snapshot().waiting_for_queue, 1);
    token.cancel();
    clock.advance(SECOND).await; // one queued job starts, which makes room
    let stage = CancelStage::PreAdmission;
    assert_eq!(waiter.await, Err(Error::Cancelled { stage }));
    assert!(!was_queued(&events, "waiter"));
    clock.advance(SECOND).await;
    assert!(join_all(queued).await.iter().all(Result::is_ok));
}

// QA-013 for throughput limits: a caller whose pre-admission timeout has passed
// does not enter the queue when room appears, even if the timer is late
#[tokio::test]
async fn an_expired_waiter_never_enters_the_queue() {
    let clock = LateClock::new();
    let pace = ThroughputController::builder(1, SECOND * 3600, FIXED)
        .max_queued(2)
        .overflow(Overflow::UnboundedWait)
        .pre_admission_timeout(SECOND)
        .clock(clock.clone())
        .build()
        .unwrap();
    let events = record(&pace);
    pace.run(ok()).await.unwrap(); // spends this window's credit
    let mut leaving = Box::pin(pace.run(ok()));
    let mut staying = pin!(pace.run(ok()));
    let mut waiter = pin!(pace.run_with(JobOptions::new().id("waiter"), must_not_run()));
    for job in [leaving.as_mut(), staying.as_mut()] {
        assert!(poll!(job).is_pending());
    }
    assert!(poll!(waiter.as_mut()).is_pending());
    clock.jump(SECOND * 10); // and the timer, which cannot wake, has not looked
    drop(leaving); // makes room
    let stage = TimeoutStage::PreAdmission;
    let outcome = poll!(waiter.as_mut()); // polled once: a job that got in would wait for ever
    assert_eq!(
        outcome,
        std::task::Poll::Ready(Err(Error::TimedOut { stage }))
    );
    assert!(!was_queued(&events, "waiter"));
}

// JO-029 with D-037 for throughput limits: a cancelled twin does not block its key
#[tokio::test(start_paused = true)]
async fn a_cancelled_twin_does_not_block_its_key() {
    let pace = per_second(1, FIXED).build().unwrap();
    let charge = pace
        .wrap(|n: u32| async move { Ok::<_, ()>(n) })
        .deduplicate_by(u32::to_string);
    pace.run(ok()).await.unwrap(); // spends this window's credit
    let ahead = pace.spawn(ok()); // keeps the twin from the head of the queue
    let first = charge.spawn(7);
    first.cancel();
    let second = charge.spawn(7);
    let stage = CancelStage::Queued;
    assert_eq!(first.await, Err(Error::Cancelled { stage }));
    assert_eq!(second.await, Ok(7));
    ahead.await.unwrap();
}

// TC-021: a drain keeps to the limit
#[tokio::test(start_paused = true)]
async fn a_drain_keeps_to_the_limit() {
    let pace = per_second(1, FIXED).build().unwrap();
    let zero = Instant::now();
    let jobs: Vec<_> = (0..3).map(|_| pace.spawn(ok())).collect();
    pace.close(Shutdown::Drain);
    pace.closed().await;
    assert_eq!(zero.elapsed(), SECOND * 2);
    assert!(join_all(jobs).await.iter().all(Result::is_ok));
}

// TC-022: cancel-pending spends nothing for queued jobs
#[tokio::test(start_paused = true)]
async fn cancel_pending_spends_nothing() {
    let pace = per_second(1, FIXED).build().unwrap();
    let events = record(&pace);
    pace.run(ok()).await.unwrap();
    let queued = pace.spawn(must_not_run());
    pace.close(Shutdown::CancelPending);
    let stage = CancelStage::Queued;
    assert_eq!(queued.await, Err(Error::Cancelled { stage }));
    pace.closed().await;
    let spent = |event: &ControllerEvent| matches!(event, ControllerEvent::CreditsSpent { .. });
    assert_eq!(events.all().iter().filter(|each| spent(each)).count(), 1);
}

// TC-023: slow jobs pile up, because only starts are limited
#[tokio::test(start_paused = true)]
async fn slow_jobs_accumulate() {
    let pace = per_second(1, FIXED).build().unwrap();
    let jobs: Vec<_> = (0..4)
        .map(|_| pace.spawn(pending::<Result<(), Infallible>>()))
        .collect();
    tokio::time::sleep(SECOND * 3 + MS).await;
    assert_eq!(pace.snapshot().in_flight, 4);
    drop(jobs);
}

// TC-024: once shutdown has begun, a submission fails at once and sets no timer
#[tokio::test]
async fn a_closing_controller_refuses_work() {
    let clock = Counting(ManualClock::new(), Log::default());
    let pace = per_second(1, FIXED).clock(clock.clone()).build().unwrap();
    pace.run(ok()).await.unwrap();
    let queued = pace.spawn(ok());
    pace.close(Shutdown::Drain);
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    assert_eq!(clock.1.all().len(), 1, "the queued job has its timer");
    assert_eq!(pace.run(ok()).await, Err(Error::Closed));
    assert_eq!(pace.spawn(ok()).await, Err(Error::Closed));
    assert_eq!(clock.1.all().len(), 1, "a refused job asks for none");
    assert_eq!(pace.snapshot().state, ControllerState::Draining);
    clock.0.advance(SECOND).await;
    queued.await.unwrap();
    pace.closed().await;
    assert_eq!(clock.1.all().len(), 1, "and a closed controller keeps none");
    assert_eq!(pace.run(ok()).await, Err(Error::Closed));
    let update = ThroughputUpdate::new(1, SECOND, FIXED);
    assert_eq!(pace.update(update).await, Err(UpdateError::Closed));
    let adjusted = pace.adjust_quota(QuotaAdjustment::Add(1)).await;
    assert_eq!(adjusted, Err(QuotaAdjustmentError::Closed));
    assert_eq!(pace.snapshot().state, ControllerState::Closed);
}

// TC-019 with OB-004: a job that is refused because nothing may wait asks for no
// wake-up, since nobody is left to be woken
#[tokio::test]
async fn a_refused_job_sets_no_timer() {
    let clock = Counting(ManualClock::new(), Log::default());
    let pace = per_second(1, FIXED)
        .max_queued(0)
        .clock(clock.clone())
        .build()
        .unwrap();
    pace.run(ok()).await.unwrap();
    assert_eq!(pace.run(ok()).await, Err(Error::QueueFull));
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    assert!(clock.1.all().is_empty(), "{:?}", clock.1.all());
    assert_eq!(pace.snapshot().next_eligible_in, None);
}

// JO-016, JO-018: estimates are computed, match the real start, and a deadline
// that cannot be met is refused at once
#[tokio::test(start_paused = true)]
async fn estimates_match_and_hopeless_deadlines_are_refused() {
    let pace = per_second(2, SLIDING).build().unwrap();
    assert!(pace.can_start_now(&cost(2)));
    let queued: Vec<_> = (0..5).map(|_| pace.spawn(ok())).collect();
    let estimate = pace.estimated_start_at(&cost(2)).unwrap();
    assert_eq!(estimate.basis, EstimateBasis::Computed);
    assert_eq!(estimate.starts_in(), SECOND * 3);
    let urgent = cost(2).priority(1);
    let sooner = pace.estimated_start_at(&urgent).unwrap().starts_in();
    assert_eq!(sooner, SECOND);

    let by = |limit| StartDeadline::within(limit);
    let hopeless = cost(2).deadline(by((SECOND * 3).saturating_sub(MS)));
    assert_eq!(
        pace.run_with(hopeless, must_not_run()).await,
        Err(Error::DeadlineUnreachable)
    );
    let zero = Instant::now();
    pace.run_with(cost(2).deadline(by(SECOND * 3)), ok())
        .await
        .unwrap();
    assert_eq!(zero.elapsed(), SECOND * 3);
    join_all(queued).await;
}

// JO-013 for throughput limits: a job whose deadline has passed or whose token
// has fired cannot start now. The estimate still says when the controller
// would start the job, also when that is after its deadline
#[tokio::test(start_paused = true)]
async fn a_job_that_would_be_refused_cannot_start_now() {
    let pace = per_second(1, FIXED).build().unwrap();
    let passed = JobOptions::new().deadline(StartDeadline::at(Instant::now() - SECOND));
    assert!(pace.can_start_now(&JobOptions::new()));
    assert!(!pace.can_start_now(&passed));
    let token = CancellationToken::new();
    token.cancel();
    assert!(!pace.can_start_now(&JobOptions::new().cancellation(token)));

    pace.run(ok()).await.unwrap(); // spends this window's credit
    let tight = JobOptions::new().deadline(StartDeadline::within(MS * 100));
    assert!(!pace.can_start_now(&tight));
    let estimate = pace.estimated_start_at(&tight).unwrap();
    assert_eq!(
        estimate.starts_in(),
        SECOND,
        "after the deadline, and said so"
    );
    assert_eq!(
        pace.run_with(tight, must_not_run()).await,
        Err(Error::DeadlineUnreachable)
    );
}

// JO-020 outside the queue, for throughput limits: the caller's deadline is a
// queue-wait limit wherever the job waits
#[tokio::test]
async fn a_deadline_outside_the_queue_is_a_queue_wait_timeout() {
    let clock = ManualClock::new();
    let quota = Quota::Manual {
        capacity: 1,
        initial_credits: 1,
    };
    let pace = per_second(100, FIXED)
        .quota(quota)
        .max_queued(0)
        .overflow(Overflow::UnboundedWait)
        .pre_admission_timeout(SECOND * 5)
        .clock(clock.clone())
        .build()
        .unwrap();
    pace.run(ok()).await.unwrap(); // spends the quota: nobody can say when the next job starts
    let deadline = JobOptions::new().deadline(StartDeadline::within(SECOND));
    let late = pace.spawn_with(deadline, must_not_run());
    let patient = pace.spawn(must_not_run());
    assert_eq!(pace.snapshot().waiting_for_queue, 2);
    clock.advance(SECOND).await;
    let timed_out = |stage| Err(Error::TimedOut { stage });
    assert_eq!(late.await, timed_out(TimeoutStage::QueueWait));
    clock.advance(SECOND * 4).await;
    assert_eq!(patient.await, timed_out(TimeoutStage::PreAdmission));
}

// A manual quota: no invented estimate, and an adjustment starts what waits
#[tokio::test]
async fn a_manual_quota_waits_for_an_adjustment() {
    use QuotaAdjustment::{Add, Set, Subtract, SubtractAtMost};

    let quota = Quota::Manual {
        capacity: 10,
        initial_credits: 1,
    };
    let pace = per_second(100, FIXED).quota(quota).build().unwrap();
    let mut waiting = pin!(pace.run_with(cost(3), ok()));
    assert!(poll!(waiting.as_mut()).is_pending());
    assert!(pace.estimated_start_at(&JobOptions::new()).is_none());
    assert_eq!(pace.snapshot().next_eligible_in, None);
    assert_eq!(
        pace.adjust_quota(Subtract(2)).await,
        Err(QuotaAdjustmentError::InsufficientBalance { balance: 1 })
    );
    assert_eq!(pace.adjust_quota(Add(4)).await, Ok(5));
    waiting.await.unwrap();
    assert_eq!(pace.snapshot().quota_balance, Some(2));
    assert_eq!(pace.adjust_quota(SubtractAtMost(9)).await, Ok(0));
    assert_eq!(pace.adjust_quota(Set(99)).await, Ok(10));
    let plain = per_second(1, FIXED).build().unwrap();
    assert_eq!(
        plain.adjust_quota(Add(1)).await,
        Err(QuotaAdjustmentError::NoQuota)
    );
}

// The documented staging of a changed fixed window (TC-017 is blocked)
#[tokio::test(start_paused = true)]
async fn a_fixed_window_finishes_before_the_new_limit_applies() {
    let pace = per_second(1, FIXED).build().unwrap();
    pace.run(ok()).await.unwrap();
    let update = ThroughputUpdate::new(3, SECOND * 10, FIXED);
    assert_eq!(pace.update(update).await, Ok(2));
    assert_eq!(starts(&pace, &[3, 1]).await, [1000, 11_000]);
}

#[tokio::test(start_paused = true)]
async fn a_raised_sliding_limit_is_not_retroactive() {
    let pace = per_second(1, SLIDING).build().unwrap();
    pace.run(ok()).await.unwrap();
    let update = ThroughputUpdate::new(5, SECOND, SLIDING);
    pace.update(update).await.unwrap();
    assert_eq!(starts(&pace, &[1, 4]).await, [1000, 1000]);
}

#[tokio::test(start_paused = true)]
async fn a_token_bucket_keeps_its_credits_through_an_update() {
    let bucket = |capacity| ThroughputStrategy::token_bucket(capacity, Start::Full);
    let pace = per_second(1, bucket(4)).build().unwrap();
    pace.run(ok()).await.unwrap();
    let update = ThroughputUpdate::new(10, SECOND, bucket(2));
    pace.update(update).await.unwrap();
    assert_eq!(pace.snapshot().credits_available, 2);
    assert_eq!(starts(&pace, &[2, 1]).await, [0, 100]);
}

// TC-018 is blocked; this is Rust's documented choice: a smaller quota clamps at
// once, and its new rules start at the next interval
#[tokio::test(start_paused = true)]
async fn a_quota_change_clamps_now_and_refills_later() {
    let refill = |capacity, credits| Quota::Refill {
        capacity,
        initial_credits: capacity,
        credits,
        every: SECOND,
    };
    let pace = per_second(100, FIXED).quota(refill(10, 1)).build().unwrap();
    let change = |quota| ThroughputUpdate::new(100, SECOND, FIXED).quota(quota);
    let balance = || pace.snapshot().quota_balance;
    pace.update(change(refill(4, 3))).await.unwrap();
    assert_eq!(balance(), Some(4));
    pace.run_with(cost(4), ok()).await.unwrap();
    tokio::time::advance(SECOND).await;
    assert_eq!(balance(), Some(3));
    let without = ThroughputUpdate::new(100, SECOND, FIXED).without_quota();
    pace.update(without).await.unwrap();
    assert_eq!(balance(), Some(3));
    tokio::time::advance(SECOND).await;
    assert_eq!(balance(), None);
}

#[tokio::test]
async fn updates_are_atomic_and_versioned() {
    let pace = per_second(5, FIXED).max_queued(4).build().unwrap();
    let events = record(&pace);
    let to = |limit| ThroughputUpdate::new(limit, SECOND, FIXED);
    let stale = pace.update(to(9).expected_generation(7)).await;
    assert_eq!(stale, Err(UpdateError::StaleGeneration { current: 1 }));
    assert!(matches!(
        pace.update(to(0)).await,
        Err(UpdateError::Invalid {
            option: "limit",
            ..
        })
    ));
    pace.run_with(cost(5), ok()).await.unwrap();
    let queued = pace.spawn_with(cost(5), ok());
    // A queued job that could never start would break its promise.
    assert!(matches!(
        pace.update(to(4)).await,
        Err(UpdateError::Invalid {
            option: "limit",
            ..
        })
    ));
    assert_eq!(pace.snapshot().generation, 1);
    let accepted = pace
        .update(to(6).expected_generation(1).max_queued(1))
        .await;
    assert_eq!(accepted, Ok(2));
    assert_eq!(pace.run(ok()).await, Err(Error::QueueFull));
    assert_eq!(pace.snapshot().queued, 1, "a smaller queue evicts nobody");
    assert!(events.all().iter().any(|event| matches!(
        event,
        ControllerEvent::ConfigurationUpdated {
            from_generation: 1,
            to_generation: 2,
            ..
        }
    )));
    drop(queued);
}

// TC-004 holds by type: `builder` takes the strategy
#[test]
fn bad_configuration_names_the_option() {
    let option = |builder: ThroughputBuilder| match builder.build() {
        Err(ConfigError::Invalid { option, .. }) => option,
        other => panic!("expected an error, got {other:?}"),
    };
    let bucket = |capacity, start| per_second(1, ThroughputStrategy::token_bucket(capacity, start));
    assert_eq!(option(per_second(0, FIXED)), "limit");
    assert_eq!(
        option(ThroughputController::builder(1, Duration::ZERO, FIXED)),
        "per"
    );
    assert_eq!(
        option(ThroughputController::builder(1, Duration::MAX, FIXED)),
        "per"
    );
    assert_eq!(option(bucket(0, Start::Empty)), "strategy");
    assert_eq!(option(bucket(2, Start::Tokens(3))), "strategy");
    let spacing = per_second(1, FIXED).minimum_start_spacing(Duration::ZERO);
    assert_eq!(option(spacing), "minimum_start_spacing");
    let every = Duration::ZERO;
    for quota in [
        Quota::Manual {
            capacity: 0,
            initial_credits: 0,
        },
        Quota::Manual {
            capacity: 1,
            initial_credits: 2,
        },
        Quota::Refill {
            capacity: 1,
            initial_credits: 0,
            credits: 0,
            every: SECOND,
        },
        Quota::Reset {
            capacity: 1,
            credits: 1,
            every,
        },
    ] {
        assert_eq!(option(per_second(1, FIXED).quota(quota)), "quota");
    }
}
