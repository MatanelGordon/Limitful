//! TC: `ThroughputController` under load, through live updates and in its
//! snapshots.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    convert::Infallible,
    future::pending,
    sync::{Arc, Mutex},
    time::Duration,
};

use common::{LateClock as StepClock, Log, MS, must_not_run, ok, settle};
use futures::{FutureExt, StreamExt};
use limitful::{
    CancelStage, CancellationToken, Clock, ConfigError, ControllerEvent, Error, JobHandle,
    JobOptions, Overflow, Pacing, Quota, QuotaAdjustment, Shutdown, Start, StartDeadline,
    ThroughputBuilder, ThroughputController, ThroughputStrategy, ThroughputUpdate, TimeoutStage,
    UpdateError,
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

/// Starts as many jobs as the limit allows right now, up to `most`.
fn start_now(pace: &ThroughputController, most: usize) -> usize {
    let started = |_: &usize| {
        pace.can_start_now(&JobOptions::new())
            && matches!(pace.run(ok()).now_or_never(), Some(Ok(())))
    };
    (0..most).take_while(started).count()
}

/// Submits a job that records when its work began, measured on `clock`.
fn timed(
    pace: &ThroughputController,
    clock: &StepClock,
    began: &Log<Duration>,
    zero: Instant,
) -> JobHandle<(), Infallible> {
    let (clock, began) = (clock.clone(), began.clone());
    pace.spawn(async move {
        began.push(clock.now() - zero);
        Ok(())
    })
}

// TC-002: a window with far more starts than the log keeps apart still reopens
// when its first start is one period old
#[tokio::test]
async fn a_busy_sliding_window_reopens_on_time() {
    let clock = StepClock::new();
    let pace = ThroughputController::builder(30_000, SECOND * 30, SLIDING)
        .clock(clock.clone())
        .build()
        .unwrap();
    for n in 0..30_000 {
        assert_eq!(start_now(&pace, 1), 1, "start {n}");
        clock.jump(MS);
    }
    let wait = pace
        .estimated_start_at(&JobOptions::new())
        .unwrap()
        .starts_in();
    assert_eq!(wait, Duration::ZERO, "the first start is 30 s old");
}

// TC-002: demand equal to the limit is served, period after period
#[tokio::test]
async fn a_busy_sliding_window_sustains_its_rate() {
    let clock = StepClock::new();
    let pace = ThroughputController::builder(20_000, SECOND * 20, SLIDING)
        .clock(clock.clone())
        .build()
        .unwrap();
    let mut started = 0;
    for _ in 0..50_000 {
        started += start_now(&pace, 1);
        clock.jump(MS);
    }
    // A start is remembered at most 20 s / 4096 late, which costs a few starts once.
    assert!(started >= 49_900, "{started} of 50000 started");
}

// TC-002 with D-165: a start is counted when it is granted, and spawned work
// begins then, whatever its caller is busy with
#[tokio::test(start_paused = true)]
async fn spawned_work_begins_when_it_is_granted() {
    let pace = per_second(1, SLIDING).build().unwrap();
    let zero = Instant::now();
    let mut results = futures::stream::iter(0..5)
        .map(|_| {
            pace.spawn(async move {
                let began = zero.elapsed();
                tokio::time::sleep(MS).await;
                Ok::<_, Infallible>(began)
            })
        })
        .buffer_unordered(5);
    let mut began = Vec::new();
    while let Some(each) = results.next().await {
        began.push(each.unwrap());
        if began.len() == 1 {
            tokio::time::sleep(SECOND * 10).await; // the consumer is busy
        }
    }
    began.sort();
    assert_eq!(began, [0, 1, 2, 3, 4].map(|n| SECOND * n));
}

// TC-010 is blocked; this is Rust's documented choice: a timer that wakes late
// starts what the window of that moment allows, not what the missed ones did
#[tokio::test]
async fn a_late_timer_makes_up_for_nothing() {
    let clock = StepClock::new();
    let zero = clock.now();
    let pace = per_second(2, FIXED).clock(clock.clone()).build().unwrap();
    let began = Log::default();
    let jobs: Vec<_> = (0..7).map(|_| timed(&pace, &clock, &began, zero)).collect();
    settle().await;
    assert_eq!(began.all(), [Duration::ZERO; 2]);
    clock.jump(SECOND * 10 + MS * 300); // ten windows pass unnoticed
    settle().await;
    assert_eq!(began.all().len(), 2, "nothing starts before a wake-up");
    let late = timed(&pace, &clock, &began, zero); // any commit notices the time
    settle().await;
    let at = SECOND * 10 + MS * 300;
    assert_eq!(began.all()[2..], [at; 2], "one window's worth");
    clock.jump(MS * 699);
    pace.spawn(ok()).detach();
    settle().await;
    assert_eq!(
        began.all().len(),
        4,
        "the window that began at 10 s is full"
    );
    drop((jobs, late));
}

// TC-010 is blocked; Rust's documented choice for smooth pacing: the gap counts
// from the real start, so a late wake-up is never followed by a burst
#[tokio::test]
async fn a_late_timer_keeps_smooth_starts_apart() {
    let clock = StepClock::new();
    let zero = clock.now();
    let pace = per_second(10, FIXED)
        .pacing(Pacing::Smooth)
        .clock(clock.clone())
        .build()
        .unwrap();
    let began = Log::default();
    let jobs: Vec<_> = (0..4).map(|_| timed(&pace, &clock, &began, zero)).collect();
    settle().await;
    for (jump, expected) in [
        (SECOND, vec![0, 1000]), // three gaps were missed: still one start
        (MS * 99, vec![0, 1000]),
        (MS, vec![0, 1000, 1100]),
        (MS * 500, vec![0, 1000, 1100, 1600]),
    ] {
        clock.jump(jump);
        pace.spawn(ok()).detach(); // stands for the late timer
        settle().await;
        let expected: Vec<_> = expected.into_iter().map(|ms| MS * ms).collect();
        assert_eq!(began.all(), expected);
    }
    drop(jobs);
}

// TC-010 is blocked; Rust's documented choice, for the strategies and the spacing
// that the two tests above leave out: time that passed unnoticed allows no more
// than the moment of the wake-up holds, and the next start still waits its turn
#[tokio::test]
async fn a_late_timer_never_adds_a_burst() {
    let bucket = ThroughputStrategy::token_bucket(3, Start::Empty);
    let spaced = per_second(100, FIXED).minimum_start_spacing(MS * 250);
    // (limits, starts at 0 s, starts once 10.3 s went unnoticed, the wait for more, how many)
    for (limits, at_once, late, wait, then) in [
        (per_second(2, SLIDING), 2, 2, SECOND, 2),
        (per_second(2, bucket), 0, 3, MS * 500, 1),
        (spaced, 1, 1, MS * 250, 1),
    ] {
        let clock = StepClock::new();
        let zero = clock.now();
        let pace = limits.clock(clock.clone()).build().unwrap();
        let began = Log::default();
        let mut jobs: Vec<_> = (0..9).map(|_| timed(&pace, &clock, &began, zero)).collect();
        settle().await;
        assert_eq!(began.all(), vec![Duration::ZERO; at_once]);
        let gap = SECOND * 10 + MS * 300;
        clock.jump(gap);
        settle().await;
        assert_eq!(
            began.all().len(),
            at_once,
            "nothing starts before a wake-up"
        );
        // Any commit notices the time: each new job stands for the late timer.
        jobs.push(timed(&pace, &clock, &began, zero));
        settle().await;
        assert_eq!(began.all()[at_once..], vec![gap; late]);
        clock.jump(wait.saturating_sub(MS));
        jobs.push(timed(&pace, &clock, &began, zero));
        settle().await;
        assert_eq!(began.all().len(), at_once + late, "too early for the next");
        clock.jump(MS);
        jobs.push(timed(&pace, &clock, &began, zero));
        settle().await;
        assert_eq!(began.all()[at_once + late..], vec![gap + wait; then]);
        drop(jobs);
    }
}

// TC-009 is blocked; Rust's documented choice: a smooth gap ends when the clock's
// timer fires, and tokio's fires on whole milliseconds. So 600 a second runs at
// 500, and nothing runs faster than 1,000 a second
#[tokio::test(start_paused = true)]
async fn smooth_pacing_is_rounded_up_to_the_timer() {
    for (limit, jobs, took) in [(600, 601, MS * 1200), (10_000, 1_000, MS * 999)] {
        let pace = per_second(limit, FIXED)
            .pacing(Pacing::Smooth)
            .build()
            .unwrap();
        let zero = Instant::now();
        let all: Vec<_> = (0..jobs).map(|_| pace.spawn(ok())).collect();
        for job in all {
            job.await.unwrap();
        }
        assert_eq!(zero.elapsed(), took, "{jobs} jobs at {limit} a second");
    }
}

// TC-017 is blocked; Rust's documented staging: a strategy switch lands at the old
// strategy's boundary, also when the same update is sent again before it
#[tokio::test]
async fn a_repeated_strategy_switch_still_lands() {
    let clock = StepClock::new();
    let pace = ThroughputController::builder(100, SECOND * 60, SLIDING)
        .clock(clock.clone())
        .build()
        .unwrap();
    let bucket = ThroughputStrategy::token_bucket(1, Start::Empty);
    let rule = || {
        let now = pace.snapshot();
        (now.limit, now.strategy)
    };
    for _ in 0..2 {
        let update = ThroughputUpdate::new(1, SECOND * 60, bucket);
        pace.update(update).await.unwrap();
        assert_eq!(rule(), (100, SLIDING), "the old window has not ended");
        clock.jump(SECOND * 30);
    }
    assert_eq!(rule(), (1, bucket));
    // The new bucket began empty at 60 s and holds one credit a minute later,
    // also when the same update keeps coming.
    assert_eq!(start_now(&pace, 5), 0);
    for _ in 0..2 {
        let update = ThroughputUpdate::new(1, SECOND * 60, bucket);
        pace.update(update).await.unwrap();
        clock.jump(SECOND * 30);
    }
    assert_eq!(start_now(&pace, 5), 1);
}

// TC-017 is blocked; Rust's documented staging: the old sliding limit holds for
// one more old period, also through a second update
#[tokio::test]
async fn a_second_update_does_not_forget_the_first_old_limit() {
    for second in [None, Some(ThroughputUpdate::new(10, SECOND, FIXED))] {
        let clock = StepClock::new();
        let pace = ThroughputController::builder(10, SECOND * 60, SLIDING)
            .clock(clock.clone())
            .build()
            .unwrap();
        assert_eq!(start_now(&pace, 20), 10);
        clock.jump(MS * 50);
        let update = ThroughputUpdate::new(10, SECOND, SLIDING);
        pace.update(update).await.unwrap();
        clock.jump(MS * 50);
        if let Some(update) = second.clone() {
            pace.update(update).await.unwrap();
        }
        clock.jump(MS * 1100);
        assert_eq!(start_now(&pace, 20), 0, "10 per minute holds until 60.05 s");
        clock.jump(SECOND * 59);
        assert_eq!(start_now(&pace, 20), 10, "after {second:?}");
    }
}

// TC-017 is blocked; Rust's documented staging: a longer period counts the starts
// of the old one, and assumes the old limit was used where it has forgotten them
#[tokio::test]
async fn a_longer_period_counts_starts_already_made() {
    // (starts at 0 s, new limit, starts allowed once the old limit has lapsed)
    for (used, limit, allowed) in [(10, 10, 0), (3, 10, 0), (10, 100, 90)] {
        let clock = StepClock::new();
        let pace = per_second(10, SLIDING)
            .clock(clock.clone())
            .build()
            .unwrap();
        assert_eq!(start_now(&pace, used), used);
        clock.jump(MS * 1500);
        let update = ThroughputUpdate::new(limit, SECOND * 10, SLIDING);
        pace.update(update).await.unwrap();
        clock.jump(MS * 1100);
        assert_eq!(
            start_now(&pace, 200),
            allowed,
            "{used} starts, then {limit}"
        );
        clock.jump(MS * 7400);
        let left = usize::try_from(limit).unwrap() - allowed;
        assert_eq!(
            start_now(&pace, 200),
            left,
            "the starts at 0 s are 10 s old"
        );
    }
}

// TC-017 is blocked: starts that left the longer window too are not held against it
#[tokio::test]
async fn a_longer_period_forgets_what_is_older_than_itself() {
    let clock = StepClock::new();
    let pace = per_second(10, SLIDING)
        .clock(clock.clone())
        .build()
        .unwrap();
    assert_eq!(start_now(&pace, 20), 10);
    clock.jump(SECOND * 10);
    let update = ThroughputUpdate::new(10, SECOND * 10, SLIDING);
    pace.update(update).await.unwrap();
    assert_eq!(start_now(&pace, 20), 10);
}

// TC-017 is blocked: after an earlier update, the longer window assumes the
// loosest of the rules so far, for the time since the first start
#[tokio::test]
async fn a_longer_period_assumes_the_loosest_rule_so_far() {
    let clock = StepClock::new();
    let pace = per_second(10, SLIDING)
        .clock(clock.clone())
        .build()
        .unwrap();
    assert_eq!(start_now(&pace, 2), 2);
    clock.jump(SECOND * 3);
    let slower = ThroughputUpdate::new(10, SECOND * 2, SLIDING);
    pace.update(slower).await.unwrap();
    clock.jump(MS * 500);
    assert_eq!(start_now(&pace, 1), 1); // at 3.5 s
    clock.jump(MS * 2500);
    let longer = ThroughputUpdate::new(100, SECOND * 60, SLIDING);
    pace.update(longer).await.unwrap(); // at 6 s, when the start at 3.5 s is forgotten
    clock.jump(MS * 2100);
    // 10 per second is the most there was, in each of the 4 seconds begun by 3.5 s.
    assert_eq!(start_now(&pace, 200), 60);
    clock.jump(MS * 55_400);
    assert_eq!(
        start_now(&pace, 200),
        40,
        "the start at 3.5 s is a minute old"
    );
}

// TC-017 is blocked: a sliding window that took over from another strategy does
// not know what started before it, so a longer period assumes a full window
#[tokio::test]
async fn a_longer_period_after_a_switch_assumes_a_full_window() {
    let clock = StepClock::new();
    let pace = per_second(10, FIXED).clock(clock.clone()).build().unwrap();
    assert_eq!(start_now(&pace, 20), 10);
    clock.jump(MS * 500);
    let sliding = ThroughputUpdate::new(10, SECOND, SLIDING);
    pace.update(sliding).await.unwrap(); // lands at 1 s, counting 10 starts at 0.5 s
    clock.jump(MS * 1500);
    let longer = ThroughputUpdate::new(10, SECOND * 10, SLIDING);
    pace.update(longer).await.unwrap(); // at 2 s
    clock.jump(MS * 8499);
    assert_eq!(start_now(&pace, 20), 0);
    clock.jump(MS);
    assert_eq!(
        start_now(&pace, 20),
        10,
        "10 s after the starts it knows of"
    );
}

// TC-017 is blocked: a sliding window that takes over from fixed windows counts
// the windows it did not see as full, so its first period holds no more than
// its limit
#[tokio::test]
async fn a_switch_to_a_longer_sliding_window_counts_earlier_fixed_windows() {
    let clock = StepClock::new();
    let pace = per_second(10, FIXED).clock(clock.clone()).build().unwrap();
    for _ in 0..3 {
        assert_eq!(start_now(&pace, 20), 10); // at 0 s, 1 s and 2 s
        clock.jump(SECOND);
    }
    let sliding = ThroughputUpdate::new(15, SECOND * 10, SLIDING);
    pace.update(sliding).await.unwrap(); // at 3 s, a boundary: it lands at 4 s
    clock.jump(SECOND);
    assert_eq!(start_now(&pace, 20), 0, "30 starts are 4 s old at most");
    clock.jump(MS * 8999);
    assert_eq!(start_now(&pace, 20), 0);
    clock.jump(MS);
    assert_eq!(start_now(&pace, 20), 15, "10 s after the last fixed window");
}

// TC-017 is blocked: a sliding window that takes over from a token bucket assumes
// the most the bucket can have let start in the part of its period it did not see
#[tokio::test]
async fn a_switch_to_a_longer_sliding_window_counts_what_a_bucket_let_start() {
    let clock = StepClock::new();
    let bucket = ThroughputStrategy::token_bucket(5, Start::Full);
    let pace = per_second(5, bucket).clock(clock.clone()).build().unwrap();
    assert_eq!(start_now(&pace, 20), 5);
    clock.jump(SECOND);
    assert_eq!(start_now(&pace, 20), 5);
    let sliding = ThroughputUpdate::new(8, SECOND * 10, SLIDING);
    pace.update(sliding).await.unwrap(); // at 1 s: it lands at 2 s
    clock.jump(SECOND);
    assert_eq!(start_now(&pace, 20), 0, "10 starts are 2 s old at most");
    clock.jump(MS * 8999);
    assert_eq!(start_now(&pace, 20), 0);
    clock.jump(MS);
    assert_eq!(start_now(&pace, 20), 8, "10 s after the update");
}

// TC-018 is blocked; Rust's documented choice: an update that leaves a queued job
// waiting for an adjustment it did not need before is refused
#[tokio::test(start_paused = true)]
async fn an_update_to_a_small_reset_does_not_strand_a_queued_job() {
    let refill = Quota::Refill {
        capacity: 10,
        initial_credits: 0,
        credits: 5,
        every: SECOND,
    };
    let pace = per_second(100, FIXED).quota(refill).build().unwrap();
    let zero = Instant::now();
    let queued = pace.spawn_with(cost(8), ok());
    let reset = |credits| Quota::Reset {
        capacity: 10,
        credits,
        every: SECOND,
    };
    let to = |quota| ThroughputUpdate::new(100, SECOND, FIXED).quota(quota);
    let refused = pace.update(to(reset(3))).await;
    let Err(UpdateError::Invalid { option, reason }) = refused else {
        panic!("a reset to 3 credits never starts a job that costs 8: {refused:?}");
    };
    assert_eq!(option, "quota");
    assert!(reason.contains('8') && reason.contains('3'), "{reason}");
    assert_eq!(pace.update(to(reset(8))).await, Ok(2));
    queued.await.unwrap();
    assert_eq!(zero.elapsed(), SECOND, "the reset brings 8 credits at 1 s");
}

// TC-018 is blocked: a job that waited for an adjustment before an update does
// not stand in the way of that update
#[tokio::test(start_paused = true)]
async fn a_job_that_waits_for_an_adjustment_allows_updates() {
    let reset = Quota::Reset {
        capacity: 10,
        credits: 3,
        every: SECOND,
    };
    let pace = per_second(100, FIXED).quota(reset).build().unwrap();
    let queued = pace.spawn_with(cost(8), ok());
    let faster = ThroughputUpdate::new(200, SECOND, FIXED);
    assert_eq!(pace.update(faster).await, Ok(2));
    assert_eq!(pace.snapshot().queued, 1);
    pace.adjust_quota(QuotaAdjustment::Set(10)).await.unwrap();
    queued.await.unwrap();
}

// TC-018 is blocked; Rust's documented choice: a smaller quota clamps the balance,
// stops no job that has started and evicts no queued job
#[tokio::test(start_paused = true)]
async fn a_smaller_quota_evicts_no_queued_job() {
    let refill = |capacity, credits| Quota::Refill {
        capacity,
        initial_credits: capacity,
        credits,
        every: SECOND,
    };
    let pace = per_second(100, FIXED).quota(refill(10, 1)).build().unwrap();
    let zero = Instant::now();
    let running = pace.spawn_with(cost(8), pending::<Result<(), Infallible>>());
    let queued = pace.spawn_with(cost(3), ok());
    let smaller = ThroughputUpdate::new(100, SECOND, FIXED).quota(refill(4, 3));
    pace.update(smaller).await.unwrap();
    let now = pace.snapshot();
    assert_eq!((now.quota_balance, now.queued), (Some(2), 1));
    queued.await.unwrap();
    assert_eq!(zero.elapsed(), SECOND);
    let now = pace.snapshot();
    assert_eq!(now.quota_balance, Some(1));
    assert_eq!(now.in_flight, 1, "the job that cost 8 still runs");
    assert!(running.now_or_never().is_none());
}

// TC-018 is blocked; Rust's documented choice: the refusal names the option that
// stands in a queued job's way
#[tokio::test(start_paused = true)]
async fn a_refused_update_names_the_option_in_the_way() {
    let bucket = |capacity| ThroughputStrategy::token_bucket(capacity, Start::Empty);
    let quota = |capacity| Quota::Manual {
        capacity,
        initial_credits: 0,
    };
    let pace = per_second(9, bucket(9)).quota(quota(9)).build().unwrap();
    let queued = pace.spawn_with(cost(5), ok());
    let same = || ThroughputUpdate::new(9, SECOND, bucket(9));
    for (update, expected) in [
        (ThroughputUpdate::new(9, SECOND, bucket(4)), "strategy"),
        (ThroughputUpdate::new(4, SECOND, SLIDING), "limit"),
        (same().quota(quota(4)), "quota"),
        (
            same().minimum_start_spacing(Duration::ZERO),
            "minimum_start_spacing",
        ),
    ] {
        let Err(UpdateError::Invalid { option, .. }) = pace.update(update).await else {
            panic!("`{expected}` must be refused");
        };
        assert_eq!(option, expected);
    }
    assert_eq!(pace.snapshot().generation, 1);
    drop(queued);
}

// TC-011 through an update: spacing is removed by name, and the start after the
// change still keeps the old distance
#[tokio::test(start_paused = true)]
async fn minimum_spacing_can_be_removed() {
    let pace = per_second(100, FIXED)
        .minimum_start_spacing(MS * 300)
        .build()
        .unwrap();
    let zero = Instant::now();
    pace.run(ok()).await.unwrap();
    let update = ThroughputUpdate::new(100, SECOND, FIXED).without_minimum_start_spacing();
    pace.update(update).await.unwrap();
    let mut began = Vec::new();
    for _ in 0..3 {
        pace.run(ok()).await.unwrap();
        began.push(zero.elapsed());
    }
    assert_eq!(began, [MS * 300; 3]);
}

// OB-004: the snapshot says how long the head of the queue still waits
#[tokio::test(start_paused = true)]
async fn a_snapshot_shows_the_wait_of_the_queue() {
    let pace = per_second(1, FIXED).build().unwrap();
    assert_eq!(pace.snapshot().next_eligible_in, None);
    pace.run(ok()).await.unwrap();
    let queued = pace.spawn(ok());
    tokio::time::advance(MS * 250).await;
    let now = pace.snapshot();
    assert_eq!((now.queued, now.next_eligible_in), (1, Some(MS * 750)));
    queued.await.unwrap();
    assert_eq!(pace.snapshot().next_eligible_in, None);
}

// TC-022 as Rust reads it (D-248): cancel-pending drops running work at once when
// there is no grace period, and spends nothing for queued jobs
#[tokio::test(start_paused = true)]
async fn cancel_pending_stops_running_work() {
    let pace = per_second(1, FIXED).build().unwrap();
    let running = pace.spawn(pending::<Result<(), Infallible>>());
    let queued = pace.spawn(must_not_run());
    settle().await;
    assert_eq!(pace.snapshot().in_flight, 1);
    pace.close(Shutdown::CancelPending);
    let stage = CancelStage::Executing;
    assert_eq!(running.await, Err(Error::Cancelled { stage }));
    let stage = CancelStage::Queued;
    assert_eq!(queued.await, Err(Error::Cancelled { stage }));
    pace.closed().await;
    assert_eq!(pace.snapshot().credits_available, 0, "one start was spent");
}

// TC-022 as Rust reads it (D-248): with a grace period, running work may finish
// within it and is dropped when it ends
#[tokio::test(start_paused = true)]
async fn a_grace_period_lets_running_work_finish() {
    let pace = per_second(2, FIXED)
        .graceful_shutdown_period(SECOND * 5)
        .build()
        .unwrap();
    let zero = Instant::now();
    let quick = pace.spawn(async {
        tokio::time::sleep(SECOND * 2).await;
        Ok::<_, Infallible>(())
    });
    let slow = pace.spawn(pending::<Result<(), Infallible>>());
    let queued = pace.spawn(must_not_run());
    settle().await;
    pace.close(Shutdown::CancelPending);
    let stage = CancelStage::Queued;
    assert_eq!(queued.await, Err(Error::Cancelled { stage }));
    assert_eq!(quick.await, Ok(()));
    assert_eq!(zero.elapsed(), SECOND * 2);
    let stage = CancelStage::Executing;
    assert_eq!(slow.await, Err(Error::Cancelled { stage }));
    pace.closed().await;
    assert_eq!(zero.elapsed(), SECOND * 5);
}

// QA-004, QA-005: a caller outside a full queue enters when a job starts, and the
// caller after the last waiting place is refused
#[tokio::test(start_paused = true)]
async fn a_full_queue_lets_callers_wait_for_room() {
    let pace = per_second(1, FIXED)
        .max_queued(1)
        .overflow(Overflow::Wait { max_waiting: 1 })
        .build()
        .unwrap();
    let zero = Instant::now();
    let jobs: Vec<_> = (0..3).map(|_| pace.spawn(ok())).collect();
    let now = pace.snapshot();
    assert_eq!((now.in_flight + now.queued, now.waiting_for_queue), (2, 1));
    assert_eq!(pace.run(ok()).await, Err(Error::WaitingRoomFull));
    for job in jobs {
        job.await.unwrap();
    }
    assert_eq!(
        zero.elapsed(),
        SECOND * 2,
        "the limit holds for those who waited"
    );
}

// JO-020: a deadline behind a manual quota is not refused at submission, because
// nobody can tell when credit arrives. It ends the job in the queue, for good
#[tokio::test(start_paused = true)]
async fn a_deadline_expires_behind_a_manual_quota() {
    let quota = Quota::Manual {
        capacity: 5,
        initial_credits: 0,
    };
    let pace = per_second(100, FIXED).quota(quota).build().unwrap();
    let options = JobOptions::new().deadline(StartDeadline::within(SECOND));
    let job = pace.spawn_with(options, must_not_run());
    tokio::time::advance(MS * 999).await;
    assert_eq!(pace.snapshot().queued, 1);
    let stage = TimeoutStage::QueueWait;
    assert_eq!(job.await, Err(Error::TimedOut { stage }));
    assert_eq!(pace.adjust_quota(QuotaAdjustment::Add(5)).await, Ok(5));
    assert_eq!(pace.snapshot().quota_balance, Some(5), "nothing was spent");
}

// JO-016: an estimate behind a quota that refills by itself is computed from its
// intervals, with the jobs ahead counted in
#[tokio::test(start_paused = true)]
async fn an_estimate_counts_the_quota_and_the_queue() {
    let refill = Quota::Refill {
        capacity: 4,
        initial_credits: 1,
        credits: 2,
        every: SECOND,
    };
    let pace = per_second(100, FIXED).quota(refill).build().unwrap();
    let zero = Instant::now();
    let ahead = pace.spawn_with(cost(3), ok()); // waits for the refill at 1 s
    let wait = |options: &JobOptions| pace.estimated_start_at(options).unwrap().starts_in();
    assert_eq!(wait(&cost(4)), SECOND * 3); // 0 left at 1 s, then 2 and 4
    assert_eq!(wait(&cost(4).priority(1)), SECOND * 2); // ahead of the queue: 3 at 1 s, 4 at 2 s
    let job = pace.spawn_with(cost(4), ok());
    ahead.await.unwrap();
    job.await.unwrap();
    assert_eq!(zero.elapsed(), SECOND * 3);
}

// RC-015 for a throughput period: the longest one is what the message says
#[tokio::test(start_paused = true)]
async fn the_longest_period_is_the_one_the_message_names() {
    let longest = Duration::from_nanos(u64::MAX);
    let pace = ThroughputController::builder(1, longest, FIXED).build();
    let pace = pace.expect("every period that nanoseconds can count in 64 bits");
    pace.run(ok()).await.unwrap();
    assert_eq!(pace.snapshot().credits_available, 0);

    let too_long = longest + Duration::from_nanos(1);
    match ThroughputController::builder(1, too_long, FIXED).build() {
        Err(ConfigError::Invalid { option, reason }) => {
            assert_eq!(option, "per");
            assert!(reason.contains("about 584 years"), "{reason}");
        }
        other => panic!("expected an error, got {other:?}"),
    }
}

// TC-018 is blocked; Rust's documented choice: a job that already waits for an
// adjustment does not hide a cheaper one that the update would strand
#[tokio::test(start_paused = true)]
async fn a_job_waiting_for_an_adjustment_does_not_hide_a_stranded_one() {
    let reset = |credits| Quota::Reset {
        capacity: 10,
        credits,
        every: SECOND,
    };
    let pace = per_second(100, FIXED).quota(reset(5)).build().unwrap();
    pace.run_with(cost(5), ok()).await.unwrap(); // the balance is spent
    let cheap = pace.spawn_with(cost(4), ok());
    let costly = pace.spawn_with(cost(8), ok());
    let smaller = ThroughputUpdate::new(100, SECOND, FIXED).quota(reset(2));
    let refused = pace.update(smaller).await;
    let Err(UpdateError::Invalid { option, reason }) = refused else {
        panic!("a reset to 2 credits never starts a job that costs 4: {refused:?}");
    };
    assert_eq!(option, "quota");
    assert!(reason.contains('4') && reason.contains('2'), "{reason}");
    cheap.await.unwrap();
    drop(costly);
}

/// A clock one of whose readings reaches the controller late, as when a thread
/// is preempted between reading the time and taking the lock.
#[derive(Clone)]
struct LateReading {
    clock: StepClock,
    late: Arc<Mutex<Option<Instant>>>,
}

impl Clock for LateReading {
    fn now(&self) -> Instant {
        let late = self.late.lock().unwrap().take();
        late.unwrap_or_else(|| self.clock.now())
    }

    fn sleep_until(&self, until: Instant) -> limitful::BoxFuture<'static, ()> {
        self.clock.sleep_until(until)
    }
}

// TC-002: a submission that read the time before a snapshot or an estimate did
// does not start inside a period that these have already looked past
#[tokio::test]
async fn a_look_at_the_controller_is_not_undone_by_an_older_reading() {
    let looks: [fn(&ThroughputController); 2] = [
        |pace| {
            let _ = pace.snapshot();
        },
        |pace| {
            let _ = pace.estimated_start_at(&JobOptions::new());
        },
    ];
    for look in looks {
        let clock = LateReading {
            clock: StepClock::new(),
            late: Arc::default(),
        };
        let period = SECOND * 10;
        let pace = ThroughputController::builder(1, period, SLIDING)
            .clock(clock.clone())
            .build()
            .unwrap();
        let starts = Log::default();
        let sink = starts.clone();
        let _subscription = pace.subscribe(move |event| {
            if let ControllerEvent::CreditsSpent { occurred_at, .. } = event {
                sink.push(*occurred_at);
            }
        });
        assert_eq!(start_now(&pace, 1), 1);
        clock.clock.jump(period.saturating_sub(MS));
        let read_earlier = clock.now();
        clock.clock.jump(MS * 500);
        look(&pace);
        *clock.late.lock().unwrap() = Some(read_earlier);
        pace.spawn(ok()).detach();
        let starts = starts.all();
        assert_eq!(starts.len(), 2);
        assert!(
            starts[1] - starts[0] >= period,
            "{:?}",
            starts[1] - starts[0]
        );
    }
}

// TC-018 is blocked; Rust's documented choice: a job that will never run stands
// in no update's way, also before its caller has taken it out
#[tokio::test]
async fn a_cancelled_job_does_not_refuse_an_update() {
    let clock = StepClock::new();
    let pace = per_second(5, FIXED).clock(clock.clone()).build().unwrap();
    assert_eq!(start_now(&pace, 20), 5);
    let token = CancellationToken::new();
    let queued = pace.spawn_with(cost(5).cancellation(token.clone()), ok());
    token.cancel();
    let lower = ThroughputUpdate::new(2, SECOND, FIXED);
    assert_eq!(pace.update(lower).now_or_never(), Some(Ok(2)));
    drop(queued);
}
