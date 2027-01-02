//! TC: a `ThroughputController` whose strategy changes to a sliding window with
//! a longer period, and what that window counts of the starts made before it.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::time::Duration;

use common::{LateClock as StepClock, MS, ok};
use futures::FutureExt;
use limitful::{
    JobOptions, Start, ThroughputBuilder, ThroughputController, ThroughputStrategy,
    ThroughputUpdate,
};

const SECOND: Duration = Duration::from_secs(1);
const FIXED: ThroughputStrategy = ThroughputStrategy::FixedWindow;
const SLIDING: ThroughputStrategy = ThroughputStrategy::SlidingWindow;

fn per_second(limit: u32, strategy: ThroughputStrategy) -> ThroughputBuilder {
    ThroughputController::builder(limit, SECOND, strategy)
}

/// Starts as many jobs as the limit allows right now, up to `most`.
fn start_now(pace: &ThroughputController, most: usize) -> usize {
    let started = |_: &usize| {
        pace.can_start_now(&JobOptions::new())
            && matches!(pace.run(ok()).now_or_never(), Some(Ok(())))
    };
    (0..most).take_while(started).count()
}

async fn update(pace: &ThroughputController, limit: u32, per: Duration, to: ThroughputStrategy) {
    pace.update(ThroughputUpdate::new(limit, per, to))
        .await
        .unwrap();
}

// TC-017 is blocked; Rust's documented staging: a sliding window that takes over
// from a fixed window which itself replaced a looser rule cannot tell what that
// rule let start, so it counts a full window there
#[tokio::test]
async fn a_switch_counts_what_an_earlier_fixed_rule_let_start() {
    let clock = StepClock::new();
    let pace = per_second(10, FIXED).clock(clock.clone()).build().unwrap();
    for _ in 0..3 {
        assert_eq!(start_now(&pace, 20), 10); // at 0 s, 1 s and 2 s
        clock.jump(SECOND);
    }
    update(&pace, 1, SECOND, FIXED).await; // at 3 s: in force from 4 s
    clock.jump(SECOND);
    assert_eq!(start_now(&pace, 20), 1);
    clock.jump(MS * 500);
    update(&pace, 15, SECOND * 10, SLIDING).await; // at 4.5 s: in force from 5 s
    clock.jump(MS * 500);
    assert_eq!(start_now(&pace, 20), 0, "31 starts are 5 s old at most");
    clock.jump(MS * 8999);
    assert_eq!(start_now(&pace, 20), 0);
    clock.jump(MS);
    // 10 s after the one-a-second rule took over; its own start is 9.5 s old.
    assert_eq!(start_now(&pace, 20), 14);
    clock.jump(MS * 500);
    assert_eq!(start_now(&pace, 20), 1);
}

// TC-017 is blocked; Rust's documented staging: the same for a token bucket whose
// rate was lowered before the switch
#[tokio::test]
async fn a_switch_counts_what_an_earlier_bucket_let_start() {
    let clock = StepClock::new();
    let bucket = |capacity| ThroughputStrategy::token_bucket(capacity, Start::Full);
    let pace = per_second(50, bucket(50))
        .clock(clock.clone())
        .build()
        .unwrap();
    for seconds in 0..3 {
        assert_eq!(start_now(&pace, 90), 50, "at {seconds} s");
        clock.jump(SECOND);
    }
    update(&pace, 1, SECOND, bucket(1)).await; // at 3 s, at once: the bucket keeps 1
    assert_eq!(start_now(&pace, 20), 1);
    clock.jump(MS * 500);
    update(&pace, 15, SECOND * 10, SLIDING).await; // at 3.5 s: in force from 4.5 s
    clock.jump(SECOND);
    assert_eq!(start_now(&pace, 20), 0, "151 starts are 4.5 s old at most");
    clock.jump(MS * 8499);
    assert_eq!(start_now(&pace, 20), 0);
    clock.jump(MS);
    // 10 s after the slower bucket took over. Its one start and the credit it
    // may have added since are counted at the update, 9.5 s ago.
    assert_eq!(start_now(&pace, 20), 13);
    clock.jump(MS * 500);
    assert_eq!(start_now(&pace, 20), 2);
}

// TC-017 is blocked; Rust's documented staging: a sliding window that took over
// a moment ago and is given a longer period at once has forgotten nothing yet,
// but it never saw what started before its first period
#[tokio::test]
async fn a_longer_period_right_after_a_switch_assumes_a_full_window() {
    let clock = StepClock::new();
    let pace = per_second(10, FIXED).clock(clock.clone()).build().unwrap();
    for _ in 0..3 {
        assert_eq!(start_now(&pace, 20), 10); // at 0 s, 1 s and 2 s
        clock.jump(SECOND);
    }
    clock.jump(MS * 500);
    update(&pace, 10, SECOND, SLIDING).await; // at 3.5 s: in force from 4 s
    clock.jump(MS * 500);
    update(&pace, 15, SECOND * 10, SLIDING).await; // at 4 s
    assert_eq!(start_now(&pace, 20), 0, "30 starts are 4 s old at most");
    clock.jump(MS * 8999);
    assert_eq!(start_now(&pace, 20), 0);
    clock.jump(MS);
    // 10 s after the first period of the sliding window began, at 3 s.
    assert_eq!(start_now(&pace, 20), 15);
}

// TC-017 is blocked; Rust's documented staging: nothing started before the
// controller was built, so a sliding window that takes over soon afterwards holds
// only the real starts against its longer period
#[tokio::test]
async fn a_switch_assumes_nothing_before_the_controller_was_built() {
    let minute = SECOND * 60;
    let clock = StepClock::new();
    let pace = ThroughputController::builder(100, minute, FIXED)
        .clock(clock.clone())
        .build()
        .unwrap();
    assert_eq!(start_now(&pace, 5), 5);
    clock.jump(SECOND * 5);
    update(&pace, 50, minute * 60, SLIDING).await; // in force from 60 s
    clock.jump(SECOND * 55);
    assert_eq!(start_now(&pace, 200), 45, "5 starts so far");
    clock.jump(minute * 59 + SECOND * 5);
    assert_eq!(start_now(&pace, 200), 5, "they are counted at the update");

    let clock = StepClock::new();
    let bucket = ThroughputStrategy::token_bucket(5, Start::Full);
    let pace = per_second(5, bucket).clock(clock.clone()).build().unwrap();
    assert_eq!(start_now(&pace, 20), 5);
    clock.jump(MS * 500);
    update(&pace, 50, SECOND * 10, SLIDING).await; // in force from 1.5 s
    clock.jump(SECOND);
    // It began with 5 and half a second added 3 at most: 2 are left, so 6 are gone.
    assert_eq!(start_now(&pace, 200), 44);

    // A bucket that began empty has let nothing start that it did not add.
    let clock = StepClock::new();
    let empty = ThroughputStrategy::token_bucket(40, Start::Empty);
    let pace = per_second(5, empty).clock(clock.clone()).build().unwrap();
    clock.jump(MS * 500);
    update(&pace, 50, SECOND * 10, SLIDING).await; // in force from 1.5 s
    clock.jump(SECOND);
    assert_eq!(start_now(&pace, 200), 49, "3 added at most, 2 still there");
}

// TC-017 is blocked; Rust's documented staging: sending the rule in force again
// changes nothing, so a later switch still knows how long that rule has held
#[tokio::test]
async fn the_same_rule_sent_again_hides_nothing() {
    let clock = StepClock::new();
    let pace = per_second(10, FIXED).clock(clock.clone()).build().unwrap();
    assert_eq!(start_now(&pace, 3), 3);
    clock.jump(MS * 500);
    update(&pace, 10, SECOND, FIXED).await;
    clock.jump(SECOND);
    update(&pace, 50, SECOND * 10, SLIDING).await; // at 1.5 s: in force from 2 s
    clock.jump(MS * 500);
    // One earlier window, counted as full: 10 of the 50.
    assert_eq!(start_now(&pace, 200), 40);
}

// TC-017 is blocked; Rust's documented staging: a switch that lowers the limit
// does not forget how much had started, so a later raise over a longer period
// cannot pass its limit
#[tokio::test]
async fn a_limit_lowered_at_a_switch_then_raised_counts_every_start() {
    let clock = StepClock::new();
    let pace = ThroughputController::builder(10, MS * 100, FIXED)
        .clock(clock.clone())
        .build()
        .unwrap();
    clock.jump(MS * 10);
    assert_eq!(start_now(&pace, 20), 10); // at 10 ms
    clock.jump(MS * 100);
    update(&pace, 1, SECOND, SLIDING).await; // at 110 ms: in force from 200 ms
    clock.jump(MS * 90);
    update(&pace, 10, SECOND * 2, SLIDING).await;
    clock.jump(SECOND);
    assert_eq!(start_now(&pace, 20), 0, "10 starts are 1.19 s old");
    // The fixed window's starts are counted at the start of its last window.
    clock.jump(MS * 900);
    assert_eq!(start_now(&pace, 20), 10);
}

// TC-017 is blocked; Rust's documented staging: what a rule before the last
// switch let start is unknown, and stays unknown however far the limit is raised
#[tokio::test]
async fn an_unknown_rule_stays_unknown_when_the_limit_is_raised() {
    let clock = StepClock::new();
    let pace = per_second(10, FIXED).clock(clock.clone()).build().unwrap();
    for _ in 0..3 {
        assert_eq!(start_now(&pace, 20), 10); // at 0 s, 1 s and 2 s
        clock.jump(SECOND);
    }
    update(&pace, 1, SECOND, FIXED).await; // at 3 s: in force from 4 s
    clock.jump(SECOND);
    update(&pace, 1, SECOND, SLIDING).await; // at 4 s: in force from 5 s
    clock.jump(SECOND);
    update(&pace, 2, SECOND * 20, SLIDING).await;
    update(&pace, 100, SECOND * 20, SLIDING).await;
    assert_eq!(
        start_now(&pace, 200),
        0,
        "nobody knows how many ran before 4 s"
    );
    clock.jump((SECOND * 19).saturating_sub(MS));
    assert_eq!(start_now(&pace, 200), 0);
    // 20 s after the one-a-second rule took over. The limit of 2 that the last
    // update replaced holds for one more of its periods.
    clock.jump(MS);
    assert_eq!(start_now(&pace, 200), 2);
    clock.jump(SECOND);
    assert_eq!(start_now(&pace, 200), 98);
}

// TC-017 is blocked; Rust's documented staging: a fixed window that takes over
// from a sliding one counts an assumed number as one full limit at most, so a
// controller that never started a job is not held back for a day
#[tokio::test]
async fn a_fixed_window_counts_an_assumption_as_one_limit_at_most() {
    let hour = SECOND * 3600;
    let clock = StepClock::new();
    let pace = per_second(1000, FIXED)
        .clock(clock.clone())
        .build()
        .unwrap();
    clock.jump(hour);
    update(&pace, 1000, hour, SLIDING).await;
    clock.jump(SECOND * 2);
    update(&pace, 100_000, hour * 24, FIXED).await; // in force one hour on
    clock.jump(hour);
    assert_eq!(pace.snapshot().credits_available, 99_000);
}

// TC-017 is blocked; Rust's documented staging: the same for a number that
// nobody knows, from a rule before the last switch
#[tokio::test]
async fn a_fixed_window_is_not_blocked_by_an_unknown_rule() {
    let hour = SECOND * 3600;
    let clock = StepClock::new();
    let pace = per_second(1000, FIXED)
        .clock(clock.clone())
        .build()
        .unwrap();
    update(&pace, 2000, SECOND, FIXED).await;
    clock.jump(SECOND * 2);
    update(&pace, 10, hour, SLIDING).await;
    clock.jump(SECOND * 2);
    update(&pace, 100_000, hour * 24, FIXED).await;
    clock.jump(hour);
    // What is assumed counts, as one limit of the sliding window each.
    let available = pace.snapshot().credits_available;
    assert!((99_900..100_000).contains(&available), "{available}");
}

// TC-017 is blocked; Rust's documented staging: the count a bucket hands over
// does not get lost in a capacity that is close to the largest number
#[tokio::test]
async fn a_huge_bucket_hands_over_what_it_let_start() {
    let clock = StepClock::new();
    let bucket = ThroughputStrategy::token_bucket(u32::MAX, Start::Full);
    let pace = per_second(u32::MAX, bucket)
        .clock(clock.clone())
        .build()
        .unwrap();
    assert_eq!(start_now(&pace, 30), 30);
    clock.jump(SECOND);
    update(&pace, 3, SECOND * 3600, SLIDING).await;
    clock.jump(SECOND * 2);
    assert_eq!(pace.snapshot().credits_available, 0, "30 starts 3 s ago");
}

// TC-017 is blocked; Rust's documented staging: what a token bucket may have let
// start is a bound nobody saw reached, so a fixed window counts it as one limit
// of the sliding window at most
#[tokio::test]
async fn a_fixed_window_is_not_blocked_by_what_a_bucket_may_have_let_start() {
    let hour = SECOND * 3600;
    let clock = StepClock::new();
    let bucket = ThroughputStrategy::token_bucket(1000, Start::Full);
    let pace = per_second(1000, bucket)
        .clock(clock.clone())
        .build()
        .unwrap();
    clock.jump(hour);
    update(&pace, 1000, hour, SLIDING).await;
    clock.jump(SECOND * 2);
    update(&pace, 100_000, hour * 24, FIXED).await;
    clock.jump(hour);
    assert_eq!(pace.snapshot().credits_available, 99_000);
}
