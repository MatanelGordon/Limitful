//! TC: which waiting jobs stand in the way of a `ThroughputController` update.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::time::Duration;

use common::{LateClock as StepClock, ok};
use futures::FutureExt;
use limitful::{
    CancellationToken, JobOptions, Quota, ThroughputBuilder, ThroughputController,
    ThroughputStrategy, ThroughputUpdate, UpdateError,
};

const SECOND: Duration = Duration::from_secs(1);
const FIXED: ThroughputStrategy = ThroughputStrategy::FixedWindow;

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
