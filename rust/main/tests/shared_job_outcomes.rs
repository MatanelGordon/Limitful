//! What each caller of a shared job is told: its deadline, its cancellation and
//! the refusal of its job.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    future::Future,
    pin::{Pin, pin},
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
    time::Duration,
};

use common::{LateClock, Log, hold, hold_in, ok, record, runtime, settle};
use futures::{FutureExt, future::BoxFuture, future::join_all, poll};
use limitful::{
    BoxFuture as ClockFuture, CancelCause, CancelStage, CancellationToken, Clock, Coalesced,
    ControllerEvent, DynamicGroupController, Error, GroupPolicy, JobOptions, JobOutcome,
    ManualClock, Overflow, RateController, Shutdown, StartDeadline, TimeoutStage,
};
use tokio::time::Instant;

const SECOND: Duration = Duration::from_secs(1);

type Work = BoxFuture<'static, Result<u32, String>>;
type Load = Box<dyn Fn(u32) -> Work + Send + Sync>;

fn loader() -> Load {
    Box::new(|n| Box::pin(async move { Ok(n * 10) }))
}

fn stuck() -> Load {
    Box::new(|_| Box::pin(std::future::pending()))
}

fn share(limit: &RateController, load: Load) -> Coalesced<u32, Load> {
    limit.wrap(load).share_job_by(ToString::to_string)
}

fn within(limit: Duration) -> JobOptions {
    JobOptions::new().deadline(StartDeadline::within(limit))
}

fn one_slot() -> RateController {
    RateController::builder(1).build().unwrap()
}

/// A clock on which time passes between any two readings, as on a real one.
struct Ticking(Mutex<Instant>);

impl Clock for Ticking {
    fn now(&self) -> Instant {
        let mut now = self.0.lock().unwrap();
        *now += Duration::from_millis(1);
        *now
    }

    fn sleep_until(&self, _: Instant) -> ClockFuture<'static, ()> {
        Box::pin(std::future::pending())
    }
}

// JO-038 as D-252 decided it: `within` counts from the submission, so "now or
// never" on a free slot starts, as a plain call does
#[tokio::test]
async fn within_zero_starts_on_a_free_slot() {
    let limit = RateController::builder(1)
        .clock(Ticking(Mutex::new(Instant::now())))
        .build()
        .unwrap();
    let plain = limit.wrap(loader());
    let now = within(Duration::ZERO);
    assert_eq!(plain.call_with(1, now.clone()).await, Ok(10), "control");
    assert_eq!(share(&limit, loader()).call_with(1, now).await, Ok(10));
}

// JO-038 as D-252 decided it: time that the submission itself takes, such as the
// first concurrency sample, is not time the caller waited
#[tokio::test]
async fn within_does_not_count_the_first_sample() {
    let clock = LateClock::new();
    let slow = clock.clone();
    let limit = RateController::builder(1)
        .concurrency_sampler(move |_| {
            slow.jump(SECOND);
            Some(1)
        })
        .clock(clock)
        .build()
        .unwrap();
    let load = share(&limit, loader());
    assert_eq!(load.call_with(1, within(SECOND / 2)).await, Ok(10));
}

/// Makes the same call from the listener that hears the first refusal, and
/// returns every event line about a job.
fn story(events: &Log<ControllerEvent>) -> Vec<String> {
    let line = |event: &ControllerEvent| match event {
        ControllerEvent::CallCoalesced {
            job_id, caller_id, ..
        } => Some(format!("{caller_id} joined {job_id}")),
        ControllerEvent::JobRejected { job_id, reason, .. } => {
            Some(format!("{job_id} rejected: {reason:?}"))
        }
        _ => None,
    };
    events.all().iter().filter_map(line).collect()
}

type Late = Arc<Mutex<Option<limitful::CoalescedCall<u32, String>>>>;

/// A listener that calls `load` once more when it first hears a refusal.
fn call_again(load: &Coalesced<u32, Load>) -> (Late, impl Fn(&ControllerEvent) + use<>) {
    let late: Late = Arc::default();
    let (again, slot) = (load.clone(), Arc::clone(&late));
    let listener = move |event: &ControllerEvent| {
        let mut slot = slot.lock().unwrap();
        if matches!(event, ControllerEvent::JobRejected { .. }) && slot.is_none() {
            let mut call = again.call_with(1, JobOptions::new().id("late"));
            // A refused call is ready at once, and must not be polled again.
            let mut cx = Context::from_waker(Waker::noop());
            if Pin::new(&mut call).poll(&mut cx).is_pending() {
                *slot = Some(call);
            }
        }
    };
    (late, listener)
}

fn room_for_one() -> RateController {
    RateController::builder(1)
        .max_queued(0)
        .overflow(Overflow::Wait { max_waiting: 1 })
        .build()
        .unwrap()
}
