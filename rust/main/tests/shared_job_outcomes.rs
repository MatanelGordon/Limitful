//! What each caller of a shared job is told: its deadline, its cancellation and
//! the refusal of its job.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    future::Future,
    pin::{Pin, pin},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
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
    // Once: a late call that is refused makes an event of its own.
    let called = AtomicBool::new(false);
    let listener = move |event: &ControllerEvent| {
        let rejected = matches!(event, ControllerEvent::JobRejected { .. });
        if rejected && !called.swap(true, Ordering::Relaxed) {
            let mut call = again.call_with(1, JobOptions::new().id("late"));
            // A refused call is ready at once, and must not be polled again.
            let mut cx = Context::from_waker(Waker::noop());
            if Pin::new(&mut call).poll(&mut cx).is_pending() {
                *slot.lock().unwrap() = Some(call);
            }
        }
    };
    (late, listener)
}

// JO-033: a job that was refused is over, so a call made when the refusal is
// announced is a submission of its own
#[tokio::test]
async fn a_refused_job_is_not_joined() {
    let limit = RateController::builder(1).max_queued(0).build().unwrap();
    let _held = hold(&limit).await;
    let load = share(&limit, loader());
    let events = record(&limit);
    let (late, listener) = call_again(&load);
    limit.subscribe(listener).detach();
    let first = load.call_with(1, JobOptions::new().id("first")).await;
    assert_eq!(first, Err(Error::QueueFull));
    assert!(late.lock().unwrap().is_none(), "the late call was refused");
    assert_eq!(
        story(&events),
        ["first rejected: QueueFull", "late rejected: QueueFull"]
    );
    assert_eq!(limit.snapshot().totals.rejected, 2);
}

// JO-033: the same for a refusal that a dynamic controller decides itself,
// before any group has the job
#[tokio::test]
async fn a_job_refused_for_its_group_is_not_joined() {
    let groups =
        DynamicGroupController::builder(|_: &&'static str| GroupPolicy::rate(1).max_queued(4))
            .idle_time_to_live(SECOND * 60)
            .max_active_groups(1)
            .build()
            .unwrap();
    let _held = hold_in(&groups.group("busy")).await;
    let load = groups
        .group("other")
        .wrap(loader())
        .share_job_by(ToString::to_string);
    let events = record(&groups);
    let (_, listener) = call_again(&load);
    groups.subscribe(listener).detach();
    let first = load.call_with(1, JobOptions::new().id("first")).await;
    assert!(first.is_err(), "no room for the group: {first:?}");
    let story = story(&events);
    let rejected = |id: &str| story.iter().any(|line| line.starts_with(id));
    assert!(
        rejected("first rejected") && rejected("late rejected") && story.len() == 2,
        "{story:?}"
    );
}

// JO-034 with D-252: a caller's own cancellation is its outcome, whatever the
// other callers' deadlines made of a job that never started
#[tokio::test]
async fn a_cancelled_caller_is_not_told_of_anothers_deadline() {
    let clock = ManualClock::new();
    let limit = RateController::builder(1)
        .clock(clock.clone())
        .build()
        .unwrap();
    let held = hold(&limit).await;
    let load = share(&limit, loader());
    let token = CancellationToken::new();
    let options = JobOptions::new().cancellation(token.clone());
    let mut cancelled = pin!(load.call_with(1, options));
    assert!(poll!(cancelled.as_mut()).is_pending());
    let mut hurried = pin!(load.call_with(1, within(SECOND)));
    assert!(poll!(hurried.as_mut()).is_pending());
    token.cancel();
    // Neither caller is polled until the slot frees, after the deadline.
    clock.advance(SECOND * 2).await;
    held.finish(()).await;
    settle().await;
    let stage = TimeoutStage::QueueWait;
    assert_eq!(hurried.await, Err(Error::TimedOut { stage }));
    let stage = CancelStage::Queued;
    assert_eq!(cancelled.await, Err(Error::Cancelled { stage }));
}

fn room_for_one() -> RateController {
    RateController::builder(1)
        .max_queued(0)
        .overflow(Overflow::Wait { max_waiting: 1 })
        .build()
        .unwrap()
}

// QA-007: a job that the engine took out while it waited for room was never
// admitted, and its caller hears the stage that the event names
#[tokio::test]
async fn a_cancelled_waiter_is_told_it_was_never_admitted() {
    let limit = room_for_one();
    let _held = hold(&limit).await;
    let events = record(&limit);
    let token = CancellationToken::new();
    let options = JobOptions::new().id("a").cancellation(token.clone());
    let load = share(&limit, loader());
    let mut call = pin!(load.call_with(1, options));
    assert!(poll!(call.as_mut()).is_pending());
    token.cancel();
    // Another job needs the room, so the engine takes the cancelled one out.
    let mut other = pin!(limit.run(ok()));
    assert!(poll!(other.as_mut()).is_pending());
    let stage = CancelStage::PreAdmission;
    let cause = CancelCause::Caller;
    assert_eq!(
        events.outcomes(),
        [("a".into(), JobOutcome::Cancelled { stage, cause })]
    );
    assert_eq!(call.await, Err(Error::Cancelled { stage }));
}

// RS-021, QA-007: the same when the runtime of a waiting job goes away
#[test]
fn a_dropped_runtime_cancels_a_waiting_job_before_admission() {
    let (gone, stays) = (runtime(false), runtime(false));
    let limit = room_for_one();
    let _held = stays.block_on(hold(&limit));
    let events = record(&limit);
    let load = share(&limit, loader());
    let mut first = Box::pin(load.call_with(1, JobOptions::new().id("a")));
    gone.block_on(async { assert!(poll!(first.as_mut()).is_pending()) });
    let mut second = Box::pin(load.call(1));
    stays.block_on(async { assert!(poll!(second.as_mut()).is_pending()) });
    drop(gone);
    let stage = CancelStage::PreAdmission;
    let cause = CancelCause::Caller;
    assert_eq!(
        events.outcomes(),
        [("a".into(), JobOutcome::Cancelled { stage, cause })]
    );
    assert_eq!(stays.block_on(second), Err(Error::Cancelled { stage }));
    drop(first);
}

// JO-034: the job runs as a task, so the slot of running work that its last
// caller left is free once that task runs again, not when the call is dropped
#[test]
fn an_abandoned_running_job_frees_its_slot_when_its_task_runs() {
    let runtime = runtime(false);
    let limit = one_slot();
    let load = share(&limit, stuck());
    let mut call = Box::pin(load.call(1));
    runtime.block_on(async {
        assert!(poll!(call.as_mut()).is_pending());
        settle().await;
    });
    drop(call);
    assert_eq!(limit.snapshot().in_flight, 1, "nobody has run the task");
    runtime.block_on(settle());
    assert_eq!(limit.snapshot().in_flight, 0);
}

// JO-032, D-252: a caller that misses its deadline while polled is announced as
// timed out, not as a cancellation
#[tokio::test(start_paused = true)]
async fn a_missed_deadline_is_announced_as_timed_out() {
    let limit = one_slot();
    let _held = hold(&limit).await;
    let events = record(&limit);
    let load = share(&limit, loader());
    let options = within(SECOND).id("a");
    let stage = TimeoutStage::QueueWait;
    assert_eq!(
        load.call_with(1, options).await,
        Err(Error::TimedOut { stage })
    );
    assert_eq!(
        events.outcomes(),
        [("a".into(), JobOutcome::TimedOut { stage })]
    );
}

// JO-032: an execution timeout is an outcome that every caller shares, and the
// slot is free by then
#[tokio::test(start_paused = true)]
async fn an_execution_timeout_reaches_every_caller() {
    let limit = RateController::builder(1)
        .execution_timeout(SECOND)
        .build()
        .unwrap();
    let load = share(&limit, stuck());
    let all = join_all([load.call(1), load.call(1), load.call(1)]).await;
    let stage = TimeoutStage::Execution;
    assert_eq!(all, vec![Err(Error::TimedOut { stage }); 3]);
    assert_eq!(limit.snapshot().in_flight, 0);
}

// JO-031, LC-003: a drain lets a call join work that is running, and refuses a
// new key
#[tokio::test]
async fn a_call_joins_running_work_during_a_drain() {
    let limit = one_slot();
    let load = share(
        &limit,
        Box::new(|n| {
            async move {
                tokio::task::yield_now().await;
                Ok(n)
            }
            .boxed()
        }),
    );
    let mut first = pin!(load.call(1));
    assert!(poll!(first.as_mut()).is_pending());
    limit.close(Shutdown::Drain);
    let mut joiner = pin!(load.call(1));
    assert!(matches!(poll!(joiner.as_mut()), Poll::Pending));
    assert_eq!(load.call(2).await, Err(Error::Closed));
    assert_eq!((first.await, joiner.await), (Ok(1), Ok(1)));
    assert_eq!(load.call(1).await, Err(Error::Closed));
}

// JO-038 as D-252 decided it: the first deadline of a group with a clock of
// its own is read on that clock, before the group exists
#[tokio::test]
async fn the_first_deadline_of_a_group_is_read_on_its_clock() {
    let own = ManualClock::new();
    own.advance(SECOND * 3600).await;
    let groups = DynamicGroupController::builder(move |_: &&'static str| {
        GroupPolicy::rate(1).clock(own.clone()).max_queued(4)
    })
    .idle_time_to_live(SECOND * 60)
    .max_active_groups(4)
    .clock(ManualClock::new())
    .build()
    .unwrap();
    let load = groups
        .group("acme")
        .wrap(loader())
        .share_job_by(ToString::to_string);
    assert_eq!(load.call_with(1, within(SECOND)).await, Ok(10));
}
