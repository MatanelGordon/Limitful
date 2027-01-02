//! INV-7 for JO-031 to JO-038: the engine knows who still wants a shared job, so
//! a job that nobody wants any more never starts and holds no place.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    future::Future,
    pin::{Pin, pin},
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
    time::Duration,
};

use common::{Log, MS, hold, ok, record};
use futures::{future::BoxFuture, poll};
use limitful::{
    CancelCause, CancelStage, CancellationToken, Clock, CoalescedCall, ControllerEvent, Error,
    JobOptions, JobOutcome, ManualClock, RateController, StartDeadline, ThroughputController,
    ThroughputStrategy, TimeoutStage,
};
use tokio::time::Instant;

const SECOND: Duration = Duration::from_secs(1);

type Work = BoxFuture<'static, Result<u32, String>>;
type Load = Box<dyn Fn(u32) -> Work + Send + Sync>;

/// Logs each execution and succeeds at once.
fn loader(runs: &Log<u32>) -> Load {
    let runs = runs.clone();
    Box::new(move |n| {
        let runs = runs.clone();
        Box::pin(async move {
            runs.push(n);
            Ok(n * 10)
        })
    })
}

fn within(limit: Duration) -> JobOptions {
    JobOptions::new().deadline(StartDeadline::within(limit))
}

async fn settle() {
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
}

fn begin(mut call: CoalescedCall<u32, String>) -> CoalescedCall<u32, String> {
    let _ = Pin::new(&mut call).poll(&mut Context::from_waker(Waker::noop()));
    call
}

/// A clock that moves only by hand and wakes nobody: a sleep is ready when it is
/// polled at or after its moment, as when every timer fires late.
#[derive(Clone)]
struct Jump(Arc<Mutex<Instant>>);

impl Jump {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(Instant::now())))
    }

    fn by(&self, duration: Duration) {
        *self.0.lock().unwrap() += duration;
    }
}

struct JumpSleep(Jump, Instant);

impl Future for JumpSleep {
    type Output = ();

    fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<()> {
        if self.0.now() >= self.1 {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

impl Clock for Jump {
    fn now(&self) -> Instant {
        *self.0.lock().unwrap()
    }

    fn sleep_until(&self, until: Instant) -> BoxFuture<'static, ()> {
        Box::pin(JumpSleep(self.clone(), until))
    }
}

// INV-7, JO-038 as D-252 decided it: a queued shared job leaves the queue when
// the last deadline among its callers passes, whether or not they are polled
#[tokio::test]
async fn a_shared_job_past_every_deadline_never_runs() {
    let clock = ManualClock::new();
    let limit = RateController::builder(1)
        .clock(clock.clone())
        .build()
        .unwrap();
    let runs = Log::default();
    let load = limit.wrap(loader(&runs)).share_job_by(ToString::to_string);
    let held = hold(&limit).await;
    let events = record(&limit);
    let mut first = pin!(load.call_with(1, within(SECOND).id("a")));
    let mut second = pin!(load.call_with(1, within(SECOND * 3)));
    assert!(poll!(first.as_mut()).is_pending());
    assert!(poll!(second.as_mut()).is_pending());

    // The callers' tasks are busy: they do not poll their calls for a minute.
    clock.advance(SECOND * 2).await;
    assert_eq!(limit.snapshot().queued, 1, "one caller can still be served");
    clock.advance(SECOND * 58).await;
    assert_eq!(limit.snapshot().queued, 0, "removed, not only abandoned");
    held.finish(()).await;
    settle().await;
    let stage = TimeoutStage::QueueWait;
    assert_eq!(first.await, Err(Error::TimedOut { stage }));
    assert_eq!(second.await, Err(Error::TimedOut { stage }));
    assert_eq!(runs.all().len(), 0);
    let finished: Vec<_> = events
        .outcomes()
        .into_iter()
        .filter(|(id, _)| id == "a")
        .collect();
    assert_eq!(finished, [("a".into(), JobOutcome::TimedOut { stage })]);
}

// JO-038 as D-252 decided it: the job's deadline is the latest among the callers
// still attached, and there is none while one of them has none
#[tokio::test]
async fn a_shared_jobs_deadline_follows_its_callers() {
    let clock = ManualClock::new();
    let limit = RateController::builder(1)
        .clock(clock.clone())
        .build()
        .unwrap();
    let runs = Log::default();
    let load = limit.wrap(loader(&runs)).share_job_by(ToString::to_string);
    let held = hold(&limit).await;
    let stage = TimeoutStage::QueueWait;

    let mut hurried = pin!(load.call_with(1, within(SECOND)));
    let mut patient = Box::pin(load.call_with(1, within(SECOND * 5)));
    assert!(poll!(hurried.as_mut()).is_pending());
    assert!(poll!(patient.as_mut()).is_pending());
    drop(patient);
    assert_eq!(limit.snapshot().queued, 1);
    clock.advance(SECOND).await;
    assert_eq!(
        limit.snapshot().queued,
        0,
        "the later deadline left with its caller"
    );
    assert_eq!(hurried.await, Err(Error::TimedOut { stage }));

    let mut hurried = pin!(load.call_with(1, within(SECOND)));
    let mut unhurried = pin!(load.call(1));
    assert!(poll!(hurried.as_mut()).is_pending());
    assert!(poll!(unhurried.as_mut()).is_pending());
    clock.advance(SECOND * 10).await;
    assert_eq!(limit.snapshot().queued, 1, "one caller has all the time");
    assert_eq!(hurried.await, Err(Error::TimedOut { stage }));
    held.finish(()).await;
    assert_eq!(unhurried.await, Ok(10));
    assert_eq!(runs.all(), [1]);
}

// INV-7, JO-034 as D-248 changed it: a queued shared job whose callers have all
// cancelled never runs, even if none of them was polled since; one caller who
// still wants it is enough for it to run
#[tokio::test]
async fn a_shared_job_whose_callers_all_cancelled_never_runs() {
    for survivor in [false, true] {
        let limit = RateController::builder(1).build().unwrap();
        let runs = Log::default();
        let load = limit.wrap(loader(&runs)).share_job_by(ToString::to_string);
        let held = hold(&limit).await;
        let events = record(&limit);
        let token = CancellationToken::new();
        let leaving = |id| JobOptions::new().id(id).cancellation(token.clone());
        let mut first = pin!(load.call_with(1, leaving("a")));
        let mut second = pin!(load.call_with(1, leaving("b")));
        assert!(poll!(first.as_mut()).is_pending());
        assert!(poll!(second.as_mut()).is_pending());
        let mut third = survivor.then(|| Box::pin(load.call(1)));
        if let Some(third) = &mut third {
            assert!(poll!(third.as_mut()).is_pending());
        }

        // The slot frees before any caller is polled again.
        token.cancel();
        held.finish(()).await;
        settle().await;
        assert_eq!(runs.all().len(), usize::from(survivor));
        if let Some(third) = third {
            assert_eq!(third.await, Ok(10));
            continue;
        }
        let stage = CancelStage::Queued;
        assert_eq!(first.await, Err(Error::Cancelled { stage }));
        assert_eq!(second.await, Err(Error::Cancelled { stage }));
        let cause = CancelCause::Caller;
        let finished: Vec<_> = events
            .outcomes()
            .into_iter()
            .filter(|(id, _)| id == "a")
            .collect();
        assert_eq!(
            finished,
            [("a".into(), JobOutcome::Cancelled { stage, cause })]
        );
    }
}

// JO-038 as D-252 decided it: a start that comes after a caller's deadline is
// not that caller's success, and a job is not started only for callers it is
// too late for
#[tokio::test]
async fn a_late_start_is_settled_once() {
    for another_caller in [false, true] {
        let clock = Jump::new();
        let strategy = ThroughputStrategy::FixedWindow;
        let pace = ThroughputController::builder(1, SECOND, strategy)
            .clock(clock.clone())
            .build()
            .unwrap();
        pace.run(ok()).await.unwrap();
        let runs = Log::default();
        let load = pace.wrap(loader(&runs)).share_job_by(ToString::to_string);
        let mut hurried = pin!(load.call_with(1, within(SECOND)));
        assert!(poll!(hurried.as_mut()).is_pending());
        let mut patient = another_caller.then(|| Box::pin(load.call(1)));
        if let Some(patient) = &mut patient {
            assert!(poll!(patient.as_mut()).is_pending());
        }
        settle().await;

        // The timer is late: the window opens a millisecond after the deadline.
        clock.by(SECOND + MS);
        let stage = TimeoutStage::QueueWait;
        assert_eq!(
            poll!(hurried.as_mut()),
            Poll::Ready(Err(Error::TimedOut { stage })),
            "the first poll after the deadline settles it"
        );
        if let Some(patient) = patient {
            assert_eq!(patient.await, Ok(10));
        }
        settle().await;
        assert_eq!(runs.all().len(), usize::from(another_caller));
    }
}

// JO-034 as D-248 changed it, QA-009: the last caller to leave a queued job
// takes it out of the queue at once, so its place and its key are free
#[tokio::test]
async fn an_abandoned_queued_job_gives_its_place_back() {
    let limit = RateController::builder(1).max_queued(2).build().unwrap();
    let runs = Log::default();
    let load = limit.wrap(loader(&runs)).share_job_by(ToString::to_string);
    let held = hold(&limit).await;
    let ahead = limit.spawn(ok());
    let events = record(&limit);

    for leave_by_token in [false, true] {
        let token = CancellationToken::new();
        let options = JobOptions::new().id("a").cancellation(token.clone());
        let mut first = Box::pin(load.call_with(1, options));
        assert!(poll!(first.as_mut()).is_pending());
        assert_eq!(limit.snapshot().queued, 2);
        if leave_by_token {
            token.cancel();
            let stage = CancelStage::Queued;
            assert_eq!(first.await, Err(Error::Cancelled { stage }));
        } else {
            drop(first);
        }
        assert_eq!(limit.snapshot().queued, 1, "its place is free at once");
        let stage = CancelStage::Queued;
        let cause = CancelCause::Caller;
        assert_eq!(
            events.outcomes().last(),
            Some(&("a".into(), JobOutcome::Cancelled { stage, cause }))
        );
    }

    let mut next = pin!(load.call(1));
    assert!(poll!(next.as_mut()).is_pending(), "and so is its key");
    held.finish(()).await;
    ahead.await.unwrap();
    assert_eq!(next.await, Ok(10));
    assert_eq!(runs.all(), [1]);
}

// JO-033: a job that ended without ever starting is not joined either, by a
// call made when it is announced finished
#[tokio::test]
async fn a_call_made_when_a_queued_job_ends_starts_a_new_job() {
    let clock = ManualClock::new();
    let limit = RateController::builder(1)
        .queue_wait_timeout(SECOND)
        .clock(clock.clone())
        .build()
        .unwrap();
    let runs = Log::default();
    let load = limit.wrap(loader(&runs)).share_job_by(ToString::to_string);
    let held = hold(&limit).await;
    let late: Arc<Mutex<Option<CoalescedCall<u32, String>>>> = Arc::default();
    let (again, slot) = (load.clone(), Arc::clone(&late));
    limit
        .subscribe(move |event| {
            let mut slot = slot.lock().unwrap();
            let expired = matches!(
                event,
                ControllerEvent::JobFinished {
                    outcome: JobOutcome::TimedOut { .. },
                    ..
                }
            );
            if expired && slot.is_none() {
                *slot = Some(begin(again.call_with(1, JobOptions::new().id("late"))));
            }
        })
        .detach();
    let events = record(&limit);
    let mut first = pin!(load.call_with(1, JobOptions::new().id("first")));
    assert!(poll!(first.as_mut()).is_pending());
    clock.advance(SECOND).await;
    let stage = TimeoutStage::QueueWait;
    assert_eq!(first.await, Err(Error::TimedOut { stage }));
    let late = late.lock().unwrap().take().unwrap();
    held.finish(()).await;
    assert_eq!(late.await, Ok(10), "the expired job answered the late call");
    assert_eq!(runs.all(), [1]);
    let joined = |event: &ControllerEvent| matches!(event, ControllerEvent::CallCoalesced { .. });
    assert!(!events.all().iter().any(joined));
}
