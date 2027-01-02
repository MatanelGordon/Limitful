//! D-268: what holds while a change is still being told to the listeners. A job
//! that had to wait does not run before they were told that it started,
//! whichever thread starts it. A call that joins a shared job finds the job
//! where it really is, though the listeners of its submission have yet to
//! return.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    convert::Infallible,
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    task::{Context, Poll, Waker},
    thread,
    time::Duration,
};

use common::{PATIENCE, ok, within};
use futures::{FutureExt, future::BoxFuture, task::ArcWake};
use limitful::{
    CancelStage, CancellationToken, Coalesced, ControllerEvent, Error, JobOptions, ManualClock,
    Overflow, Quota, QuotaAdjustment, RateController, StartDeadline, ThroughputController,
    ThroughputStrategy,
};
use tokio::sync::oneshot;

const HOUR: Duration = Duration::from_secs(3600);

type Job = Pin<Box<dyn Future<Output = Result<(), Error<Infallible>>> + Send>>;

fn started(event: &ControllerEvent, id: &str) -> bool {
    matches!(event, ControllerEvent::JobStarted { job_id, .. } if job_id.to_string() == id)
}

fn poll(job: &mut Job, waker: &Waker) -> Poll<Result<(), Error<Infallible>>> {
    job.as_mut().poll(&mut Context::from_waker(waker))
}

/// Notes, at the first wake, whether the listeners had been told by then.
struct Woken {
    told: Arc<AtomicBool>,
    told_first: Mutex<Option<bool>>,
}

impl Woken {
    fn new(told: &Arc<AtomicBool>) -> Arc<Self> {
        Arc::new(Self {
            told: Arc::clone(told),
            told_first: Mutex::new(None),
        })
    }

    fn told_first(&self) -> Option<bool> {
        *self.told_first.lock().unwrap()
    }
}

impl ArcWake for Woken {
    fn wake_by_ref(this: &Arc<Self>) {
        let told = this.told.load(Ordering::SeqCst);
        this.told_first.lock().unwrap().get_or_insert(told);
    }
}

/// A limit that two queue-wait limited jobs wait for: one in the queue and one
/// outside it. Adding two credits lets both start in one change.
fn two_wait_for_credits() -> ThroughputController {
    let quota = Quota::Manual {
        capacity: 10,
        initial_credits: 0,
    };
    ThroughputController::builder(100, Duration::from_secs(1), ThroughputStrategy::FixedWindow)
        .quota(quota)
        .max_queued(1)
        .overflow(Overflow::Wait { max_waiting: 1 })
        .queue_wait_timeout(HOUR)
        .build()
        .unwrap()
}

// D-268: a caller that is let into the queue and started by the same change is
// not woken before the listeners were told that it started, though entering the
// queue set it a new limit
#[tokio::test]
async fn a_waiter_let_in_and_started_in_one_change_is_woken_after_its_start() {
    let limit = two_wait_for_credits();
    let told = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&told);
    limit
        .subscribe(move |event| {
            if started(event, "waiter") {
                flag.store(true, Ordering::SeqCst);
            }
        })
        .detach();
    let mut queued: Job = Box::pin(limit.run_with(JobOptions::new().id("queued"), ok()));
    assert!(poll(&mut queued, Waker::noop()).is_pending());
    let woken = Woken::new(&told);
    let waker = futures::task::waker(Arc::clone(&woken));
    let mut waiter: Job = Box::pin(limit.run_with(JobOptions::new().id("waiter"), ok()));
    assert!(poll(&mut waiter, &waker).is_pending());
    assert_eq!(limit.snapshot().waiting_for_queue, 1);

    limit.adjust_quota(QuotaAdjustment::Add(2)).await.unwrap();
    assert_eq!(woken.told_first(), Some(true));
    assert_eq!(poll(&mut waiter, &waker), Poll::Ready(Ok(())));
}

// D-268: nor does its work run if something polls it while the listeners are
// still busy with the other start of that change
#[tokio::test]
async fn a_started_job_does_not_run_while_its_start_is_not_told_yet() {
    let limit = two_wait_for_credits();
    let waiter: Arc<Mutex<Option<Job>>> = Arc::default();
    let early = Arc::new(Mutex::new(None));
    let (job, seen) = (Arc::clone(&waiter), Arc::clone(&early));
    limit
        .subscribe(move |event| {
            if started(event, "queued") {
                let mut job = job.lock().unwrap();
                let job = job.as_mut().expect("the waiter was submitted");
                *seen.lock().unwrap() = Some(poll(job, Waker::noop()).is_ready());
            }
        })
        .detach();
    let mut queued: Job = Box::pin(limit.run_with(JobOptions::new().id("queued"), ok()));
    assert!(poll(&mut queued, Waker::noop()).is_pending());
    let mut second: Job = Box::pin(limit.run_with(JobOptions::new().id("waiter"), ok()));
    assert!(poll(&mut second, Waker::noop()).is_pending());
    *waiter.lock().unwrap() = Some(second);

    limit.adjust_quota(QuotaAdjustment::Add(2)).await.unwrap();
    assert_eq!(*early.lock().unwrap(), Some(false), "the work ran early");
    let mut second = waiter.lock().unwrap().take().unwrap();
    assert_eq!(poll(&mut second, Waker::noop()), Poll::Ready(Ok(())));
}

// D-268: another thread starts a queued job while the submitter is still in its
// `JobQueued` listener, so before the job's future ever looked. The work waits
// for the listeners all the same, and is woken once they were told
#[test]
fn a_job_started_before_its_future_looked_waits_for_the_listeners() {
    within(PATIENCE, || {
        let limit = RateController::builder(1).max_queued(1).build().unwrap();
        let (open, gate) = oneshot::channel::<()>();
        let mut first: Job = Box::pin(limit.run_with(JobOptions::new().id("first"), async move {
            let _ = gate.await;
            Ok(())
        }));
        assert!(poll(&mut first, Waker::noop()).is_pending());

        let (finish_first, finish) = mpsc::channel::<()>();
        let (entered, being_told) = mpsc::channel::<()>();
        let (release, released) = mpsc::channel::<()>();
        let (being_told, released) = (Mutex::new(being_told), Mutex::new(released));
        limit
            .subscribe(move |event| {
                if matches!(event, ControllerEvent::JobQueued { .. }) {
                    finish_first.send(()).unwrap();
                    being_told.lock().unwrap().recv_timeout(PATIENCE).unwrap();
                } else if started(event, "second") {
                    entered.send(()).unwrap();
                    released.lock().unwrap().recv_timeout(PATIENCE).unwrap();
                }
            })
            .detach();
        let other = thread::spawn(move || {
            finish.recv_timeout(PATIENCE).unwrap();
            open.send(()).unwrap();
            futures::executor::block_on(first)
        });

        let told = Arc::new(AtomicBool::new(false));
        let woken = Woken::new(&told);
        let waker = futures::task::waker(Arc::clone(&woken));
        let mut second: Job = Box::pin(limit.run_with(JobOptions::new().id("second"), ok()));
        assert!(poll(&mut second, &waker).is_pending(), "the work ran early");
        assert_eq!(woken.told_first(), None);
        told.store(true, Ordering::SeqCst);
        release.send(()).unwrap();
        other.join().unwrap().unwrap();
        assert_eq!(woken.told_first(), Some(true));
        assert_eq!(poll(&mut second, &waker), Poll::Ready(Ok(())));
    });
}

// D-268, OB-003: a listener that panics on a start keeps no job waiting
#[test]
fn a_listener_that_panics_on_a_start_still_lets_the_job_run() {
    let limit = RateController::builder(1).max_queued(1).build().unwrap();
    limit
        .subscribe(|event| assert!(!started(event, "second"), "a listener panics"))
        .detach();
    let (open, gate) = oneshot::channel::<()>();
    let mut first: Job = Box::pin(limit.run(async move {
        let _ = gate.await;
        Ok(())
    }));
    assert!(poll(&mut first, Waker::noop()).is_pending());
    let told = Arc::new(AtomicBool::new(true));
    let woken = Woken::new(&told);
    let waker = futures::task::waker(Arc::clone(&woken));
    let mut second: Job = Box::pin(limit.run_with(JobOptions::new().id("second"), ok()));
    assert!(poll(&mut second, &waker).is_pending());
    open.send(()).unwrap();
    assert!(poll(&mut first, Waker::noop()).is_ready());
    assert_eq!(woken.told_first(), Some(true));
    assert_eq!(poll(&mut second, &waker), Poll::Ready(Ok(())));
}

// D-268: a job that is admitted at once never waited, so a listener may still
// run one inside itself
#[test]
fn a_job_a_listener_submits_to_a_free_slot_runs_inside_it() {
    let limit = RateController::builder(2).build().unwrap();
    let again = limit.clone();
    let inner = Arc::new(Mutex::new(None));
    let seen = Arc::clone(&inner);
    limit
        .subscribe(move |event| {
            if started(event, "outer") {
                *seen.lock().unwrap() = again.run(ok()).now_or_never();
            }
        })
        .detach();
    let outer = limit.run_with(JobOptions::new().id("outer"), ok());
    assert_eq!(outer.now_or_never(), Some(Ok(())));
    assert_eq!(*inner.lock().unwrap(), Some(Ok::<_, Error<Infallible>>(())));
}

type Work = BoxFuture<'static, Result<u32, Infallible>>;
type Load = Box<dyn Fn(u32) -> Work + Send + Sync>;

/// A shared load that succeeds at once.
fn shared_load(limit: &RateController) -> Coalesced<u32, Load> {
    let load: Load = Box::new(|n| Box::pin(async move { Ok(n) }));
    limit.wrap(load).share_job_by(ToString::to_string)
}

/// A limit with one slot and a clock that stands still, on which a wait for the
/// present moment is over at its first look.
fn one_slot() -> RateController {
    let limit = RateController::builder(1).clock(ManualClock::new());
    limit.build().unwrap()
}

fn overdue() -> JobOptions {
    JobOptions::new().deadline(StartDeadline::within(Duration::ZERO))
}

// CO-005, D-268: a call that joins from inside the listener of a shared job's
// start joins a job that has started, which meets every deadline
#[tokio::test]
async fn a_call_made_on_hearing_of_the_start_meets_any_deadline() {
    let limit = one_slot();
    let load = shared_load(&limit);
    let joined = Arc::new(Mutex::new(None));
    let (again, slot) = (load.clone(), Arc::clone(&joined));
    limit
        .subscribe(move |event| {
            if matches!(event, ControllerEvent::JobStarted { .. }) {
                let mut late = again.call_with(1, overdue());
                assert!((&mut late).now_or_never().is_none(), "it was refused");
                *slot.lock().unwrap() = Some(late);
            }
        })
        .detach();
    assert_eq!(load.call(1).await, Ok(1));
    let late = joined.lock().unwrap().take().expect("the listener ran");
    assert_eq!(late.await, Ok(1));
}

// CO-005, D-268: a caller on another thread joins while the listener of the
// start has not returned: the job has started all the same
#[test]
fn a_slow_start_listener_does_not_time_out_a_call_that_joins() {
    within(PATIENCE, || {
        let limit = one_slot();
        let load = shared_load(&limit);
        let (entered, heard) = mpsc::channel::<()>();
        let (release, released) = mpsc::channel::<()>();
        let released = Mutex::new(released);
        limit
            .subscribe(move |event| {
                if matches!(event, ControllerEvent::JobStarted { .. }) {
                    entered.send(()).unwrap();
                    released.lock().unwrap().recv_timeout(PATIENCE).unwrap();
                }
            })
            .detach();
        let first = load.clone();
        let other = thread::spawn(move || common::runtime(false).block_on(first.call(1)));
        heard.recv_timeout(PATIENCE).unwrap();
        let runtime = common::runtime(false);
        let _inside = runtime.enter();
        let mut joined = load.call_with(1, overdue());
        assert_eq!((&mut joined).now_or_never(), None);
        release.send(()).unwrap();
        assert_eq!(other.join().unwrap(), Ok(1));
        assert_eq!(runtime.block_on(joined), Ok(1));
    });
}

// CO-004, D-268: a caller that joins and cancels while the listeners of the
// submission run is told the stage the job really is in
#[tokio::test]
async fn a_call_cancelled_inside_a_listener_is_told_the_stage_of_the_job() {
    for queued in [false, true] {
        let limit = RateController::builder(1).max_queued(1).build().unwrap();
        let load = shared_load(&limit);
        let held = match queued {
            true => Some(common::hold(&limit).await),
            false => None,
        };
        let told = Arc::new(Mutex::new(None));
        let (again, slot) = (load.clone(), Arc::clone(&told));
        limit
            .subscribe(move |event| {
                let submitted = matches!(
                    event,
                    ControllerEvent::JobStarted { .. } | ControllerEvent::JobQueued { .. }
                );
                if submitted && slot.lock().unwrap().is_none() {
                    let token = CancellationToken::new();
                    let options = JobOptions::new().cancellation(token.clone());
                    let mut late = again.call_with(1, options);
                    assert!((&mut late).now_or_never().is_none());
                    token.cancel();
                    *slot.lock().unwrap() = late.now_or_never();
                }
            })
            .detach();
        let mut first = load.call(1);
        let _ = (&mut first).now_or_never();
        let stage = if queued {
            CancelStage::Queued
        } else {
            CancelStage::Executing
        };
        let cancelled = Some(Err(Error::Cancelled { stage }));
        assert_eq!(*told.lock().unwrap(), cancelled, "queued = {queued}");
        if let Some(held) = held {
            held.finish(()).await;
        }
    }
}
