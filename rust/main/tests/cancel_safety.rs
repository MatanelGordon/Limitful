//! Dropping futures at each stage, and the auto traits users rely on.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    convert::Infallible,
    future::{Future, Pending, Ready},
    pin::{Pin, pin},
    rc::Rc,
    sync::{Arc, Mutex, mpsc},
    task::{Context, Wake, Waker},
    time::Duration,
};

use common::{Log, forever, hold, ok, record};
use futures::poll;
use limitful::{
    CancelCause, CancelStage, Controlled, Controller, ControllerEvent, Error, JobHandle,
    JobOptions, JobOutcome, Overflow, RateController, Run, Subscription,
};

struct OnDrop<F: FnMut()>(F);
impl<F: FnMut()> Drop for OnDrop<F> {
    fn drop(&mut self) {
        (self.0)();
    }
}

fn by_caller(stage: CancelStage) -> JobOutcome {
    JobOutcome::Cancelled {
        stage,
        cause: CancelCause::Caller,
    }
}

#[tokio::test]
async fn a_run_dropped_before_its_first_poll_was_never_submitted() {
    let limit = RateController::builder(1).build().unwrap();
    let events = record(&limit);
    drop(limit.run(ok()));
    assert!(events.all().is_empty());
}

#[tokio::test]
async fn a_run_dropped_while_waiting_or_queued_leaves_no_trace() {
    let limit = RateController::builder(1)
        .max_queued(1)
        .overflow(Overflow::Wait { max_waiting: 1 })
        .build()
        .unwrap();
    let events = record(&limit);
    let held = hold(&limit).await;
    let mut queued = Box::pin(limit.run(ok()));
    let mut waiting = Box::pin(limit.run(ok()));
    assert!(poll!(queued.as_mut()).is_pending());
    assert!(poll!(waiting.as_mut()).is_pending());
    drop(waiting);
    drop(queued);
    let now = limit.snapshot();
    assert_eq!((now.queued, now.waiting_for_queue), (0, 0));
    held.finish(()).await;
    let outcomes: Vec<_> = events
        .outcomes()
        .into_iter()
        .map(|(_, each)| each)
        .collect();
    assert_eq!(
        outcomes,
        [
            by_caller(CancelStage::PreAdmission),
            by_caller(CancelStage::Queued),
            JobOutcome::Succeeded
        ]
    );
}

// RC-005, INV-4: the work is gone before its slot is given away
#[tokio::test]
async fn dropping_running_work_releases_the_slot_afterwards() {
    let limit = RateController::builder(1).build().unwrap();
    let in_flight_at_drop = Log::default();
    let (sink, observer) = (in_flight_at_drop.clone(), limit.clone());
    let guard = OnDrop(move || sink.push(observer.snapshot().in_flight));
    let mut running = Box::pin(limit.run(async move {
        let _guard = guard;
        std::future::pending::<Result<(), Infallible>>().await
    }));
    assert!(poll!(running.as_mut()).is_pending());
    drop(running);
    assert_eq!(in_flight_at_drop.all(), [1]);
    assert_eq!(limit.snapshot().in_flight, 0);
}

#[tokio::test]
async fn a_granted_slot_returns_when_the_run_is_dropped_before_its_next_poll() {
    let limit = RateController::builder(1).build().unwrap();
    let held = hold(&limit).await;
    let mut granted = Box::pin(limit.run(ok()));
    assert!(poll!(granted.as_mut()).is_pending());
    held.finish(()).await;
    assert_eq!(limit.snapshot().in_flight, 1, "the slot was handed over");
    drop(granted);
    limit.run(ok()).await.unwrap();
}

#[tokio::test]
async fn dropping_a_handle_detaches_the_job() {
    let limit = RateController::builder(1).build().unwrap();
    let done = Log::default();
    let sink = done.clone();
    drop(limit.spawn(async move {
        sink.push(());
        ok().await
    }));
    limit.close(limitful::Shutdown::Drain);
    limit.closed().await;
    assert_eq!(done.all().len(), 1);
}

// OB-003, TC-020 for rate limits: a listener may call back in, and may panic
#[tokio::test]
async fn listeners_may_reenter_and_panic() {
    let limit = RateController::builder(1).build().unwrap();
    let seen = Log::default();
    let (sink, again) = (seen.clone(), limit.clone());
    limit
        .subscribe(move |event| {
            if let ControllerEvent::JobStarted { .. } = event {
                sink.push(again.snapshot().in_flight);
                assert!(!again.can_start_now(&JobOptions::new()));
                panic!("listener");
            }
        })
        .detach();
    limit.run(ok()).await.unwrap();
    assert_eq!(seen.all(), [1]);
    assert_eq!(limit.snapshot().listener_panics, 1);
}

// OB-003: what a listener captured is the caller's code too. A destructor that
// panics when the listener detaches itself harms neither the job nor delivery
#[tokio::test]
async fn a_listener_whose_destructor_panics_is_isolated() {
    let limit = RateController::builder(1).build().unwrap();
    common::listen_once_then_explode(&limit);
    let job = tokio::spawn({
        let limit = limit.clone();
        async move { limit.run(ok()).await }
    });
    assert!(matches!(job.await, Ok(Ok(()))), "the job is not harmed");
    assert_eq!(limit.snapshot().in_flight, 0, "its slot is back");
    assert_eq!(limit.snapshot().listener_panics, 1);
    let events = record(&limit);
    limit.run(ok()).await.unwrap();
    assert_eq!(events.outcomes().len(), 1, "events are still delivered");
}

/// A waker that owns a task, as in an executor whose tasks live in their wakers.
struct Owner<F>(#[allow(dead_code)] Mutex<Option<Pin<Box<F>>>>);

// Waking does nothing here, but dropping the waker drops the task it owns.
#[allow(clippy::manual_noop_waker)]
impl<F: Send + 'static> Wake for Owner<F> {
    fn wake(self: Arc<Self>) {}
}

// INV-12 for wakers: a waker is the caller's code, so it is cloned and dropped
// with no lock held. Here dropping the replaced waker ends another job of the
// same controller, which starts this one
#[test]
fn a_replaced_waker_is_dropped_without_a_lock() {
    let (done, finished) = mpsc::channel();
    std::thread::spawn(move || {
        let limit = RateController::builder(1).build().unwrap();
        let noop = Waker::noop();
        let mut running = Box::pin(limit.run(forever()));
        let first = running.as_mut().poll(&mut Context::from_waker(noop));
        assert!(first.is_pending());
        let mut queued = pin!(limit.run(forever()));
        {
            let owner = Waker::from(Arc::new(Owner(Mutex::new(Some(running)))));
            let waiting = queued.as_mut().poll(&mut Context::from_waker(&owner));
            assert!(waiting.is_pending());
        }
        // Drops the old waker, and with it the running job: `queued` may start.
        let _ = queued.as_mut().poll(&mut Context::from_waker(noop));
        done.send(limit.snapshot().in_flight).ok();
    });
    // A lock held across the drop stops the thread for good.
    let in_flight = finished.recv_timeout(Duration::from_secs(5));
    assert_eq!(in_flight, Ok(1), "the thread is deadlocked");
}

// INV-4 for a job that is not polled: work that still exists holds its slot, and
// no timeout of the controller takes it away. A caller that stops polling a
// `run` future drops it before asking the same controller again
#[tokio::test(start_paused = true)]
async fn an_unpolled_job_keeps_its_slot_until_it_is_dropped() {
    let second = Duration::from_secs(1);
    let limit = RateController::builder(1)
        .execution_timeout(second)
        .build()
        .unwrap();
    let events = record(&limit);
    let mut first = Box::pin(limit.run(forever()));
    assert!(poll!(first.as_mut()).is_pending()); // it runs, and is not polled again
    let next = tokio::time::timeout(second * 3600, limit.run(ok())).await;
    assert!(
        next.is_err(),
        "the slot was given away under work that exists"
    );
    assert_eq!(limit.snapshot().in_flight, 1);
    drop(first);
    let stage = limitful::TimeoutStage::Execution;
    let timed_out = [JobOutcome::TimedOut { stage }];
    let outcomes: Vec<_> = events.outcomes().into_iter().map(|job| job.1).collect();
    assert!(outcomes.ends_with(&timed_out), "{outcomes:?}");
    assert_eq!(limit.run(ok()).await, Ok(()));
}

#[tokio::test]
async fn work_may_borrow_and_need_not_be_send() {
    let limit = RateController::builder(1).build().unwrap();
    let local = Rc::new(String::from("local"));
    let length = limit.run(async { Ok::<_, Infallible>(local.len()) }).await;
    assert_eq!(length, Ok(5));
}

// The work runs on a multi-threaded runtime without losing or duplicating a job.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_submitters_lose_nothing() {
    let limit = RateController::builder(3)
        .max_queued(10_000)
        .build()
        .unwrap();
    let meter = common::Meter::default();
    let jobs: Vec<_> = (0..2_000)
        .map(|n| {
            let meter = meter.clone();
            let job = limit.spawn(async move {
                let work = async {
                    tokio::task::yield_now().await;
                    Ok::<_, Infallible>(n)
                };
                meter.measure(work).await
            });
            if n % 7 == 0 {
                job.cancel();
            }
            job
        })
        .collect();
    // A lost job would be awaited for ever: give the whole run a limit of its own.
    let all = async {
        for (n, job) in jobs.into_iter().enumerate() {
            match job.await {
                Ok(value) => assert_eq!(value, n),
                Err(Error::Cancelled { .. }) => assert_eq!(n % 7, 0),
                Err(other) => panic!("job {n}: {other:?}"),
            }
        }
        assert!(meter.peak() <= 3);
        limit.close(limitful::Shutdown::Drain);
        limit.closed().await;
    };
    let finished = tokio::time::timeout(Duration::from_secs(60), all).await;
    assert!(finished.is_ok(), "a job was lost");
}

#[test]
fn public_types_are_send_and_sync() {
    fn both<T: Send + Sync>() {}
    fn send<T: Send>() {}
    fn any_controller<C: Controller>() {}
    both::<RateController>();
    both::<Error<String>>();
    both::<ControllerEvent>();
    both::<Subscription>();
    both::<JobOptions>();
    both::<Controlled<String, fn(String) -> Ready<Result<(), ()>>>>();
    send::<Run<Ready<Result<(), ()>>>>();
    send::<Run<Pending<Result<(), ()>>>>();
    send::<JobHandle<(), std::cell::Cell<u8>>>(); // `E: Send` is enough
    any_controller::<RateController>();
}
