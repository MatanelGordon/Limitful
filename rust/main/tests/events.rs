//! OB: what a controller reports, to whom, in which order, and until when.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    collections::HashMap,
    convert::Infallible,
    future::Future,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    task::{Context, Waker},
    time::Duration,
};

use common::{Bomb, Log, hold, must_not_run, ok, record};
use limitful::{
    CancelCause, CancelStage, Clock, ControllerEvent, ControllerState, Error, JobOptions,
    JobOutcome, ManualClock, Overflow, RateController, RejectReason, Shutdown, StartDeadline,
    Subscription, ThroughputController, ThroughputStrategy, TimeoutStage,
};
use tokio::sync::oneshot;

const SECOND: Duration = Duration::from_secs(1);
/// Longer than any step of a test takes; only a failing test waits this long.
const PATIENCE: Duration = Duration::from_secs(20);

fn one_slot() -> RateController {
    RateController::builder(1).build().unwrap()
}

fn kind(event: &ControllerEvent) -> &'static str {
    match event {
        ControllerEvent::JobQueued { .. } => "queued",
        ControllerEvent::JobStarted { .. } => "started",
        ControllerEvent::JobFinished { .. } => "finished",
        ControllerEvent::JobRejected { .. } => "rejected",
        ControllerEvent::ControllerStateChanged { .. } => "state",
        ControllerEvent::Sample { .. } => "sample",
        ControllerEvent::EffectiveConcurrencyChanged { .. } => "capacity",
        _ => "other",
    }
}

fn kinds(events: &Log<ControllerEvent>) -> Vec<&'static str> {
    events.all().iter().map(kind).collect()
}

// OB-001: every listener given to the builder stays attached, whatever their number
#[tokio::test]
async fn every_on_event_listener_stays_attached() {
    let (metrics, tracing) = (Log::default(), Log::default());
    let (a, b) = (metrics.clone(), tracing.clone());
    let limit = RateController::builder(1)
        .on_event(move |event| a.push(event.clone()))
        .on_event(move |event| b.push(event.clone()))
        .build()
        .unwrap();
    limit.run(ok()).await.unwrap();
    assert_eq!(kinds(&tracing), ["state", "started", "finished"]);
    assert_eq!(kinds(&metrics), ["state", "started", "finished"]);

    let (first, second) = (Log::default(), Log::default());
    let (a, b) = (first.clone(), second.clone());
    let pace = ThroughputController::builder(5, SECOND, ThroughputStrategy::FixedWindow)
        .on_event(move |event| a.push(event.clone()))
        .on_event(move |event| b.push(event.clone()))
        .build()
        .unwrap();
    pace.run(ok()).await.unwrap();
    assert_eq!(first.all().len(), 4, "{:?}", first.all());
    assert_eq!(second.all().len(), 4);
}

// OB-001: the job events carry the controller, the time, the job, the wrapper's
// name, the queue depth and the two durations
#[tokio::test]
async fn job_events_carry_their_documented_fields() {
    let clock = ManualClock::new();
    let zero = clock.now();
    let limit = RateController::builder(1)
        .name("payments")
        .clock(clock.clone())
        .build()
        .unwrap();
    let events = record(&limit);
    let held = hold(&limit).await;
    let charge = limit
        .wrap(|fails: bool| async move { if fails { Err("declined") } else { Ok(()) } })
        .name("charge");
    let second = charge.spawn_with(false, JobOptions::new().id("second"));
    let third = charge.spawn_with(true, JobOptions::new().id("third"));
    clock.advance(SECOND * 2).await;
    held.finish(()).await;
    second.await.unwrap();
    assert_eq!(third.await, Err(Error::Task("declined")));

    let all = events.all();
    assert!(all.iter().all(|event| event.controller_id() == "payments"));
    let times: Vec<_> = all.iter().map(|event| event.occurred_at() - zero).collect();
    let (early, late) = times.split_at(4);
    assert_eq!(early, [Duration::ZERO; 4], "{:?}", kinds(&events));
    assert!(late.iter().all(|at| *at == SECOND * 2));

    let mut queued = Vec::new();
    let mut started = Vec::new();
    let mut finished = Vec::new();
    for event in &all {
        match event {
            ControllerEvent::JobQueued {
                task_name,
                group,
                job_id,
                queue_depth,
                ..
            } => queued.push((
                task_name.as_deref(),
                group.clone(),
                job_id.to_string(),
                *queue_depth,
            )),
            ControllerEvent::JobStarted {
                task_name,
                job_id,
                queued_for,
                ..
            } => started.push((task_name.as_deref(), job_id.to_string(), *queued_for)),
            ControllerEvent::JobFinished {
                job_id,
                outcome,
                duration,
                ..
            } => finished.push((job_id.to_string(), *outcome, *duration)),
            _ => {}
        }
    }
    let name = Some("charge");
    assert_eq!(
        queued,
        [
            (name, None, "second".to_owned(), 1),
            (name, None, "third".to_owned(), 2)
        ]
    );
    let held_id = started[0].1.clone();
    assert_eq!(
        started,
        [
            (None, held_id.clone(), Duration::ZERO),
            (name, "second".to_owned(), SECOND * 2),
            (name, "third".to_owned(), SECOND * 2)
        ]
    );
    assert_eq!(
        finished,
        [
            (held_id, JobOutcome::Succeeded, SECOND * 2),
            ("second".to_owned(), JobOutcome::Succeeded, Duration::ZERO),
            ("third".to_owned(), JobOutcome::Failed, Duration::ZERO)
        ]
    );
}

// OB-001, ER-003: each refusal is announced once with its own reason, counted,
// and told apart by the caller
#[tokio::test]
async fn a_rejection_names_its_reason() {
    let reasons = |events: &Log<ControllerEvent>| -> Vec<RejectReason> {
        let reason = |event| match event {
            ControllerEvent::JobRejected { reason, .. } => Some(reason),
            _ => None,
        };
        events.all().into_iter().filter_map(reason).collect()
    };

    let full = RateController::builder(1).max_queued(0).build().unwrap();
    let events = record(&full);
    let held = hold(&full).await;
    let refused = full.run_with(JobOptions::new().id("late"), must_not_run());
    assert_eq!(refused.await, Err(Error::QueueFull));
    let rejected = events.all().into_iter().find_map(|event| match event {
        ControllerEvent::JobRejected { job_id, .. } => Some(job_id.to_string()),
        _ => None,
    });
    assert_eq!(rejected.as_deref(), Some("late"));
    let costly = full.run_with(JobOptions::new().cost(2), ok()).await;
    assert!(matches!(costly, Err(Error::InvalidJobOptions { .. })));
    let passed = StartDeadline::at(tokio::time::Instant::now() - SECOND);
    let too_late = full.run_with(JobOptions::new().deadline(passed), must_not_run());
    assert_eq!(too_late.await, Err(Error::DeadlineUnreachable));
    held.finish(()).await;
    full.close(Shutdown::Drain);
    assert_eq!(full.run(must_not_run()).await, Err(Error::Closed));
    assert_eq!(
        reasons(&events),
        [
            RejectReason::QueueFull,
            RejectReason::InvalidJobOptions,
            RejectReason::DeadlineUnreachable,
            RejectReason::Closed
        ]
    );
    assert_eq!(full.snapshot().totals.rejected, 4); // OB-004

    let room = RateController::builder(1)
        .max_queued(0)
        .overflow(Overflow::Wait { max_waiting: 1 })
        .build()
        .unwrap();
    let events = record(&room);
    let held = hold(&room).await;
    let waiting = room.spawn(ok());
    assert_eq!(room.run(must_not_run()).await, Err(Error::WaitingRoomFull));
    held.finish(()).await;
    waiting.await.unwrap();
    assert_eq!(reasons(&events), [RejectReason::WaitingRoomFull]);

    let limit = one_slot();
    let events = record(&limit);
    let held = hold(&limit).await;
    let once = limit
        .wrap(|()| ok())
        .name("sync")
        .deduplicate_by(|_| "all".to_owned());
    let first = once.spawn(());
    let twin = once.call(()).await;
    assert_eq!(twin, Err(Error::AlreadyQueued { key: "all".into() }));
    held.finish(()).await;
    first.await.unwrap();
    assert_eq!(reasons(&events), [RejectReason::AlreadyQueued]);
}

// OB-007: the sample event fires at the configured interval, with the numbers
// of that moment
#[tokio::test]
async fn the_sample_event_fires_at_its_interval() {
    let clock = ManualClock::new();
    let zero = clock.now();
    let limit = RateController::builder(2)
        .concurrency_sampler(|_| None)
        .sample_interval(Duration::from_millis(250))
        .clock(clock.clone())
        .build()
        .unwrap();
    let events = record(&limit);
    let held = [hold(&limit).await, hold(&limit).await];
    let queued = limit.spawn(ok());
    clock.advance(SECOND).await;
    let samples: Vec<_> = events
        .all()
        .into_iter()
        .filter_map(|event| match event {
            ControllerEvent::Sample {
                occurred_at,
                queued,
                in_flight,
                ..
            } => Some(((occurred_at - zero).as_millis(), queued, in_flight)),
            _ => None,
        })
        .collect();
    assert_eq!(
        samples,
        [(250, 1, 2), (500, 1, 2), (750, 1, 2), (1_000, 1, 2)]
    );
    for held in held {
        held.finish(()).await;
    }
    queued.await.unwrap();
}

// OB-004: what the snapshot counts is what the events reported
#[tokio::test]
async fn the_snapshot_agrees_with_the_events() {
    let limit = RateController::builder(2).max_queued(1).build().unwrap();
    let events = record(&limit);
    let held = [hold(&limit).await, hold(&limit).await];
    let queued = limit.spawn(ok());
    assert_eq!(limit.run(must_not_run()).await, Err(Error::QueueFull));
    let count = |wanted: &str| {
        kinds(&events)
            .iter()
            .filter(|kind| **kind == wanted)
            .count()
    };
    let snapshot = limit.snapshot();
    assert_eq!(snapshot.state, ControllerState::Running);
    assert_eq!(snapshot.in_flight, count("started") - count("finished"));
    assert_eq!(snapshot.queued, count("queued") - (count("started") - 2));
    assert_eq!(
        snapshot.totals.rejected,
        u64::try_from(count("rejected")).unwrap()
    );
    assert_eq!((snapshot.in_flight, snapshot.queued), (2, 1));
    for held in held {
        held.finish(()).await;
    }
    queued.await.unwrap();
    let snapshot = limit.snapshot();
    assert_eq!(snapshot.in_flight, count("started") - count("finished"));
    assert_eq!((snapshot.in_flight, snapshot.queued), (0, 0));
}

// OB-006: an event is an owned value; it outlives its controller unchanged
#[tokio::test]
async fn an_event_is_an_owned_value() {
    fn owned<T: Clone + Send + Sync + 'static>() {}
    owned::<ControllerEvent>();
    let limit = RateController::builder(1).name("gone").build().unwrap();
    let events = record(&limit);
    limit.run(ok()).await.unwrap();
    let before = format!("{:?}", events.all());
    limit.close(Shutdown::Drain);
    limit.closed().await;
    drop(limit);
    let kept = events.all();
    assert_eq!(format!("{:?}", &kept[..3]), before);
    assert_eq!(kept[0].controller_id(), "gone");
}

// OB-008: a job that never ran is announced with the reason, and never as started
#[tokio::test]
async fn every_announced_non_execution_is_an_event() {
    let clock = ManualClock::new();
    let limit = RateController::builder(1)
        .queue_wait_timeout(SECOND)
        .clock(clock.clone())
        .build()
        .unwrap();
    let events = record(&limit);
    let held = hold(&limit).await;
    let id = |id: &str| JobOptions::new().id(id);
    let timed_out = limit.spawn_with(id("timed-out"), must_not_run());
    clock.advance(SECOND).await;
    let cancelled = limit.spawn_with(id("cancelled"), must_not_run());
    cancelled.cancel();
    let stage = CancelStage::Queued;
    assert_eq!(cancelled.await, Err(Error::Cancelled { stage }));
    let shut_out = limit.spawn_with(id("shut-out"), must_not_run());
    limit.close(Shutdown::CancelPending);
    assert_eq!(shut_out.await, Err(Error::Cancelled { stage }));
    let waited = TimeoutStage::QueueWait;
    assert_eq!(timed_out.await, Err(Error::TimedOut { stage: waited }));
    assert!(held.job.await.is_err(), "no grace period: dropped at once");
    limit.closed().await;

    let by = |cause| JobOutcome::Cancelled { stage, cause };
    let mut outcomes = events.outcomes();
    outcomes.retain(|(id, _)| !id.starts_with("job-"));
    assert_eq!(
        outcomes,
        [
            (
                "timed-out".to_owned(),
                JobOutcome::TimedOut { stage: waited }
            ),
            ("cancelled".to_owned(), by(CancelCause::Caller)),
            ("shut-out".to_owned(), by(CancelCause::Shutdown))
        ]
    );
    for event in events.all() {
        match event {
            ControllerEvent::JobStarted { job_id, .. } => {
                assert!(job_id.to_string().starts_with("job-"), "{job_id} never ran");
            }
            ControllerEvent::JobFinished {
                job_id, duration, ..
            } if !job_id.to_string().starts_with("job-") => assert_eq!(duration, Duration::ZERO),
            _ => {}
        }
    }
}

// OB-003: the value a listener panics with is the caller's as well; when
// dropping it panics too, the job, the slot and later events are unharmed
#[tokio::test(start_paused = true)]
async fn a_listener_panic_whose_payload_panics_is_isolated() {
    let limit = one_slot();
    let armed = AtomicBool::new(true);
    limit
        .subscribe(move |event| {
            let started = matches!(event, ControllerEvent::JobStarted { .. });
            if started && armed.swap(false, Ordering::SeqCst) {
                std::panic::panic_any(Bomb);
            }
        })
        .detach();
    limit.run(ok()).await.unwrap();
    let snapshot = limit.snapshot();
    assert_eq!((snapshot.in_flight, snapshot.listener_panics), (0, 1));
    let events = record(&limit);
    let next = tokio::time::timeout(SECOND, limit.run(ok())).await;
    assert_eq!(next, Ok(Ok(())), "the slot leaked");
    assert_eq!(kinds(&events), ["started", "finished"]);
}

// OB-001: a listener whose Subscription was dropped is not called again, also
// not for the event during which it was dropped
#[tokio::test]
async fn a_dropped_subscription_gets_no_more_calls() {
    let limit = one_slot();
    let slot: Arc<Mutex<Option<Subscription>>> = Arc::default();
    let victim = Arc::clone(&slot);
    limit
        .subscribe(move |_| drop(victim.lock().unwrap().take()))
        .detach();
    let late = Log::default();
    let sink = late.clone();
    *slot.lock().unwrap() = Some(limit.subscribe(move |event| sink.push(kind(event))));
    limit.run(ok()).await.unwrap();
    assert_eq!(late.all(), [] as [&str; 0]);
}

// OB-001: a listener may own a handle to its controller; dropping the
// Subscription is what frees both
#[tokio::test]
async fn dropping_the_subscription_frees_a_listener_that_holds_its_controller() {
    struct Freed(Arc<AtomicBool>);
    impl Drop for Freed {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }
    let freed = Arc::new(AtomicBool::new(false));
    let limit = one_slot();
    let (again, guard) = (limit.clone(), Freed(Arc::clone(&freed)));
    let subscription = limit.subscribe(move |_| {
        let _ = (&guard, again.snapshot());
    });
    limit.run(ok()).await.unwrap();
    limit.close(Shutdown::Drain);
    limit.closed().await;
    assert!(!freed.load(Ordering::SeqCst));
    drop(subscription);
    assert!(freed.load(Ordering::SeqCst));
}

// LC-005, OB-008: `closed` resolves only once every listener has seen the last
// event, also when another thread is the one delivering
#[test]
fn closed_waits_for_the_last_events() {
    let limit = one_slot();
    let seen = Log::default();
    let (entered, was_entered) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let (sink, released) = (seen.clone(), Mutex::new(released));
    limit
        .subscribe(move |event| match event {
            ControllerEvent::JobFinished { .. } => {
                entered.send(()).unwrap();
                let released = released.lock().unwrap();
                released.recv_timeout(PATIENCE).unwrap();
                sink.push("finished");
            }
            ControllerEvent::ControllerStateChanged {
                to: ControllerState::Closed,
                ..
            } => sink.push("closed"),
            _ => {}
        })
        .detach();
    let (open, gate) = oneshot::channel::<()>();
    let mut job = Box::pin(limit.run(async move {
        let _ = gate.await;
        Ok::<_, Infallible>(())
    }));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(job.as_mut().poll(&mut cx).is_pending());
    limit.close(Shutdown::Drain);

    // The job ends on another thread, which delivers its events there.
    let worker = std::thread::spawn(move || {
        open.send(()).unwrap();
        futures::executor::block_on(job)
    });
    was_entered.recv_timeout(PATIENCE).unwrap();
    let mut closed = Box::pin(limit.closed());
    assert!(
        closed.as_mut().poll(&mut cx).is_pending(),
        "closed before its listeners saw the end"
    );
    release.send(()).unwrap();
    worker.join().unwrap().unwrap();
    assert!(closed.as_mut().poll(&mut cx).is_ready());
    assert_eq!(seen.all(), ["finished", "closed"]);
}

// OB-001, OB-010's order half: on several threads listener calls never overlap,
// every job reports queued, started, finished in that order, time never goes
// back, and the running count rebuilt from the events stays within the ceiling
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn threads_see_events_one_at_a_time_and_in_commit_order() {
    const JOBS: usize = 2_000;
    let inside = Arc::new(AtomicUsize::new(0));
    let overlaps = Arc::new(AtomicUsize::new(0));
    let log = Log::<ControllerEvent>::default();
    let (entered, overlapped, sink) = (Arc::clone(&inside), Arc::clone(&overlaps), log.clone());
    let limit = RateController::builder(4)
        .max_queued(JOBS)
        .on_event(move |event| {
            if entered.fetch_add(1, Ordering::SeqCst) != 0 {
                overlapped.fetch_add(1, Ordering::SeqCst);
            }
            sink.push(event.clone());
            entered.fetch_sub(1, Ordering::SeqCst);
        })
        .build()
        .unwrap();
    let jobs: Vec<_> = (0..JOBS)
        .map(|n| {
            limit.spawn_with(JobOptions::new().id(n.to_string()), async {
                tokio::task::yield_now().await;
                ok().await
            })
        })
        .collect();
    for job in jobs {
        job.await.unwrap();
    }
    limit.close(Shutdown::Drain);
    tokio::time::timeout(PATIENCE, limit.closed())
        .await
        .unwrap();

    let all = log.all();
    assert_eq!(kind(all.last().unwrap()), "state", "closed() came first");
    assert_eq!(overlaps.load(Ordering::SeqCst), 0);
    let mut stage: HashMap<String, u8> = HashMap::new();
    let (mut running, mut last) = (0_i32, None);
    for event in all {
        let next = match kind(&event) {
            "queued" => 1,
            "started" => 2,
            "finished" => 3,
            _ => continue,
        };
        running += i32::from(next == 2) - i32::from(next == 3);
        assert!((0..=4).contains(&running));
        assert!(last.is_none_or(|last| last <= event.occurred_at()));
        last = Some(event.occurred_at());
        let (ControllerEvent::JobQueued { job_id, .. }
        | ControllerEvent::JobStarted { job_id, .. }
        | ControllerEvent::JobFinished { job_id, .. }) = event
        else {
            unreachable!()
        };
        let old = stage.insert(job_id.to_string(), next).unwrap_or(0);
        assert!(old < next && (next != 3 || old == 2), "{old} -> {next}");
    }
    assert_eq!(stage.len(), JOBS);
    assert!(stage.values().all(|stage| *stage == 3));
}
