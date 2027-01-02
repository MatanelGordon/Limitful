//! JO-031 to JO-038: how a shared job ends, and how its callers leave it.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    future::Future,
    panic::AssertUnwindSafe,
    pin::{Pin, pin},
    sync::{Arc, Mutex},
    task::{Context, Poll, Waker},
    time::Duration,
};

use common::{Log, hold, ok, record};
use futures::{FutureExt, future::BoxFuture, future::join_all, poll};
use limitful::{
    CancelCause, CancelStage, CancellationToken, Clock, CoalescedCall, ControllerEvent, Error,
    JobOptions, JobOutcome, ManualClock, Overflow, RateController, Shutdown, StartDeadline,
    ThroughputController, ThroughputStrategy, TimeoutStage,
};
use tokio::sync::Semaphore;

const SECOND: Duration = Duration::from_secs(1);

type Work = BoxFuture<'static, Result<u32, String>>;
type Load = Box<dyn Fn(u32) -> Work + Send + Sync>;

/// Logs each execution, waits for a permit if there is a gate, and succeeds.
fn loader(runs: &Log<u32>, gate: Option<&Arc<Semaphore>>) -> Load {
    let (runs, gate) = (runs.clone(), gate.cloned());
    Box::new(move |n| {
        let (runs, gate) = (runs.clone(), gate.clone());
        Box::pin(async move {
            runs.push(n);
            if let Some(gate) = gate {
                gate.acquire().await.unwrap().forget();
            }
            Ok(n * 10)
        })
    })
}

fn one_slot() -> RateController {
    RateController::builder(1).build().unwrap()
}

async fn settle() {
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
}

/// What happened to jobs, one short line per event.
fn story(events: &Log<ControllerEvent>) -> Vec<String> {
    let line = |event: &ControllerEvent| match event {
        ControllerEvent::JobQueued { job_id, .. } => Some(format!("{job_id} queued")),
        ControllerEvent::JobStarted { job_id, .. } => Some(format!("{job_id} started")),
        ControllerEvent::CallCoalesced {
            job_id, caller_id, ..
        } => Some(format!("{caller_id} joined {job_id}")),
        ControllerEvent::JobFinished {
            job_id, outcome, ..
        } => Some(format!("{job_id} finished: {outcome:?}")),
        ControllerEvent::JobRejected { job_id, reason, .. } => {
            Some(format!("{job_id} rejected: {reason:?}"))
        }
        _ => None,
    };
    events.all().iter().filter_map(line).collect()
}

fn cancelled(stage: CancelStage, cause: CancelCause) -> String {
    format!("{:?}", JobOutcome::Cancelled { stage, cause })
}

/// Polls a call once from inside a listener, which has no task of its own.
fn begin(mut call: CoalescedCall<u32, String>) -> CoalescedCall<u32, String> {
    let _ = Pin::new(&mut call).poll(&mut Context::from_waker(Waker::noop()));
    call
}

// JO-038 as D-252 decided it: a job that has started meets every deadline, even
// one that is already past; a job that has not started cannot meet that one
#[tokio::test]
async fn a_started_job_meets_a_deadline_already_past() {
    let clock = ManualClock::new();
    let limit = RateController::builder(1)
        .clock(clock.clone())
        .build()
        .unwrap();
    let (runs, gate) = (Log::default(), Arc::new(Semaphore::new(0)));
    let load = limit
        .wrap(loader(&runs, Some(&gate)))
        .share_job_by(ToString::to_string);
    let past = JobOptions::new().deadline(StartDeadline::at(clock.now()));
    clock.advance(SECOND).await;

    let mut first = pin!(load.call(1));
    assert!(poll!(first.as_mut()).is_pending());
    settle().await;
    clock.advance(SECOND).await;
    let mut joiner = pin!(load.call_with(1, past.clone()));
    assert!(poll!(joiner.as_mut()).is_pending());
    clock.advance(SECOND).await;
    assert!(poll!(joiner.as_mut()).is_pending());

    let mut queued = pin!(load.call(2));
    assert!(poll!(queued.as_mut()).is_pending());
    assert_eq!(
        load.call_with(2, past).await,
        Err(Error::DeadlineUnreachable)
    );

    gate.add_permits(2);
    assert_eq!(
        (first.await, joiner.await, queued.await),
        (Ok(10), Ok(10), Ok(20))
    );
    assert_eq!(runs.all(), [1, 2]);
}

// D-252: the first caller's hopeless deadline does not hurt a caller who joined
// while the job was being submitted
#[tokio::test(start_paused = true)]
async fn a_caller_joining_a_refused_submission_still_gets_its_value() {
    let strategy = ThroughputStrategy::FixedWindow;
    let pace = ThroughputController::builder(1, SECOND, strategy)
        .build()
        .unwrap();
    pace.run(ok()).await.unwrap();
    let runs = Log::default();
    let load = pace
        .wrap(loader(&runs, None))
        .share_job_by(ToString::to_string);
    let joined: Arc<Mutex<Option<CoalescedCall<u32, String>>>> = Arc::default();
    let (again, slot) = (load.clone(), Arc::clone(&joined));
    pace.subscribe(move |event| {
        if matches!(event, ControllerEvent::JobRejected { .. }) {
            *slot.lock().unwrap() = Some(begin(again.call(1)));
        }
    })
    .detach();
    let hopeless = JobOptions::new().deadline(StartDeadline::within(SECOND / 2));
    assert_eq!(
        load.call_with(1, hopeless).await,
        Err(Error::DeadlineUnreachable)
    );
    let joined = joined.lock().unwrap().take().unwrap();
    assert_eq!(joined.await, Ok(10));
    assert_eq!(runs.all(), [1]);
}

/// A clock that runs `then` at the `after`-th time it is read, which the engine
/// does with no lock held.
#[derive(Clone, Default)]
struct Interrupts(ManualClock, Arc<Mutex<Option<(u32, Then)>>>);

type Then = Box<dyn FnOnce() + Send>;

impl Interrupts {
    fn at_read(&self, after: u32, then: impl FnOnce() + Send + 'static) {
        *self.1.lock().unwrap() = Some((after, Box::new(then)));
    }
}

impl Clock for Interrupts {
    fn now(&self) -> tokio::time::Instant {
        let due = {
            let mut hook = self.1.lock().unwrap();
            match hook.as_mut() {
                Some((left, _)) if *left > 1 => {
                    *left -= 1;
                    None
                }
                _ => hook.take(),
            }
        };
        if let Some((_, then)) = due {
            then();
        }
        self.0.now()
    }

    fn sleep_until(&self, until: tokio::time::Instant) -> BoxFuture<'static, ()> {
        self.0.sleep_until(until)
    }
}

/// Calls key 1 with a deadline that has passed, and has a second caller join
/// between the first one taking its place and the engine taking the job in.
async fn joined_behind_a_hopeless_first(
    limit: &RateController,
    clock: &Interrupts,
) -> (
    Result<u32, Error<Arc<String>>>,
    Result<u32, Error<Arc<String>>>,
) {
    let load = limit
        .wrap(loader(&Log::default(), None))
        .share_job_by(ToString::to_string);
    let past = StartDeadline::at(clock.now() - SECOND);
    let joined: Arc<Mutex<Option<CoalescedCall<u32, String>>>> = Arc::default();
    let (again, slot) = (load.clone(), Arc::clone(&joined));
    // Read once for the caller's deadline, then as the job is submitted.
    clock.at_read(2, move || {
        let options = JobOptions::new().id("second");
        *slot.lock().unwrap() = Some(begin(again.call_with(1, options)));
    });
    let late = JobOptions::new().id("first").deadline(past);
    let first = load.call_with(1, late).await;
    let joined = joined.lock().unwrap().take().unwrap();
    (first, joined.await)
}

// D-252: a job that others joined is not announced as rejected for the sake of
// its first caller's deadline: its id goes on to start
#[tokio::test]
async fn a_joined_job_is_not_announced_rejected_for_its_first_callers_deadline() {
    let clock = Interrupts::default();
    let limit = RateController::builder(1).clock(clock.clone());
    let limit = limit.build().unwrap();
    let events = record(&limit);
    let (first, second) = joined_behind_a_hopeless_first(&limit, &clock).await;
    assert_eq!(first, Err(Error::DeadlineUnreachable));
    assert_eq!(second, Ok(10));
    let finished = format!("first finished: {:?}", JobOutcome::Succeeded);
    assert_eq!(
        story(&events),
        ["second joined first", "first started", &finished]
    );
}

// D-252: when such a job finds no place, it is rejected once, for that reason,
// and the first caller still hears that of its own deadline
#[tokio::test]
async fn a_joined_job_without_a_place_is_rejected_once() {
    let clock = Interrupts::default();
    let limit = RateController::builder(1)
        .clock(clock.clone())
        .max_queued(0);
    let limit = limit.build().unwrap();
    let _held = hold(&limit).await;
    let events = record(&limit);
    let (first, second) = joined_behind_a_hopeless_first(&limit, &clock).await;
    assert_eq!(first, Err(Error::DeadlineUnreachable));
    assert_eq!(second, Err(Error::QueueFull));
    assert_eq!(
        story(&events),
        ["second joined first", "first rejected: QueueFull"]
    );
}

// JO-033: nothing is cached, so a call made when the job is announced finished
// starts a new job
#[tokio::test]
async fn a_call_made_on_job_finished_starts_a_new_job() {
    let limit = one_slot();
    let events = record(&limit);
    let runs = Log::default();
    let load = limit
        .wrap(loader(&runs, None))
        .share_job_by(ToString::to_string);
    let late: Arc<Mutex<Option<CoalescedCall<u32, String>>>> = Arc::default();
    let (again, slot) = (load.clone(), Arc::clone(&late));
    limit
        .subscribe(move |event| {
            let mut slot = slot.lock().unwrap();
            if matches!(event, ControllerEvent::JobFinished { .. }) && slot.is_none() {
                *slot = Some(begin(again.call_with(1, JobOptions::new().id("late"))));
            }
        })
        .detach();
    let first = load.call_with(1, JobOptions::new().id("first"));
    assert_eq!(first.await, Ok(10));
    let late = late.lock().unwrap().take().unwrap();
    assert_eq!(late.await, Ok(10));
    assert_eq!(
        runs.all(),
        [1, 1],
        "the finished job answered the late call"
    );
    let succeeded = format!("{:?}", JobOutcome::Succeeded);
    assert_eq!(
        story(&events),
        [
            "first started".to_owned(),
            format!("first finished: {succeeded}"),
            "late started".to_owned(),
            format!("late finished: {succeeded}"),
        ]
    );
}

// JO-021 for a shared call: a token that fired before the call is an announced
// cancellation, as it is for a plain call
#[tokio::test]
async fn a_call_cancelled_before_it_began_is_announced() {
    let limit = one_slot();
    let events = record(&limit);
    let runs = Log::default();
    let token = CancellationToken::new();
    token.cancel();
    let options = |id| JobOptions::new().id(id).cancellation(token.clone());
    let stage = CancelStage::PreAdmission;

    let plain = limit.wrap(loader(&runs, None));
    let refused = plain.call_with(1, options("plain")).await;
    assert_eq!(refused, Err(Error::Cancelled { stage }));
    let load = limit
        .wrap(loader(&runs, None))
        .share_job_by(ToString::to_string);
    let refused = Err(Error::Cancelled { stage });
    assert_eq!(load.call_with(1, options("shared")).await, refused);
    // Also when there is a job to join: this caller never attaches to it.
    let held = hold(&limit).await;
    let mut queued = pin!(load.call(1));
    assert!(poll!(queued.as_mut()).is_pending());
    assert_eq!(load.call_with(1, options("joiner")).await, refused);
    held.finish(()).await;
    assert_eq!(queued.await, Ok(10));

    let outcome = JobOutcome::Cancelled {
        stage,
        cause: CancelCause::Caller,
    };
    let announced: Vec<_> = events
        .outcomes()
        .into_iter()
        .filter(|(_, each)| *each == outcome)
        .map(|(id, _)| id)
        .collect();
    assert_eq!(announced, ["plain", "shared", "joiner"]);
    assert_eq!(runs.all(), [1]);
}

// JO-032, LC-002, and LC-003 as D-248 changed it: a shutdown is an outcome that
// every attached caller shares, and the job is announced once
#[tokio::test]
async fn a_shutdown_reaches_every_attached_caller() {
    for running in [false, true] {
        let limit = one_slot();
        let (runs, gate) = (Log::default(), Arc::new(Semaphore::new(0)));
        let load = limit
            .wrap(loader(&runs, Some(&gate)))
            .share_job_by(ToString::to_string);
        let held = if running {
            None
        } else {
            Some(hold(&limit).await)
        };
        let events = record(&limit);
        let calls = ["a", "b", "c"].map(|id| load.call_with(1, JobOptions::new().id(id)));
        let mut calls = pin!(join_all(calls));
        assert!(poll!(calls.as_mut()).is_pending());
        settle().await;

        limit.close(Shutdown::CancelPending);
        let stage = if running {
            CancelStage::Executing
        } else {
            CancelStage::Queued
        };
        assert_eq!(calls.await, vec![Err(Error::Cancelled { stage }); 3]);
        limit.closed().await;
        let finished: Vec<_> = story(&events)
            .into_iter()
            .filter(|line| line.starts_with("a finished"))
            .collect();
        let outcome = cancelled(stage, CancelCause::Shutdown);
        assert_eq!(finished, [format!("a finished: {outcome}")]);
        assert_eq!(runs.all().len(), usize::from(running));
        drop(held);
    }
}

// JO-032 with D-248: work that ends within the grace period gives every caller
// its own result
#[tokio::test]
async fn a_shared_job_may_finish_within_the_grace_period() {
    let clock = ManualClock::new();
    let limit = RateController::builder(1)
        .graceful_shutdown_period(SECOND)
        .clock(clock.clone())
        .build()
        .unwrap();
    let (runs, gate) = (Log::default(), Arc::new(Semaphore::new(0)));
    let load = limit
        .wrap(loader(&runs, Some(&gate)))
        .share_job_by(ToString::to_string);
    let mut calls = pin!(join_all([load.call(1), load.call(1)]));
    assert!(poll!(calls.as_mut()).is_pending());
    settle().await;
    limit.close(Shutdown::CancelPending);
    assert!(poll!(calls.as_mut()).is_pending());
    gate.add_permits(1);
    assert_eq!(calls.await, vec![Ok(10); 2]);
    assert_eq!(load.call(1).await, Err(Error::Closed));
}

// JO-031, QA-004, QA-007: a job waiting outside a full queue is shared like any
// other; a caller leaving it there was never admitted
#[tokio::test]
async fn callers_share_a_job_that_waits_for_room() {
    let limit = RateController::builder(1)
        .max_queued(0)
        .overflow(Overflow::Wait { max_waiting: 1 })
        .build()
        .unwrap();
    let runs = Log::default();
    let load = limit
        .wrap(loader(&runs, None))
        .share_job_by(ToString::to_string);
    let held = hold(&limit).await;
    let events = record(&limit);
    let token = CancellationToken::new();
    let leaving = JobOptions::new().id("b").cancellation(token.clone());
    let mut first = pin!(load.call_with(1, JobOptions::new().id("a")));
    let mut second = pin!(load.call_with(1, leaving));
    assert!(poll!(first.as_mut()).is_pending());
    assert!(poll!(second.as_mut()).is_pending());
    assert_eq!(limit.snapshot().waiting_for_queue, 1, "one job for both");
    assert_eq!(load.call(2).await, Err(Error::WaitingRoomFull));

    token.cancel();
    let stage = CancelStage::PreAdmission;
    assert_eq!(second.await, Err(Error::Cancelled { stage }));
    assert_eq!(limit.snapshot().waiting_for_queue, 1, "the job stays");
    held.finish(()).await;
    assert_eq!(first.await, Ok(10));
    assert_eq!(runs.all(), [1]);
    let succeeded = format!("{:?}", JobOutcome::Succeeded);
    let lines = story(&events);
    assert_eq!(lines[0], "b joined a");
    // D-268: the start of a waiting job is told ahead of the end that freed
    // its slot.
    assert_eq!(lines[lines.len() - 3], "a started");
    assert_eq!(lines[lines.len() - 1], format!("a finished: {succeeded}"));
}

// JO-032, QA-013 and D-252 outside a full queue: the pre-admission timeout is
// shared by every caller; a caller's own deadline is a queue-wait limit there too
#[tokio::test]
async fn waiting_for_room_times_out_for_every_caller() {
    let clock = ManualClock::new();
    let limit = RateController::builder(1)
        .max_queued(0)
        .overflow(Overflow::Wait { max_waiting: 1 })
        .pre_admission_timeout(SECOND * 2)
        .clock(clock.clone())
        .build()
        .unwrap();
    let runs = Log::default();
    let load = limit
        .wrap(loader(&runs, None))
        .share_job_by(ToString::to_string);
    let held = hold(&limit).await;
    let hurried = JobOptions::new().deadline(StartDeadline::within(SECOND));
    let mut hurried = pin!(load.call_with(1, hurried));
    let mut patient = pin!(join_all([load.call(1), load.call(1)]));
    assert!(poll!(hurried.as_mut()).is_pending());
    assert!(poll!(patient.as_mut()).is_pending());

    clock.advance(SECOND).await;
    let stage = TimeoutStage::QueueWait;
    assert_eq!(hurried.await, Err(Error::TimedOut { stage }));
    assert!(poll!(patient.as_mut()).is_pending());
    clock.advance(SECOND).await;
    let stage = TimeoutStage::PreAdmission;
    assert_eq!(patient.await, vec![Err(Error::TimedOut { stage }); 2]);
    assert_eq!(limit.snapshot().waiting_for_queue, 0);
    held.finish(()).await;
    assert_eq!(runs.all().len(), 0);
}

// JO-034 as D-248 changed it: callers leave one by one without an event, and the
// job that the last one abandons is announced once, under the job's id
#[tokio::test]
async fn an_abandoned_job_is_announced_once() {
    for running in [false, true] {
        let limit = one_slot();
        let (runs, gate) = (Log::default(), Arc::new(Semaphore::new(0)));
        let load = limit
            .wrap(loader(&runs, Some(&gate)))
            .share_job_by(ToString::to_string);
        let held = if running {
            None
        } else {
            Some(hold(&limit).await)
        };
        let events = record(&limit);
        let mut first = Box::pin(load.call_with(1, JobOptions::new().id("a")));
        let mut second = Box::pin(load.call_with(1, JobOptions::new().id("b")));
        assert!(poll!(first.as_mut()).is_pending());
        assert!(poll!(second.as_mut()).is_pending());
        settle().await;
        let before = if running { "a started" } else { "a queued" };
        assert_eq!(story(&events), [before, "b joined a"]);

        drop(first);
        settle().await;
        assert_eq!(story(&events).len(), 2, "the job stays for the other");
        drop(second);
        settle().await;
        let stage = if running {
            CancelStage::Executing
        } else {
            CancelStage::Queued
        };
        let outcome = cancelled(stage, CancelCause::Caller);
        assert_eq!(story(&events)[2..], [format!("a finished: {outcome}")]);
        let idle = limit.snapshot();
        assert_eq!(idle.in_flight + idle.queued, usize::from(!running));
        assert_eq!(runs.all().len(), usize::from(running));
        drop(held);
    }
}

// RS-021: when the runtime that runs the job goes away, callers elsewhere hear
// the stage the job was in, and it is the stage the event names
#[test]
fn a_dropped_runtime_cancels_the_job_in_its_stage() {
    let runtime = || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    };
    for running in [false, true] {
        let (gone, stays) = (runtime(), runtime());
        let limit = one_slot();
        let (runs, gate) = (Log::default(), Arc::new(Semaphore::new(0)));
        let load = limit
            .wrap(loader(&runs, Some(&gate)))
            .share_job_by(ToString::to_string);
        let held = (!running).then(|| stays.block_on(hold(&limit)));
        let events = record(&limit);
        let mut first = Box::pin(load.call_with(1, JobOptions::new().id("a")));
        gone.block_on(async {
            assert!(poll!(first.as_mut()).is_pending());
            settle().await;
        });
        let mut second = Box::pin(load.call(1));
        stays.block_on(async { assert!(poll!(second.as_mut()).is_pending()) });

        drop(gone);
        let stage = if running {
            CancelStage::Executing
        } else {
            CancelStage::Queued
        };
        assert_eq!(stays.block_on(second), Err(Error::Cancelled { stage }));
        let cause = CancelCause::Caller;
        assert_eq!(
            events.outcomes(),
            [("a".into(), JobOutcome::Cancelled { stage, cause })]
        );
        assert_eq!(runs.all().len(), usize::from(running));
        drop((first, held));
    }
}

/// Panics when polled, and again when dropped anywhere but in that panic.
struct Bomb;

impl Future for Bomb {
    type Output = Result<u32, String>;

    fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
        panic!("boom")
    }
}

impl Drop for Bomb {
    fn drop(&mut self) {
        assert!(std::thread::panicking(), "boom again");
    }
}

// RS-021: a panic reaches every caller even if the work cannot be dropped
// quietly, and the slot comes back
#[tokio::test]
async fn a_panic_reaches_callers_of_work_that_resists_its_drop() {
    let limit = one_slot();
    let load = limit.wrap(|_: u32| Bomb).share_job_by(ToString::to_string);
    let calls = [load.call(1), load.call(1)].map(|call| AssertUnwindSafe(call).catch_unwind());
    let outcomes = join_all(calls).await;
    assert_eq!(limit.snapshot().in_flight, 0);
    for outcome in outcomes {
        let panic = outcome.expect_err("every caller panics");
        let message = panic.downcast_ref::<String>().unwrap();
        assert_eq!(message, "the shared job panicked: boom");
    }
}

// RS-021: polling a call again after its outcome is the caller's mistake, and
// the panic names the right future
#[tokio::test]
async fn a_finished_call_must_not_be_polled_again() {
    let limit = one_slot();
    let load = limit
        .wrap(loader(&Log::default(), None))
        .share_job_by(ToString::to_string);
    let mut call = pin!(load.call(1));
    assert_eq!(call.as_mut().await, Ok(10));
    let again = AssertUnwindSafe(call.as_mut()).catch_unwind().await;
    let panic = again.expect_err("a second outcome cannot exist");
    let message = panic.downcast_ref::<&str>().unwrap();
    assert_eq!(*message, "`CoalescedCall` polled after completion");
}

// JO-034 on several threads: whoever leaves, by a token or by dropping the call,
// no slot, queue place or key stays behind
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nothing_is_left_behind_under_churn() {
    let patience = SECOND * 60;
    for _ in 0..100 {
        let limit = RateController::builder(2).max_queued(1000).build().unwrap();
        let runs = Log::default();
        let load = limit
            .wrap(loader(&runs, None))
            .share_job_by(ToString::to_string);
        let calls = (0..60_u32).map(|n| {
            let (load, token) = (load.clone(), CancellationToken::new());
            tokio::spawn(async move {
                let options = JobOptions::new().cancellation(token.clone());
                let call = load.call_with(n % 3, options);
                match n % 4 {
                    0 => token.cancel(),
                    1 => {
                        let mut call = pin!(call);
                        let _ = poll!(call.as_mut());
                        return;
                    }
                    _ => {}
                }
                let _ = call.await;
            })
        });
        let all = tokio::time::timeout(patience, join_all(calls));
        let all = all.await.expect("a caller never got its outcome");
        assert!(all.iter().all(Result::is_ok));
        for key in 0..3 {
            assert_eq!(load.call(key).await, Ok(key * 10), "the key is free");
        }
        limit.close(Shutdown::Drain);
        let closed = tokio::time::timeout(patience, limit.closed());
        closed.await.expect("a job was left behind");
    }
}
