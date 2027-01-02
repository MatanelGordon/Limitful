//! JO-031 to JO-038: concurrent identical calls share one job.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{pin::pin, sync::Arc, time::Duration};

use common::{Log, MS, Meter, hold, ok, record};
use futures::{FutureExt, future::join_all, poll};
use limitful::{
    CancelStage, CancellationToken, Coalesced, ControllerEvent, Error, JobOptions, ManualClock,
    RateController, Shutdown, StartDeadline, ThroughputController, ThroughputStrategy,
    TimeoutStage,
};
use tokio::sync::Semaphore;

const SECOND: Duration = Duration::from_secs(1);

type Load =
    Box<dyn Fn(u32) -> futures::future::BoxFuture<'static, Result<u32, String>> + Send + Sync>;

/// A loader whose work waits for a permit, and the log of its executions.
fn gated(limit: &RateController) -> (Coalesced<u32, Load>, Arc<Semaphore>, Log<u32>) {
    let (gate, runs) = (Arc::new(Semaphore::new(0)), Log::default());
    let (gate_in, runs_in) = (Arc::clone(&gate), runs.clone());
    let load: Load = Box::new(move |n| {
        let (gate, runs) = (Arc::clone(&gate_in), runs_in.clone());
        Box::pin(async move {
            runs.push(n);
            gate.acquire().await.unwrap().forget();
            if n == 13 {
                Err("unlucky".into())
            } else {
                Ok(n * 10)
            }
        })
    });
    let shared = limit
        .wrap(load)
        .name("load")
        .share_job_by(ToString::to_string);
    (shared, gate, runs)
}

async fn settle() {
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
}

fn one_slot() -> RateController {
    RateController::builder(1).build().unwrap()
}

// JO-031, JO-033, JO-036: one execution for everyone, then nothing is cached
#[tokio::test]
async fn identical_calls_share_one_execution() {
    let limit = one_slot();
    let events = record(&limit);
    let (load, gate, runs) = gated(&limit);
    let calls = (0..5).map(|n| load.call_with(7, JobOptions::new().id(format!("caller-{n}"))));
    let mut calls = pin!(join_all(calls));
    assert!(poll!(calls.as_mut()).is_pending());
    settle().await;
    assert_eq!(
        (limit.snapshot().in_flight, limit.snapshot().queued),
        (1, 0)
    );
    gate.add_permits(2);
    assert_eq!(calls.await, vec![Ok(70); 5]);
    assert_eq!(runs.all(), [7]);
    let joined: Vec<_> = events
        .all()
        .iter()
        .filter_map(|event| match event {
            ControllerEvent::CallCoalesced {
                job_id,
                caller_id,
                task_name,
                ..
            } => {
                assert_eq!(task_name.as_deref(), Some("load"));
                Some((job_id.to_string(), caller_id.to_string()))
            }
            _ => None,
        })
        .collect();
    let first = "caller-0".to_owned();
    let expected: Vec<_> = (1..5)
        .map(|n| (first.clone(), format!("caller-{n}")))
        .collect();
    assert_eq!(joined, expected);
    assert_eq!(events.outcomes().len(), 1);

    assert_eq!(load.call(7).await, Ok(70));
    assert_eq!(runs.all(), [7, 7]);
}

#[tokio::test]
async fn different_keys_do_not_meet() {
    let limit = RateController::builder(2).build().unwrap();
    let (load, gate, runs) = gated(&limit);
    gate.add_permits(2);
    let (a, b) = tokio::join!(load.call(1), load.clone().call(2));
    assert_eq!((a, b), (Ok(10), Ok(20)));
    assert_eq!(runs.all(), [1, 2]);
}

// JO-032: everyone gets the task's failure, or the library's outcome
#[tokio::test]
async fn failures_are_shared() {
    let clock = ManualClock::new();
    let limit = RateController::builder(1)
        .queue_wait_timeout(SECOND)
        .clock(clock.clone())
        .build()
        .unwrap();
    let (load, gate, _) = gated(&limit);
    gate.add_permits(1);
    let (a, b) = tokio::join!(load.call(13), load.call(13));
    let (Err(Error::Task(a)), Err(Error::Task(b))) = (a, b) else {
        panic!("both callers see the failure");
    };
    assert!(Arc::ptr_eq(&a, &b));

    let held = hold(&limit).await;
    let mut queued = pin!(async { tokio::join!(load.call(1), load.call(1)) });
    assert!(poll!(queued.as_mut()).is_pending());
    clock.advance(SECOND).await;
    let stage = TimeoutStage::QueueWait;
    let expired = Err(Error::TimedOut { stage });
    assert_eq!(queued.await, (expired.clone(), expired));
    held.finish(()).await;

    limit.close(Shutdown::Drain);
    assert_eq!(load.call(1).await, Err(Error::Closed));
}

// JO-032 for a panic: every caller panics with the same message
#[tokio::test]
async fn a_panic_reaches_every_caller() {
    let limit = one_slot();
    let load = limit
        .wrap(|n: u32| async move {
            assert!(n == 0, "broken {n}");
            Ok::<_, ()>(n)
        })
        .share_job_by(ToString::to_string);
    let calls =
        [load.call(3), load.call(3)].map(|call| std::panic::AssertUnwindSafe(call).catch_unwind());
    for outcome in join_all(calls).await {
        let panic = outcome.unwrap_err();
        let message = panic.downcast_ref::<String>().unwrap();
        assert_eq!(message, "the shared job panicked: broken 3");
    }
    assert_eq!(
        load.call(0).await,
        Ok(0),
        "the slot and the key are free again"
    );
}

// JO-034: leaving detaches one caller; the last one cancels the job
#[tokio::test]
async fn only_the_last_caller_cancels_the_job() {
    for (queued, stage) in [(false, CancelStage::Executing), (true, CancelStage::Queued)] {
        let limit = one_slot();
        let (load, gate, runs) = gated(&limit);
        let held = if queued {
            Some(hold(&limit).await)
        } else {
            None
        };
        let token = CancellationToken::new();
        let mut first = Box::pin(load.call_with(1, JobOptions::new().cancellation(token.clone())));
        let mut second = Box::pin(load.call(1));
        assert!(poll!(first.as_mut()).is_pending());
        assert!(poll!(second.as_mut()).is_pending());
        settle().await;
        token.cancel();
        assert_eq!(first.await, Err(Error::Cancelled { stage }));
        settle().await;
        assert_eq!(
            limit.snapshot().in_flight + limit.snapshot().queued,
            1 + usize::from(queued)
        );
        drop(second);
        settle().await;
        assert_eq!(
            limit.snapshot().in_flight + limit.snapshot().queued,
            usize::from(queued)
        );
        if let Some(held) = held {
            held.finish(()).await;
            assert_eq!(runs.all().len(), 0);
        }
        gate.add_permits(1);
        assert_eq!(load.call(1).await, Ok(10), "the key is free again");
    }
}

// JO-037 and JO-038 as D-252 changed them: priority and cost are refused
#[tokio::test]
async fn a_shared_job_has_no_priority_or_cost() {
    let limit = one_slot();
    let (load, _, runs) = gated(&limit);
    for options in [JobOptions::new().priority(1), JobOptions::new().cost(1)] {
        let refused = load.call_with(1, options).await;
        assert!(matches!(refused, Err(Error::InvalidJobOptions { .. })));
    }
    assert_eq!(limit.snapshot().totals.rejected, 2);
    assert_eq!(runs.all().len(), 0);
}

// D-252: a deadline belongs to its caller, the first one included
#[tokio::test]
async fn a_missed_deadline_sends_one_caller_away() {
    let clock = ManualClock::new();
    let limit = RateController::builder(1)
        .clock(clock.clone())
        .build()
        .unwrap();
    let (load, gate, _) = gated(&limit);
    gate.add_permits(1);
    let held = hold(&limit).await;
    let within = |limit| JobOptions::new().deadline(StartDeadline::within(limit));
    let mut first = pin!(load.call_with(1, within(SECOND)));
    let mut patient = pin!(load.call_with(1, within(SECOND * 9)));
    assert!(poll!(first.as_mut()).is_pending());
    assert!(poll!(patient.as_mut()).is_pending());
    clock.advance(SECOND.saturating_sub(MS)).await;
    assert!(poll!(first.as_mut()).is_pending());
    clock.advance(MS).await;
    let stage = TimeoutStage::QueueWait;
    assert_eq!(first.await, Err(Error::TimedOut { stage }));
    assert!(poll!(patient.as_mut()).is_pending());
    held.finish(()).await;
    assert_eq!(patient.await, Ok(10));
}

// D-252: a job that runs already meets every deadline
#[tokio::test]
async fn a_running_job_meets_any_deadline() {
    let clock = ManualClock::new();
    let limit = RateController::builder(1)
        .clock(clock.clone())
        .build()
        .unwrap();
    let (load, gate, _) = gated(&limit);
    let mut first = pin!(load.call(1));
    assert!(poll!(first.as_mut()).is_pending());
    settle().await;
    let options = JobOptions::new().deadline(StartDeadline::within(Duration::ZERO));
    let mut second = pin!(load.call_with(1, options));
    assert!(poll!(second.as_mut()).is_pending());
    clock.advance(SECOND).await;
    assert!(poll!(second.as_mut()).is_pending());
    gate.add_permits(1);
    assert_eq!((first.await, second.await), (Ok(10), Ok(10)));
}

// D-252: a hopeless deadline is refused, whether its caller is first or joins
#[tokio::test(start_paused = true)]
async fn a_hopeless_deadline_is_refused() {
    let strategy = ThroughputStrategy::FixedWindow;
    let pace = ThroughputController::builder(1, SECOND, strategy)
        .build()
        .unwrap();
    pace.run(ok()).await.unwrap();
    let load = pace
        .wrap(|n: u32| async move { Ok::<_, String>(n) })
        .share_job_by(ToString::to_string);
    let hopeless = || JobOptions::new().deadline(StartDeadline::within(SECOND / 2));
    assert_eq!(
        load.call_with(1, hopeless()).await,
        Err(Error::DeadlineUnreachable)
    );
    assert_eq!(pace.snapshot().queued, 0);
    let mut waiting = pin!(load.call(1));
    assert!(poll!(waiting.as_mut()).is_pending());
    assert_eq!(
        load.call_with(1, hopeless()).await,
        Err(Error::DeadlineUnreachable)
    );
    let in_time = JobOptions::new().deadline(StartDeadline::within(SECOND));
    let (a, b) = tokio::join!(waiting, load.call_with(1, in_time));
    assert_eq!((a, b), (Ok(1), Ok(1)));
}

#[tokio::test]
async fn an_unpolled_call_does_nothing() {
    let limit = one_slot();
    let events = record(&limit);
    let (load, _, _) = gated(&limit);
    drop(load.call(1));
    assert!(events.all().is_empty());
}

#[test]
fn outside_a_runtime_the_call_is_refused() {
    let (load, _, _) = gated(&one_slot());
    let outcome = futures::executor::block_on(load.call(1));
    assert!(matches!(outcome, Err(Error::InvalidJobOptions { .. })));
}

// JO-031, JO-036, RC-001 on several threads: every call starts a job or joins
// one, every job ends, and the limit holds throughout
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_callers_never_hang() {
    const CALLS: u32 = 4_000;
    let limit = RateController::builder(3)
        .max_queued(10_000)
        .build()
        .unwrap();
    let events = record(&limit);
    let (meter, runs) = (Meter::default(), Log::default());
    let load = limit
        .wrap({
            let (meter, runs) = (meter.clone(), runs.clone());
            move |n: u32| {
                let (meter, runs) = (meter.clone(), runs.clone());
                async move {
                    runs.push(n);
                    meter.measure(tokio::task::yield_now()).await;
                    Ok::<_, ()>(n)
                }
            }
        })
        .share_job_by(ToString::to_string);
    let calls = (0..CALLS).map(|n| {
        let call = load.call(n % 5);
        tokio::spawn(async move {
            if n % 3 == 0 {
                // Attach, then leave.
                let mut call = pin!(call);
                let _ = poll!(call.as_mut());
                return;
            }
            assert_eq!(call.await, Ok(n % 5));
        })
    });
    // A hang fails the test instead of blocking it.
    let patience = Duration::from_secs(120);
    let calls = tokio::time::timeout(patience, join_all(calls)).await;
    assert!(calls.expect("a caller hangs").iter().all(Result::is_ok));
    limit.close(Shutdown::Drain);
    let closed = tokio::time::timeout(patience, limit.closed()).await;
    closed.expect("a job never ended");

    let count = |wanted: fn(&ControllerEvent) -> bool| {
        let events = events.all();
        events.iter().filter(|event| wanted(event)).count()
    };
    let joined = || count(|event| matches!(event, ControllerEvent::CallCoalesced { .. }));
    let accounted = || events.outcomes().len() + joined();
    // Another thread may still be handing the last events to the listener.
    let all_told = async {
        while accounted() < CALLS as usize {
            tokio::task::yield_now().await;
        }
    };
    let all_told = tokio::time::timeout(patience, all_told).await;
    all_told.expect("a job or a join per call");
    let started = count(|event| matches!(event, ControllerEvent::JobStarted { .. }));
    let jobs = events.outcomes().len();
    assert_eq!(jobs + joined(), CALLS as usize, "a job or a join per call");
    assert!(started <= jobs, "{started} starts of {jobs} jobs");
    let runs = runs.all().len();
    assert!(
        (5..=started).contains(&runs),
        "{runs} runs, {started} starts"
    );
    assert!((1..=3).contains(&meter.peak()), "peak {}", meter.peak());
}
