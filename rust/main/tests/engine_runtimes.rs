//! Timers across runtimes. A job's own timers run where its future is polled,
//! and what the engine times for everybody never depends on a runtime that is
//! idle, blocked or gone.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    collections::HashMap, convert::Infallible, future::Future, pin::pin, sync::mpsc, task::Poll,
    time::Duration,
};

use common::{Log, MS, Meter, forever, ok, record, runtime};
use futures::{future::join_all, poll};
use limitful::{
    CancelStage, CancellationToken, Clock, ControllerEvent, ControllerState, Error, JobOptions,
    JobOutcome, ManualClock, Overflow, RateController, Shutdown, StartDeadline,
    ThroughputController, ThroughputStrategy, TimeoutStage,
};

const SECOND: Duration = Duration::from_secs(1);
const HOUR: Duration = Duration::from_secs(3600);

fn timed_out<T, E>(stage: TimeoutStage) -> Result<T, Error<E>> {
    Err(Error::TimedOut { stage })
}

fn timed(concurrency: usize) -> RateController {
    RateController::builder(concurrency)
        .execution_timeout(SECOND)
        .build()
        .unwrap()
}

// QA-014 across runtimes (INV-12): a job's timeout is timed by the task that
// awaits it. A runtime that is alive but that nobody drives cannot delay it
#[test]
fn a_timeout_fires_while_another_runtime_is_idle() {
    let limit = timed(4);
    let idle = runtime(false);
    // As a synchronous wrapper does: one call, then the runtime is kept.
    idle.block_on(limit.run(ok())).unwrap();
    let busy = runtime(true);
    let outcome = busy.block_on(async { tokio::time::timeout(HOUR, limit.run(forever())).await });
    assert_eq!(outcome, Ok(timed_out(TimeoutStage::Execution)));
    drop(idle);
}

// QA-014 across runtimes: a runtime that goes away because its thread panics
// takes nobody else's timeout with it
#[test]
fn a_timeout_survives_a_runtime_dropped_by_a_panic() {
    let limit = timed(4);
    let (ready, is_ready) = mpsc::channel();
    let (go, gone) = mpsc::channel::<()>();
    let doomed = std::thread::spawn({
        let limit = limit.clone();
        move || {
            let first = runtime(false);
            first.block_on(async {
                limit.spawn(forever()).detach();
                tokio::task::yield_now().await;
                ready.send(()).unwrap();
                gone.recv().unwrap();
                panic!("unrelated");
            });
        }
    });
    is_ready
        .recv_timeout(Duration::from_secs(20))
        .expect("the first job runs");
    let healthy = runtime(true);
    let mut job = Box::pin(limit.run(forever()));
    healthy.block_on(async { assert!(poll!(job.as_mut()).is_pending()) });
    go.send(()).unwrap();
    assert!(doomed.join().is_err(), "the thread panicked");
    let outcome = healthy.block_on(async { tokio::time::timeout(HOUR, job).await });
    assert_eq!(outcome, Ok(timed_out(TimeoutStage::Execution)));
}

// QA-014 across runtimes: a job keeps its timeout when its future moves to
// another runtime and the one it was submitted on goes away
#[test]
fn a_job_polled_on_another_runtime_keeps_its_timeout() {
    let limit = timed(1);
    let (first, second) = (runtime(false), runtime(true));
    let mut job = Box::pin(limit.run(forever()));
    first.block_on(async { assert!(poll!(job.as_mut()).is_pending()) });
    drop(first);
    let outcome = second.block_on(async { tokio::time::timeout(HOUR, job).await });
    assert_eq!(outcome, Ok(timed_out(TimeoutStage::Execution)));
}

// D-116 for timers: a job whose timeout nothing can time is refused, also when
// an earlier call came from a runtime, which is gone by now
#[test]
fn a_timeout_is_refused_when_the_only_runtime_is_gone() {
    let limit = timed(1);
    let gone = runtime(false);
    gone.block_on(limit.run(ok())).unwrap();
    drop(gone);
    let outcome = futures::executor::block_on(limit.run(ok()));
    assert!(
        matches!(outcome, Err(Error::InvalidJobOptions { .. })),
        "accepted with a timeout that nothing can time: {outcome:?}"
    );
    assert_eq!(limit.snapshot().totals.rejected, 1);
}

// TC-001 across runtimes (INV-1): a paced job starts when its credits are back,
// though a runtime that used the controller before is alive and idle
#[test]
fn a_paced_job_starts_while_another_runtime_is_idle() {
    let clock = ManualClock::new();
    let pace = ThroughputController::builder(1, SECOND, ThroughputStrategy::FixedWindow)
        .clock(clock.clone())
        .build()
        .unwrap();
    let idle = runtime(false);
    idle.block_on(async {
        pace.run(ok()).await.unwrap();
        // This one waits for the next window, on a runtime that nobody drives:
        // the engine's timer for it is a task of `idle`.
        pace.spawn(ok()).detach();
        tokio::task::yield_now().await;
    });
    let busy = runtime(false);
    let started = busy.block_on(async {
        let mut job = pin!(pace.run(ok()));
        assert!(poll!(job.as_mut()).is_pending());
        // Two windows later both waiting jobs have had their turn.
        clock.advance(SECOND * 2).await;
        poll!(job.as_mut())
    });
    assert_eq!(started, std::task::Poll::Ready(Ok(())));
    drop(idle);
}

// D-248 across runtimes: the grace period ends on time for work on a runtime
// that is driven, though the engine's timer was first a task of an idle one
#[test]
fn a_grace_period_ends_while_another_runtime_is_idle() {
    let limit = RateController::builder(4)
        .execution_timeout(HOUR * 2)
        .graceful_shutdown_period(SECOND * 5)
        .build()
        .unwrap();
    let events: Log<_> = record(&limit);
    let idle = runtime(false);
    idle.block_on(async {
        let mut job = pin!(limit.run(forever()));
        assert!(poll!(job.as_mut()).is_pending());
        tokio::task::yield_now().await;
    });
    let busy = runtime(true);
    let outcome = busy.block_on(async {
        let job = limit.spawn(forever());
        tokio::task::yield_now().await;
        limit.close(Shutdown::CancelPending);
        let closed = tokio::time::timeout(HOUR, limit.closed()).await;
        assert_eq!(
            closed,
            Ok(()),
            "not closed an hour after a 5 s grace period"
        );
        job.await
    });
    let stage = CancelStage::Executing;
    assert_eq!(outcome, Err(Error::Cancelled { stage }));
    assert_eq!(events.outcomes().len(), 2);
    drop(idle);
}

/// How long a test waits, in real time, for something that must happen.
const PATIENCE: Duration = Duration::from_secs(30);

type Outcome = Result<(), Error<Infallible>>;

fn threads() -> tokio::runtime::Runtime {
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.worker_threads(2).enable_all().build().unwrap()
}

/// Work that yields a few times, and now and then takes longer than it may.
fn work(
    i: u32,
    meter: &Meter,
    clock: &ManualClock,
) -> impl Future<Output = Result<(), Infallible>> + Send + 'static {
    let (meter, clock) = (meter.clone(), clock.clone());
    async move {
        let busy = async {
            for _ in 0..i % 4 {
                tokio::task::yield_now().await;
            }
            if i % 5 == 0 {
                clock.sleep_until(clock.now() + MS * (i % 30)).await;
            }
        };
        meter.measure(busy).await;
        Ok(())
    }
}

/// What the events say about one job.
#[derive(Default)]
struct Seen {
    starts: usize,
    ends: Vec<Option<JobOutcome>>,
}

fn seen(events: &Log<ControllerEvent>) -> HashMap<String, Seen> {
    let mut jobs: HashMap<String, Seen> = HashMap::new();
    for event in events.all() {
        match event {
            ControllerEvent::JobStarted { job_id, .. } => {
                jobs.entry(job_id.to_string()).or_default().starts += 1;
            }
            ControllerEvent::JobFinished {
                job_id, outcome, ..
            } => {
                let job = jobs.entry(job_id.to_string()).or_default();
                job.ends.push(Some(outcome));
            }
            ControllerEvent::JobRejected { job_id, .. } => {
                jobs.entry(job_id.to_string()).or_default().ends.push(None);
            }
            _ => {}
        }
    }
    jobs
}

/// Whether the caller was told what the event says.
fn agree(told: &Outcome, seen: &Seen) -> bool {
    let started = seen.starts == 1;
    match (told, seen.ends.as_slice()) {
        (Ok(()), [Some(JobOutcome::Succeeded)]) => started,
        (Err(Error::TimedOut { stage }), [Some(JobOutcome::TimedOut { stage: event })]) => {
            stage == event && started == (*stage == TimeoutStage::Execution)
        }
        (Err(Error::Cancelled { stage }), [Some(JobOutcome::Cancelled { stage: event, .. })]) => {
            stage == event && started == (*stage == CancelStage::Executing)
        }
        (Err(refusal), [None]) => refusal.is_rejection() && !started,
        _ => false,
    }
}

/// A controller with three slots and a short limit on every stage. Every third
/// round it also has a sampler.
fn busy_controller(round: u32, clock: &ManualClock) -> RateController {
    let mut builder = RateController::builder(3)
        .max_queued(24)
        .overflow(Overflow::Wait { max_waiting: 24 })
        .pre_admission_timeout(MS * 40)
        .queue_wait_timeout(MS * 25)
        .execution_timeout(MS * 15)
        .graceful_shutdown_period(MS * 10)
        .clock(clock.clone());
    if round % 3 == 0 {
        builder = builder
            .concurrency_sampler(|now| Some(1 + now.queued % 3))
            .sample_interval(MS * 7)
            .max_scaling_delta(2);
    }
    builder.build().unwrap()
}

/// What the tasks of one round tell the test.
#[derive(Clone)]
struct Wires {
    limit: RateController,
    clock: ManualClock,
    meter: Meter,
    submitted: mpsc::Sender<()>,
    report: mpsc::Sender<(String, Outcome)>,
}

/// One caller. It says when its job is in, and what it was told in the end,
/// unless it is a caller that leaves.
async fn caller(wires: Wires, i: u32, id: String, options: JobOptions) {
    let Wires {
        limit,
        clock,
        meter,
        submitted,
        report,
    } = wires;
    let work = work(i, &meter, &clock);
    let told = match i % 9 {
        4 => {
            // A caller that leaves: the future is dropped wherever it is.
            let mut job = pin!(limit.run_with(options, work));
            let _ = poll!(job.as_mut());
            // Read before the test hears of this job: it moves time as soon as
            // it has heard of all, and a sleep that began after its last move
            // would never end.
            let leaves_at = clock.now() + MS * (i % 13);
            submitted.send(()).ok();
            clock.sleep_until(leaves_at).await;
            return;
        }
        0 | 5 => {
            let job = limit.spawn_with(options, work);
            submitted.send(()).ok();
            job.await
        }
        _ => {
            let mut job = pin!(limit.run_with(options, work));
            let first = poll!(job.as_mut());
            submitted.send(()).ok();
            match first {
                Poll::Ready(told) => told,
                Poll::Pending => job.await,
            }
        }
    };
    report.send((id, told)).ok();
}

/// Every job has one end and at most one start, and each caller that can still
/// see its job was told what the event says.
fn check_outcomes(
    round: u32,
    gone: bool,
    events: &Log<ControllerEvent>,
    reports: &mpsc::Receiver<(String, Outcome)>,
) {
    let seen = seen(events);
    for (id, job) in &seen {
        let (starts, ends) = (job.starts, job.ends.len());
        assert!(
            starts <= 1 && ends == 1,
            "round {round}, {id}: {starts} starts, {ends} ends"
        );
    }
    for (id, told) in reports.try_iter() {
        // A handle that outlives its runtime answers for a job it can no longer
        // see, and may name another stage than the event: not compared here.
        if gone && id.starts_with("goes") {
            continue;
        }
        let job = seen
            .get(&id)
            .unwrap_or_else(|| panic!("{id} left no event"));
        let (starts, ends) = (job.starts, &job.ends);
        assert!(
            agree(&told, job),
            "round {round}, {id}: told {told:?}, but {starts} starts and {ends:?}"
        );
    }
}

/// One round: jobs of every kind on two runtimes, then a shutdown.
fn jobs_end_exactly_once(round: u32) {
    const JOBS: u32 = 40;
    let clock = ManualClock::new();
    let limit = busy_controller(round, &clock);
    let (events, meter) = (record(&limit), Meter::default());
    let (report, reports) = mpsc::channel();
    let (submitted, all_submitted) = mpsc::channel();
    let wires = Wires {
        limit: limit.clone(),
        clock: clock.clone(),
        meter: meter.clone(),
        submitted,
        report,
    };
    let (stays, goes) = (threads(), threads());
    let (mut tokens, mut tasks) = (Vec::new(), Vec::new());
    for (name, runtime) in [("stays", &stays), ("goes", &goes)] {
        for i in 0..JOBS {
            let id = format!("{name}-{i}");
            let token = CancellationToken::new();
            let mut options = JobOptions::new().id(id.clone()).cancellation(token.clone());
            if i % 7 == 3 {
                options = options.deadline(StartDeadline::within(MS * (i % 20)));
            }
            if i % 6 == 1 {
                tokens.push(token);
            }
            tasks.push(runtime.spawn(caller(wires.clone(), i, id, options)));
        }
    }
    drop(wires);
    // Time moves only once every job is in, so that each round has the same load.
    for _ in 0..JOBS * 2 {
        let submitted = all_submitted.recv_timeout(PATIENCE);
        assert!(
            submitted.is_ok(),
            "round {round}: a job was never submitted"
        );
    }
    let driver = runtime(false);
    driver.block_on(clock.advance(MS * 6));
    for token in tokens {
        token.cancel();
    }
    driver.block_on(clock.advance(MS * 6));
    // In every other round one runtime goes away, with its jobs where they are.
    let (mut goes, gone) = (Some(goes), round % 2 == 0);
    if gone {
        drop(goes.take());
    }
    driver.block_on(clock.advance(MS * 6));
    limit.close(Shutdown::Drain);
    driver.block_on(clock.advance(MS * 4));
    limit.close(Shutdown::CancelPending);
    driver.block_on(async {
        clock.advance(MS * 20).await;
        let closed = tokio::time::timeout(PATIENCE, limit.closed()).await;
        assert_eq!(closed, Ok(()), "round {round}: it never closed");
        let joined = tokio::time::timeout(PATIENCE, join_all(tasks)).await;
        assert!(joined.is_ok(), "round {round}: a caller never heard");
    });
    drop((stays, goes));

    let now = limit.snapshot();
    assert_eq!(now.state, ControllerState::Closed);
    assert_eq!(
        (now.in_flight, now.queued, now.waiting_for_queue),
        (0, 0, 0)
    );
    assert!(meter.peak() <= 3, "{} at once", meter.peak());
    assert_eq!(meter.current(), 0, "work is left behind");
    check_outcomes(round, gone, &events, &reports);
}

// QA-012, QA-017, INV-4 under threads: a slot is handed from job to job on two
// multi-threaded runtimes while callers cancel, leave and time out in every
// stage, one runtime goes away and the controller shuts down. Every job ends
// exactly once, its caller is told what the event says, the ceiling holds, and
// nothing is left behind
#[test]
fn jobs_on_two_runtimes_end_exactly_once() {
    for round in 0..16 {
        jobs_end_exactly_once(round);
    }
}
