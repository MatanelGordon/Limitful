//! RC: what `RateController` promises about concurrency.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    convert::Infallible,
    panic::AssertUnwindSafe,
    pin::pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc,
    },
    task::Poll,
    time::Duration,
};

use common::{Log, Meter, forever, hold, ok, record, runtime};
use futures::{FutureExt, future::join_all, poll};
use limitful::{
    CapacityReason, ConfigError, ControllerEvent, Error, JobOutcome, ManualClock, Overflow,
    RateController, Shutdown,
};
use tokio::sync::Barrier;

const SECOND: Duration = Duration::from_secs(1);
/// How long a test waits, in real time, for something that must happen.
const PATIENCE: Duration = Duration::from_secs(30);

// RC-001: with more than N jobs submitted at once, at most N run
#[tokio::test(start_paused = true)]
async fn at_most_n_jobs_run_at_once() {
    let limit = RateController::builder(3).build().unwrap();
    let (meter, together) = (Meter::default(), Arc::new(Barrier::new(3)));
    let jobs = (0..9).map(|_| {
        limit.run(meter.measure(async {
            together.wait().await;
            Ok::<_, std::convert::Infallible>(())
        }))
    });
    // The barrier opens only if three jobs really run together.
    let results = tokio::time::timeout(SECOND, join_all(jobs)).await.unwrap();
    assert!(results.iter().all(Result::is_ok));
    assert_eq!(meter.peak(), 3);
}

// RC-002, RC-010: 1,000 simultaneous jobs all complete, with no spacing and no time passing
#[tokio::test(start_paused = true)]
async fn a_thousand_jobs_complete_without_a_rate_cap() {
    let limit = RateController::builder(7).build().unwrap();
    let meter = Meter::default();
    let started = tokio::time::Instant::now();
    let jobs = (0..1000).map(|_| {
        limit.run(meter.measure(async {
            tokio::task::yield_now().await;
            Ok::<_, std::convert::Infallible>(())
        }))
    });
    assert!(join_all(jobs).await.iter().all(Result::is_ok));
    assert!(meter.peak() <= 7);
    assert_eq!(started.elapsed(), Duration::ZERO);
}

// RC-003: a sampled value above N is clamped
#[tokio::test(start_paused = true)]
async fn a_sample_above_the_ceiling_is_clamped() {
    let limit = RateController::builder(2)
        .concurrency_sampler(|_| Some(100))
        .build()
        .unwrap();
    let meter = Meter::default();
    let jobs = (0..8).map(|_| {
        limit.run(meter.measure(async {
            tokio::time::sleep(SECOND * 3).await;
            ok().await
        }))
    });
    join_all(jobs).await;
    assert_eq!(meter.peak(), 2);
    assert_eq!(limit.snapshot().effective_concurrency, 2);
}

// RC-004: a sampled value below N lowers parallelism, from the first job on
#[tokio::test(start_paused = true)]
async fn a_sample_below_the_ceiling_lowers_parallelism() {
    let limit = RateController::builder(8)
        .concurrency_sampler(|_| Some(2))
        .build()
        .unwrap();
    let events = record(&limit);
    let meter = Meter::default();
    join_all((0..10).map(|_| limit.run(meter.measure(yield_ok())))).await;
    assert_eq!(meter.peak(), 2);
    let changed = |event: &ControllerEvent| {
        matches!(event, ControllerEvent::EffectiveConcurrencyChanged { .. })
    };
    assert!(
        !events.all().iter().any(changed),
        "the first value is not a change"
    );
}

async fn yield_ok() -> Result<(), std::convert::Infallible> {
    tokio::task::yield_now().await;
    Ok(())
}

// RC-003, RC-004: later samples move the value by at most the configured delta
#[tokio::test]
async fn samples_move_the_value_in_bounded_steps() {
    let clock = ManualClock::new();
    let wanted = Arc::new(std::sync::atomic::AtomicUsize::new(8));
    let source = Arc::clone(&wanted);
    let limit = RateController::builder(8)
        .concurrency_sampler(
            move |_| match source.load(std::sync::atomic::Ordering::SeqCst) {
                0 => None,
                usize::MAX => panic!("sampler"),
                wanted => Some(wanted),
            },
        )
        .max_scaling_delta(3)
        .clock(clock.clone())
        .build()
        .unwrap();
    let changes = Log::default();
    let sink = changes.clone();
    limit
        .subscribe(move |event| {
            if let ControllerEvent::EffectiveConcurrencyChanged {
                from, to, reason, ..
            } = event
            {
                assert_eq!(*reason, CapacityReason::Sampled);
                sink.push((*from, *to));
            }
        })
        .detach();
    limit.run(ok()).await.unwrap();

    let mut seen = Vec::new();
    for value in [1, 1, 1, 0, usize::MAX, 8] {
        wanted.store(value, std::sync::atomic::Ordering::SeqCst);
        clock.advance(SECOND).await;
        seen.push(limit.snapshot().effective_concurrency);
    }
    assert_eq!(seen, [5, 2, 1, 1, 1, 4]);
    assert_eq!(changes.all(), [(8, 5), (5, 2), (2, 1), (1, 4)]);
    assert_eq!(limit.snapshot().sampler_panics, 1);
}

// RC-004, OB-003: a sampler may panic with a value that panics when it is
// dropped; the job that caused the sample is unharmed
#[tokio::test]
async fn a_sampler_panic_whose_payload_panics_is_isolated() {
    fn explode(_: &limitful::SampleContext) -> Option<usize> {
        std::panic::panic_any(common::Bomb)
    }
    let limit = RateController::builder(2)
        .concurrency_sampler(explode)
        .build()
        .unwrap();
    limit.run(ok()).await.unwrap();
    let snapshot = limit.snapshot();
    assert_eq!((snapshot.sampler_panics, snapshot.in_flight), (1, 0));
    assert_eq!(snapshot.effective_concurrency, 2);
}

// RC-004: jobs submitted while the first sample is being taken wait for its
// value instead of starting at the full ceiling
#[test]
fn nothing_starts_before_the_first_sample() {
    let (entered, has_entered) = mpsc::channel();
    let (release, held) = mpsc::channel::<()>();
    let held = Mutex::new(held);
    let limit = RateController::builder(8)
        .concurrency_sampler(move |_| {
            entered.send(()).ok();
            held.lock().unwrap().recv_timeout(PATIENCE).ok(); // until `release` is dropped
            Some(1)
        })
        .clock(ManualClock::new())
        .build()
        .unwrap();
    let first = std::thread::spawn({
        let limit = limit.clone();
        move || {
            runtime(false).block_on(async {
                let mut job = pin!(limit.run(forever()));
                assert!(poll!(job.as_mut()).is_pending());
            });
        }
    });
    has_entered.recv_timeout(PATIENCE).unwrap(); // the first submitter is inside the sampler
    runtime(false).block_on(async {
        let mut jobs: Vec<_> = (0..5).map(|_| Box::pin(limit.run(forever()))).collect();
        for job in &mut jobs {
            assert!(poll!(job.as_mut()).is_pending());
        }
        let during = limit.snapshot();
        assert_eq!((during.in_flight, during.queued), (0, 5));
        assert!(!limit.can_start_now(&limitful::JobOptions::new()));
        drop(release);
        first.join().unwrap();
        let after = limit.snapshot();
        assert_eq!((after.in_flight, after.queued), (1, 4));
        assert_eq!(after.effective_concurrency, 1);
    });
}

/// A controller whose sampler does not return from its first call until the
/// returned sender is dropped, and a channel that says when that call began.
fn slow_first_sample(
    max_queued: usize,
    overflow: Overflow,
) -> (RateController, mpsc::Receiver<()>, mpsc::Sender<()>) {
    let (entered, has_entered) = mpsc::channel();
    let (release, held) = mpsc::channel::<()>();
    let held = Mutex::new(held);
    let limit = RateController::builder(8)
        .max_queued(max_queued)
        .overflow(overflow)
        .concurrency_sampler(move |_| {
            entered.send(()).ok();
            held.lock().unwrap().recv_timeout(PATIENCE).ok(); // until `release` is dropped
            Some(8)
        })
        .clock(ManualClock::new())
        .build()
        .unwrap();
    (limit, has_entered, release)
}

/// Submits one job from a thread of its own, which then waits in the sampler.
/// The job's outcome arrives on the returned channel.
fn submit_first(limit: &RateController) -> mpsc::Receiver<Result<(), Error<Infallible>>> {
    let (limit, (tell, told)) = (limit.clone(), mpsc::channel());
    std::thread::spawn(move || tell.send(runtime(false).block_on(limit.run(ok()))));
    told
}

// RC-004 with QA-003 and QA-004: a job that arrives while the first sample is
// being taken cannot start yet, so it follows the overflow policy like any job
// that has to wait. With no queue at all that is a refusal, or a wait outside
#[test]
fn a_job_during_the_first_sample_follows_the_overflow_policy() {
    let (limit, has_entered, release) = slow_first_sample(0, Overflow::Reject);
    let first = submit_first(&limit);
    has_entered.recv_timeout(PATIENCE).unwrap();
    runtime(false).block_on(async {
        assert_eq!(limit.run(ok()).await, Err(Error::QueueFull));
        assert_eq!(limit.snapshot().totals.rejected, 1);
        drop(release);
        assert_eq!(first.recv_timeout(PATIENCE), Ok(Ok(())));
        assert_eq!(limit.run(ok()).await, Ok(()), "the value is known now");
    });

    let waits = Overflow::Wait { max_waiting: 1 };
    let (limit, has_entered, release) = slow_first_sample(0, waits);
    let first = submit_first(&limit);
    has_entered.recv_timeout(PATIENCE).unwrap();
    runtime(false).block_on(async {
        let mut waiting = pin!(limit.run(ok()));
        assert!(poll!(waiting.as_mut()).is_pending());
        assert_eq!(limit.snapshot().waiting_for_queue, 1);
        assert_eq!(limit.run(ok()).await, Err(Error::WaitingRoomFull));
        drop(release);
        assert_eq!(first.recv_timeout(PATIENCE), Ok(Ok(())));
        assert_eq!(poll!(waiting.as_mut()), Poll::Ready(Ok(())));
    });
}

// LC-001 and LC-002 during the first sample: a shutdown that comes while the
// sampler runs is not held up by it. Queued jobs are cancelled or drained as
// the mode says, the submitter that sampled is refused, and the controller closes
#[test]
fn closing_during_the_first_sample_holds_nothing() {
    for mode in [Shutdown::Drain, Shutdown::CancelPending] {
        let (limit, has_entered, release) = slow_first_sample(4, Overflow::Reject);
        let first = submit_first(&limit);
        has_entered.recv_timeout(PATIENCE).unwrap();
        runtime(false).block_on(async {
            let mut queued = pin!(limit.run(ok()));
            assert!(poll!(queued.as_mut()).is_pending());
            limit.close(mode);
            let drains = matches!(mode, Shutdown::Drain);
            let stage = limitful::CancelStage::Queued;
            if drains {
                assert!(
                    poll!(queued.as_mut()).is_pending(),
                    "the value is not known"
                );
            } else {
                let cancelled = Poll::Ready(Err(Error::Cancelled { stage }));
                assert_eq!(poll!(queued.as_mut()), cancelled);
            }
            drop(release);
            assert_eq!(first.recv_timeout(PATIENCE), Ok(Err(Error::Closed)));
            if drains {
                assert_eq!(poll!(queued.as_mut()), Poll::Ready(Ok(())));
            }
            let closed = tokio::time::timeout(PATIENCE, limit.closed()).await;
            assert_eq!(closed, Ok(()), "{mode:?}");
            let now = limit.snapshot();
            assert_eq!((now.in_flight, now.queued), (0, 0));
        });
    }
}

// RC-004 when the sampler fails at once: a sampler that panics on its first
// call leaves the ceiling in force, is counted, and holds nobody up
#[tokio::test]
async fn a_sampler_that_panics_on_its_first_call_holds_nothing() {
    let limit = RateController::builder(2)
        .concurrency_sampler(|_| panic!("no reading"))
        .clock(ManualClock::new())
        .build()
        .unwrap();
    let meter = Meter::default();
    let jobs = (0..6).map(|_| limit.run(meter.measure(yield_ok())));
    assert!(join_all(jobs).await.iter().all(Result::is_ok));
    assert_eq!(meter.peak(), 2);
    let now = limit.snapshot();
    assert_eq!((now.sampler_panics, now.effective_concurrency), (1, 2));
    assert_eq!((now.in_flight, now.queued), (0, 0));
}

// OB-007 after shutdown: a closed controller takes no sample and announces none
#[tokio::test]
async fn nothing_is_sampled_after_closing() {
    let clock = ManualClock::new();
    let calls = Arc::new(AtomicUsize::new(0));
    let build = || {
        let calls = Arc::clone(&calls);
        RateController::builder(1)
            .concurrency_sampler(move |_| {
                calls.fetch_add(1, Ordering::SeqCst);
                None
            })
            .clock(clock.clone())
            .build()
            .unwrap()
    };
    let limit = build();
    let events = record(&limit);
    limit.run(ok()).await.unwrap();
    clock.advance(SECOND).await;
    assert_eq!(
        calls.load(Ordering::SeqCst),
        2,
        "the first job, then the interval"
    );
    limit.close(Shutdown::Drain);
    limit.closed().await;
    clock.advance(SECOND * 5).await;
    let closed = |event: &ControllerEvent| matches!(event, ControllerEvent::ControllerStateChanged { to, .. } if *to == limitful::ControllerState::Closed);
    assert!(
        events.all().last().is_some_and(closed),
        "{:?}",
        events.all().last()
    );

    let unused = build();
    unused.close(Shutdown::Drain);
    assert_eq!(unused.run(ok()).await, Err(Error::Closed));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

// RC-005, RC-013: a finished job hands its slot to the next; N = 1 serializes
#[tokio::test]
async fn a_finished_job_admits_the_next() {
    let limit = RateController::builder(1).build().unwrap();
    let first = hold(&limit).await;
    let mut second = std::pin::pin!(limit.run(ok()));
    assert!(poll!(second.as_mut()).is_pending());
    assert_eq!(
        (limit.snapshot().in_flight, limit.snapshot().queued),
        (1, 1)
    );
    first.finish(()).await;
    second.await.unwrap();
    assert_eq!(
        (limit.snapshot().in_flight, limit.snapshot().queued),
        (0, 0)
    );
}

// RC-006, RC-007, RC-008, RC-009: a failure reaches its own caller once, is
// announced, runs once, and leaves siblings alone
#[tokio::test]
async fn a_failure_is_isolated_and_never_retried() {
    let limit = RateController::builder(1).build().unwrap();
    let events = record(&limit);
    let runs = Meter::default();
    let failing = limit.run(runs.measure(async { Err::<(), _>("boom") }));
    let sibling = limit.run(async { Ok::<_, &str>(7) });
    let (failed, fine) = tokio::join!(failing, sibling);
    assert_eq!(failed, Err(Error::Task("boom")));
    assert_eq!(fine, Ok(7));
    let outcomes: Vec<_> = events
        .outcomes()
        .into_iter()
        .map(|(_, each)| each)
        .collect();
    assert_eq!(outcomes, [JobOutcome::Failed, JobOutcome::Succeeded]);
}

// RC-007: a panic unwinds to its own caller and releases the slot
#[tokio::test]
async fn a_panic_releases_the_slot() {
    let limit = RateController::builder(1).build().unwrap();
    let events = record(&limit);
    let job = limit.spawn(boom());
    let panicked = tokio::spawn(job).await.unwrap_err();
    assert_eq!(*panicked.into_panic().downcast::<&str>().unwrap(), "boom");
    assert_eq!(events.outcomes()[0].1, JobOutcome::Panicked);
    limit.run(ok()).await.unwrap();
}

// RC-007: work that panics in its destructor after it finished is reported as
// a panic, not as a cancellation nobody asked for
#[tokio::test]
async fn work_that_panics_in_its_destructor_is_reported_as_panicked() {
    let limit = RateController::builder(1).build().unwrap();
    let events = record(&limit);
    let job = limit.spawn(common::ExplodesWhenDropped(common::Bomb));
    assert!(tokio::spawn(job).await.unwrap_err().is_panic());
    assert_eq!(events.outcomes()[0].1, JobOutcome::Panicked);
    assert_eq!(limit.snapshot().in_flight, 0);
}

// RC-007, RC-005: a panic frees the slot and is announced at once, also when
// the caller catches it and keeps the job's future alive
#[tokio::test]
async fn a_caught_panic_releases_the_slot() {
    let limit = RateController::builder(1).build().unwrap();
    let events = record(&limit);
    let mut job = pin!(limit.run(boom()));
    let caught = AssertUnwindSafe(job.as_mut()).catch_unwind().await;
    assert!(caught.is_err());
    assert_eq!(limit.snapshot().in_flight, 0, "{:?}", events.outcomes());
    assert_eq!(events.outcomes()[0].1, JobOutcome::Panicked);
    limit.run(ok()).await.unwrap();

    // Work whose destructor panics once it has finished is the same case.
    let mut job = pin!(limit.run(common::ExplodesWhenDropped(common::Bomb)));
    assert!(AssertUnwindSafe(job.as_mut()).catch_unwind().await.is_err());
    assert_eq!(limit.snapshot().in_flight, 0);
    assert_eq!(events.outcomes()[2].1, JobOutcome::Panicked);
    assert_eq!(events.outcomes().len(), 3, "each job is announced once");
}

thread_local!(static ARMED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) });

type Hook = Box<dyn FnOnce() + Send>;

/// A clock that runs a hook the next time the armed thread reads it.
#[derive(Clone)]
struct HookClock {
    inner: ManualClock,
    hook: Arc<Mutex<Option<Hook>>>,
}

impl limitful::Clock for HookClock {
    fn now(&self) -> tokio::time::Instant {
        if ARMED.replace(false) {
            let hook = self.hook.lock().unwrap().take();
            if let Some(hook) = hook {
                hook();
            }
        }
        limitful::Clock::now(&self.inner)
    }

    fn sleep_until(&self, until: tokio::time::Instant) -> limitful::BoxFuture<'static, ()> {
        self.inner.sleep_until(until)
    }
}

// RC-011, OB-004: a snapshot is one moment. Nothing of the caller's runs while
// it is taken, so it cannot mix two states
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_snapshot_is_one_moment() {
    let clock = HookClock {
        inner: ManualClock::new(),
        hook: Arc::default(),
    };
    let low = Arc::new(AtomicBool::new(false));
    let sampled = Arc::clone(&low);
    let limit = RateController::builder(4)
        .concurrency_sampler(move |_| Some(if sampled.load(Ordering::SeqCst) { 1 } else { 4 }))
        .max_scaling_delta(3)
        .clock(clock.clone())
        .build()
        .unwrap();
    let mut held = hold(&limit).await;
    let real = Log::default();
    let (observer, seen, time) = (limit.clone(), real.clone(), clock.inner.clone());
    // Run in the middle of a snapshot, this moves the controller through three
    // states and records each.
    *clock.hook.lock().unwrap() = Some(Box::new(move || {
        let read = || {
            let snapshot = observer.snapshot();
            (snapshot.in_flight, snapshot.effective_concurrency)
        };
        seen.push(read());
        held.release(());
        while observer.snapshot().in_flight != 0 {
            std::thread::yield_now();
        }
        seen.push(read());
        low.store(true, Ordering::SeqCst);
        futures::executor::block_on(time.advance(SECOND));
        while observer.snapshot().effective_concurrency != 1 {
            std::thread::yield_now();
        }
        seen.push(read());
    }));
    let snapshot = std::thread::spawn(move || {
        ARMED.set(true);
        let snapshot = limit.snapshot();
        (snapshot.in_flight, snapshot.effective_concurrency)
    });
    let snapshot = tokio::task::spawn_blocking(move || snapshot.join().unwrap());
    let snapshot = tokio::time::timeout(SECOND * 20, snapshot).await;
    let (snapshot, states) = (snapshot.unwrap().unwrap(), real.all());
    assert!(
        states.is_empty() || states.contains(&snapshot),
        "{snapshot:?} never existed; the states were {states:?}"
    );
}

// RC-011: the snapshot matches what can be observed
#[tokio::test]
async fn a_snapshot_matches_the_state() {
    let limit = RateController::builder(1).max_queued(2).build().unwrap();
    let held = hold(&limit).await;
    let queued = limit.spawn(ok());
    let held_snapshot = limit.snapshot();
    assert_eq!(held_snapshot.in_flight, 1);
    assert_eq!(held_snapshot.queued, 1);
    // Rust has no workers: the count is the concurrency in force, here the ceiling.
    let in_force = (
        held_snapshot.concurrency,
        held_snapshot.effective_concurrency,
    );
    assert_eq!(in_force, (1, 1));
    held.finish(()).await;
    queued.await.unwrap();
    assert_eq!(held_snapshot.queued, 1, "a snapshot is a value"); // OB-005
}

// RC-012: wrapping keeps the input and output types
#[tokio::test]
async fn a_wrapped_function_keeps_its_contract() {
    let limit = RateController::builder(1).build().unwrap();
    let parse = limit.wrap(|text: &'static str| async move { text.parse::<u8>() });
    assert_eq!(parse.call("42").await, Ok(42));
    assert!(matches!(parse.call("x").await, Err(Error::Task(_))));
}

// RC-014: submitting after shutdown begins is refused
#[tokio::test]
async fn a_closed_controller_refuses_work() {
    let limit = RateController::builder(1).build().unwrap();
    limit.close(Shutdown::Drain);
    assert_eq!(limit.run(ok()).await, Err(Error::Closed));
}

// RC-015: bad configuration fails at build and names the option
#[test]
fn bad_configuration_names_the_option() {
    let option = |result: Result<RateController, ConfigError>| match result {
        Err(ConfigError::Invalid { option, reason }) => {
            assert_ne!(reason, "");
            option
        }
        other => panic!("expected an error, got {other:?}"),
    };
    let build = || RateController::builder(4);
    let zero = Duration::ZERO;
    assert_eq!(option(RateController::builder(0).build()), "concurrency");
    assert_eq!(
        option(build().queue_wait_timeout(zero).build()),
        "queue_wait_timeout"
    );
    assert_eq!(
        option(build().execution_timeout(zero).build()),
        "execution_timeout"
    );
    assert_eq!(
        option(build().graceful_shutdown_period(zero).build()),
        "graceful_shutdown_period"
    );
    assert_eq!(
        option(build().pre_admission_timeout(SECOND).build()),
        "pre_admission_timeout"
    );
    let waiting = || build().overflow(limitful::Overflow::UnboundedWait);
    assert!(waiting().pre_admission_timeout(SECOND).build().is_ok());
    assert_eq!(
        option(waiting().pre_admission_timeout(zero).build()),
        "pre_admission_timeout"
    );
    assert_eq!(
        option(build().sample_interval(SECOND).build()),
        "sample_interval"
    );
    let sampled = || build().concurrency_sampler(|_| None);
    assert!(sampled().sample_interval(SECOND).build().is_ok());
    assert_eq!(
        option(sampled().sample_interval(zero).build()),
        "sample_interval"
    );
    assert_eq!(
        option(build().max_scaling_delta(2).build()),
        "max_scaling_delta"
    );
    assert_eq!(
        option(
            build()
                .concurrency_sampler(|_| None)
                .max_scaling_delta(0)
                .build()
        ),
        "max_scaling_delta"
    );
}

#[allow(clippy::unused_async)]
async fn boom() -> Result<(), &'static str> {
    panic!("boom")
}
