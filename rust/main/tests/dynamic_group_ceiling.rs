//! DGC: the global ceiling when many groups, several threads and a shutdown press on it.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    convert::Infallible,
    future::Future,
    hint::black_box,
    panic::AssertUnwindSafe,
    pin::Pin,
    sync::{
        Arc, Barrier, Mutex,
        atomic::{AtomicUsize, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};

use common::{Log, Meter, PATIENCE, forever, hold_in, ok, record, threads, within, within_on};
use futures::{FutureExt, future::join_all, poll};
use limitful::{
    BoxFuture, CancellationToken, Clock, ControllerEvent, ControllerState, DynamicBuilder,
    DynamicGroupController, Error, GroupPolicy, JobOptions, ManualClock, Set, Shutdown, Start,
    ThroughputStrategy, TokioClock,
};
use tokio::time::Instant;

const TTL: Duration = Duration::from_secs(60);
const SECOND: Duration = Duration::from_secs(1);

type Key = &'static str;
type Job = Pin<Box<dyn Future<Output = Result<(), Error<Infallible>>> + Send>>;

/// One slot and ten queue places for every key.
fn tenants<K: limitful::DynamicKey>(max_active_groups: usize) -> DynamicBuilder<K, Set, Set> {
    DynamicGroupController::builder(|_: &K| GroupPolicy::rate(1).max_queued(10))
        .idle_time_to_live(TTL)
        .max_active_groups(max_active_groups)
}

/// A clock that notes how deep the stack is whenever the engine reads it.
#[derive(Clone)]
struct Depth {
    now: Instant,
    /// The lowest and the highest address of a local variable seen so far.
    seen: Arc<(AtomicUsize, AtomicUsize)>,
}

impl Depth {
    fn new() -> Self {
        let seen = Arc::new((AtomicUsize::new(usize::MAX), AtomicUsize::new(0)));
        Self {
            now: Instant::now(),
            seen,
        }
    }

    fn reset(&self) {
        self.seen.0.store(usize::MAX, Ordering::SeqCst);
        self.seen.1.store(0, Ordering::SeqCst);
    }

    /// How far apart the deepest and the shallowest reading were, in bytes.
    fn spread(&self) -> usize {
        let (low, high) = (&self.seen.0, &self.seen.1);
        high.load(Ordering::SeqCst)
            .saturating_sub(low.load(Ordering::SeqCst))
    }
}

impl Clock for Depth {
    fn now(&self) -> Instant {
        let here = 0_u8;
        let at = std::ptr::from_ref(black_box(&here)).addr();
        self.seen.0.fetch_min(at, Ordering::SeqCst);
        self.seen.1.fetch_max(at, Ordering::SeqCst);
        self.now
    }

    fn sleep_until(&self, _: Instant) -> BoxFuture<'static, ()> {
        Box::pin(std::future::pending())
    }
}

// DGC-018, D-186: when one token cancels the waiting work of ten thousand
// groups, the ceiling passes from group to group in a loop: the stack does not
// grow with the number of groups
#[test]
fn a_mass_cancellation_does_not_nest_by_the_number_of_groups() {
    const GROUPS: u32 = 10_000;
    // Room enough for the nesting this test is about, so that it fails an
    // assertion instead of ending the process.
    let roomy = thread::Builder::new().stack_size(512 << 20);
    let spread = within_on(roomy, PATIENCE, || {
        let depth = Depth::new();
        let tenants = tenants::<u32>(GROUPS as usize)
            .global_concurrency(1)
            .clock(depth.clone())
            .build()
            .unwrap();
        let shutdown = CancellationToken::new();
        let mut jobs: Vec<Job> = (0..GROUPS)
            .map(|key| {
                let options = JobOptions::new().cancellation(shutdown.clone());
                Box::pin(tenants.run_with(key, options, forever())) as Job
            })
            .collect();
        // One runs, and every other group waits for the ceiling.
        for job in &mut jobs {
            assert!(job.now_or_never().is_none());
        }
        shutdown.cancel();
        depth.reset();
        for job in &mut jobs {
            let ended = job.now_or_never();
            assert!(matches!(ended, Some(Err(Error::Cancelled { .. }))));
        }
        depth.spread()
    });
    assert!(spread < 64 << 10, "the stack moved by {spread} bytes");
}

/// The jobs that started after the controller said it was cancelling.
fn started_while_cancelling(events: &[ControllerEvent]) -> Vec<String> {
    let cancelling = |event: &ControllerEvent| matches!(event, ControllerEvent::ControllerStateChanged { to, .. } if *to == ControllerState::Cancelling);
    events
        .iter()
        .skip_while(|event| !cancelling(event))
        .filter_map(|event| match event {
            ControllerEvent::JobStarted { job_id, .. } => Some(job_id.to_string()),
            _ => None,
        })
        .collect()
}

/// Cancels the pending work of six groups behind a ceiling of one. The running
/// work is dropped as soon as the first queued job is cancelled, which frees the
/// only slot while most groups have not been told yet.
fn started_after_cancel_pending(grace: Option<Duration>, drain_first: bool) -> Vec<String> {
    let tenants = DynamicGroupController::builder(move |_: &u32| {
        let policy = GroupPolicy::rate(1).max_queued(10);
        match grace {
            Some(grace) => policy.graceful_shutdown_period(grace),
            None => policy,
        }
    })
    .idle_time_to_live(TTL)
    .max_active_groups(10)
    .global_concurrency(1)
    .clock(ManualClock::new())
    .build()
    .unwrap();
    let events = record(&tenants);
    let runtime = threads(1);
    let _inside = runtime.enter();
    let mut running: Job = Box::pin(tenants.run(0, forever()));
    assert!((&mut running).now_or_never().is_none());
    let mut queued: Vec<Job> = (0..6)
        .map(|key| {
            let options = JobOptions::new().id(format!("queued-{key}"));
            Box::pin(tenants.run_with(key, options, forever())) as Job
        })
        .collect();
    for job in &mut queued {
        assert!(job.now_or_never().is_none());
    }
    let running = Mutex::new(Some(running));
    tenants
        .subscribe(move |event| {
            if matches!(event, ControllerEvent::JobFinished { .. }) {
                let gone = running.lock().unwrap().take();
                drop(gone);
            }
        })
        .detach();
    if drain_first {
        tenants.close(Shutdown::Drain);
    }
    tenants.close(Shutdown::CancelPending);
    for job in &mut queued {
        let ended = job.now_or_never();
        assert!(matches!(ended, Some(Err(Error::Cancelled { .. }))));
    }
    started_while_cancelling(&events.all())
}

// DGC-023, D-248: no queued job starts once cancel-pending began, though a
// global slot frees while the groups are told one after the other
#[test]
fn no_queued_job_starts_after_cancel_pending() {
    let started = within(PATIENCE, || started_after_cancel_pending(None, false));
    assert!(started.is_empty(), "started during shutdown: {started:?}");
}

// DGC-023, D-248: the same while running work still has its grace period
#[test]
fn no_queued_job_starts_after_cancel_pending_with_a_grace_period() {
    let hour = Some(SECOND * 3600);
    let started = within(PATIENCE, move || started_after_cancel_pending(hour, false));
    assert!(started.is_empty(), "started during shutdown: {started:?}");
}

// DGC-023, LC-010: the same when a drain is escalated
#[test]
fn no_queued_job_starts_after_a_drain_is_escalated() {
    let started = within(PATIENCE, || started_after_cancel_pending(None, true));
    assert!(started.is_empty(), "started during shutdown: {started:?}");
}

fn count(events: &Log<ControllerEvent>, wanted: fn(&ControllerEvent) -> bool) -> usize {
    events.all().iter().filter(|event| wanted(event)).count()
}

// DGC-023, D-248: on four threads, with jobs of two hundred groups waiting for
// four global slots, no job starts once cancel-pending was announced, every
// job ends and the controller closes
#[test]
fn cancel_pending_stops_the_jobs_that_wait_for_the_ceiling() {
    const GROUPS: u32 = 200;
    let late = within(PATIENCE, || {
        threads(4).block_on(async {
            let mut late = Vec::new();
            for round in 0..20 {
                let tenants = tenants::<u32>(GROUPS as usize)
                    .global_concurrency(4)
                    .build()
                    .unwrap();
                let events = record(&tenants);
                let jobs: Vec<_> = (0..GROUPS)
                    .map(|key| tenants.group(key).spawn(forever()))
                    .collect();
                let submitted = |events: &Log<ControllerEvent>| {
                    count(events, |event| {
                        matches!(event, ControllerEvent::JobStarted { .. })
                    }) + count(events, |event| {
                        matches!(event, ControllerEvent::JobQueued { .. })
                    })
                };
                while submitted(&events) < GROUPS as usize {
                    tokio::task::yield_now().await;
                }
                tenants.close(Shutdown::CancelPending);
                for job in jobs {
                    assert!(matches!(job.await, Err(Error::Cancelled { .. })));
                }
                tenants.closed().await;
                let started = started_while_cancelling(&events.all());
                if !started.is_empty() {
                    late.push((round, started.len()));
                }
            }
            late
        })
    });
    assert!(late.is_empty(), "(round, jobs started late): {late:?}");
}

/// Runs a hook once, at the next reading after it was armed.
#[derive(Clone, Default)]
struct Hooked(Arc<Mutex<Option<Hook>>>);

type Hook = Box<dyn FnOnce() + Send>;

impl Clock for Hooked {
    fn now(&self) -> Instant {
        let hook = self.0.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
        TokioClock.now()
    }

    fn sleep_until(&self, until: Instant) -> BoxFuture<'static, ()> {
        TokioClock.sleep_until(until)
    }
}

/// One slot for all groups together, and group "a" reads `clock`.
fn one_slot_and_a_clock_for_a(clock: &Hooked) -> DynamicGroupController<Key> {
    let for_a = clock.clone();
    DynamicGroupController::builder(move |key: &Key| -> GroupPolicy {
        let policy = GroupPolicy::rate(1).max_queued(5);
        if *key == "a" {
            policy.clock(for_a.clone()).into()
        } else {
            policy.into()
        }
    })
    .idle_time_to_live(TTL)
    .max_active_groups(4)
    .global_concurrency(1)
    .build()
    .unwrap()
}

// D-186 (GRC-007): a job submitted at the very moment the ceiling passes a
// freed slot on does not overtake the job that waited for it. The hook stands
// for another thread that submits just then.
#[tokio::test]
async fn a_newcomer_never_overtakes_a_job_that_waits_for_the_ceiling() {
    let clock = Hooked::default();
    let tenants = one_slot_and_a_clock_for_a(&clock);
    let held = hold_in(&tenants.group("x")).await;
    let order = Log::default();
    let submit = |key: Key| {
        let (tenants, order) = (tenants.clone(), order.clone());
        move || {
            tenants.group(key).spawn(async move {
                order.push(key);
                ok().await
            })
        }
    };
    let oldest = submit("a")();
    let newcomer = submit("b");
    let second = Arc::new(Mutex::new(None));
    let slot = Arc::clone(&second);
    *clock.0.lock().unwrap() = Some(Box::new(move || {
        *slot.lock().unwrap() = Some(newcomer());
    }));
    held.finish(()).await;
    oldest.await.unwrap();
    let second = second.lock().unwrap().take().expect("the hook ran");
    second.await.unwrap();
    assert_eq!(order.all(), ["a", "b"]);
}

// DGC-018: a clock that panics while the ceiling passes a slot on does not
// stop the ceiling: the next change passes the slot on again
#[test]
fn a_panicking_clock_does_not_stop_the_ceiling() {
    let clock = Hooked::default();
    let tenants = one_slot_and_a_clock_for_a(&clock);
    let waiting = |key: Key| {
        let mut job: Job = Box::pin(tenants.run(key, ok()));
        assert!((&mut job).now_or_never().is_none());
        job
    };
    let mut running: Job = Box::pin(tenants.run("x", forever()));
    assert!((&mut running).now_or_never().is_none());
    let (_oldest, younger) = (waiting("a"), waiting("y"));

    *clock.0.lock().unwrap() = Some(Box::new(|| panic!("the clock fails on purpose")));
    let unwound = std::panic::catch_unwind(AssertUnwindSafe(|| drop(running)));
    assert!(unwound.is_err(), "the panic reaches the caller");
    assert_eq!(tenants.group("a").snapshot().in_flight, 0);
    drop(younger);
    assert_eq!(tenants.group("a").snapshot().in_flight, 1);
}

// DGC-018, D-186, with QA-003: a job refused because its group's queue is full
// does not cost the group its place in the line for the ceiling: the queued job
// still gets the next free slot
#[test]
fn a_refused_job_does_not_cost_its_group_the_next_slot() {
    let tenants = DynamicGroupController::builder(|_: &Key| GroupPolicy::rate(2).max_queued(1))
        .idle_time_to_live(TTL)
        .max_active_groups(4)
        .global_concurrency(1)
        .build()
        .unwrap();
    let mut running: Job = Box::pin(tenants.run("a", forever()));
    assert!((&mut running).now_or_never().is_none());
    let mut queued: Job = Box::pin(tenants.run("b", ok()));
    assert!((&mut queued).now_or_never().is_none());
    let refused = tenants.run("b", ok()).now_or_never();
    assert_eq!(refused, Some(Err(Error::QueueFull)));

    drop(running);
    assert_eq!(tenants.group("b").snapshot().in_flight, 1);
    assert_eq!(queued.now_or_never(), Some(Ok(())));
}

// DGC-018, D-186: a job refused by a queue of no length was the one its group
// waited with, and it leaves the line: the next group is not held up behind it
#[test]
fn a_refused_job_leaves_the_line_for_the_ceiling() {
    let tenants = DynamicGroupController::builder(|key: &Key| {
        GroupPolicy::rate(1).max_queued(usize::from(*key != "none"))
    })
    .idle_time_to_live(TTL)
    .max_active_groups(4)
    .global_concurrency(1)
    .build()
    .unwrap();
    let mut running: Job = Box::pin(tenants.run("a", forever()));
    assert!((&mut running).now_or_never().is_none());
    let refused = tenants.run("none", ok()).now_or_never();
    assert_eq!(refused, Some(Err(Error::QueueFull)));
    let mut younger: Job = Box::pin(tenants.run("b", ok()));
    assert!((&mut younger).now_or_never().is_none());
    assert!(!tenants.group("c").can_start_now(&JobOptions::new()));

    drop(running);
    assert_eq!(tenants.group("b").snapshot().in_flight, 1);
    assert_eq!(younger.now_or_never(), Some(Ok(())));
    assert!(tenants.group("c").can_start_now(&JobOptions::new()));
}

// DGC-018, D-186: a job that is turned away by the ceiling at the moment another
// thread gives a slot back is started all the same. The two threads race on
// purpose, many times: the slot must never be missed between them.
#[test]
fn a_slot_freed_while_a_job_is_turned_away_is_not_lost() {
    within(PATIENCE, || {
        let runtime = threads(1);
        let _inside = runtime.enter();
        for _ in 0..300 {
            let tenants = DynamicGroupController::builder(|key: &Key| -> GroupPolicy {
                if *key == "x" {
                    return GroupPolicy::rate(1).max_queued(1).into();
                }
                let one_token = ThroughputStrategy::token_bucket(10, Start::Tokens(1));
                GroupPolicy::throughput(1, SECOND * 3600, one_token)
                    .max_queued(5)
                    .into()
            })
            .idle_time_to_live(TTL)
            .max_active_groups(2)
            .global_concurrency(1)
            .clock(ManualClock::new())
            .build()
            .unwrap();
            let mut running: Job = Box::pin(tenants.run("x", forever()));
            assert!((&mut running).now_or_never().is_none());
            // The head costs more than there is; the job behind it could start at
            // once, if the only global slot were free.
            let costly = JobOptions::new().cost(10);
            let mut costly: Job = Box::pin(tenants.run_with("t", costly, ok()));
            assert!((&mut costly).now_or_never().is_none());
            let cheap = tenants.group("t").spawn(ok());
            while tenants.group("t").snapshot().queued < 2 {
                thread::yield_now();
            }
            let together = Arc::new(Barrier::new(2));
            let leaving = {
                let together = Arc::clone(&together);
                thread::Builder::new().name("gap".into()).spawn(move || {
                    together.wait();
                    drop(costly); // `cheap` is the head now, and is turned away
                })
            };
            together.wait();
            drop(running); // the only global slot is free from here on
            leaving.unwrap().join().unwrap();
            runtime.block_on(cheap).unwrap();
        }
    });
}

/// One slot for all groups together, and a second of running time for each job.
fn one_slot_and_a_second_to_run(clock: &ManualClock) -> DynamicGroupController<Key> {
    DynamicGroupController::builder(|_: &Key| {
        GroupPolicy::rate(1).max_queued(5).execution_timeout(SECOND)
    })
    .idle_time_to_live(TTL)
    .max_active_groups(4)
    .global_concurrency(1)
    .clock(clock.clone())
    .build()
    .unwrap()
}

// DGC-018, with QA-014: work that runs out of its execution time gives the
// global slot back, and the job of another group that waited for it starts
#[tokio::test]
async fn an_execution_timeout_gives_the_global_slot_back() {
    let clock = ManualClock::new();
    let tenants = one_slot_and_a_second_to_run(&clock);
    let stuck = tenants.group("a").spawn(forever());
    let waiting = tenants.group("b").spawn(ok());
    assert_eq!(tenants.group("b").snapshot().queued, 1);

    clock.advance(SECOND).await;
    let timed_out = Error::TimedOut {
        stage: limitful::TimeoutStage::Execution,
    };
    assert_eq!(stuck.await, Err(timed_out));
    waiting.await.unwrap();
    assert!(tenants.group("c").can_start_now(&JobOptions::new()));
}

// DGC-023, LC-001: during a drain the jobs that wait for the ceiling still get
// the slot, one after the other, and then the controller closes
#[tokio::test]
async fn a_drain_passes_the_global_slot_on() {
    let tenants = one_slot_and_a_second_to_run(&ManualClock::new());
    let events = record(&tenants);
    let held = hold_in(&tenants.group("a")).await;
    let waiting = ["b", "c", "b"].map(|key| tenants.group(key).spawn(ok()));

    tenants.close(Shutdown::Drain);
    assert_eq!(tenants.run("d", ok()).await, Err(Error::Closed));
    held.finish(()).await;
    for job in waiting {
        job.await.unwrap();
    }
    tenants.closed().await;
    let started = count(&events, |event| {
        matches!(event, ControllerEvent::JobStarted { .. })
    });
    assert_eq!(started, 4);
}

fn random(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

// DGC-018, with DGC-020: on four threads, with work that succeeds, fails,
// panics, is dropped and is cancelled in rate and throughput groups, the
// observed peak never passes the ceiling, and every slot comes back
#[test]
fn the_global_ceiling_holds_and_empties_under_pressure() {
    const CEILING: usize = 3;
    within(PATIENCE, || {
        threads(4).block_on(async {
            let tenants = DynamicGroupController::builder(|key: &u64| -> GroupPolicy {
                if key % 2 == 0 {
                    GroupPolicy::rate(2).max_queued(1000).into()
                } else {
                    let strategy = ThroughputStrategy::SlidingWindow;
                    GroupPolicy::throughput(1_000_000, SECOND, strategy)
                        .max_queued(1000)
                        .into()
                }
            })
            .idle_time_to_live(TTL)
            .max_active_groups(16)
            .global_concurrency(CEILING)
            .clock(ManualClock::new())
            .build()
            .unwrap();
            let meter = Meter::default();
            let tasks = (0..32_u64).map(|task| {
                let (tenants, meter) = (tenants.clone(), meter.clone());
                tokio::spawn(async move {
                    let mut seed = task + 7;
                    for _ in 0..300 {
                        let (key, fate) = (random(&mut seed) % 16, random(&mut seed) % 8);
                        let token = CancellationToken::new();
                        let options = JobOptions::new()
                            .cancellation(token.clone())
                            .priority(i32::try_from(random(&mut seed) % 3).unwrap());
                        let work = meter.measure(async move {
                            tokio::task::yield_now().await;
                            match fate {
                                0 => panic!("this work panics on purpose"),
                                1 => Err("this work fails on purpose"),
                                2 => std::future::pending().await,
                                _ => Ok(()),
                            }
                        });
                        let run = tenants.run_with(key, options, work);
                        let mut run = Box::pin(AssertUnwindSafe(run).catch_unwind());
                        if fate == 2 || fate == 3 || fate == 4 {
                            let _ = poll!(run.as_mut());
                            tokio::task::yield_now().await;
                            if fate == 3 {
                                continue; // dropped where it is
                            }
                            token.cancel();
                        }
                        let _ = run.await;
                    }
                })
            });
            for task in join_all(tasks).await {
                task.unwrap();
            }
            assert!(meter.peak() <= CEILING, "peak {}", meter.peak());
            assert_eq!(meter.current(), 0);
            // Every slot came back: as many jobs as the ceiling allows run at once.
            let mut held = Vec::new();
            for key in [1, 3, 5] {
                held.push(hold_in(&tenants.group(key)).await);
            }
            let blocked = tenants.group(7).spawn(ok());
            for job in held {
                job.finish(()).await;
            }
            blocked.await.unwrap();
        });
    });
}

/// A listener that stops the thread which delivers the event it picks, until it
/// is told to go on.
struct Busy {
    entered: mpsc::Receiver<()>,
    go: mpsc::Sender<()>,
}

impl Busy {
    fn listen(
        tenants: &DynamicGroupController<Key>,
        busy_with: fn(&ControllerEvent) -> bool,
    ) -> Self {
        let (enter, entered) = mpsc::channel();
        let (go, wait) = mpsc::channel::<()>();
        let (enter, wait) = (Mutex::new(enter), Mutex::new(wait));
        let listener = move |event: &ControllerEvent| {
            if busy_with(event) {
                enter.lock().unwrap().send(()).unwrap();
                let _ = wait.lock().unwrap().recv_timeout(PATIENCE / 4);
            }
        };
        tenants.subscribe(listener).detach();
        Self { entered, go }
    }
}

fn start_of_slow(event: &ControllerEvent) -> bool {
    matches!(event, ControllerEvent::JobStarted { job_id, .. } if job_id.to_string() == "slow")
}

fn end_of_first(event: &ControllerEvent) -> bool {
    matches!(event, ControllerEvent::JobFinished { job_id, .. } if job_id.to_string() == "first")
}

/// A job that has been submitted and has not ended.
fn submitted(job: impl Future<Output = Result<(), Error<Infallible>>> + Send + 'static) -> Job {
    let mut job: Job = Box::pin(job);
    assert!((&mut job).now_or_never().is_none());
    job
}

// DGC-018, OB-001: a listener that is busy holds back later events, never the
// hand-on of the global slots. The thread that passes a slot on tells the start
// first; while it is busy with the end that freed the slot, the job that got it
// runs to its end elsewhere, and the slot goes on to the next one
#[test]
fn a_busy_listener_does_not_stop_the_ceiling() {
    within(PATIENCE, || {
        let tenants = tenants::<Key>(8).global_concurrency(1).build().unwrap();
        let busy = Busy::listen(&tenants, end_of_first);
        let options = JobOptions::new().id("first");
        let first = submitted(tenants.run_with("a", options, forever()));
        let slow = JobOptions::new().id("slow");
        let mut slow = submitted(tenants.run_with("b", slow, ok()));
        let _next = submitted(tenants.run("c", forever()));
        let ending = thread::spawn(move || drop(first));
        busy.entered.recv().unwrap();
        // "slow" has started: its caller runs it to its end on this thread.
        assert_eq!((&mut slow).now_or_never(), Some(Ok(())));
        assert_eq!(tenants.group("c").snapshot().in_flight, 1);
        busy.go.send(()).unwrap();
        ending.join().unwrap();
    });
}

// DGC-018, D-268: nor does it stop the other slots or newcomers while it is
// busy with the start of one job, which waits for it. The job that waits for a
// slot and a new one both start meanwhile
#[test]
fn a_busy_listener_does_not_stop_newcomers() {
    within(PATIENCE, || {
        let tenants = tenants::<Key>(8).global_concurrency(3).build().unwrap();
        let busy = Busy::listen(&tenants, start_of_slow);
        let first = submitted(tenants.run("a", forever()));
        let second = submitted(tenants.run("e", forever()));
        let third = submitted(tenants.run("f", forever()));
        let slow = JobOptions::new().id("slow");
        let mut slow = submitted(tenants.run_with("b", slow, ok()));
        let _next = submitted(tenants.run("c", forever()));
        let ending = thread::spawn(move || drop(first));
        busy.entered.recv().unwrap();
        assert_eq!(tenants.group("b").snapshot().in_flight, 1);
        assert_eq!(
            (&mut slow).now_or_never(),
            None,
            "it ran before it was told"
        );
        drop(second);
        drop(third);
        let _late = submitted(tenants.run("d", forever()));
        let started = ["c", "d"].map(|key| tenants.group(key).snapshot().in_flight);
        assert_eq!(started, [1, 1], "with two slots free");
        busy.go.send(()).unwrap();
        ending.join().unwrap();
        assert_eq!((&mut slow).now_or_never(), Some(Ok(())));
    });
}

/// Holds the only slot while `submit` queues jobs, then lets them all run and
/// returns the ids of the named ones in the order they started.
async fn turns(submit: impl AsyncFnOnce(&DynamicGroupController<Key>)) -> Vec<String> {
    let tenants = tenants::<Key>(8).global_concurrency(1).build().unwrap();
    let holder = hold_in(&tenants.group("holder")).await;
    let events = record(&tenants);
    submit(&tenants).await;
    holder.finish(()).await;
    tenants.close(Shutdown::Drain);
    tenants.closed().await;
    let named = |event: &ControllerEvent| match event {
        ControllerEvent::JobStarted { job_id, .. } => Some(job_id.to_string()),
        _ => None,
    };
    events.all().iter().filter_map(named).collect()
}

/// Queues one job under `id` in the group of `key`.
fn queue(tenants: &DynamicGroupController<Key>, key: Key, id: &str, priority: i32) {
    let options = JobOptions::new().id(id).priority(priority);
    tenants.group(key).spawn_with(options, ok()).detach();
}

// DGC-018, D-186: priority picks which job of a group takes the group's turn.
// The turn is that of the oldest job waiting there, so an urgent job does not
// send its group behind the work that others submitted in the meantime
#[tokio::test]
async fn an_urgent_job_keeps_the_turn_of_its_group() {
    let order = turns(async |tenants| {
        queue(tenants, "a", "a-old", 0);
        queue(tenants, "b", "b0", 0);
        queue(tenants, "b", "b1", 0);
        queue(tenants, "a", "a-urgent", 10);
    })
    .await;
    assert_eq!(order, ["a-urgent", "a-old", "b0", "b1"]);
}

// DGC-018, D-186: nor does it move its group ahead of an older job of another
#[tokio::test]
async fn an_urgent_job_does_not_overtake_an_older_group() {
    let order = turns(async |tenants| {
        queue(tenants, "b", "b0", 0);
        queue(tenants, "a", "a-low", 0);
        queue(tenants, "a", "a-urgent", 10);
    })
    .await;
    assert_eq!(order, ["b0", "a-urgent", "a-low"]);
}

// DGC-018: when the job that gave a group its turn leaves, the turn is that of
// the next oldest job there
#[tokio::test]
async fn a_cancelled_job_takes_its_turn_with_it() {
    let order = turns(async |tenants| {
        let token = CancellationToken::new();
        let options = JobOptions::new().id("a-old").cancellation(token.clone());
        let old = tenants.group("a").spawn_with(options, ok());
        queue(tenants, "b", "b0", 0);
        queue(tenants, "a", "a-urgent", 10);
        token.cancel();
        assert!(old.await.is_err());
    })
    .await;
    assert_eq!(order, ["b0", "a-urgent"]);
}
