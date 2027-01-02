//! DGC: creating a group at the group limit, on several threads, and from inside
//! `configure_group`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    convert::Infallible,
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::{
        Arc, Barrier, Condvar, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

use common::{LateClock, Log, Meter, PATIENCE, forever, ok, record, threads, within};
use futures::{FutureExt, future::join_all};
use limitful::{
    BoxFuture, CancelCause, CancelStage, CancellationToken, Clock, ControllerEvent,
    DynamicGroupController, Error, GroupPolicy, JobOptions, JobOutcome, ManualClock,
    ThroughputStrategy, TokioClock,
};
use tokio::time::Instant;

const TTL: Duration = Duration::from_secs(60);
const SECOND: Duration = Duration::from_secs(1);

type Key = &'static str;
type Tenants = DynamicGroupController<Key>;
type Job = Pin<Box<dyn Future<Output = Result<(), Error<Infallible>>> + Send>>;

fn one_slot() -> GroupPolicy {
    GroupPolicy::rate(1).max_queued(1).into()
}

fn count(events: &Log<ControllerEvent>, wanted: fn(&ControllerEvent) -> bool) -> usize {
    events.all().iter().filter(|event| wanted(event)).count()
}

fn evicted(events: &Log<ControllerEvent>) -> usize {
    count(events, |event| {
        matches!(event, ControllerEvent::GroupEvicted { .. })
    })
}

fn created(events: &Log<ControllerEvent>) -> usize {
    count(events, |event| {
        matches!(event, ControllerEvent::GroupCreated { .. })
    })
}

/// A controller with one group slot, taken by "acme", which has been idle for
/// the time to live: the next key that gets a group takes its place.
async fn full_but_evictable(
    configure: impl Fn(&Key) -> GroupPolicy + Send + Sync + 'static,
) -> (Tenants, Log<ControllerEvent>) {
    let clock = ManualClock::new();
    let tenants = DynamicGroupController::builder(configure)
        .idle_time_to_live(TTL)
        .max_active_groups(1)
        .clock(clock.clone())
        .build()
        .unwrap();
    let events = record(&tenants);
    tenants.run("acme", ok()).await.unwrap();
    clock.advance(TTL).await;
    (tenants, events)
}

/// Nothing was evicted, and "acme" is still the group it was.
async fn assert_acme_was_left_alone(tenants: &Tenants, events: &Log<ControllerEvent>) {
    assert_eq!((tenants.snapshot().evictions, evicted(events)), (0, 0));
    tenants.run("acme", ok()).await.unwrap();
    assert_eq!((tenants.snapshot().active_groups, created(events)), (1, 1));
}

// D-122, RS-017: a key that `configure_group` rejects evicts nobody, also when
// every group slot is taken: an idle throughput group keeps what it counted
#[tokio::test]
async fn a_rejected_key_evicts_nobody() {
    let clock = ManualClock::new();
    let hour = SECOND * 3600;
    let tenants = DynamicGroupController::builder(move |key: &Key| -> GroupPolicy {
        if *key == "acme" {
            GroupPolicy::throughput(1, hour, ThroughputStrategy::FixedWindow)
                .max_queued(0)
                .into()
        } else {
            GroupPolicy::reject()
        }
    })
    .idle_time_to_live(TTL)
    .max_active_groups(1)
    .clock(clock.clone())
    .build()
    .unwrap();
    let events = record(&tenants);
    tenants.run("acme", ok()).await.unwrap();
    clock.advance(TTL).await;

    let stranger = tenants.run("stranger", ok()).await;
    assert!(matches!(stranger, Err(Error::UnmatchedGroup { .. })));
    assert_eq!((tenants.snapshot().evictions, evicted(&events)), (0, 0));
    // The one credit of this hour is still spent.
    assert_eq!(tenants.run("acme", ok()).await, Err(Error::QueueFull));
    assert_eq!(created(&events), 1);
}

// D-122, DGC-034: a key whose policy cannot be used evicts nobody either
#[tokio::test]
async fn an_invalid_policy_evicts_nobody() {
    let (tenants, events) = full_but_evictable(|key: &Key| {
        let concurrency = usize::from(*key == "acme");
        GroupPolicy::rate(concurrency).max_queued(1).into()
    })
    .await;
    let invalid = tenants.run("zero", ok()).await;
    assert!(matches!(
        invalid,
        Err(Error::InvalidGroupConfiguration { .. })
    ));
    assert_acme_was_left_alone(&tenants, &events).await;
}

// D-122, DGC-034: a `configure_group` that panics evicts nobody, no event is
// left undelivered, and the idle group still makes room for the next key
#[tokio::test]
async fn a_panicking_configure_group_evicts_nobody() {
    let (tenants, events) = full_but_evictable(|key: &Key| {
        assert_ne!(*key, "boom", "configure_group panics on purpose");
        one_slot()
    })
    .await;
    let panicked = AssertUnwindSafe(tenants.run("boom", ok())).catch_unwind();
    assert!(panicked.await.is_err());
    assert_eq!((tenants.snapshot().evictions, evicted(&events)), (0, 0));

    tenants.run("next", ok()).await.unwrap();
    assert_eq!((tenants.snapshot().evictions, evicted(&events)), (1, 1));
    assert_eq!(tenants.snapshot().active_groups, 1);
}

// The Rust page: `spawn` submits at once, so a panic in `configure_group`
// comes out of `spawn` itself and not out of the handle. Nothing is created.
#[tokio::test]
async fn a_panicking_configure_group_panics_in_spawn_itself() {
    let tenants = DynamicGroupController::builder(|key: &Key| {
        assert_ne!(*key, "boom", "configure_group panics on purpose");
        one_slot()
    })
    .idle_time_to_live(TTL)
    .max_active_groups(2)
    .build()
    .unwrap();
    let spawned = catch_unwind(AssertUnwindSafe(|| tenants.group("boom").spawn(ok())));
    assert!(spawned.is_err(), "the panic reaches the caller of `spawn`");
    assert_eq!(tenants.snapshot().active_groups, 0);
    tenants.group("acme").spawn(ok()).await.unwrap();
}

/// A handle that `configure_group` can reach, set once the controller exists.
fn reachable() -> (Arc<OnceLock<Tenants>>, Arc<OnceLock<Tenants>>) {
    let handle = Arc::new(OnceLock::new());
    (Arc::clone(&handle), handle)
}

// D-122, DGC-012: the idle group a newcomer would replace gets work while the
// newcomer is configured. It stays, and the newcomer is refused.
#[tokio::test]
async fn a_group_that_gets_work_during_a_creation_is_not_evicted() {
    let (inner, handle) = reachable();
    let kept: Arc<Mutex<Vec<Job>>> = Arc::default();
    let keeping = Arc::clone(&kept);
    let (tenants, events) = full_but_evictable(move |key: &Key| {
        if *key == "late" {
            let tenants: &Tenants = inner.get().unwrap();
            let mut job: Job = Box::pin(tenants.run("acme", forever()));
            assert!((&mut job).now_or_never().is_none());
            keeping.lock().unwrap().push(job);
        }
        one_slot()
    })
    .await;
    assert!(handle.set(tenants.clone()).is_ok());

    let late = tenants.run("late", ok()).await;
    let full = Error::GroupCapacityReached {
        max_active_groups: 1,
    };
    assert_eq!(late, Err(full));
    let now = tenants.snapshot();
    assert_eq!((now.evictions, now.refusals, now.active_groups), (0, 1, 1));
    assert_eq!(tenants.group("acme").snapshot().in_flight, 1);
    let refused = count(&events, |event| {
        matches!(event, ControllerEvent::GroupCapacityReached { .. })
    });
    assert_eq!((evicted(&events), refused), (0, 1));
    kept.lock().unwrap().clear();
}

// DGC-017: two newcomers and one idle group: only one of them may count on its
// place, so the groups never pass the limit
#[tokio::test]
async fn one_idle_group_makes_room_for_one_newcomer() {
    let (inner, handle) = reachable();
    let second = Arc::new(Mutex::new(None));
    let noted = Arc::clone(&second);
    let (tenants, events) = full_but_evictable(move |key: &Key| {
        if *key == "first" {
            let tenants: &Tenants = inner.get().unwrap();
            *noted.lock().unwrap() = tenants.run("second", ok()).now_or_never();
        }
        one_slot()
    })
    .await;
    assert!(handle.set(tenants.clone()).is_ok());

    tenants.run("first", ok()).await.unwrap();
    let full = Error::GroupCapacityReached {
        max_active_groups: 1,
    };
    assert_eq!(second.lock().unwrap().take(), Some(Err(full)));
    let now = tenants.snapshot();
    assert_eq!(
        (now.evictions, now.active_groups, now.high_water_mark),
        (1, 1, 1)
    );
    assert_eq!((evicted(&events), created(&events)), (1, 2));
}

/// Stops `configure_group` in the middle, and says how many calls got there.
#[derive(Clone, Default)]
struct Gate(Arc<(Mutex<(usize, bool)>, Condvar)>);

impl Gate {
    /// Called inside `configure_group`: waits until the test opens the gate.
    fn pass(&self) {
        let (state, changed) = &*self.0;
        let mut state = state.lock().unwrap();
        state.0 += 1;
        changed.notify_all();
        while !state.1 {
            state = changed.wait(state).unwrap();
        }
    }

    fn wait_for_calls(&self, calls: usize) {
        let (state, changed) = &*self.0;
        let mut state = state.lock().unwrap();
        while state.0 < calls {
            state = changed.wait(state).unwrap();
        }
    }

    fn calls(&self) -> usize {
        self.0.0.lock().unwrap().0
    }

    fn open(&self) {
        self.0.0.lock().unwrap().1 = true;
        self.0.1.notify_all();
    }
}

/// Starts a thread that submits one job for `key`, and returns once the thread
/// has been given time to reach the controller.
fn submit_on_a_thread(
    tenants: &Tenants,
    key: Key,
) -> thread::JoinHandle<Option<Result<(), Error<Infallible>>>> {
    let begun = Arc::new(AtomicBool::new(false));
    let (tenants, at_work) = (tenants.clone(), Arc::clone(&begun));
    let submitting = thread::spawn(move || {
        at_work.store(true, Ordering::SeqCst);
        tenants.run(key, ok()).now_or_never()
    });
    while !begun.load(Ordering::SeqCst) {
        thread::yield_now();
    }
    for _ in 0..1_000 {
        thread::yield_now();
    }
    submitting
}

// DGC-003: a first submission that arrives while another one's
// `configure_group` runs waits for that group, and does not configure the key again
#[test]
fn a_concurrent_first_submission_waits_for_the_group() {
    within(PATIENCE, || {
        let gate = Gate::default();
        let inside = gate.clone();
        let tenants = DynamicGroupController::builder(move |_: &Key| {
            inside.pass();
            GroupPolicy::rate(2).max_queued(1)
        })
        .idle_time_to_live(TTL)
        .max_active_groups(2)
        .build()
        .unwrap();
        let first = submit_on_a_thread(&tenants, "acme");
        gate.wait_for_calls(1);
        let second = submit_on_a_thread(&tenants, "acme");
        assert!(!second.is_finished(), "it waits for the group");
        gate.open();
        assert_eq!(first.join().unwrap(), Some(Ok(())));
        assert_eq!(second.join().unwrap(), Some(Ok(())));
        assert_eq!((gate.calls(), tenants.snapshot().active_groups), (1, 1));
    });
}

// DGC-003, DGC-034: a submission that waits for a group whose
// `configure_group` panics is woken, and then creates the group itself
#[test]
fn a_waiting_submission_wakes_when_configure_group_panics() {
    within(PATIENCE, || {
        let gate = Gate::default();
        let (inside, calls) = (gate.clone(), AtomicUsize::new(0));
        let tenants = DynamicGroupController::builder(move |_: &Key| {
            let first = calls.fetch_add(1, Ordering::SeqCst) == 0;
            inside.pass();
            assert!(!first, "configure_group panics on purpose");
            one_slot()
        })
        .idle_time_to_live(TTL)
        .max_active_groups(1)
        .build()
        .unwrap();
        let unlucky = tenants.clone();
        let first = thread::spawn(move || {
            catch_unwind(AssertUnwindSafe(|| {
                unlucky.run("acme", ok()).now_or_never()
            }))
        });
        gate.wait_for_calls(1);
        let second = submit_on_a_thread(&tenants, "acme");
        gate.open();
        assert!(
            first.join().unwrap().is_err(),
            "the panic reaches its caller"
        );
        assert_eq!(second.join().unwrap(), Some(Ok(())));
        assert_eq!((gate.calls(), tenants.snapshot().active_groups), (2, 1));
    });
}

// D-244, DGC-034: callers that joined a shared call hear of a panic in
// `configure_group` as of one in the work, not of a cancellation nobody asked for
#[test]
fn callers_of_a_shared_call_get_a_panic_in_configure_group() {
    within(PATIENCE, || {
        let gate = Gate::default();
        let inside = gate.clone();
        let tenants = DynamicGroupController::builder(move |key: &Key| {
            inside.pass();
            assert_ne!(*key, "boom", "configure_group panics on purpose");
            one_slot()
        })
        .idle_time_to_live(TTL)
        .max_active_groups(2)
        .build()
        .unwrap();
        let load = tenants
            .group("boom")
            .wrap(|n: u32| async move { Ok::<_, Infallible>(n) })
            .share_job_by(ToString::to_string);
        let runtime = threads(1);
        let (first, handle) = (load.clone(), runtime.handle().clone());
        let first = thread::spawn(move || {
            let _inside = handle.enter();
            catch_unwind(AssertUnwindSafe(|| first.call(1).now_or_never())).is_err()
        });
        gate.wait_for_calls(1);
        let _inside = runtime.enter();
        let mut joiner = Box::pin(load.call(1));
        assert!((&mut joiner).now_or_never().is_none());
        gate.open();
        assert!(first.join().unwrap(), "the panic reaches its caller");
        let joined = catch_unwind(AssertUnwindSafe(|| (&mut joiner).now_or_never()));
        let panic = joined.expect_err("the caller that joined gets the panic too");
        let text = panic.downcast_ref::<String>().unwrap();
        assert!(text.contains("configure_group panics on purpose"), "{text}");
    });
}

// The shared spec on the hot path: while one key's `configure_group` runs, work
// and queries for other keys, with a group or without, do not wait for it
#[test]
fn other_keys_do_not_wait_for_a_group_that_is_being_configured() {
    within(PATIENCE, || {
        let gate = Gate::default();
        let inside = gate.clone();
        let tenants = DynamicGroupController::builder(move |key: &Key| {
            if *key == "slow" {
                inside.pass();
            }
            one_slot()
        })
        .idle_time_to_live(TTL)
        .max_active_groups(8)
        .build()
        .unwrap();
        assert_eq!(tenants.run("acme", ok()).now_or_never(), Some(Ok(())));
        let slow = submit_on_a_thread(&tenants, "slow");
        gate.wait_for_calls(1);

        assert_eq!(tenants.run("acme", ok()).now_or_never(), Some(Ok(())));
        assert_eq!(tenants.run("new", ok()).now_or_never(), Some(Ok(())));
        assert!(tenants.group("absent").can_start_now(&JobOptions::new()));
        assert_eq!(tenants.group("acme").snapshot().concurrency, Some(1));
        assert_eq!(tenants.snapshot().active_groups, 2);
        assert!(!slow.is_finished());

        gate.open();
        assert_eq!(slow.join().unwrap(), Some(Ok(())));
        assert_eq!(tenants.snapshot().active_groups, 3);
    });
}

// The Rust page: two `configure_group` calls that each submit work for the
// other's key do not wait for each other. Both submissions are refused, and
// both groups are created.
#[test]
fn two_keys_configuring_each_other_do_not_deadlock() {
    let inner = within(PATIENCE, || {
        let (reach, together) = (Arc::new(OnceLock::new()), Barrier::new(2));
        let (inside, both_asked) = (Arc::clone(&reach), Barrier::new(2));
        let first = [AtomicBool::new(true), AtomicBool::new(true)];
        let inner = Arc::new(Mutex::new(Vec::new()));
        let noted = Arc::clone(&inner);
        let tenants = DynamicGroupController::builder(move |key: &usize| {
            if first[*key].swap(false, Ordering::SeqCst) {
                together.wait();
                let tenants: &DynamicGroupController<usize> = inside.get().unwrap();
                let other = tenants.run(1 - *key, ok()).now_or_never();
                noted.lock().unwrap().push(other);
                // Neither group exists before both have asked for the other's.
                both_asked.wait();
            }
            one_slot()
        })
        .idle_time_to_live(TTL)
        .max_active_groups(2)
        .build()
        .unwrap();
        assert!(reach.set(tenants.clone()).is_ok());
        let outer = [0, 1].map(|key| {
            let tenants = tenants.clone();
            thread::spawn(move || tenants.run(key, ok()).now_or_never())
        });
        for submitting in outer {
            assert_eq!(submitting.join().unwrap(), Some(Ok(())));
        }
        assert_eq!(tenants.snapshot().active_groups, 2);
        inner.lock().unwrap().clone()
    });
    let refused = |outcome: &Option<Result<(), Error<Infallible>>>| {
        matches!(outcome, Some(Err(Error::InvalidGroupConfiguration { .. })))
    };
    assert!(inner.len() == 2 && inner.iter().all(refused), "{inner:?}");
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

// DGC-012, DGC-016: a job that reaches its group at the moment the group is
// evicted is not lost in the old child: it goes to the key's next child. The
// hook stands for another thread that takes the group's place just then.
#[test]
fn a_job_that_finds_its_group_evicted_goes_to_the_next_one() {
    let (owners, acmes) = (LateClock::new(), Hooked::default());
    let (for_acme, moved) = (acmes.clone(), owners.clone());
    let tenants = DynamicGroupController::builder(move |key: &Key| -> GroupPolicy {
        let policy = GroupPolicy::rate(1).max_queued(1);
        if *key == "acme" {
            policy.clock(for_acme.clone()).into()
        } else {
            policy.into()
        }
    })
    .idle_time_to_live(TTL)
    .max_active_groups(1)
    .clock(owners)
    .build()
    .unwrap();
    let events = record(&tenants);
    assert_eq!(tenants.run("acme", ok()).now_or_never(), Some(Ok(())));

    let rival = tenants.clone();
    *acmes.0.lock().unwrap() = Some(Box::new(move || {
        moved.jump(TTL);
        assert_eq!(rival.run("rival", ok()).now_or_never(), Some(Ok(())));
        moved.jump(TTL);
    }));
    assert_eq!(tenants.run("acme", ok()).now_or_never(), Some(Ok(())));
    let groups: Vec<_> = events
        .all()
        .into_iter()
        .filter_map(|event| match event {
            ControllerEvent::GroupCreated { group, .. } => Some(format!("+{group}")),
            ControllerEvent::GroupEvicted { group, .. } => Some(format!("-{group}")),
            _ => None,
        })
        .collect();
    assert_eq!(groups, ["+acme", "-acme", "+rival", "-rival", "+acme"]);
    assert_eq!(events.outcomes().len(), 3, "each job ran once");
}

/// A clock that moves on by a nanosecond whenever it is read, so that a time to
/// live of a nanosecond has always passed.
#[derive(Clone)]
struct Ticking {
    start: Instant,
    ticks: Arc<AtomicU64>,
}

impl Clock for Ticking {
    fn now(&self) -> Instant {
        self.start + Duration::from_nanos(self.ticks.fetch_add(1, Ordering::SeqCst))
    }

    fn sleep_until(&self, _: Instant) -> BoxFuture<'static, ()> {
        Box::pin(std::future::pending())
    }
}

fn random(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

// DGC-012, DGC-017, D-122: on four threads, with eight keys racing for three
// group slots and every idle group evictable at once, the groups never pass the
// limit and no key ever has two children at work
#[test]
fn eviction_racing_submission_keeps_every_limit() {
    const KEYS: u64 = 8;
    let evictions = within(PATIENCE, || {
        threads(4).block_on(async {
            let clock = Ticking {
                start: Instant::now(),
                ticks: Arc::default(),
            };
            let tenants =
                DynamicGroupController::builder(|_: &usize| GroupPolicy::rate(1).max_queued(50))
                    .idle_time_to_live(Duration::from_nanos(1))
                    .max_active_groups(3)
                    .clock(clock)
                    .build()
                    .unwrap();
            let meters: Arc<Vec<Meter>> = Arc::new((0..KEYS).map(|_| Meter::default()).collect());
            let tasks = (0..16_u64).map(|task| {
                let (tenants, meters) = (tenants.clone(), Arc::clone(&meters));
                tokio::spawn(async move {
                    let mut seed = task + 1;
                    for _ in 0..1_500 {
                        let key = usize::try_from(random(&mut seed) % KEYS).unwrap();
                        let work = meters[key].measure(async {
                            tokio::task::yield_now().await;
                            ok().await
                        });
                        match tenants.run(key, work).await {
                            Ok(()) => {}
                            Err(Error::GroupCapacityReached { .. }) => {
                                tokio::task::yield_now().await;
                            }
                            Err(other) => panic!("{other:?}"),
                        }
                    }
                })
            });
            for task in join_all(tasks).await {
                task.unwrap();
            }
            assert!(tenants.snapshot().high_water_mark <= 3);
            assert!(meters.iter().all(|meter| meter.peak() <= 1));
            tenants.snapshot().evictions
        })
    });
    assert!(evictions > 100, "only {evictions} evictions raced");
}

// D-122, DGC-017, DGC-034: on four threads, keys that get a group, keys that
// are refused and keys whose `configure_group` panics race for three places,
// with every idle group evictable at once. A key that gets no group never
// costs a place: the groups never pass the limit, no key has two children at
// work, and afterwards the three places are still exactly three.
#[test]
fn refused_keys_racing_for_a_place_keep_every_limit() {
    const KEYS: u64 = 12;
    within(PATIENCE, || {
        threads(4).block_on(async {
            let clock = Ticking {
                start: Instant::now(),
                ticks: Arc::default(),
            };
            let tenants = DynamicGroupController::builder(|key: &usize| match key % 3 {
                0 => GroupPolicy::reject(),
                1 => panic!("configure_group panics on purpose"),
                _ => GroupPolicy::rate(1).max_queued(50).into(),
            })
            .idle_time_to_live(Duration::from_nanos(1))
            .max_active_groups(3)
            .clock(clock)
            .build()
            .unwrap();
            let meters: Arc<Vec<Meter>> = Arc::new((0..KEYS).map(|_| Meter::default()).collect());
            let tasks = (0..16_u64).map(|task| {
                let (tenants, meters) = (tenants.clone(), Arc::clone(&meters));
                tokio::spawn(async move {
                    let mut seed = task + 1;
                    for _ in 0..400 {
                        let key = usize::try_from(random(&mut seed) % KEYS).unwrap();
                        let work = meters[key].measure(async {
                            tokio::task::yield_now().await;
                            ok().await
                        });
                        let run = AssertUnwindSafe(tenants.run(key, work)).catch_unwind();
                        match (key % 3, run.await) {
                            (2, Ok(Ok(())))
                            | (1, Err(_))
                            | (0, Ok(Err(Error::UnmatchedGroup { .. }))) => {}
                            (_, Ok(Err(Error::GroupCapacityReached { .. }))) => {
                                tokio::task::yield_now().await;
                            }
                            (_, other) => panic!("key {key}: {other:?}"),
                        }
                    }
                })
            });
            for task in join_all(tasks).await {
                task.unwrap();
            }
            assert!(meters.iter().all(|meter| meter.peak() <= 1));

            // Nothing is still counted on: three new keys take the three places,
            // and while they are in use a fourth is refused.
            let mut held = Vec::new();
            for key in [101, 104, 107] {
                held.push(common::hold_in(&tenants.group(key)).await);
            }
            let full = Error::GroupCapacityReached {
                max_active_groups: 3,
            };
            assert_eq!(tenants.run(110, ok()).await, Err(full));
            let now = tenants.snapshot();
            assert_eq!((now.active_groups, now.high_water_mark), (3, 3));
            for job in held {
                job.finish(()).await;
            }
        });
    });
}

// QA-011, with D-121: a job whose token has already fired takes no group slot.
// It ends as cancelled before admission, as it does in a group that exists.
#[tokio::test]
async fn a_job_cancelled_before_submission_creates_no_group() {
    let tenants = DynamicGroupController::builder(|_: &Key| one_slot())
        .idle_time_to_live(TTL)
        .max_active_groups(1)
        .build()
        .unwrap();
    let events = record(&tenants);
    let token = CancellationToken::new();
    token.cancel();
    let options = || JobOptions::new().cancellation(token.clone()).id("gone");
    let before = Err(Error::Cancelled {
        stage: CancelStage::PreAdmission,
    });

    assert_eq!(tenants.run_with("absent", options(), ok()).await, before);
    assert_eq!((tenants.snapshot().active_groups, created(&events)), (0, 0));
    tenants.run("acme", ok()).await.unwrap();
    assert_eq!(tenants.run_with("acme", options(), ok()).await, before);

    let cancelled = JobOutcome::Cancelled {
        stage: CancelStage::PreAdmission,
        cause: CancelCause::Caller,
    };
    let gone: Vec<_> = events
        .all()
        .into_iter()
        .filter_map(|event| match event {
            ControllerEvent::JobFinished {
                group,
                job_id,
                outcome,
                ..
            } if job_id.to_string() == "gone" => Some((group.unwrap().to_string(), outcome)),
            _ => None,
        })
        .collect();
    let expected = [
        ("absent".to_owned(), cancelled),
        ("acme".to_owned(), cancelled),
    ];
    assert_eq!(gone, expected);
}
