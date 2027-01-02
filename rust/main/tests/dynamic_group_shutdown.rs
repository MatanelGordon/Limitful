//! DGC: closing a dynamic controller. The end of a grace period across groups
//! that share a ceiling, a panic in the caller's code while the groups are
//! told, and which event is the last one.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    convert::Infallible,
    fmt,
    future::Future,
    hash::{Hash, Hasher},
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::Context,
    thread,
    time::Duration,
};

use common::{
    LateClock, Log, Meter, PATIENCE, forever, ok, record, runtime, settle, threads, within,
};
use futures::FutureExt;
use limitful::{
    BoxFuture, CancelStage, Clock, ControllerEvent, ControllerState, DynamicGroupController, Error,
    GroupPolicy, ManualClock, Shutdown, ThroughputStrategy, TokioClock,
};
use tokio::time::Instant;

const TTL: Duration = Duration::from_secs(60);
const SECOND: Duration = Duration::from_secs(1);

type Key = &'static str;
type Job = Pin<Box<dyn Future<Output = Result<(), Error<Infallible>>> + Send>>;

/// A job that has been submitted and has not ended.
fn waiting(job: impl Future<Output = Result<(), Error<Infallible>>> + Send + 'static) -> Job {
    let mut job: Job = Box::pin(job);
    assert!((&mut job).now_or_never().is_none());
    job
}

fn count(events: &Log<ControllerEvent>, wanted: impl Fn(&ControllerEvent) -> bool) -> usize {
    events.all().iter().filter(|event| wanted(event)).count()
}

/// One slot and ten queue places for every key, and a second for running work
/// to end in once shutdown began.
fn a_second_of_grace<K>(_: &K) -> GroupPolicy {
    GroupPolicy::rate(1)
        .max_queued(10)
        .graceful_shutdown_period(SECOND)
        .into()
}

// DGC-023, D-248, with DGC-018: once the grace period of a drain is over,
// nothing queued starts, in whichever group. The timers are late here, so only
// the time of the next change counts: the global slot that the running job
// gives back starts nothing in the other group, whose period is over as well
#[test]
fn a_freed_slot_starts_nothing_in_a_group_whose_period_is_over() {
    within(PATIENCE, || {
        let runtime = runtime(false);
        let _inside = runtime.enter();
        let clock = LateClock::new();
        let tenants = DynamicGroupController::builder(a_second_of_grace::<Key>)
            .idle_time_to_live(TTL)
            .max_active_groups(4)
            .global_concurrency(1)
            .clock(clock.clone())
            .build()
            .unwrap();
        let events = record(&tenants);
        let running = waiting(tenants.run("a", forever()));
        let queued = waiting(tenants.run("b", forever()));

        tenants.close(Shutdown::Drain);
        clock.jump(SECOND);
        drop(running);
        assert_eq!(tenants.group("b").snapshot().in_flight, 0);
        let stage = CancelStage::Queued;
        assert_eq!(queued.now_or_never(), Some(Err(Error::Cancelled { stage })));
        let started = count(&events, |event| {
            matches!(event, ControllerEvent::JobStarted { .. })
        });
        assert_eq!(started, 1, "only the job that ran before the shutdown");
        assert!(tenants.closed().now_or_never().is_some());
    });
}

// DGC-023, D-248, with DGC-018: on four threads, a drain of two hundred groups
// behind four global slots. When the grace period ends, the groups' timers are
// woken one after the other, and the slots that the stopped work gives back
// start nothing in the groups whose timer has not run yet. Every job ends,
// the ceiling holds, and the controller closes
#[test]
fn a_drain_with_a_grace_period_and_a_ceiling_starts_nothing_late_on_four_threads() {
    const GROUPS: u32 = 200;
    const CEILING: usize = 4;
    let late = within(PATIENCE, || {
        threads(4).block_on(async {
            let mut late = Vec::new();
            for round in 0..5 {
                let clock = ManualClock::new();
                let tenants = DynamicGroupController::builder(a_second_of_grace::<u32>)
                    .idle_time_to_live(TTL)
                    .max_active_groups(GROUPS as usize)
                    .global_concurrency(CEILING)
                    .clock(clock.clone())
                    .build()
                    .unwrap();
                let events = record(&tenants);
                let meter = Meter::default();
                let jobs: Vec<_> = (0..GROUPS)
                    .map(|key| {
                        let meter = meter.clone();
                        let work = async move { meter.measure(forever()).await };
                        tenants.group(key).spawn(work)
                    })
                    .collect();
                let accepted = |event: &ControllerEvent| {
                    let started = matches!(event, ControllerEvent::JobStarted { .. });
                    started || matches!(event, ControllerEvent::JobQueued { .. })
                };
                while count(&events, accepted) < GROUPS as usize {
                    tokio::task::yield_now().await;
                }

                tenants.close(Shutdown::Drain);
                let end = clock.now() + SECOND;
                clock.advance(SECOND).await;
                for job in jobs {
                    assert!(matches!(job.await, Err(Error::Cancelled { .. })));
                }
                tenants.closed().await;
                let started_late = count(&events, |event| {
                    matches!(event, ControllerEvent::JobStarted { occurred_at, .. } if *occurred_at >= end)
                });
                if started_late > 0 {
                    late.push((round, started_late));
                }
                assert!(meter.peak() <= CEILING, "peak {}", meter.peak());
                assert_eq!(meter.current(), 0);
            }
            late
        })
    });
    assert!(late.is_empty(), "(round, jobs started late): {late:?}");
}

/// Panics at the next reading after it was armed, once.
#[derive(Clone, Default)]
struct Faulty(Arc<AtomicBool>);

impl Clock for Faulty {
    fn now(&self) -> Instant {
        let armed = self.0.swap(false, Ordering::SeqCst);
        assert!(!armed, "the clock fails on purpose");
        TokioClock.now()
    }

    fn sleep_until(&self, until: Instant) -> BoxFuture<'static, ()> {
        TokioClock.sleep_until(until)
    }
}

/// Sixty-four groups with one waiting job each. Group 0 reads `clock`.
fn one_faulty_group(clock: &Faulty) -> (DynamicGroupController<u32>, Vec<Job>) {
    let for_zero = clock.clone();
    let tenants = DynamicGroupController::builder(move |key: &u32| -> GroupPolicy {
        let policy = GroupPolicy::rate(1).max_queued(1);
        if *key == 0 {
            policy.clock(for_zero.clone()).into()
        } else {
            policy.into()
        }
    })
    .idle_time_to_live(TTL)
    .max_active_groups(64)
    .build()
    .unwrap();
    let jobs = (0..64)
        .map(|key| waiting(tenants.run(key, forever())))
        .collect();
    (tenants, jobs)
}

// DGC-023: a panic in the caller's code while the groups are told to close (one
// group's clock here) reaches the caller of `close`, and every other group has
// been told all the same. A second `close` tells the group that the panic
// kept from hearing it, and the controller closes
#[test]
fn a_panic_while_closing_leaves_no_group_untold() {
    within(PATIENCE, || {
        let clock = Faulty::default();
        let (tenants, mut jobs) = one_faulty_group(&clock);
        clock.0.store(true, Ordering::SeqCst);
        let unwound = catch_unwind(AssertUnwindSafe(|| tenants.close(Shutdown::CancelPending)));
        assert!(unwound.is_err(), "the panic reaches the caller");
        jobs.retain_mut(|job| job.now_or_never().is_none());
        assert_eq!(jobs.len(), 1, "every group but the one whose clock failed");
        assert!(tenants.closed().now_or_never().is_none());

        tenants.close(Shutdown::CancelPending);
        jobs.retain_mut(|job| job.now_or_never().is_none());
        assert_eq!(
            jobs.len(),
            0,
            "the last group hears it from the second call"
        );
        assert!(tenants.closed().now_or_never().is_some());
        assert_eq!(tenants.snapshot().state, ControllerState::Closed);
    });
}

// DGC-023: the same for a drain: the second `close` tells the group that was
// left out to drain, and does not cancel anything
#[test]
fn a_panic_while_draining_leaves_no_group_untold() {
    within(PATIENCE, || {
        let clock = Faulty::default();
        let (tenants, mut jobs) = one_faulty_group(&clock);
        clock.0.store(true, Ordering::SeqCst);
        let unwound = catch_unwind(AssertUnwindSafe(|| tenants.close(Shutdown::Drain)));
        assert!(unwound.is_err(), "the panic reaches the caller");

        tenants.close(Shutdown::Drain);
        jobs.retain_mut(|job| job.now_or_never().is_none());
        assert_eq!(jobs.len(), 64, "a drain lets running work go on");
        drop(jobs);
        assert!(
            tenants.closed().now_or_never().is_some(),
            "every group drained"
        );
    });
}

/// A key that runs a hook the first time it is printed. The hook stands for
/// another thread.
#[derive(Clone)]
struct Printed(u32, Arc<Mutex<Option<Hook>>>);

type Hook = Box<dyn FnOnce() + Send>;

impl PartialEq for Printed {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

impl Eq for Printed {}

impl Hash for Printed {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.hash(state);
    }
}

impl fmt::Display for Printed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let hook = self.1.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
        write!(f, "{}", self.0)
    }
}

// DGC-021, OB-001: `GroupCapacityReached` never follows `Closed`. A refusal for
// want of a group slot is counted and announced in one step, and the key is
// printed before that step, not inside it: a shutdown that another thread
// completes while the key is printed is what the submission then finds
#[test]
fn a_capacity_refusal_is_never_announced_after_the_end() {
    within(PATIENCE, || {
        let tenants =
            DynamicGroupController::builder(|_: &Printed| GroupPolicy::rate(1).max_queued(1))
                .idle_time_to_live(TTL)
                .max_active_groups(1)
                .build()
                .unwrap();
        let events = record(&tenants);
        let first = tenants.run(Printed(1, Arc::default()), ok());
        assert_eq!(first.now_or_never(), Some(Ok(())));
        let (closer, counted) = (tenants.clone(), Log::default());
        let noted = counted.clone();
        let hook: Hook = Box::new(move || {
            noted.push(closer.snapshot().refusals);
            let closing = thread::spawn(move || closer.close(Shutdown::CancelPending));
            closing.join().unwrap();
        });
        let late = Printed(2, Arc::new(Mutex::new(Some(hook))));
        let refused = tenants.run(late, ok()).now_or_never();
        assert_eq!(refused, Some(Err(Error::Closed)));
        assert_eq!(
            counted.all(),
            [0],
            "nothing is decided when the key is printed"
        );

        let closed = |event: &ControllerEvent| {
            let end = ControllerState::Closed;
            matches!(event, ControllerEvent::ControllerStateChanged { to, .. } if *to == end)
        };
        let all = events.all();
        let end = all.iter().position(closed).expect("the end is announced");
        let after = &all[end + 1..];
        let only_the_refused_job = matches!(after, [ControllerEvent::JobRejected { .. }]);
        assert!(only_the_refused_job, "after `Closed`: {after:?}");
        assert_eq!(tenants.snapshot().refusals, 0, "no group slot was refused");
    });
}

/// One start an hour and ten queue places for every key, and a second for
/// running work to end in once shutdown began.
fn an_hourly_job<K>(_: &K) -> GroupPolicy {
    GroupPolicy::throughput(1, SECOND * 3600, ThroughputStrategy::FixedWindow)
        .max_queued(10)
        .graceful_shutdown_period(SECOND)
        .into()
}

/// A drain from one runtime while a group's queued job sits on another that
/// nobody drives: `closed` must end at the end of the grace period.
fn a_drain_with_a_job_on_an_idle_runtime(wait_first: bool) {
    let tenants = DynamicGroupController::builder(an_hourly_job::<Key>)
        .idle_time_to_live(TTL)
        .max_active_groups(4)
        .build()
        .unwrap();
    let (idle, main) = (runtime(false), runtime(true));
    // The first job uses the hour up; the second waits, and is never polled.
    let queued = idle.block_on(async {
        tenants.run("a", ok()).await.unwrap();
        let job = tenants.group("a").spawn(ok());
        settle().await;
        Some(job)
    });
    main.block_on(async {
        let mut closed = std::pin::pin!(tenants.closed());
        if wait_first {
            assert!(futures::poll!(closed.as_mut()).is_pending());
        }
        tenants.close(Shutdown::Drain);
        let ended = tokio::time::timeout(TTL, closed).await;
        assert!(ended.is_ok(), "never closed");
    });
    drop((queued, idle));
}

// DGC-018, D-248 across runtimes: `closed` times the grace period of the groups
#[test]
fn a_grace_period_ends_for_groups_whose_jobs_sit_on_an_idle_runtime() {
    within(PATIENCE, || a_drain_with_a_job_on_an_idle_runtime(false));
}

// DGC-018: also for a caller that asked for `closed` before the shutdown began
#[test]
fn a_grace_period_ends_for_a_caller_that_waited_for_the_groups() {
    within(PATIENCE, || a_drain_with_a_job_on_an_idle_runtime(true));
}

// D-268, LC-005: an event committed on a thread is delivered there also when
// the caller's code panics on the way, so `closed` does not wait for it for ever
#[test]
fn a_panicking_key_leaves_no_event_undelivered() {
    static ARMED: AtomicBool = AtomicBool::new(false);
    struct Key;
    impl Clone for Key {
        fn clone(&self) -> Self {
            assert!(!ARMED.load(Ordering::SeqCst), "the key's `Clone`");
            Key
        }
    }
    impl PartialEq for Key {
        fn eq(&self, _: &Self) -> bool {
            true
        }
    }
    impl Eq for Key {}
    impl Hash for Key {
        fn hash<H: Hasher>(&self, _: &mut H) {}
    }
    impl fmt::Display for Key {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("k")
        }
    }
    let tenants = DynamicGroupController::builder(a_second_of_grace::<Key>)
        .idle_time_to_live(TTL)
        .max_active_groups(4)
        .build()
        .unwrap();
    let _events = record(&tenants);
    let other = tenants.clone();
    // The thread ends with the panic, so nothing else would deliver for it.
    let died = thread::spawn(move || {
        let group = other.group(Key);
        ARMED.store(true, Ordering::SeqCst);
        futures::executor::block_on(group.run(ok()))
    })
    .join();
    assert!(died.is_err(), "the key did not panic");
    ARMED.store(false, Ordering::SeqCst);
    tenants.close(Shutdown::Drain);
    assert!(tenants.closed().now_or_never().is_some());
}

/// Notes that it was woken.
#[derive(Default)]
struct Woken(AtomicBool);

impl Woken {
    fn yet(&self) -> bool {
        self.0.load(Ordering::SeqCst)
    }

    /// Polls `job` once, to be told when it has something to do.
    fn watch(self: &Arc<Self>, job: &mut Job) {
        let waker = futures::task::waker(Arc::clone(self));
        let polled = job.as_mut().poll(&mut Context::from_waker(&waker));
        assert!(polled.is_pending());
    }
}

impl futures::task::ArcWake for Woken {
    fn wake_by_ref(this: &Arc<Self>) {
        this.0.store(true, Ordering::SeqCst);
    }
}

// DGC-018, D-268: a slot that a group's last job gives back is passed on before
// any listener is called, also in a drain, where that group then closes and
// its end is announced
#[test]
fn a_freed_slot_is_passed_on_before_the_listeners_of_a_closing_group() {
    for drain in [false, true] {
        let tenants = DynamicGroupController::builder(|_: &Key| GroupPolicy::rate(1).max_queued(1))
            .idle_time_to_live(TTL)
            .max_active_groups(4)
            .global_concurrency(1)
            .build()
            .unwrap();
        let woken = Arc::new(Woken::default());
        let (flag, seen) = (Arc::clone(&woken), Log::default());
        let noted = seen.clone();
        tenants
            .subscribe(move |event| {
                if matches!(event, ControllerEvent::JobFinished { .. }) {
                    noted.push(flag.yet());
                }
            })
            .detach();
        let (open, gate) = tokio::sync::oneshot::channel::<()>();
        let mut first = waiting(tenants.run("a", async move {
            let _ = gate.await;
            Ok(())
        }));
        let mut second = waiting(tenants.run("b", forever()));
        woken.watch(&mut second);
        if drain {
            tenants.close(Shutdown::Drain);
        }
        open.send(()).unwrap();
        assert_eq!((&mut first).now_or_never(), Some(Ok(())));
        assert_eq!(seen.all(), [true], "drain = {drain}");
    }
}

// DGC-023, D-268: every group is told to close before any listener is called,
// so a listener that waits for one of them does not stop the others from
// hearing of the shutdown
#[test]
fn every_group_is_told_to_close_before_a_listener_runs() {
    let tenants = DynamicGroupController::builder(|_: &Key| GroupPolicy::rate(1).max_queued(1))
        .idle_time_to_live(TTL)
        .max_active_groups(4)
        .build()
        .unwrap();
    let _running = ["a", "b"].map(|key| waiting(tenants.run(key, forever())));
    let cancelled = [Arc::new(Woken::default()), Arc::new(Woken::default())];
    let mut queued = [
        waiting(tenants.run("a", forever())),
        waiting(tenants.run("b", forever())),
    ];
    for (woken, job) in cancelled.iter().zip(&mut queued) {
        woken.watch(job);
    }
    let (flags, seen) = (cancelled.clone(), Log::default());
    let noted = seen.clone();
    tenants
        .subscribe(move |event| {
            if matches!(event, ControllerEvent::JobFinished { .. }) {
                noted.push(flags.iter().all(|woken| woken.yet()));
            }
        })
        .detach();
    tenants.close(Shutdown::CancelPending);
    assert_eq!(seen.all(), [true, true]);
}

// DGC-023: `close` wakes the callers of `closed` with no lock held, so a waker
// may read the controller
#[test]
fn close_wakes_the_callers_of_closed_with_no_lock_held() {
    struct Reads(DynamicGroupController<Key>);
    impl futures::task::ArcWake for Reads {
        fn wake_by_ref(this: &Arc<Self>) {
            let _ = this.0.snapshot();
        }
    }
    within(PATIENCE, || {
        let tenants = DynamicGroupController::builder(a_second_of_grace::<Key>)
            .idle_time_to_live(TTL)
            .max_active_groups(4)
            .build()
            .unwrap();
        let waker = futures::task::waker(Arc::new(Reads(tenants.clone())));
        let mut closed = std::pin::pin!(tenants.closed());
        let mut cx = Context::from_waker(&waker);
        assert!(closed.as_mut().poll(&mut cx).is_pending());
        tenants.close(Shutdown::Drain);
        assert!(closed.as_mut().poll(&mut cx).is_ready());
    });
}

/// A clock that can be told to panic when it is read.
#[derive(Clone)]
struct Breaks(ManualClock, Arc<AtomicBool>);

impl Clock for Breaks {
    fn now(&self) -> Instant {
        assert!(
            !self.1.load(Ordering::SeqCst),
            "the clock panics on purpose"
        );
        self.0.now()
    }

    fn sleep_until(&self, until: Instant) -> BoxFuture<'static, ()> {
        self.0.sleep_until(until)
    }
}

// DGC-034: a group that is offered a freed global slot and panics in its own
// clock does not keep the shutdown from ending: the group that freed the slot
// still says that it is closed
#[test]
fn closed_resolves_although_a_group_offered_the_slot_panicked() {
    let broken = Arc::new(AtomicBool::new(false));
    let clock = Breaks(ManualClock::new(), Arc::clone(&broken));
    let tenants = DynamicGroupController::builder(move |key: &Key| {
        let group = GroupPolicy::rate(1).max_queued(10);
        match *key {
            "broken" => group.clock(clock.clone()),
            _ => group,
        }
    })
    .idle_time_to_live(TTL)
    .max_active_groups(8)
    .global_concurrency(1)
    .clock(ManualClock::new())
    .build()
    .unwrap();
    let (open, gate) = tokio::sync::oneshot::channel::<()>();
    let mut running = waiting(tenants.run("a", async move {
        let _ = gate.await;
        Ok(())
    }));
    let queued = waiting(tenants.run("broken", ok()));
    tenants.close(Shutdown::Drain);
    broken.store(true, Ordering::SeqCst);
    open.send(()).unwrap();
    let ended = catch_unwind(AssertUnwindSafe(|| (&mut running).now_or_never()));
    broken.store(false, Ordering::SeqCst);
    assert!(ended.is_err(), "the panic reaches the caller");
    drop((running, queued));
    assert_eq!(tenants.closed().now_or_never(), Some(()));
}
