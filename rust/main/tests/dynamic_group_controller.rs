//! DGC: one child controller per key, created on first use and evicted when idle.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    convert::Infallible,
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use common::{Log, MS, Meter, hold_in, must_not_run, ok, record};
use futures::{future::join_all, poll};
use limitful::{
    BoxFuture, Clock, ControllerEvent, DynamicBuilder, DynamicGroupController, Error, GroupPolicy,
    ManualClock, RateGroup, RejectReason, Set, ThroughputStrategy,
};
use tokio::{sync::Barrier, time::Instant};

const TTL: Duration = Duration::from_secs(60);
const SECOND: Duration = Duration::from_secs(1);

type Key = &'static str;

/// One slot and ten queue places for every key.
fn tenants(max_active_groups: usize) -> DynamicBuilder<Key, Set, Set> {
    counting(&Arc::default(), max_active_groups)
}

/// [`tenants`], counting the calls of `configure_group`.
fn counting(calls: &Arc<AtomicUsize>, max_active_groups: usize) -> DynamicBuilder<Key, Set, Set> {
    let calls = Arc::clone(calls);
    DynamicGroupController::builder(move |_: &Key| -> RateGroup<Set> {
        calls.fetch_add(1, Ordering::SeqCst);
        GroupPolicy::rate(1).max_queued(10)
    })
    .idle_time_to_live(TTL)
    .max_active_groups(max_active_groups)
}

fn at_capacity<T, E>(max_active_groups: usize) -> Result<T, Error<E>> {
    Err(Error::GroupCapacityReached { max_active_groups })
}

/// The group events, in order and in words.
fn lifecycle(events: &Log<ControllerEvent>) -> Vec<String> {
    let described = |event| match event {
        ControllerEvent::GroupCreated { group, .. } => Some(format!("created {group}")),
        ControllerEvent::GroupEvicted {
            group, idle_for, ..
        } => Some(format!("evicted {group} after {}s", idle_for.as_secs())),
        ControllerEvent::GroupCapacityReached {
            group,
            active_groups,
            ..
        } => Some(format!("refused {group} at {active_groups}")),
        _ => None,
    };
    events.all().into_iter().filter_map(described).collect()
}

// DGC-001: a first submission for a new key creates one child and runs the work
#[tokio::test]
async fn a_first_submission_creates_one_child_and_runs() {
    let calls = Arc::new(AtomicUsize::new(0));
    let tenants = counting(&calls, 10).build().unwrap();
    let events = record(&tenants);
    assert_eq!(tenants.snapshot().active_groups, 0);
    let value = tenants.run("acme", async { Ok::<_, Infallible>(7) }).await;
    assert_eq!(value, Ok(7));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(tenants.snapshot().active_groups, 1);
    assert_eq!(lifecycle(&events), ["created acme"]);
}

// DGC-002, DGC-005: later submissions for a key reuse its child, and the key
// given to `run` is what routes the work
#[tokio::test]
async fn later_submissions_reuse_the_child() {
    let calls = Arc::new(AtomicUsize::new(0));
    let tenants = counting(&calls, 10).name("tenants").build().unwrap();
    let events = record(&tenants);
    let held = hold_in(&tenants.group("acme")).await;
    let mut second = pin!(tenants.run("acme", ok()));
    // The child's only slot is taken, so the same child is in use.
    assert!(poll!(second.as_mut()).is_pending());
    let acme = tenants.group("acme").snapshot();
    assert_eq!((acme.in_flight, acme.queued), (1, 1));
    held.finish(()).await;
    second.await.unwrap();

    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(lifecycle(&events), ["created acme"]);
    let labels: Vec<_> = events
        .all()
        .into_iter()
        .filter_map(|event| match event {
            ControllerEvent::JobStarted {
                controller_id,
                group,
                ..
            } => Some((
                controller_id.to_string(),
                group.map(|group| group.to_string()),
            )),
            _ => None,
        })
        .collect();
    let acme = ("tenants".to_owned(), Some("acme".to_owned()));
    assert_eq!(labels, [acme.clone(), acme]);
}

// DGC-003: concurrent first submissions for one key create one child, and all use it
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_first_submissions_share_one_child() {
    for _ in 0..40 {
        let calls = Arc::new(AtomicUsize::new(0));
        let counted = Arc::clone(&calls);
        let tenants = DynamicGroupController::builder(move |_: &Key| {
            counted.fetch_add(1, Ordering::SeqCst);
            GroupPolicy::rate(2).max_queued(100)
        })
        .idle_time_to_live(TTL)
        .max_active_groups(4)
        .build()
        .unwrap();
        let events = record(&tenants);
        let (meter, together) = (Meter::default(), Arc::new(Barrier::new(12)));
        let jobs = (0..12).map(|_| {
            let (tenants, meter, together) = (tenants.clone(), meter.clone(), together.clone());
            tokio::spawn(async move {
                together.wait().await;
                let work = meter.measure(async {
                    tokio::task::yield_now().await;
                    ok().await
                });
                tenants.run("acme", work).await
            })
        });
        for job in join_all(jobs).await {
            job.unwrap().unwrap();
        }
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert_eq!(lifecycle(&events), ["created acme"]);
        assert!(meter.peak() <= 2, "every caller went through the one child");
    }
}

// DGC-004: a saturated group does not delay another
#[tokio::test]
async fn groups_are_isolated() {
    let tenants = tenants(10).build().unwrap();
    let held = hold_in(&tenants.group("acme")).await;
    let queued = tenants.group("acme").spawn(ok());
    tenants.run("globex", ok()).await.unwrap();
    assert_eq!(tenants.group("acme").snapshot().queued, 1);
    held.finish(()).await;
    queued.await.unwrap();
}

// DGC-009, DGC-016, DGC-020, DGC-021: an idle group makes room once its time to
// live has passed, and every step is counted and announced once
#[tokio::test]
async fn an_idle_group_is_evicted_after_its_time_to_live() {
    let clock = ManualClock::new();
    let tenants = tenants(1).clock(clock.clone()).build().unwrap();
    let events = record(&tenants);
    tenants.run("acme", ok()).await.unwrap();

    clock.advance(TTL.saturating_sub(MS)).await;
    assert_eq!(tenants.run("globex", must_not_run()).await, at_capacity(1));
    clock.advance(MS).await;
    tenants.run("globex", ok()).await.unwrap();

    let now = tenants.snapshot();
    assert_eq!((now.active_groups, now.high_water_mark), (1, 1));
    assert_eq!((now.rate_groups, now.throughput_groups), (1, 0));
    assert_eq!((now.evictions, now.refusals), (1, 1));
    let steps = [
        "created acme",
        "refused globex at 1",
        "evicted acme after 60s",
        "created globex",
    ];
    assert_eq!(lifecycle(&events), steps);
}

// DGC-010: a group with queued work is never evicted, however long it waits
#[tokio::test]
async fn a_group_with_queued_work_is_never_evicted() {
    let clock = ManualClock::new();
    let hour = SECOND * 3600;
    let tenants = DynamicGroupController::builder(move |_: &Key| {
        GroupPolicy::throughput(1, hour, ThroughputStrategy::FixedWindow).max_queued(10)
    })
    .idle_time_to_live(TTL)
    .max_active_groups(1)
    .clock(clock.clone())
    .build()
    .unwrap();
    tenants.run("acme", ok()).await.unwrap();
    // The hour's only credit is spent: this one waits, with nothing in flight.
    let queued = tenants.group("acme").spawn(ok());
    let acme = tenants.group("acme").snapshot();
    assert_eq!((acme.in_flight, acme.queued), (0, 1));

    clock.advance(TTL * 10).await;
    assert_eq!(tenants.run("globex", must_not_run()).await, at_capacity(1));
    assert_eq!(tenants.snapshot().evictions, 0);
    clock.advance(hour).await;
    queued.await.unwrap();
}

// DGC-011, DGC-014: a group with running work is never evicted; the newcomer is
// refused instead
#[tokio::test]
async fn a_group_with_running_work_is_never_evicted() {
    let clock = ManualClock::new();
    let tenants = tenants(1).clock(clock.clone()).build().unwrap();
    let held = hold_in(&tenants.group("acme")).await;
    clock.advance(TTL * 10).await;
    assert_eq!(tenants.run("globex", must_not_run()).await, at_capacity(1));
    let now = tenants.snapshot();
    assert_eq!((now.active_groups, now.evictions), (1, 0));
    held.finish(()).await;
}

// DGC-014, DGC-015: at the limit a newcomer is refused with a reason of its own,
// and the groups in use are untouched
#[tokio::test]
async fn a_newcomer_is_refused_at_the_group_limit() {
    let tenants = tenants(2).name("tenants").build().unwrap();
    let events = record(&tenants);
    let first = hold_in(&tenants.group("acme")).await;
    let second = hold_in(&tenants.group("globex")).await;

    let refused = tenants.run("initech", must_not_run()).await;
    assert_eq!(refused, at_capacity(2));
    let refusal = refused.unwrap_err();
    assert!(refusal.is_rejection());
    assert_ne!(refusal, Error::QueueFull);

    let now = tenants.snapshot();
    assert_eq!((now.active_groups, now.evictions, now.refusals), (2, 0, 1));
    let rejected: Vec<_> = events
        .all()
        .into_iter()
        .filter_map(|event| match event {
            ControllerEvent::JobRejected {
                controller_id,
                group,
                reason,
                ..
            } => Some((controller_id.to_string(), group, reason)),
            _ => None,
        })
        .collect();
    let expected = (
        "tenants".to_owned(),
        Some("initech".into()),
        RejectReason::GroupCapacityReached,
    );
    assert_eq!(rejected, [expected]);
    assert_eq!(lifecycle(&events).last().unwrap(), "refused initech at 2");
    first.finish(()).await;
    second.finish(()).await;
}

// DGC-012: a submission for an evictable group revives it
#[tokio::test]
async fn a_submission_revives_an_evictable_group() {
    let (clock, calls) = (ManualClock::new(), Arc::new(AtomicUsize::new(0)));
    let tenants = counting(&calls, 1).clock(clock.clone()).build().unwrap();
    let events = record(&tenants);
    tenants.run("acme", ok()).await.unwrap();
    clock.advance(TTL * 2).await; // evictable, but nobody needed its place

    let held = hold_in(&tenants.group("acme")).await;
    assert_eq!(tenants.run("globex", must_not_run()).await, at_capacity(1));
    held.finish(()).await;
    // The same child served both jobs, and its idle time starts again.
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    clock.advance(TTL.saturating_sub(MS)).await;
    assert_eq!(tenants.run("globex", must_not_run()).await, at_capacity(1));
    clock.advance(MS).await;
    tenants.run("globex", ok()).await.unwrap();
    let steps = [
        "created acme",
        "refused globex at 1",
        "refused globex at 1",
        "evicted acme after 60s",
        "created globex",
    ];
    assert_eq!(lifecycle(&events), steps);
}

// DGC-013: eviction disposes the child instead of abandoning it
#[tokio::test]
async fn an_evicted_child_is_disposed() {
    /// A clock that only the child of one group holds.
    struct Counted(ManualClock, #[allow(dead_code)] Arc<()>);
    impl Clock for Counted {
        fn now(&self) -> Instant {
            self.0.now()
        }
        fn sleep_until(&self, until: Instant) -> BoxFuture<'static, ()> {
            self.0.sleep_until(until)
        }
    }
    let (clock, token) = (ManualClock::new(), Arc::new(()));
    let (group_clock, held) = (clock.clone(), Arc::clone(&token));
    let tenants = DynamicGroupController::builder(move |key: &Key| {
        let policy = GroupPolicy::rate(1).max_queued(1);
        if *key == "acme" {
            policy.clock(Counted(group_clock.clone(), Arc::clone(&held)))
        } else {
            policy
        }
    })
    .idle_time_to_live(TTL)
    .max_active_groups(1)
    .clock(clock.clone())
    .build()
    .unwrap();
    let unused = Arc::strong_count(&token);

    tenants.run("acme", ok()).await.unwrap();
    assert_eq!(Arc::strong_count(&token), unused + 1);
    clock.advance(TTL).await;
    tenants.run("globex", ok()).await.unwrap();
    assert_eq!(tenants.snapshot().evictions, 1);
    assert_eq!(Arc::strong_count(&token), unused, "the child is gone");
}

// DGC-017: however many newcomers race, the live groups never pass the limit
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn racing_newcomers_never_exceed_the_group_limit() {
    const NEWCOMERS: usize = 64;
    let tenants = DynamicGroupController::builder(|_: &usize| GroupPolicy::rate(1).max_queued(1))
        .idle_time_to_live(TTL)
        .max_active_groups(4)
        .build()
        .unwrap();
    let (running, release) = (
        Arc::new(AtomicUsize::new(0)),
        Arc::new(tokio::sync::Semaphore::new(0)),
    );
    let together = Arc::new(Barrier::new(NEWCOMERS));
    let jobs: Vec<_> = (0..NEWCOMERS)
        .map(|key| {
            let (tenants, together) = (tenants.clone(), together.clone());
            let (running, release) = (running.clone(), release.clone());
            tokio::spawn(async move {
                together.wait().await;
                let work = async {
                    running.fetch_add(1, Ordering::SeqCst);
                    let _ = release.acquire().await;
                    ok().await
                };
                tenants.run(key, work).await
            })
        })
        .collect();
    // Every job is either refused or held open, so the count below is final.
    let settled = async {
        while running.load(Ordering::SeqCst) + refused(&tenants) < NEWCOMERS {
            tokio::task::yield_now().await;
        }
    };
    tokio::time::timeout(SECOND * 30, settled).await.unwrap();
    let now = tenants.snapshot();
    assert_eq!((now.active_groups, now.high_water_mark), (4, 4));
    assert_eq!(running.load(Ordering::SeqCst), 4);

    release.add_permits(NEWCOMERS);
    let outcomes: Vec<_> = join_all(jobs)
        .await
        .into_iter()
        .map(Result::unwrap)
        .collect();
    assert_eq!(outcomes.iter().filter(|outcome| outcome.is_ok()).count(), 4);
    let refusals = outcomes
        .iter()
        .filter(|outcome| **outcome == at_capacity(4));
    assert_eq!(refusals.count(), NEWCOMERS - 4);
}

fn refused(tenants: &DynamicGroupController<usize>) -> usize {
    usize::try_from(tenants.snapshot().refusals).unwrap()
}

// DGC-024: nothing happens before the first submission
#[test]
fn nothing_happens_before_the_first_submission() {
    let (calls, events) = (Arc::new(AtomicUsize::new(0)), Log::default());
    let sink = events.clone();
    // No runtime exists here, so a task or a timer started by `build` would panic.
    let tenants = counting(&calls, 4)
        .global_concurrency(2)
        .on_event(move |event: &ControllerEvent| sink.push(event.clone()))
        .build()
        .unwrap();
    let acme = tenants.group("acme");
    let unpolled = tenants.run("acme", ok());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(events.all().is_empty());
    assert_eq!(tenants.snapshot().active_groups, 0);
    let idle = acme.snapshot();
    assert_eq!(
        (idle.concurrency, idle.in_flight, idle.queued),
        (None, 0, 0)
    );
    drop(unpolled);
    assert_eq!(tenants.snapshot().active_groups, 0);

    // A limit without timers needs no runtime at all.
    futures::executor::block_on(tenants.run("acme", ok())).unwrap();
    assert_eq!(acme.snapshot().concurrency, Some(1));
}

// DGC-025, DGC-031: a throughput policy makes a child that counts credits per
// period, and that child lives and dies like any other group
#[tokio::test]
async fn a_throughput_group_has_the_same_lifecycle() {
    let clock = ManualClock::new();
    let tenants = DynamicGroupController::builder(|_: &Key| {
        GroupPolicy::throughput(2, SECOND, ThroughputStrategy::SlidingWindow).max_queued(10)
    })
    .idle_time_to_live(TTL)
    .max_active_groups(1)
    .clock(clock.clone())
    .build()
    .unwrap();
    let events = record(&tenants);
    let acme = tenants.group("acme");

    // Two credits per second: the third job waits for the first to leave the window.
    let started = clock.now();
    let jobs: Vec<_> = (0..3).map(|_| acme.spawn(ok())).collect();
    assert_eq!(acme.snapshot().queued, 1);
    assert_eq!(acme.snapshot().concurrency, None);
    clock.advance(SECOND).await;
    assert!(join_all(jobs).await.iter().all(Result::is_ok));
    assert_eq!(clock.now() - started, SECOND);
    let now = tenants.snapshot();
    assert_eq!((now.rate_groups, now.throughput_groups), (0, 1));

    clock.advance(TTL.saturating_sub(MS)).await;
    assert_eq!(tenants.run("globex", must_not_run()).await, at_capacity(1));
    clock.advance(MS).await;
    tenants.run("globex", ok()).await.unwrap();
    let steps = [
        "created acme",
        "refused globex at 1",
        "evicted acme after 60s",
        "created globex",
    ];
    assert_eq!(lifecycle(&events), steps);
    let created = events.all().into_iter().find_map(|event| match event {
        ControllerEvent::GroupCreated { policy, .. } => Some(format!("{policy:?}")),
        _ => None,
    });
    assert!(created.unwrap().contains("Throughput"));
}

// DGC-030: a rate policy makes a child whose number is its concurrency ceiling
#[tokio::test(start_paused = true)]
async fn a_rate_group_limits_concurrency() {
    let tenants = DynamicGroupController::builder(|_: &Key| GroupPolicy::rate(3).max_queued(100))
        .idle_time_to_live(TTL)
        .max_active_groups(4)
        .build()
        .unwrap();
    let (meter, together) = (Meter::default(), Arc::new(Barrier::new(3)));
    let jobs = (0..9).map(|_| {
        tenants.run(
            "acme",
            meter.measure(async {
                together.wait().await;
                ok().await
            }),
        )
    });
    // The barrier opens only if three jobs really run together.
    let results = tokio::time::timeout(SECOND, join_all(jobs)).await.unwrap();
    assert!(results.iter().all(Result::is_ok));
    assert_eq!(meter.peak(), 3);
    assert_eq!(tenants.group("acme").snapshot().concurrency, Some(3));
}

// DGC-034: `configure_group` runs once per child, may answer differently per
// key, and runs again for a key that returns after its eviction
#[tokio::test]
async fn each_child_is_configured_once() {
    let (clock, asked) = (ManualClock::new(), Log::default());
    let log = asked.clone();
    let tenants = DynamicGroupController::builder(move |key: &Key| -> GroupPolicy {
        log.push(*key);
        if key.starts_with("paced-") {
            GroupPolicy::throughput(5, SECOND, ThroughputStrategy::FixedWindow)
                .max_queued(5)
                .into()
        } else {
            GroupPolicy::rate(2).max_queued(5).into()
        }
    })
    .idle_time_to_live(TTL)
    .max_active_groups(2)
    .clock(clock.clone())
    .build()
    .unwrap();

    for key in ["acme", "paced-globex", "acme", "paced-globex", "acme"] {
        tenants.run(key, ok()).await.unwrap();
    }
    assert_eq!(asked.all(), ["acme", "paced-globex"]);
    assert_eq!(tenants.group("acme").snapshot().concurrency, Some(2));
    assert_eq!(tenants.group("paced-globex").snapshot().concurrency, None);
    let now = tenants.snapshot();
    assert_eq!((now.rate_groups, now.throughput_groups), (1, 1));

    clock.advance(TTL).await;
    tenants.run("initech", ok()).await.unwrap(); // takes the place of one idle group
    tenants.run("umbrella", ok()).await.unwrap(); // and of the other
    assert_eq!(tenants.snapshot().evictions, 2);
    clock.advance(TTL).await;
    tenants.run("acme", ok()).await.unwrap();
    assert_eq!(
        asked.all(),
        ["acme", "paced-globex", "initech", "umbrella", "acme"]
    );
}

// The Rust page: a key's policy is checked when its child is created. An invalid
// one fails that submission, takes no group slot, and is asked for again.
#[tokio::test]
async fn an_invalid_policy_creates_no_group() {
    let (valid, calls) = (
        Arc::new(AtomicBool::new(false)),
        Arc::new(AtomicUsize::new(0)),
    );
    let (is_valid, counted) = (valid.clone(), calls.clone());
    let tenants = DynamicGroupController::builder(move |_: &Key| {
        counted.fetch_add(1, Ordering::SeqCst);
        let concurrency = usize::from(is_valid.load(Ordering::SeqCst));
        GroupPolicy::rate(concurrency).max_queued(1)
    })
    .idle_time_to_live(TTL)
    .max_active_groups(1)
    .build()
    .unwrap();
    let events = record(&tenants);

    let refused = tenants.run("acme", must_not_run()).await.unwrap_err();
    let Error::InvalidGroupConfiguration { group, reason } = &refused else {
        panic!("unexpected {refused:?}");
    };
    assert_eq!(group, "acme");
    assert!(reason.contains("concurrency"), "{reason}");
    assert!(refused.is_rejection());
    assert_eq!(tenants.snapshot().active_groups, 0);
    let rejected = events.all().into_iter().find_map(|event| match event {
        ControllerEvent::JobRejected { group, reason, .. } => Some((group, reason)),
        _ => None,
    });
    let expected = (Some("acme".into()), RejectReason::InvalidGroupConfiguration);
    assert_eq!(rejected, Some(expected));

    // The slot was not used up, and the key is asked about again.
    valid.store(true, Ordering::SeqCst);
    tenants.run("acme", ok()).await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert!(lifecycle(&events).contains(&"created acme".to_owned()));
}

// RS-017: `GroupPolicy::reject()` refuses a key, which is announced with its text
#[tokio::test]
async fn a_rejected_key_is_an_unmatched_group() {
    let tenants = DynamicGroupController::builder(|key: &Key| {
        if *key == "stranger" {
            GroupPolicy::reject()
        } else {
            GroupPolicy::rate(1).max_queued(1).into()
        }
    })
    .idle_time_to_live(TTL)
    .max_active_groups(1)
    .build()
    .unwrap();
    let events = record(&tenants);
    let refused = tenants.run("stranger", must_not_run()).await;
    let unmatched = Error::UnmatchedGroup {
        group: "stranger".to_owned(),
    };
    assert_eq!(refused, Err(unmatched));
    assert_eq!(tenants.snapshot().active_groups, 0);
    let rejected = events.all().into_iter().find_map(|event| match event {
        ControllerEvent::JobRejected { group, reason, .. } => Some((group, reason)),
        _ => None,
    });
    assert_eq!(
        rejected,
        Some((Some("stranger".into()), RejectReason::UnmatchedGroup))
    );
    tenants.run("acme", ok()).await.unwrap();
}

// The Rust page: a handle stores the key, so it never keeps its group alive
#[tokio::test]
async fn a_handle_never_pins_its_group() {
    let (clock, calls) = (ManualClock::new(), Arc::new(AtomicUsize::new(0)));
    let tenants = counting(&calls, 1).clock(clock.clone()).build().unwrap();
    let acme = tenants.group("acme");
    acme.run(ok()).await.unwrap();
    clock.advance(TTL).await;
    tenants.run("globex", ok()).await.unwrap();
    assert_eq!(tenants.snapshot().evictions, 1);

    // The handle now needs a new child, and meets the same limit as anyone.
    assert_eq!(acme.run(must_not_run()).await, at_capacity(1));
    clock.advance(TTL).await;
    acme.clone().run(ok()).await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

// DGC-016: a group that was busy when a newcomer was last refused still makes
// room once it has been idle for the time to live
#[tokio::test]
async fn a_group_that_went_idle_later_still_makes_room() {
    let clock = ManualClock::new();
    let tenants = tenants(2).clock(clock.clone()).build().unwrap();
    let first = hold_in(&tenants.group("acme")).await;
    let second = hold_in(&tenants.group("globex")).await;
    assert_eq!(tenants.run("initech", must_not_run()).await, at_capacity(2));

    clock.advance(SECOND * 10).await;
    first.finish(()).await;
    clock.advance(TTL.saturating_sub(MS)).await;
    assert_eq!(tenants.run("initech", must_not_run()).await, at_capacity(2));
    clock.advance(MS).await;
    tenants.run("initech", ok()).await.unwrap();
    assert_eq!(tenants.group("acme").snapshot().concurrency, None);
    assert_eq!(tenants.group("globex").snapshot().in_flight, 1);
    second.finish(()).await;
}

// DGC-012: work done between two refusals restarts the group's idle time
#[tokio::test]
async fn work_restarts_the_idle_time() {
    let clock = ManualClock::new();
    let tenants = tenants(1).clock(clock.clone()).build().unwrap();
    tenants.run("acme", ok()).await.unwrap();
    clock.advance(TTL / 2).await;
    assert_eq!(tenants.run("globex", must_not_run()).await, at_capacity(1));
    tenants.run("acme", ok()).await.unwrap();

    clock.advance(TTL / 2).await; // a full time to live since the first job only
    assert_eq!(tenants.run("globex", must_not_run()).await, at_capacity(1));
    clock.advance((TTL / 2).saturating_sub(MS)).await;
    assert_eq!(tenants.run("globex", must_not_run()).await, at_capacity(1));
    clock.advance(MS).await;
    tenants.run("globex", ok()).await.unwrap();
    assert_eq!(tenants.snapshot().evictions, 1);
}

// Not a matrix case, because DGC-028 is still open: Rust counts the idle time
// from the moment the group became empty, not from its last submission.
#[tokio::test]
async fn idle_time_counts_from_becoming_empty() {
    let clock = ManualClock::new();
    let tenants = tenants(1).clock(clock.clone()).build().unwrap();
    let events = record(&tenants);
    let held = hold_in(&tenants.group("acme")).await;
    clock.advance(TTL * 3).await; // the job runs for three times the time to live
    held.finish(()).await;
    assert_eq!(tenants.run("globex", must_not_run()).await, at_capacity(1));
    clock.advance(TTL).await;
    tenants.run("globex", ok()).await.unwrap();
    assert!(lifecycle(&events).contains(&"evicted acme after 60s".to_owned()));
}

// Not a matrix case, because DGC-029 is still open: Rust evicts the group that
// has been idle longest, and only as many groups as the newcomers need.
#[tokio::test]
async fn the_longest_idle_group_is_evicted_first() {
    let clock = ManualClock::new();
    let tenants = tenants(3).clock(clock.clone()).build().unwrap();
    let events = record(&tenants);
    for key in ["acme", "globex", "initech"] {
        tenants.run(key, ok()).await.unwrap();
        clock.advance(SECOND).await;
    }
    tenants.run("acme", ok()).await.unwrap(); // acme is now the most recently used
    clock.advance(TTL).await;

    tenants.run("umbrella", ok()).await.unwrap();
    let now = tenants.snapshot();
    assert_eq!((now.active_groups, now.evictions), (3, 1));
    assert!(lifecycle(&events).contains(&"evicted globex after 62s".to_owned()));
}

// A panic in `configure_group` reaches the caller and leaves the controller usable
#[tokio::test]
async fn a_panicking_configure_group_is_not_fatal() {
    let tenants = DynamicGroupController::builder(|key: &Key| {
        assert_ne!(*key, "boom", "no policy for this key");
        GroupPolicy::rate(1).max_queued(1)
    })
    .idle_time_to_live(TTL)
    .max_active_groups(2)
    .build()
    .unwrap();
    let panicking = tokio::spawn({
        let tenants = tenants.clone();
        async move { tenants.run("boom", ok()).await }
    });
    assert!(panicking.await.unwrap_err().is_panic());
    assert_eq!(tenants.snapshot().active_groups, 0);
    tenants.run("acme", ok()).await.unwrap();
    // The key that panicked is asked about again, not left half-made.
    let again = tokio::spawn({
        let tenants = tenants.clone();
        async move { tenants.run("boom", ok()).await }
    });
    assert!(again.await.unwrap_err().is_panic());
}

// The Rust page's own test: without a `clock`, tokio's time decides what is idle
#[tokio::test(start_paused = true)]
async fn the_default_clock_is_tokios() {
    let tenants = tenants(1).build().unwrap();
    let held = hold_in(&tenants.group("acme")).await;
    assert_eq!(tenants.run("globex", must_not_run()).await, at_capacity(1));
    held.finish(()).await;
    tokio::time::sleep(TTL + SECOND).await;
    tenants.run("globex", ok()).await.unwrap();
    assert_eq!(tenants.snapshot().evictions, 1);
}
