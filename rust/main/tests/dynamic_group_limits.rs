//! DGC: the global ceiling, what each policy accepts, keys of a closed set, and shutdown.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    fmt,
    pin::pin,
    sync::{Arc, OnceLock},
    time::Duration,
};

use common::{Log, MS, Meter, hold_in, must_not_run, ok, record};
use futures::{FutureExt, future::join_all, poll};
use limitful::{
    AggregateExposure, CancelCause, CancelStage, ConfigError, ControllerEvent, ControllerState,
    DynamicBuilder, DynamicGroupController, Error, GroupPolicy, JobOptions, JobOutcome,
    ManualClock, Overflow, Pacing, Quota, RejectReason, Set, Shutdown, Start, ThroughputStrategy,
    TimeoutStage,
};

const TTL: Duration = Duration::from_secs(60);
const SECOND: Duration = Duration::from_secs(1);

type Key = &'static str;

/// One slot and ten queue places for every key.
fn tenants(max_active_groups: usize) -> DynamicBuilder<Key, Set, Set> {
    DynamicGroupController::builder(|_: &Key| GroupPolicy::rate(1).max_queued(10))
        .idle_time_to_live(TTL)
        .max_active_groups(max_active_groups)
}

fn cancelled<T, E>(stage: CancelStage) -> Result<T, Error<E>> {
    Err(Error::Cancelled { stage })
}

fn invalid_option<T: fmt::Debug>(built: Result<T, ConfigError>) -> &'static str {
    let ConfigError::Invalid { option, .. } = built.unwrap_err() else {
        panic!("another kind of configuration error")
    };
    option
}

// DGC-018: with a global ceiling, the work in flight across all groups, of
// either policy, never passes it
#[tokio::test(start_paused = true)]
async fn the_global_ceiling_bounds_every_group_together() {
    let tenants = DynamicGroupController::builder(|key: &u32| -> GroupPolicy {
        if key % 2 == 0 {
            GroupPolicy::rate(4).max_queued(100).into()
        } else {
            GroupPolicy::throughput(1000, SECOND, ThroughputStrategy::SlidingWindow)
                .max_queued(100)
                .into()
        }
    })
    .idle_time_to_live(TTL)
    .max_active_groups(16)
    .global_concurrency(3)
    .build()
    .unwrap();
    let meter = Meter::default();
    let jobs = (0..8u32).flat_map(|key| {
        let (tenants, meter) = (&tenants, &meter);
        (0..5).map(move |_| {
            tenants.run(
                key,
                meter.measure(async {
                    tokio::time::sleep(SECOND).await;
                    ok().await
                }),
            )
        })
    });
    assert!(join_all(jobs).await.iter().all(Result::is_ok));
    assert_eq!(meter.peak(), 3);
    assert_eq!(tenants.snapshot().exposure, AggregateExposure::Bounded(3));
}

// D-186 (GRC-007): when groups compete for the ceiling, the job that was
// submitted first starts next, whichever group it is in
#[tokio::test]
async fn the_longest_waiting_job_gets_the_next_global_slot() {
    let tenants = tenants(8).global_concurrency(1).build().unwrap();
    let held = hold_in(&tenants.group("a")).await;
    let order = Log::default();
    let submit = |key: Key, name: &'static str| {
        let order = order.clone();
        tenants.group(key).spawn(async move {
            order.push(name);
            ok().await
        })
    };
    let jobs = [
        submit("c", "c1"),
        submit("b", "b1"),
        submit("c", "c2"),
        submit("a", "a1"),
        submit("b", "b2"),
    ];
    held.finish(()).await;
    assert!(join_all(jobs).await.iter().all(Result::is_ok));
    assert_eq!(order.all(), ["c1", "b1", "c2", "a1", "b2"]);
}

// D-186 (GRC-008, GRC-009): a group at its own limit does not hold up the
// others, and a group alone under the ceiling still keeps to its own limit
#[tokio::test]
async fn a_group_at_its_own_limit_is_passed_over() {
    let tenants = tenants(8).global_concurrency(2).build().unwrap();
    let held = hold_in(&tenants.group("a")).await;
    let waiting = tenants.group("a").spawn(ok()); // older, but blocked by its own group
    tenants.run("b", ok()).await.unwrap();
    let a = tenants.group("a").snapshot();
    assert_eq!((a.in_flight, a.queued), (1, 1), "one global slot is free");
    held.finish(()).await;
    waiting.await.unwrap();
}

// DGC-019: the snapshot says how much may be in flight: bounded by the ceiling,
// computed from the rate groups, or unbounded once a throughput group is active
#[tokio::test]
async fn aggregate_exposure_is_reported() {
    let configure = |key: &Key| -> GroupPolicy {
        match *key {
            "paced" => GroupPolicy::throughput(5, SECOND, ThroughputStrategy::FixedWindow)
                .max_queued(5)
                .into(),
            "wide" => GroupPolicy::rate(8).max_queued(5).into(),
            _ => GroupPolicy::rate(2).max_queued(5).into(),
        }
    };
    let clock = ManualClock::new();
    let open = DynamicGroupController::builder(configure)
        .idle_time_to_live(TTL)
        .max_active_groups(2)
        .clock(clock.clone())
        .build()
        .unwrap();
    assert_eq!(open.snapshot().exposure, AggregateExposure::Computed(0));
    open.run("wide", ok()).await.unwrap();
    open.run("narrow", ok()).await.unwrap();
    assert_eq!(open.snapshot().exposure, AggregateExposure::Computed(10));
    clock.advance(TTL).await;
    open.run("paced", ok()).await.unwrap(); // evicts one of the two
    assert_eq!(open.snapshot().exposure, AggregateExposure::Unbounded);
    clock.advance(TTL).await;
    open.run("narrow", ok()).await.unwrap();
    open.run("wide", ok()).await.unwrap(); // the throughput group is gone again
    assert_eq!(open.snapshot().exposure, AggregateExposure::Computed(10));

    let capped = DynamicGroupController::builder(configure)
        .idle_time_to_live(TTL)
        .max_active_groups(2)
        .global_concurrency(7)
        .build()
        .unwrap();
    capped.run("paced", ok()).await.unwrap();
    assert_eq!(capped.snapshot().exposure, AggregateExposure::Bounded(7));
}

// DGC-007, DGC-008: the two bounds are required (see the `compile_fail` examples
// on `DynamicBuilder`), and neither has a value that means "no bound"
#[test]
fn the_bounds_must_be_real() {
    let builder = || DynamicGroupController::builder(|_: &Key| GroupPolicy::rate(1).max_queued(1));
    let with = |ttl, groups| {
        let built = builder()
            .idle_time_to_live(ttl)
            .max_active_groups(groups)
            .build();
        invalid_option(built)
    };
    assert_eq!(with(Duration::ZERO, 10), "idle_time_to_live");
    assert_eq!(with(Duration::MAX, 10), "idle_time_to_live");
    assert_eq!(with(TTL, 0), "max_active_groups");
    assert_eq!(with(TTL, usize::MAX), "max_active_groups");
    let no_slots = builder()
        .max_active_groups(1) // the order of the two is free
        .idle_time_to_live(TTL)
        .global_concurrency(0)
        .build();
    assert_eq!(invalid_option(no_slots), "global_concurrency");
}

// DGC-007, DGC-008: a value that is refused for meaning "no bound" is told so,
// not that it is too small
#[test]
fn a_refused_maximum_is_not_called_too_small() {
    let reason = |ttl, groups| {
        let built = DynamicGroupController::builder(|_: &Key| GroupPolicy::rate(1).max_queued(1))
            .idle_time_to_live(ttl)
            .max_active_groups(groups)
            .build();
        built.err().expect("refused").to_string()
    };
    assert_eq!(
        reason(Duration::MAX, 10),
        "invalid `idle_time_to_live`: must be shorter than `Duration::MAX`: no value removes the bound"
    );
    assert_eq!(
        reason(TTL, usize::MAX),
        "invalid `max_active_groups`: must be less than `usize::MAX`: no value removes the bound"
    );
    assert_eq!(
        reason(Duration::ZERO, 10),
        "invalid `idle_time_to_live`: must be longer than zero: no value removes the bound"
    );
    assert_eq!(
        reason(TTL, 0),
        "invalid `max_active_groups`: must be at least 1: no value removes the bound"
    );
}

// The Rust page: `.build()` checks a policy at startup, with the same rules
// that otherwise apply when the child is created
#[test]
fn a_policy_can_be_checked_up_front() {
    let rate = |concurrency| GroupPolicy::rate(concurrency).max_queued(10);
    assert!(rate(1).build().is_ok());
    assert_eq!(invalid_option(rate(0).build()), "concurrency");
    let no_grace = rate(1).graceful_shutdown_period(Duration::ZERO).build();
    assert_eq!(invalid_option(no_grace), "graceful_shutdown_period");
    let nobody_waits = rate(1).pre_admission_timeout(SECOND).build();
    assert_eq!(invalid_option(nobody_waits), "pre_admission_timeout");

    let paced = |limit, per| {
        GroupPolicy::throughput(limit, per, ThroughputStrategy::SlidingWindow).max_queued(10)
    };
    assert!(paced(5, SECOND).build().is_ok());
    assert_eq!(invalid_option(paced(0, SECOND).build()), "limit");
    assert_eq!(invalid_option(paced(5, Duration::ZERO).build()), "per");
    let bucket = ThroughputStrategy::token_bucket(2, Start::Tokens(3));
    let overfull = GroupPolicy::throughput(5, SECOND, bucket)
        .max_queued(1)
        .build();
    assert_eq!(invalid_option(overfull), "strategy");
    let no_quota = Quota::Manual {
        capacity: 0,
        initial_credits: 0,
    };
    let unusable = paced(5, SECOND).quota(no_quota).build();
    assert_eq!(invalid_option(unusable), "quota");
}

// DGC-032, with QA-013: a rate group takes the queue options: overflow, and
// each stage's timeout
#[tokio::test]
async fn a_rate_group_takes_the_queue_options() {
    let clock = ManualClock::new();
    let tenants = DynamicGroupController::builder(|_: &Key| {
        GroupPolicy::rate(1)
            .max_queued(1)
            .overflow(Overflow::Wait { max_waiting: 1 })
            .pre_admission_timeout(SECOND)
            .queue_wait_timeout(SECOND * 5)
            .execution_timeout(SECOND * 60)
    })
    .idle_time_to_live(TTL)
    .max_active_groups(2)
    .clock(clock.clone())
    .build()
    .unwrap();
    let acme = tenants.group("acme");
    let held = hold_in(&acme).await;
    let (queued, waiting) = (acme.spawn(ok()), acme.spawn(ok()));
    assert_eq!(acme.run(ok()).await, Err(Error::WaitingRoomFull));
    let timed_out = |stage| Err(Error::TimedOut { stage });
    clock.advance(SECOND).await;
    assert_eq!(waiting.await, timed_out(TimeoutStage::PreAdmission));
    clock.advance(SECOND * 4).await;
    assert_eq!(queued.await, timed_out(TimeoutStage::QueueWait));
    clock.advance(SECOND * 55).await;
    assert_eq!(held.job.await, timed_out(TimeoutStage::Execution));
}

// DGC-032: a throughput group takes the same options, and its own: pacing,
// spacing and a quota
#[tokio::test]
async fn a_throughput_group_takes_the_queue_options_and_its_own() {
    let clock = ManualClock::new();
    let tenants = DynamicGroupController::builder(|key: &Key| {
        let policy = GroupPolicy::throughput(4, SECOND, ThroughputStrategy::FixedWindow)
            .max_queued(2)
            .queue_wait_timeout(SECOND * 10);
        match *key {
            "smooth" => policy.pacing(Pacing::Smooth),
            "spaced" => policy.minimum_start_spacing(MS * 100),
            _ => policy.quota(Quota::Reset {
                capacity: 1,
                credits: 1,
                every: SECOND * 3600,
            }),
        }
    })
    .idle_time_to_live(TTL)
    .max_active_groups(4)
    .clock(clock.clone())
    .build()
    .unwrap();
    let estimate = |key: Key| {
        let next = tenants.group(key).estimated_start_at(&JobOptions::new());
        next.map(|next| next.starts_in())
    };

    tenants.run("smooth", ok()).await.unwrap();
    assert_eq!(estimate("smooth"), Some(MS * 250)); // one credit of four per second
    tenants.run("spaced", ok()).await.unwrap();
    assert_eq!(estimate("spaced"), Some(MS * 100));

    // The quota's one credit of this hour is spent: the next job waits, then
    // times out in the queue.
    tenants.run("metered", ok()).await.unwrap();
    assert_eq!(estimate("metered"), Some(SECOND * 3600));
    let stuck = tenants.group("metered").spawn(must_not_run());
    clock.advance(SECOND * 10).await;
    let expired = Error::TimedOut {
        stage: TimeoutStage::QueueWait,
    };
    assert_eq!(stuck.await, Err(expired));
}

// D-116, with DGC-032: a group has no `adjust_quota`, so a manual quota could
// never be refilled. The policy is refused, up front and when the group is
// created, instead of leaving the group stuck after its last credit.
#[tokio::test]
async fn a_manual_quota_is_refused_for_a_group() {
    let manual = || {
        GroupPolicy::throughput(4, SECOND, ThroughputStrategy::FixedWindow)
            .max_queued(2)
            .quota(Quota::Manual {
                capacity: 1,
                initial_credits: 1,
            })
    };
    assert_eq!(invalid_option(manual().build()), "quota");

    let tenants = DynamicGroupController::builder(move |_: &Key| manual())
        .idle_time_to_live(TTL)
        .max_active_groups(4)
        .build()
        .unwrap();
    let refused = tenants.run("metered", ok()).await;
    let Err(Error::InvalidGroupConfiguration { group, reason }) = refused else {
        panic!("unexpected {refused:?}")
    };
    assert_eq!(group, "metered");
    assert!(reason.contains("Quota::Manual"), "{reason}");
    assert_eq!(tenants.snapshot().active_groups, 0);
}

// DGC-032: a group's clock times its own child, and the owner's clock still
// decides when the group is idle for long enough
#[tokio::test]
async fn a_groups_clock_times_only_its_child() {
    let (owner_clock, group_clock) = (ManualClock::new(), ManualClock::new());
    let for_groups = group_clock.clone();
    let tenants = DynamicGroupController::builder(move |_: &Key| {
        GroupPolicy::rate(1)
            .max_queued(5)
            .queue_wait_timeout(SECOND)
            .clock(for_groups.clone())
    })
    .idle_time_to_live(TTL)
    .max_active_groups(1)
    .clock(owner_clock.clone())
    .build()
    .unwrap();
    let acme = tenants.group("acme");
    let held = hold_in(&acme).await;
    let queued = acme.spawn(must_not_run());

    owner_clock.advance(SECOND * 10).await;
    assert_eq!(acme.snapshot().queued, 1, "the owner's clock times no job");
    group_clock.advance(SECOND).await;
    let expired = Error::TimedOut {
        stage: TimeoutStage::QueueWait,
    };
    assert_eq!(queued.await, Err(expired));

    // The group's own time runs far ahead. The group empties ten seconds into
    // the owner's time, and only that counts.
    group_clock.advance(TTL * 2).await;
    held.finish(()).await;
    let full = Error::GroupCapacityReached {
        max_active_groups: 1,
    };
    owner_clock.advance(TTL.saturating_sub(MS)).await;
    assert_eq!(tenants.run("globex", must_not_run()).await, Err(full));
    owner_clock.advance(MS).await;
    tenants.run("globex", ok()).await.unwrap();
}

// DGC-033: throughput-only options do not exist on a rate group (see the
// `compile_fail` example on `RateGroup`), and a rate child refuses a cost
#[tokio::test]
async fn a_rate_group_refuses_a_cost() {
    let tenants = tenants(2).build().unwrap();
    let events = record(&tenants);
    let priced = tenants.run_with("acme", JobOptions::new().cost(2), must_not_run());
    assert!(matches!(priced.await, Err(Error::InvalidJobOptions { .. })));
    let rejected = events.all().into_iter().find_map(|event| match event {
        ControllerEvent::JobRejected { group, reason, .. } => Some((group, reason)),
        _ => None,
    });
    assert_eq!(
        rejected,
        Some((Some("acme".into()), RejectReason::InvalidJobOptions))
    );
}

// `configure_group` runs with no lock held: it may use the controller for
// another key, and work for the key it is asked about is refused, not a deadlock
#[test]
fn configure_group_may_use_the_controller_for_another_key() {
    let (handle, nested) = (Arc::new(OnceLock::new()), Log::default());
    let (inner, sink) = (Arc::clone(&handle), nested.clone());
    let tenants = DynamicGroupController::builder(move |key: &Key| {
        let tenants: Option<&DynamicGroupController<Key>> = inner.get();
        if let (Some(tenants), "acme") = (tenants, *key) {
            // One poll decides both: nothing here has to wait.
            sink.push(tenants.run("acme", ok()).now_or_never());
            sink.push(tenants.run("globex", ok()).now_or_never());
        }
        GroupPolicy::rate(1).max_queued(1)
    })
    .idle_time_to_live(TTL)
    .max_active_groups(2)
    .build()
    .unwrap();
    assert!(handle.set(tenants.clone()).is_ok());

    futures::executor::block_on(tenants.run("acme", ok())).unwrap();
    let [Some(Err(own_key)), Some(Ok(()))] = &nested.all()[..] else {
        panic!("unexpected {:?}", nested.all())
    };
    let Error::InvalidGroupConfiguration { group, reason } = own_key else {
        panic!("unexpected {own_key:?}")
    };
    assert_eq!(group, "acme");
    assert!(reason.contains("configure_group"), "{reason}");
    assert_eq!(tenants.snapshot().active_groups, 2);
}

/// A closed set of classes: an unknown class does not compile.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Tier {
    Premium,
    Free,
}

impl fmt::Display for Tier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Premium => "premium",
            Self::Free => "free",
        })
    }
}

fn tiers() -> DynamicBuilder<Tier, Set, Set> {
    DynamicGroupController::builder(|tier: &Tier| match tier {
        Tier::Premium => GroupPolicy::rate(3).max_queued(50),
        Tier::Free => GroupPolicy::rate(1).max_queued(2),
    })
    .idle_time_to_live(TTL)
    .max_active_groups(2) // one per variant
}

// RS-022 (GRC-001, GRC-004, GRC-010): a fixed set of groups is this controller
// keyed by an enum. Each class keeps to its own limit and is named in events.
#[tokio::test(start_paused = true)]
async fn an_enum_key_gives_static_groups() {
    let tiers = tiers().name("tiers").build().unwrap();
    let events = record(&tiers);
    let (premium, free) = (Meter::default(), Meter::default());
    let work = |meter: &Meter| {
        let meter = meter.clone();
        async move {
            let work = async {
                tokio::time::sleep(SECOND).await;
                ok().await
            };
            meter.measure(work).await
        }
    };
    let jobs = (0..8).map(|n| {
        if n % 4 == 0 {
            tiers.run(Tier::Free, work(&free))
        } else {
            tiers.run(Tier::Premium, work(&premium))
        }
    });
    assert!(join_all(jobs).await.iter().all(Result::is_ok));
    assert_eq!((premium.peak(), free.peak()), (3, 1));

    let now = tiers.snapshot();
    assert_eq!((now.active_groups, now.refusals), (2, 0));
    assert_eq!(now.exposure, AggregateExposure::Computed(4));
    assert_eq!(tiers.group(Tier::Premium).snapshot().concurrency, Some(3));
    let started = |tier: &str| {
        let of_tier = |event: &ControllerEvent| match event {
            ControllerEvent::JobStarted { group, .. } => group.as_deref() == Some(tier),
            _ => false,
        };
        events.all().iter().filter(|event| of_tier(event)).count()
    };
    assert_eq!((started("premium"), started("free")), (6, 2));
}

// RS-022 (GRC-002, GRC-011): the classes share the optional ceiling, an idle
// class comes back with the same policy, and shutdown reaches every class
#[tokio::test(start_paused = true)]
async fn static_groups_share_a_ceiling_and_a_shutdown() {
    let tiers = tiers().global_concurrency(2).build().unwrap();
    let meter = Meter::default();
    let jobs = (0..6).map(|n| {
        let tier = if n % 3 == 0 {
            Tier::Free
        } else {
            Tier::Premium
        };
        tiers.run(
            tier,
            meter.measure(async {
                tokio::time::sleep(SECOND).await;
                ok().await
            }),
        )
    });
    assert!(join_all(jobs).await.iter().all(Result::is_ok));
    assert_eq!(meter.peak(), 2);

    // With one group per variant no class is ever refused, however long it idles.
    tokio::time::sleep(TTL * 5).await;
    tiers.run(Tier::Free, ok()).await.unwrap();
    assert_eq!(tiers.group(Tier::Free).snapshot().concurrency, Some(1));
    assert_eq!(tiers.snapshot().refusals, 0);

    let held = hold_in(&tiers.group(Tier::Premium)).await;
    let accepted = tiers.group(Tier::Free).spawn(ok());
    tiers.close(Shutdown::Drain);
    assert_eq!(tiers.run(Tier::Free, ok()).await, Err(Error::Closed));
    held.finish(()).await;
    accepted.await.unwrap();
    tiers.closed().await;
}

// DGC-022: closing refuses new submissions and new groups at once
#[tokio::test]
async fn closing_refuses_new_groups_and_new_work() {
    for mode in [Shutdown::Drain, Shutdown::CancelPending] {
        let tenants = tenants(4).build().unwrap();
        let events = record(&tenants);
        let mut held = hold_in(&tenants.group("acme")).await;
        tenants.close(mode);
        assert_eq!(tenants.run("acme", ok()).await, Err(Error::Closed));
        assert_eq!(tenants.run("globex", ok()).await, Err(Error::Closed));
        assert_eq!(tenants.snapshot().active_groups, 1, "no group was added");
        assert_eq!(
            tenants.group("initech").spawn(ok()).await,
            Err(Error::Closed)
        );
        held.release(());
        let _ = held.job.await;
        tenants.closed().await;
        assert_eq!(tenants.snapshot().active_groups, 0);
        let refused: Vec<_> = events
            .all()
            .into_iter()
            .filter_map(|event| match event {
                ControllerEvent::JobRejected { group, reason, .. } => Some((group, reason)),
                _ => None,
            })
            .collect();
        let closed = |group: &str| (Some(group.into()), RejectReason::Closed);
        assert_eq!(
            refused,
            [closed("acme"), closed("globex"), closed("initech")]
        );
    }
}

// DGC-023: a drain finishes the accepted work of every group, and `closed`
// resolves only when the last group is done
#[tokio::test]
async fn a_drain_finishes_every_group() {
    let tenants = tenants(4).name("tenants").build().unwrap();
    let events = record(&tenants);
    let first = hold_in(&tenants.group("acme")).await;
    let second = hold_in(&tenants.group("globex")).await;
    let queued = [
        tenants.group("acme").spawn(ok()),
        tenants.group("globex").spawn(ok()),
    ];
    tenants.run("idle", ok()).await.unwrap(); // a group with nothing left to do

    tenants.close(Shutdown::Drain);
    tenants.close(Shutdown::Drain); // repeating a mode is harmless
    {
        let mut closed = pin!(tenants.closed());
        assert!(poll!(closed.as_mut()).is_pending());
        first.finish(()).await;
        assert!(poll!(closed.as_mut()).is_pending(), "one group still works");
        second.finish(()).await;
        assert!(join_all(queued).await.iter().all(Result::is_ok));
        closed.await;
    }

    let states: Vec<_> = events
        .all()
        .into_iter()
        .filter_map(|event| match event {
            ControllerEvent::ControllerStateChanged {
                controller_id,
                from,
                to,
                ..
            } => {
                assert_eq!(&*controller_id, "tenants");
                Some((from, to))
            }
            _ => None,
        })
        .collect();
    let expected = [
        (ControllerState::Created, ControllerState::Running),
        (ControllerState::Running, ControllerState::Draining),
        (ControllerState::Draining, ControllerState::Closed),
    ];
    assert_eq!(states, expected);
    assert_eq!(tenants.snapshot().active_groups, 0);
}

// DGC-023, with D-248: cancel-pending cancels the queued work of every group
// and drops the running work, at once when the group has no grace period
#[tokio::test]
async fn cancel_pending_reaches_every_group() {
    let clock = ManualClock::new();
    let tenants = DynamicGroupController::builder(|key: &Key| {
        let policy = GroupPolicy::rate(1).max_queued(10);
        if *key == "patient" {
            policy.graceful_shutdown_period(SECOND)
        } else {
            policy
        }
    })
    .idle_time_to_live(TTL)
    .max_active_groups(4)
    .clock(clock.clone())
    .build()
    .unwrap();
    let events = record(&tenants);
    let abrupt = hold_in(&tenants.group("abrupt")).await;
    let patient = hold_in(&tenants.group("patient")).await;
    let queued = [
        tenants.group("abrupt").spawn(must_not_run()),
        tenants.group("patient").spawn(must_not_run()),
    ];

    tenants.close(Shutdown::Drain);
    tenants.close(Shutdown::CancelPending); // a drain may escalate
    for job in queued {
        assert_eq!(job.await, cancelled(CancelStage::Queued));
    }
    assert_eq!(abrupt.job.await, cancelled(CancelStage::Executing));
    {
        let mut closed = pin!(tenants.closed());
        assert!(poll!(closed.as_mut()).is_pending());
        clock.advance(SECOND.saturating_sub(MS)).await;
        assert!(!patient.job.is_finished());
        clock.advance(MS).await;
        assert_eq!(patient.job.await, cancelled(CancelStage::Executing));
        closed.await;
    }

    let by_shutdown = events.outcomes().into_iter().filter(|(_, outcome)| {
        matches!(
            outcome,
            JobOutcome::Cancelled {
                cause: CancelCause::Shutdown,
                ..
            }
        )
    });
    assert_eq!(by_shutdown.count(), 4);
    tenants.close(Shutdown::Drain); // and a closed controller stays closed
    assert_eq!(tenants.run("abrupt", ok()).await, Err(Error::Closed));
}

// DGC-023, OB-001: a shutdown that has begun is announced to its end, also
// when the application has let go of every handle by then
#[tokio::test]
async fn closing_is_announced_after_the_last_handle_is_gone() {
    let tenants = tenants(1).build().unwrap();
    let events = record(&tenants);
    let held = hold_in(&tenants.group("acme")).await;
    tenants.close(Shutdown::Drain);
    drop(tenants);
    held.finish(()).await;
    let closed = |event: &&ControllerEvent| matches!(event, ControllerEvent::ControllerStateChanged { to, .. } if *to == ControllerState::Closed);
    assert_eq!(events.all().iter().filter(closed).count(), 1);
}

// OB-001: every listener given to the builder sees every event from the first
// one: a second `on_event` does not replace the first
#[tokio::test]
async fn the_builder_keeps_every_listener() {
    let (first, second) = (Log::default(), Log::default());
    let (one, two) = (first.clone(), second.clone());
    let tenants = tenants(1)
        .on_event(move |event| one.push(event.clone()))
        .on_event(move |event| two.push(event.clone()))
        .build()
        .unwrap();
    tenants.run("acme", ok()).await.unwrap();
    let seen = first.all().len();
    assert!(seen >= 3, "a state change, a group and a job: {seen}");
    assert_eq!(second.all().len(), seen);
}

// LC-011 for a controller that was never used: it closes at once
#[tokio::test]
async fn an_unused_controller_closes_at_once() {
    let tenants = tenants(4).build().unwrap();
    let events = record(&tenants);
    tenants.close(Shutdown::CancelPending);
    tenants.closed().await;
    let states: Vec<_> = events
        .all()
        .into_iter()
        .filter_map(|event| match event {
            ControllerEvent::ControllerStateChanged { from, to, .. } => Some((from, to)),
            _ => None,
        })
        .collect();
    let expected = [
        (ControllerState::Created, ControllerState::Cancelling),
        (ControllerState::Cancelling, ControllerState::Closed),
    ];
    assert_eq!(states, expected);
}
