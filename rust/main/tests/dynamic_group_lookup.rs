//! DGC: what a lookup of an existing group waits for, what a refusal at the
//! group limit costs, and what a group tells about itself: its clock to a
//! shared call, and its name in every event.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    convert::Infallible,
    fmt,
    hash::{Hash, Hasher},
    sync::{
        Arc, Condvar, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    thread,
    time::Duration,
};

use common::{MS, PATIENCE, hold_in, ok, record, within};
use futures::FutureExt;
use limitful::{
    ControllerEvent, DynamicGroupController, Error, GroupPolicy, JobOptions, ManualClock, Quota,
    StartDeadline, ThroughputStrategy,
};

const TTL: Duration = Duration::from_secs(60);
const SECOND: Duration = Duration::from_secs(1);

/// What the keys of one test share: how often they were cloned, and a stop
/// that the next clone waits at once it is armed.
#[derive(Default)]
struct Watch {
    clones: AtomicUsize,
    armed: AtomicBool,
    /// Whether a clone is waiting, and whether it may go on.
    stop: Mutex<(bool, bool)>,
    changed: Condvar,
}

impl Watch {
    fn wait_until_a_clone_waits(&self) {
        let mut stop = self.stop.lock().unwrap();
        while !stop.0 {
            stop = self.changed.wait(stop).unwrap();
        }
    }

    fn let_go(&self) {
        self.stop.lock().unwrap().1 = true;
        self.changed.notify_all();
    }
}

/// A key that tells when it is cloned. A lookup hashes and compares keys; only
/// a scan of all groups clones the keys of groups that exist.
struct Watched(u32, Arc<Watch>);

impl Clone for Watched {
    fn clone(&self) -> Self {
        let watch = &self.1;
        watch.clones.fetch_add(1, Ordering::SeqCst);
        if watch.armed.swap(false, Ordering::SeqCst) {
            let mut stop = watch.stop.lock().unwrap();
            stop.0 = true;
            watch.changed.notify_all();
            while !stop.1 {
                stop = watch.changed.wait(stop).unwrap();
            }
        }
        Self(self.0, Arc::clone(watch))
    }
}

impl PartialEq for Watched {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}

impl Eq for Watched {}

impl Hash for Watched {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.hash(state);
    }
}

impl fmt::Display for Watched {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "tenant-{}", self.0)
    }
}

fn two_groups(clock: &ManualClock) -> DynamicGroupController<Watched> {
    DynamicGroupController::builder(|_: &Watched| GroupPolicy::rate(2).max_queued(1))
        .idle_time_to_live(TTL)
        .max_active_groups(2)
        .clock(clock.clone())
        .build()
        .unwrap()
}

// The shared spec on the hot path, D-121: while a newcomer at the group limit
// has every group looked at, work and queries for a key that has a group do
// not wait for it
#[test]
fn a_lookup_does_not_wait_for_the_scan_of_the_groups() {
    within(PATIENCE, || {
        let watch = Arc::new(Watch::default());
        let key = |id| Watched(id, Arc::clone(&watch));
        let tenants = two_groups(&ManualClock::new());
        for id in [1, 2] {
            assert_eq!(tenants.run(key(id), ok()).now_or_never(), Some(Ok(())));
        }

        watch.armed.store(true, Ordering::SeqCst);
        let (newcomer, third) = (tenants.clone(), key(3));
        let refused = thread::spawn(move || newcomer.run(third, ok()).now_or_never());
        // The newcomer's thread is in the middle of the scan, and stays there.
        watch.wait_until_a_clone_waits();

        assert_eq!(tenants.run(key(1), ok()).now_or_never(), Some(Ok(())));
        assert!(tenants.group(key(2)).can_start_now(&JobOptions::new()));
        assert_eq!(tenants.group(key(2)).snapshot().concurrency, Some(2));
        assert!(!refused.is_finished());

        watch.let_go();
        let full = Error::GroupCapacityReached {
            max_active_groups: 2,
        };
        assert_eq!(refused.join().unwrap(), Some(Err(full)));
    });
}

// D-121: at the group limit the groups are looked at once, not for every
// refused key and every query. They are looked at again only once a group
// that was in use can have been idle for the time to live.
#[tokio::test]
async fn a_refusal_at_the_group_limit_looks_at_the_groups_once() {
    let watch = Arc::new(Watch::default());
    let key = |id| Watched(id, Arc::clone(&watch));
    let clock = ManualClock::new();
    let tenants = two_groups(&clock);
    let held = [
        hold_in(&tenants.group(key(1))).await,
        hold_in(&tenants.group(key(2))).await,
    ];
    let full = || {
        Err(Error::GroupCapacityReached {
            max_active_groups: 2,
        })
    };
    let clones = || watch.clones.swap(0, Ordering::SeqCst);

    clones();
    assert_eq!(tenants.run(key(3), ok()).await, full());
    assert_eq!(clones(), 2, "the first refusal looks at both groups");

    for id in 4..40 {
        assert_eq!(tenants.run(key(id), ok()).await, full());
        assert!(!tenants.group(key(id)).can_start_now(&JobOptions::new()));
    }
    assert_eq!(clones(), 0, "the next ones do not");
    assert_eq!(tenants.snapshot().refusals, 37);

    clock.advance(TTL).await;
    assert_eq!(tenants.run(key(40), ok()).await, full());
    assert_eq!(clones(), 2, "a time to live later, once more");
    for job in held {
        job.finish(()).await;
    }
}

// D-252, DGC-032: the first shared call for a key reads its deadline on the
// time line of the group that takes its job, not on the owner's. The group's
// clock is an hour ahead here: read by the owner's, "within a second" would
// have passed long ago.
#[tokio::test]
async fn a_shared_call_reads_its_deadline_by_the_groups_clock() {
    let (owners, groups) = (ManualClock::new(), ManualClock::new());
    groups.advance(SECOND * 3600).await;
    let for_groups = groups.clone();
    let tenants = DynamicGroupController::builder(move |_: &&str| {
        GroupPolicy::rate(1).max_queued(5).clock(for_groups.clone())
    })
    .idle_time_to_live(TTL)
    .max_active_groups(4)
    .clock(owners)
    .build()
    .unwrap();
    let load = tenants
        .group("acme")
        .wrap(|n: u32| async move { Ok::<_, Infallible>(n * 10) })
        .share_job_by(ToString::to_string);
    let soon = || JobOptions::new().deadline(StartDeadline::within(SECOND));

    assert_eq!(load.call_with(7, soon()).await, Ok(70), "the first call");
    assert_eq!(load.call_with(7, soon()).await, Ok(70), "with the group");
    assert_eq!(tenants.snapshot().active_groups, 1);
}

// The shared spec, OB-001: whatever a child emits names its group, the two
// throughput events included
#[tokio::test]
async fn every_event_of_a_group_names_it() {
    let clock = ManualClock::new();
    let tenants = DynamicGroupController::builder(|_: &&str| {
        GroupPolicy::throughput(1, SECOND, ThroughputStrategy::FixedWindow)
            .max_queued(1)
            .quota(Quota::Refill {
                capacity: 10,
                initial_credits: 10,
                credits: 1,
                every: SECOND,
            })
    })
    .idle_time_to_live(TTL)
    .max_active_groups(4)
    .clock(clock.clone())
    .build()
    .unwrap();
    let events = record(&tenants);
    let acme = tenants.group("acme");
    acme.run(ok()).await.unwrap();
    let queued = acme.spawn(ok()); // waits for the next window
    clock.advance(SECOND + MS).await;
    queued.await.unwrap();

    let group_of = |event: &ControllerEvent| match event {
        ControllerEvent::JobQueued { group, .. }
        | ControllerEvent::JobStarted { group, .. }
        | ControllerEvent::JobFinished { group, .. }
        | ControllerEvent::CreditsSpent { group, .. }
        | ControllerEvent::EligibilityDelayed { group, .. } => Some(group.clone()),
        _ => None,
    };
    let named: Vec<_> = events.all().iter().filter_map(group_of).collect();
    let kind = |wanted: fn(&ControllerEvent) -> bool| events.all().iter().any(wanted);
    assert!(kind(|event| matches!(
        event,
        ControllerEvent::CreditsSpent { .. }
    )));
    assert!(kind(|event| matches!(
        event,
        ControllerEvent::EligibilityDelayed { .. }
    )));
    assert!(named.len() >= 7, "{named:?}");
    assert!(
        named.iter().all(|group| group.as_deref() == Some("acme")),
        "{named:?}"
    );
}
