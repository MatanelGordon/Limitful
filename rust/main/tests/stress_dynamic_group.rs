//! `DynamicGroupController` with rate and throughput groups, a global ceiling,
//! eviction, timeouts, cancellations and a shutdown at once, on several
//! threads. No group passes its limit and all together never pass the ceiling,
//! every job ends once and `closed()` resolves. See `stress_support` for how to
//! replay a seed.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;
mod stress_support;

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use common::{Meter, threads};
use limitful::{
    ControllerState, DynamicGroupController, GroupPolicy, ManualClock, Shutdown, ThroughputStrategy,
};
use stress_support::{
    Dice, Ledger,
    jobs::{Allowed, Delay, Job, Report, World, check, drive},
    keep_moving, rounds, yields,
};
use tokio::task::JoinSet;

const KEYS: u64 = 10;

#[derive(Debug, Clone, Copy)]
struct Group {
    /// The concurrency of a rate group, `None` for a throughput group.
    concurrency: Option<usize>,
    refused: bool,
    max_queued: usize,
    queue: Option<Duration>,
    execution: Option<Duration>,
}

impl Group {
    fn random(dice: &mut Dice, key: u64) -> Self {
        Self {
            concurrency: (key % 2 == 0).then(|| usize::try_from(dice.between(1, 3)).unwrap()),
            refused: key == 9,
            max_queued: usize::try_from(dice.below(6)).unwrap(),
            queue: dice.maybe_ms(3, 1, 8),
            execution: dice.maybe_ms(3, 2, 8),
        }
    }

    fn policy(self) -> GroupPolicy {
        if self.refused {
            return GroupPolicy::reject();
        }
        macro_rules! timed {
            ($group:expr) => {{
                let mut group = $group.max_queued(self.max_queued);
                if let Some(timeout) = self.queue {
                    group = group.queue_wait_timeout(timeout);
                }
                if let Some(timeout) = self.execution {
                    group = group.execution_timeout(timeout);
                }
                group.into()
            }};
        }
        if let Some(concurrency) = self.concurrency {
            timed!(GroupPolicy::rate(concurrency))
        } else {
            let window = Duration::from_millis(2);
            timed!(GroupPolicy::throughput(
                2,
                window,
                ThroughputStrategy::SlidingWindow
            ))
        }
    }

    fn allowed(self) -> Allowed {
        Allowed {
            queue_full: true,
            waiting_room_full: false,
            pre_admission: false,
            queue_wait: self.queue.is_some(),
            execution: self.execution.is_some(),
            invalid: false,
            refused_groups: true,
        }
    }
}

async fn wait_closed(tenants: DynamicGroupController<u64>, ledger: Ledger, meter: Meter) {
    tenants.closed().await;
    ledger.check_complete_at_close();
    assert_eq!(meter.current(), 0, "work ran after `closed()`");
    assert_eq!(tenants.snapshot().state, ControllerState::Closed);
}

/// Submits `jobs` to the groups of their keys, and hears of each of them.
async fn produce(
    tenants: DynamicGroupController<u64>,
    world: World,
    meters: Vec<Meter>,
    mut dice: Dice,
    jobs: Vec<(u64, Job)>,
) -> Vec<(u64, Report)> {
    let mut driving = JoinSet::new();
    for (key, job) in jobs {
        match dice.below(5) {
            0 => yields(dice.below(4)).await,
            1 => Delay::Ms(dice.between(1, 8)).pass(&world.clock).await,
            2 => {
                let _ = tenants.group(key).snapshot();
                let _ = tenants
                    .group(key)
                    .estimated_start_at(&limitful::JobOptions::new());
            }
            _ => {}
        }
        let mut world = world.clone();
        world.group = meters[usize::try_from(key).unwrap()].clone();
        let group = tenants.group(key);
        driving.spawn(async move { (key, drive(group, job, world).await) });
    }
    let mut reports = Vec::new();
    while let Some(report) = driving.join_next().await {
        reports.push(report.unwrap());
    }
    reports
}

async fn round(seed: u64) {
    let mut dice = Dice::new(seed);
    let groups: Vec<Group> = (0..KEYS).map(|key| Group::random(&mut dice, key)).collect();
    let ceiling = (!dice.one_in(4)).then(|| usize::try_from(dice.between(1, 3)).unwrap());
    let places = usize::try_from(dice.between(2, 7)).unwrap();
    let clock = ManualClock::new();
    let ledger = Ledger::default();
    let policies = groups.clone();
    let mut builder = DynamicGroupController::builder(move |key: &u64| -> GroupPolicy {
        policies[usize::try_from(*key).unwrap()].policy()
    })
    .idle_time_to_live(Duration::from_millis(dice.between(1, 6)))
    .max_active_groups(places)
    .clock(clock.clone())
    .on_event(ledger.listener());
    if let Some(ceiling) = ceiling {
        builder = builder.global_concurrency(ceiling);
    }
    let tenants = builder.build().unwrap();
    let total = Meter::default();
    let meters: Vec<Meter> = (0..KEYS).map(|_| Meter::default()).collect();
    let stop = Arc::new(AtomicBool::new(false));
    let time = tokio::spawn(keep_moving(clock.clone(), Arc::clone(&stop)));
    let waiter = tokio::spawn(wait_closed(tenants.clone(), ledger.clone(), total.clone()));
    let closer = {
        let (tenants, clock, mut dice) = (tenants.clone(), clock.clone(), dice.fork(2));
        tokio::spawn(async move {
            let mode = dice.below(5);
            if mode > 1 {
                Delay::Ms(dice.between(1, 25)).pass(&clock).await;
                tenants.close(Shutdown::Drain);
            }
            if mode > 2 {
                Delay::any(&mut dice).pass(&clock).await;
                tenants.close(Shutdown::CancelPending);
            }
        })
    };

    let mut producers = JoinSet::new();
    for producer in 0..4_u64 {
        let mut dice = dice.fork(10 + producer);
        let mine: Vec<(u64, Job)> = (0..14_u64)
            .map(|n| {
                // A few keys are asked for far more often than the others.
                let key = dice.below(KEYS).min(dice.below(KEYS));
                let execution = groups[usize::try_from(key).unwrap()].execution.is_some();
                (key, Job::random(&mut dice, producer * 100 + n, execution))
            })
            .collect();
        let world = World {
            clock: clock.clone(),
            meter: total.clone(),
            group: total.clone(),
        };
        producers.spawn(produce(tenants.clone(), world, meters.clone(), dice, mine));
    }
    let mut reports = Vec::new();
    while let Some(done) = producers.join_next().await {
        reports.extend(done.unwrap());
    }
    closer.await.unwrap();
    tenants.close(Shutdown::Drain);
    wait_closed(tenants.clone(), ledger.clone(), total.clone()).await;
    waiter.await.unwrap();
    stop.store(true, Ordering::SeqCst);
    time.await.unwrap();

    ledger.check_lifecycles();
    let told = ledger.jobs();
    for (key, report) in &reports {
        let group = groups[usize::try_from(*key).unwrap()];
        check(
            report,
            told.get(&report.job.id.to_string()),
            group.allowed(),
        );
    }
    for (group, meter) in groups.iter().zip(&meters) {
        if let Some(concurrency) = group.concurrency {
            assert!(meter.peak() <= concurrency, "{group:?}: {}", meter.peak());
        }
    }
    if let Some(ceiling) = ceiling {
        assert!(total.peak() <= ceiling, "{} over {ceiling}", total.peak());
    }
    assert_eq!(tenants.snapshot().listener_panics, 0);
}

// DGC-011, DGC-017, DGC-018, DGC-022, DGC-023: groups come and go under load
// and a shutdown; no limit is passed and every job ends once
#[test]
fn every_job_ends_once_across_groups_that_come_and_go() {
    rounds(50, |seed| threads(4).block_on(round(seed)));
}
