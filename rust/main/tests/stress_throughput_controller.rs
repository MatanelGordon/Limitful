//! `ThroughputController` under every way to submit, cancel, time out and
//! close at once, on several threads, with quota changes and updates. Time is a
//! `ManualClock` that a task keeps moving. Without an update, the starts that
//! the events report stay within what the rule and the quota allow; with or
//! without one, every job ends once and `closed()` resolves. See
//! `stress_support` for how to replay a seed.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;
mod stress_support;

use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use common::{MS, Meter, threads};
use limitful::{
    Clock, ControllerEvent, ControllerState, ManualClock, Overflow, Pacing, Quota, QuotaAdjustment,
    QuotaAdjustmentError, Shutdown, Start, ThroughputController, ThroughputStrategy,
    ThroughputUpdate,
};
use stress_support::{
    Dice, Ledger,
    jobs::{Allowed, Delay, Job, Report, World, check, drive},
    keep_moving, rounds, yields,
};
use tokio::{task::JoinSet, time::Instant};

#[derive(Debug, Clone, Copy)]
struct Config {
    limit: u32,
    per: Duration,
    strategy: ThroughputStrategy,
    pacing: Pacing,
    spacing: Option<Duration>,
    quota: Option<Quota>,
    max_queued: usize,
    overflow: Overflow,
    allowed: Allowed,
    /// Whether the configuration is replaced while jobs run and wait.
    updated: bool,
}

fn strategy(dice: &mut Dice) -> ThroughputStrategy {
    let capacity = u32::try_from(dice.between(1, 6)).unwrap();
    let start = match dice.below(3) {
        0 => Start::Empty,
        1 => Start::Full,
        _ => Start::Tokens(capacity / 2),
    };
    match dice.below(3) {
        0 => ThroughputStrategy::FixedWindow,
        1 => ThroughputStrategy::SlidingWindow,
        _ => ThroughputStrategy::TokenBucket { capacity, start },
    }
}

fn quota(dice: &mut Dice) -> Quota {
    let capacity = u32::try_from(dice.between(3, 12)).unwrap();
    let initial = u32::try_from(dice.below(u64::from(capacity) + 1)).unwrap();
    let credits = u32::try_from(dice.between(1, u64::from(capacity))).unwrap();
    let every = Duration::from_millis(dice.between(1, 5));
    match dice.below(3) {
        0 => Quota::Manual {
            capacity,
            initial_credits: initial,
        },
        1 => Quota::Refill {
            capacity,
            initial_credits: initial,
            credits,
            every,
        },
        _ => Quota::Reset {
            capacity,
            credits,
            every,
        },
    }
}

fn configure(dice: &mut Dice) -> Config {
    let limit = u32::try_from(dice.between(1, 5)).unwrap();
    let per = Duration::from_millis(dice.between(1, 4));
    let strategy = strategy(dice);
    let pacing = if dice.one_in(4) {
        Pacing::Smooth
    } else {
        Pacing::Burst
    };
    let spacing = dice.maybe_ms(5, 1, 2);
    let quota = dice.one_in(3).then(|| quota(dice));
    let max_queued = usize::try_from(dice.below(12)).unwrap();
    let overflow = match dice.below(3) {
        0 => Overflow::Reject,
        1 => Overflow::UnboundedWait,
        _ => Overflow::Wait {
            max_waiting: usize::try_from(dice.below(12)).unwrap(),
        },
    };
    Config {
        limit,
        per,
        strategy,
        pacing,
        spacing,
        quota,
        max_queued,
        overflow,
        allowed: Allowed {
            queue_full: matches!(overflow, Overflow::Reject),
            waiting_room_full: matches!(overflow, Overflow::Wait { .. }),
            pre_admission: false,
            queue_wait: false,
            execution: false,
            invalid: true,
            refused_groups: false,
        },
        updated: dice.one_in(2),
    }
}

fn build(
    dice: &mut Dice,
    config: &mut Config,
    clock: &ManualClock,
    ledger: &Ledger,
) -> ThroughputController {
    let mut builder = ThroughputController::builder(config.limit, config.per, config.strategy)
        .pacing(config.pacing)
        .max_queued(config.max_queued)
        .overflow(config.overflow)
        .clock(clock.clone())
        .on_event(ledger.listener());
    if let Some(spacing) = config.spacing {
        builder = builder.minimum_start_spacing(spacing);
    }
    if let Some(quota) = config.quota {
        builder = builder.quota(quota);
    }
    // Refused by `build` where nobody waits for queue room.
    let pre = dice.maybe_ms(3, 1, 12);
    if let Some(timeout) = pre.filter(|_| config.overflow != Overflow::Reject) {
        builder = builder.pre_admission_timeout(timeout);
        config.allowed.pre_admission = true;
    }
    if let Some(timeout) = dice.maybe_ms(3, 1, 12) {
        builder = builder.queue_wait_timeout(timeout);
        config.allowed.queue_wait = true;
    }
    if let Some(timeout) = dice.maybe_ms(3, 2, 8) {
        builder = builder.execution_timeout(timeout);
        config.allowed.execution = true;
    }
    if let Some(period) = dice.maybe_ms(4, 2, 20) {
        builder = builder.graceful_shutdown_period(period);
    }
    builder.build().unwrap()
}

/// Adds to the quota until `stop`, so that a drain can always finish, and
/// takes from it now and then. Returns what it asked to add.
async fn adjust(
    limit: ThroughputController,
    clock: ManualClock,
    mut dice: Dice,
    stop: Arc<AtomicBool>,
    added: Arc<AtomicU64>,
) {
    while !stop.load(Ordering::SeqCst) {
        let credits = u32::try_from(dice.between(1, 6)).unwrap();
        let adjustment = match dice.below(8) {
            0 => QuotaAdjustment::Subtract(credits),
            1 => QuotaAdjustment::SubtractAtMost(credits),
            _ => QuotaAdjustment::Add(12),
        };
        if let QuotaAdjustment::Add(credits) = adjustment {
            added.fetch_add(u64::from(credits), Ordering::SeqCst);
        }
        match limit.adjust_quota(adjustment).await {
            Ok(_)
            | Err(
                QuotaAdjustmentError::NoQuota | QuotaAdjustmentError::InsufficientBalance { .. },
            ) => {}
            Err(QuotaAdjustmentError::Closed) => return,
            Err(error) => panic!("{error}"),
        }
        Delay::Ms(dice.between(1, 3)).pass(&clock).await;
    }
}

/// Replaces the configuration a few times. A refused update changes nothing.
async fn update(limit: ThroughputController, clock: ManualClock, mut dice: Dice) {
    for _ in 0..dice.between(1, 5) {
        Delay::Ms(dice.between(1, 6)).pass(&clock).await;
        let rate = u32::try_from(dice.between(1, 5)).unwrap();
        let per = Duration::from_millis(dice.between(1, 4));
        let mut change = ThroughputUpdate::new(rate, per, strategy(&mut dice));
        if dice.one_in(3) {
            change = change.max_queued(usize::try_from(dice.below(12)).unwrap());
        }
        if dice.one_in(3) {
            change = change.quota(quota(&mut dice));
        } else if dice.one_in(4) {
            change = change.without_quota();
        }
        change = match dice.below(5) {
            0 => change.minimum_start_spacing(MS),
            1 => change.without_minimum_start_spacing(),
            _ => change,
        };
        if dice.one_in(4) {
            change = change.pacing(Pacing::Smooth);
        }
        let _ = limit.update(change).await;
    }
}

async fn wait_closed(limit: ThroughputController, ledger: Ledger, meter: Meter) {
    limit.closed().await;
    ledger.check_complete_at_close();
    assert_eq!(meter.current(), 0, "work ran after `closed()`");
    let now = limit.snapshot();
    assert_eq!(
        (now.state, now.in_flight, now.queued, now.waiting_for_queue),
        (ControllerState::Closed, 0, 0, 0),
    );
}

async fn produce(
    limit: ThroughputController,
    world: World,
    mut dice: Dice,
    jobs: Vec<Job>,
) -> Vec<Report> {
    let mut driving = JoinSet::new();
    for job in jobs {
        match dice.below(6) {
            0 => yields(dice.below(5)).await,
            1 => Delay::Ms(dice.between(1, 3)).pass(&world.clock).await,
            2 => {
                let _ = limit.estimated_start_at(&limitful::JobOptions::new());
                let _ = limit.snapshot();
            }
            _ => {}
        }
        driving.spawn(drive(limit.clone(), job, world.clone()));
    }
    let mut reports = Vec::new();
    while let Some(report) = driving.join_next().await {
        reports.push(report.unwrap());
    }
    reports
}

/// The starts by time since `zero`, with the cost of each.
fn starts(ledger: &Ledger, costs: &HashMap<String, u32>, zero: Instant) -> Vec<(u128, u128)> {
    let mut starts: Vec<(u128, u128)> = ledger
        .all()
        .iter()
        .filter_map(|event| match event {
            ControllerEvent::JobStarted {
                job_id,
                occurred_at,
                ..
            } => Some((
                (*occurred_at - zero).as_nanos(),
                u128::from(costs[&job_id.to_string()]),
            )),
            _ => None,
        })
        .collect();
    starts.sort_unstable();
    starts
}

/// What the rule, the spacing and the quota allow, for a configuration that
/// was never replaced.
fn check_rate(config: &Config, starts: &[(u128, u128)], added: u64) {
    let (limit, per) = (u128::from(config.limit), config.per.as_nanos());
    for (i, &(at, _)) in starts.iter().enumerate() {
        match config.strategy {
            ThroughputStrategy::FixedWindow => {
                let spent: u128 = starts
                    .iter()
                    .filter(|(other, _)| other / per == at / per)
                    .map(|(_, cost)| cost)
                    .sum();
                assert!(spent <= limit, "window of {at}: {spent}, {config:?}");
            }
            ThroughputStrategy::SlidingWindow => {
                let spent: u128 = starts
                    .iter()
                    .filter(|&&(other, _)| other <= at && other + per > at)
                    .map(|(_, cost)| cost)
                    .sum();
                assert!(spent <= limit, "window up to {at}: {spent}, {config:?}");
            }
            ThroughputStrategy::TokenBucket { capacity, .. } => {
                let mut spent = 0;
                for &(later, cost) in &starts[i..] {
                    spent += cost;
                    let most = u128::from(capacity) * per + (later - at) * limit;
                    assert!(
                        spent * per <= most,
                        "{spent} from {at} to {later}, {config:?}"
                    );
                }
            }
            _ => unreachable!("no other strategy is configured"),
        }
    }
    if let Some(spacing) = config.spacing {
        for pair in starts.windows(2) {
            let apart = pair[1].0 - pair[0].0;
            assert!(apart >= spacing.as_nanos(), "{apart} apart, {config:?}");
        }
    }
    let Some(quota) = config.quota else { return };
    let spent: u128 = starts.iter().map(|(_, cost)| cost).sum();
    let last = starts.last().map_or(0, |&(at, _)| at);
    let (opening, per_interval, every) = match quota {
        Quota::Manual {
            initial_credits, ..
        } => (initial_credits, 0, MS),
        Quota::Refill {
            initial_credits,
            credits,
            every,
            ..
        } => (initial_credits, credits, every),
        Quota::Reset { credits, every, .. } => (credits, credits, every),
    };
    let most = u128::from(opening)
        + u128::from(per_interval) * (last / every.as_nanos())
        + u128::from(added);
    assert!(spent <= most, "spent {spent} of at most {most}, {config:?}");
}

async fn round(seed: u64) {
    let mut dice = Dice::new(seed);
    let mut config = configure(&mut dice);
    let clock = ManualClock::new();
    let zero = clock.now();
    let ledger = Ledger::default();
    let limit = build(&mut dice, &mut config, &clock, &ledger);
    let world = World {
        clock: clock.clone(),
        meter: Meter::default(),
        group: Meter::default(),
    };
    let stop = Arc::new(AtomicBool::new(false));
    let time = tokio::spawn(keep_moving(clock.clone(), Arc::clone(&stop)));
    let (closed, added) = (Arc::new(AtomicBool::new(false)), Arc::default());
    let adjuster = tokio::spawn(adjust(
        limit.clone(),
        clock.clone(),
        dice.fork(1),
        Arc::clone(&closed),
        Arc::clone(&added),
    ));
    let updater = config
        .updated
        .then(|| tokio::spawn(update(limit.clone(), clock.clone(), dice.fork(2))));
    let waiter = tokio::spawn(wait_closed(
        limit.clone(),
        ledger.clone(),
        world.meter.clone(),
    ));
    let closer = {
        let (limit, clock, mut dice) = (limit.clone(), clock.clone(), dice.fork(3));
        tokio::spawn(async move {
            let mode = dice.below(5);
            if mode > 1 {
                Delay::Ms(dice.between(1, 25)).pass(&clock).await;
                limit.close(Shutdown::Drain);
            }
            if mode > 2 {
                Delay::Ms(dice.between(1, 10)).pass(&clock).await;
                limit.close(Shutdown::CancelPending);
            }
        })
    };

    let mut producers = JoinSet::new();
    let mut costs = HashMap::new();
    for producer in 0..4_u64 {
        let mut dice = dice.fork(10 + producer);
        let jobs: Vec<Job> = (0..10_u64)
            .map(|n| {
                let mut job = Job::random(&mut dice, producer * 100 + n, config.allowed.execution);
                job.cost = dice
                    .one_in(3)
                    .then(|| u32::try_from(dice.between(1, 3)).unwrap());
                job
            })
            .collect();
        costs.extend(
            jobs.iter()
                .map(|job| (job.id.to_string(), job.cost.unwrap_or(1))),
        );
        producers.spawn(produce(limit.clone(), world.clone(), dice, jobs));
    }
    let mut reports = Vec::new();
    while let Some(done) = producers.join_next().await {
        reports.extend(done.unwrap());
    }
    closer.await.unwrap();
    if let Some(updater) = updater {
        updater.await.unwrap();
    }
    limit.close(Shutdown::Drain);
    wait_closed(limit.clone(), ledger.clone(), world.meter.clone()).await;
    waiter.await.unwrap();
    closed.store(true, Ordering::SeqCst);
    adjuster.await.unwrap();
    stop.store(true, Ordering::SeqCst);
    time.await.unwrap();

    ledger.check_lifecycles();
    let told = ledger.jobs();
    for report in &reports {
        check(report, told.get(&report.job.id.to_string()), config.allowed);
    }
    if !config.updated {
        check_rate(
            &config,
            &starts(&ledger, &costs, zero),
            added.load(Ordering::SeqCst),
        );
    }
    assert_eq!(limit.snapshot().listener_panics, 0);
}

// TC-006, TC-014, TC-018, TC-021, TC-022: submit, cancel, drop, time out,
// adjust the quota, update and close at once; the rate holds and every job
// ends once
#[test]
fn every_job_ends_once_and_the_rate_holds() {
    rounds(40, |seed| threads(4).block_on(round(seed)));
}
