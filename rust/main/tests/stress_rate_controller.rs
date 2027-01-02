//! `RateController` under every way to submit, cancel, time out and close at
//! once, on several threads. Time is a `ManualClock` that a task keeps moving.
//! Nothing here checks a timing: never more than `N` run, every job ends once
//! with an outcome its round allows, nothing accepted is lost, and `closed()`
//! resolves. See `stress_support` for how to replay a seed.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;
mod stress_support;

use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicU64, Ordering},
};

use common::{Meter, threads};
use limitful::{
    ControllerState, JobOptions, ManualClock, Overflow, RateBuilder, RateController, Shutdown,
};
use stress_support::{
    Dice, Ledger, boom,
    jobs::{Allowed, Delay, Job, Report, World, check, drive},
    keep_moving, rounds, yields,
};
use tokio::task::JoinSet;

#[derive(Debug, Clone, Copy)]
struct Config {
    concurrency: usize,
    max_queued: usize,
    overflow: Overflow,
    allowed: Allowed,
    /// A sampler that moves the worker count at random.
    sampled: bool,
}

fn configure(dice: &mut Dice) -> (Config, RateBuilder) {
    let concurrency = usize::try_from(dice.between(1, 4)).unwrap();
    let max_queued = usize::try_from(dice.below(9)).unwrap();
    let overflow = match dice.below(4) {
        0 => Overflow::Reject,
        1 => Overflow::UnboundedWait,
        _ => Overflow::Wait {
            max_waiting: usize::try_from(dice.below(8)).unwrap(),
        },
    };
    let mut builder = RateController::builder(concurrency)
        .max_queued(max_queued)
        .overflow(overflow);
    // Refused by `build` where nobody waits for queue room.
    let pre = dice.maybe_ms(3, 1, 8);
    let pre = pre.filter(|_| overflow != Overflow::Reject);
    if let Some(timeout) = pre {
        builder = builder.pre_admission_timeout(timeout);
    }
    let queue = dice.maybe_ms(3, 1, 8);
    if let Some(timeout) = queue {
        builder = builder.queue_wait_timeout(timeout);
    }
    let execution = dice.maybe_ms(3, 2, 8);
    if let Some(timeout) = execution {
        builder = builder.execution_timeout(timeout);
    }
    if let Some(period) = dice.maybe_ms(3, 1, 8) {
        builder = builder.graceful_shutdown_period(period);
    }
    let allowed = Allowed {
        queue_full: matches!(overflow, Overflow::Reject),
        waiting_room_full: matches!(overflow, Overflow::Wait { .. }),
        pre_admission: pre.is_some(),
        queue_wait: queue.is_some(),
        execution: execution.is_some(),
        invalid: false,
        refused_groups: false,
    };
    let sampled = dice.one_in(3);
    if sampled {
        let mut draws = dice.fork(1);
        let seed = AtomicU64::new(draws.next());
        let every = std::time::Duration::from_millis(draws.between(1, 3));
        builder = builder
            .concurrency_sampler(move |_| {
                let mut dice = Dice::new(seed.fetch_add(1, Ordering::SeqCst));
                match dice.below(8) {
                    0 => None,
                    1 => boom(0),
                    n => Some(usize::try_from(n - 2).unwrap()),
                }
            })
            .sample_interval(every)
            .max_scaling_delta(usize::try_from(dice.between(1, 3)).unwrap());
    }
    let config = Config {
        concurrency,
        max_queued,
        overflow,
        allowed,
        sampled,
    };
    (config, builder)
}

/// Checks, from inside a listener, that no bound is ever passed.
fn watch_bounds(limit: &RateController, config: Config) -> (limitful::Subscription, Broken) {
    let broken: Broken = Arc::default();
    let (seen, handle) = (Arc::clone(&broken), limit.clone());
    let subscription = limit.subscribe(move |_| {
        let now = handle.snapshot();
        let waiting = match config.overflow {
            Overflow::Reject => 0,
            Overflow::Wait { max_waiting } => max_waiting,
            Overflow::UnboundedWait => usize::MAX,
        };
        let within = now.in_flight <= config.concurrency
            && now.effective_concurrency <= config.concurrency
            && now.queued <= config.max_queued
            && now.waiting_for_queue <= waiting;
        if !within {
            seen.lock().unwrap().push(format!("{now:?}"));
        }
    });
    (subscription, broken)
}

type Broken = Arc<Mutex<Vec<String>>>;

/// Resolves with `closed()` and checks what must be true at that moment.
async fn wait_closed(limit: RateController, ledger: Ledger, meter: Meter) {
    limit.closed().await;
    ledger.check_complete_at_close();
    assert_eq!(meter.current(), 0, "work ran after `closed()`");
    let now = limit.snapshot();
    assert_eq!(
        (now.state, now.in_flight, now.queued, now.waiting_for_queue),
        (ControllerState::Closed, 0, 0, 0),
    );
}

/// Closes at a random moment, or leaves it to the end of the round.
async fn close_at_random(limit: RateController, clock: ManualClock, mut dice: Dice) {
    let mode = dice.below(5);
    if mode == 0 {
        return;
    }
    Delay::Ms(dice.between(1, 20)).pass(&clock).await;
    match mode {
        1 => limit.close(Shutdown::Drain),
        2 => limit.close(Shutdown::CancelPending),
        _ => {
            limit.close(Shutdown::Drain);
            Delay::any(&mut dice).pass(&clock).await;
            limit.close(Shutdown::CancelPending);
        }
    }
}

async fn produce(
    limit: RateController,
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
                let _ = limit.can_start_now(&JobOptions::new());
                let _ = limit.estimated_start_at(&JobOptions::new().priority(1));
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

async fn round(seed: u64) {
    let mut dice = Dice::new(seed);
    let (config, builder) = configure(&mut dice);
    let clock = ManualClock::new();
    let ledger = Ledger::default();
    let limit = builder
        .clock(clock.clone())
        .on_event(ledger.listener())
        .build()
        .unwrap();
    let (subscription, broken) = watch_bounds(&limit, config);
    let world = World {
        clock: clock.clone(),
        meter: Meter::default(),
        group: Meter::default(),
    };
    let stop = Arc::new(AtomicBool::new(false));
    let time = tokio::spawn(keep_moving(clock.clone(), Arc::clone(&stop)));
    let waiters: Vec<_> = (0..2)
        .map(|_| {
            tokio::spawn(wait_closed(
                limit.clone(),
                ledger.clone(),
                world.meter.clone(),
            ))
        })
        .collect();
    let closer = tokio::spawn(close_at_random(limit.clone(), clock, dice.fork(2)));

    let mut producers = JoinSet::new();
    for producer in 0..4_u64 {
        let mut dice = dice.fork(10 + producer);
        let jobs = (0..12_u64)
            .map(|n| Job::random(&mut dice, producer * 100 + n, config.allowed.execution))
            .collect();
        producers.spawn(produce(limit.clone(), world.clone(), dice, jobs));
    }
    let mut reports = Vec::new();
    while let Some(done) = producers.join_next().await {
        reports.extend(done.unwrap());
    }
    closer.await.unwrap();
    limit.close(Shutdown::Drain);
    wait_closed(limit.clone(), ledger.clone(), world.meter.clone()).await;
    for waiter in waiters {
        waiter.await.unwrap();
    }
    stop.store(true, Ordering::SeqCst);
    time.await.unwrap();

    ledger.check_lifecycles();
    let told = ledger.jobs();
    for report in &reports {
        check(report, told.get(&report.job.id.to_string()), config.allowed);
    }
    assert!(
        world.meter.peak() <= config.concurrency,
        "{} ran at once, {config:?}",
        world.meter.peak()
    );
    assert_eq!(*broken.lock().unwrap(), Vec::<String>::new(), "{config:?}");
    let end = limit.snapshot();
    assert_eq!(end.listener_panics, 0, "a listener of the test panicked");
    assert!(config.sampled || end.sampler_panics == 0);
    drop(subscription);
}

// RC-001, RC-003, QA-010, QA-012, QA-017, LC-001, LC-010: submit, cancel by
// token and handle, drop, time out and close at once; the ceiling holds and
// every job ends once
#[test]
fn every_job_ends_once_and_the_ceiling_holds() {
    rounds(60, |seed| threads(4).block_on(round(seed)));
}

/// The order in which jobs that are all queued start: the highest priority
/// first, then by arrival, and the oldest of them after eight others have
/// overtaken it, so that a low priority does not wait for ever. `jobs` are in
/// order of arrival.
fn start_order(mut jobs: Vec<(u32, i32)>) -> Vec<u32> {
    let mut order = Vec::new();
    let mut overtaken = 0;
    while !jobs.is_empty() {
        let highest = jobs.iter().map(|&(_, priority)| priority).max().unwrap();
        let at = if overtaken >= 8 {
            0
        } else {
            jobs.iter()
                .position(|&(_, priority)| priority == highest)
                .unwrap()
        };
        overtaken = if at == 0 { 0 } else { overtaken + 1 };
        order.push(jobs.remove(at).0);
    }
    order
}

/// A queue filled behind a held slot, with cancellations in between the
/// submissions, then let go.
async fn queue_order(seed: u64) {
    let mut dice = Dice::new(seed);
    let limit = RateController::builder(1).max_queued(64).build().unwrap();
    let mut held = common::hold(&limit).await;
    let started = common::Log::default();
    let mut waiting = Vec::new();
    for n in 0..40_u32 {
        let priority = i32::try_from(dice.below(5)).unwrap() - 2;
        let sink = started.clone();
        let work = async move {
            sink.push(n);
            Ok::<_, std::convert::Infallible>(())
        };
        let handle = limit.spawn_with(JobOptions::new().priority(priority), work);
        waiting.push((n, priority, handle));
        if dice.one_in(4) {
            let at = usize::try_from(dice.below(waiting.len() as u64)).unwrap();
            let (_, _, cancelled) = waiting.remove(at);
            cancelled.cancel();
            assert!(cancelled.await.is_err());
        }
    }
    assert_eq!(limit.snapshot().queued, waiting.len());
    held.release(());
    held.job.await.unwrap();
    let survivors = waiting.iter().map(|&(n, priority, _)| (n, priority));
    let expected = start_order(survivors.collect());
    for (_, _, handle) in waiting {
        handle.await.unwrap();
    }
    assert_eq!(started.all(), expected);
}

// JO-009, JO-010, JO-011: higher priority first and first come first within a
// priority, with jobs leaving the queue in between
#[test]
fn a_queue_with_holes_starts_by_priority_then_arrival() {
    rounds(60, |seed| threads(4).block_on(queue_order(seed)));
}
