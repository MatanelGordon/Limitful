//! One controller shared by two runtimes, one of which is shut down in the
//! middle of the round with jobs waiting and running on it. The other's jobs
//! end as usual, its timeouts still fire, no slot is lost and `closed()`
//! resolves. See `stress_support` for how to replay a seed.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;
mod stress_support;

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread,
};

use common::{Meter, threads};
use limitful::{ControllerState, ManualClock, Overflow, RateController, Shutdown};
use stress_support::{
    Dice, Ledger,
    jobs::{Allowed, Delay, Job, World, check, drive},
    keep_moving, rounds, yields,
};
use tokio::task::JoinSet;

async fn round(seed: u64) {
    let mut dice = Dice::new(seed);
    let concurrency = usize::try_from(dice.between(1, 3)).unwrap();
    let clock = ManualClock::new();
    let ledger = Ledger::default();
    let mut builder = RateController::builder(concurrency)
        .max_queued(usize::try_from(dice.between(1, 16)).unwrap())
        .overflow(Overflow::UnboundedWait)
        .clock(clock.clone())
        .on_event(ledger.listener());
    let execution = dice.maybe_ms(2, 2, 8);
    let queue = dice.maybe_ms(3, 2, 10);
    let pre = dice.maybe_ms(3, 2, 10);
    if let Some(timeout) = execution {
        builder = builder.execution_timeout(timeout);
    }
    if let Some(timeout) = queue {
        builder = builder.queue_wait_timeout(timeout);
    }
    if let Some(timeout) = pre {
        builder = builder.pre_admission_timeout(timeout);
    }
    let allowed = Allowed {
        execution: execution.is_some(),
        queue_wait: queue.is_some(),
        pre_admission: pre.is_some(),
        ..Allowed::default()
    };
    let limit = builder.build().unwrap();
    let world = World {
        clock: clock.clone(),
        meter: Meter::default(),
        group: Meter::default(),
    };
    let stop = Arc::new(AtomicBool::new(false));
    let time = tokio::spawn(keep_moving(clock.clone(), Arc::clone(&stop)));

    // The other runtime, on a thread of its own, until it is told to go.
    let (go, gone) = mpsc::channel::<()>();
    let doomed = {
        let (limit, world, mut dice) = (limit.clone(), world.clone(), dice.fork(2));
        thread::spawn(move || {
            let other = threads(2);
            for n in 0..20 {
                let job = Job::random(&mut dice, 1000 + n, execution.is_some());
                drop(other.spawn(drive(limit.clone(), job, world.clone())));
            }
            gone.recv().unwrap();
            drop(other);
        })
    };

    let mut driving = JoinSet::new();
    let leaves_after = dice.below(24);
    for n in 0..24 {
        if n == leaves_after {
            go.send(()).unwrap();
        }
        match dice.below(4) {
            0 => yields(dice.below(5)).await,
            1 => Delay::Ms(dice.between(1, 3)).pass(&clock).await,
            _ => {}
        }
        let job = Job::random(&mut dice, n, execution.is_some());
        driving.spawn(drive(limit.clone(), job, world.clone()));
    }
    let mut reports = Vec::new();
    while let Some(report) = driving.join_next().await {
        reports.push(report.unwrap());
    }
    // Joining blocks this worker; the others keep the round going.
    tokio::task::spawn_blocking(move || doomed.join())
        .await
        .unwrap()
        .unwrap();
    limit.close(Shutdown::Drain);
    limit.closed().await;
    ledger.check_complete_at_close();
    assert_eq!(world.meter.current(), 0);
    let now = limit.snapshot();
    assert_eq!(
        (now.state, now.in_flight, now.queued, now.waiting_for_queue),
        (ControllerState::Closed, 0, 0, 0),
    );
    stop.store(true, Ordering::SeqCst);
    time.await.unwrap();

    ledger.check_lifecycles();
    let told = ledger.jobs();
    for report in &reports {
        check(report, told.get(&report.job.id.to_string()), allowed);
    }
    assert!(world.meter.peak() <= concurrency);
    assert_eq!(now.listener_panics, 0);
}

// RC-001, QA-012, INV-12: a runtime that goes away takes its own jobs with it
// and nothing else
#[test]
fn jobs_of_one_runtime_survive_the_shutdown_of_another() {
    rounds(50, |seed| threads(4).block_on(round(seed)));
}
