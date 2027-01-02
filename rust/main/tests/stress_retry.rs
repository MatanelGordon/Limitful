//! `Retry` over a `RateController` with many operations at once: failures,
//! timeouts, cancellations, abandoned operations and a shutdown, and one
//! operation that sleeps in its backoff for the whole round. Never more than
//! `N` run, no operation takes more attempts than it was given, each one that
//! returns reports one end, and a sleeping retry holds no slot. See
//! `stress_support` for how to replay a seed.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;
mod stress_support;

use std::{
    collections::HashMap,
    future::pending,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
    time::Duration,
};

use common::{Meter, threads};
use futures::future::{Either, select};
use limitful::{
    CancellationToken, Error, JobOptions, ManualClock, OutcomeClass, Overflow, RateController,
    Retry, RetryEvent, Shutdown, StartDeadline,
};
use stress_support::{Dice, Ledger, jobs::Delay, keep_moving, rounds, yields};
use tokio::task::JoinSet;

const HOUR: Duration = Duration::from_secs(3600);

#[derive(Debug, Clone, Copy)]
struct Op {
    id: u64,
    attempts: u32,
    deadline: Option<u64>,
    fires: Option<Delay>,
    abandons: Option<Delay>,
    priority: Option<i32>,
}

impl Op {
    fn random(dice: &mut Dice, id: u64) -> Self {
        Self {
            id,
            attempts: u32::try_from(dice.between(1, 5)).unwrap(),
            deadline: dice.one_in(6).then(|| dice.between(0, 15)),
            fires: dice.one_in(4).then(|| Delay::any(dice)),
            abandons: dice.one_in(6).then(|| Delay::any(dice)),
            priority: dice.one_in(4).then_some(1),
        }
    }

    fn name(&self) -> String {
        format!("op-{}", self.id)
    }
}

/// The retry events that ended an operation, by operation.
type Ends = Arc<Mutex<HashMap<String, Vec<&'static str>>>>;

#[derive(Clone)]
struct World {
    limit: RateController,
    clock: ManualClock,
    meter: Meter,
    ends: Ends,
    executions: bool,
}

#[derive(Debug)]
struct Report {
    op: Op,
    /// `None` when the caller dropped the operation.
    result: Option<Result<u64, Error<u64>>>,
    /// How often the operation asked the controller.
    asked: u32,
    /// How often its work began.
    ran: u32,
    /// Whether the last work that began succeeded.
    succeeded: bool,
}

fn retry(dice: &mut Dice, op: Op, world: &World) -> Retry<u64> {
    let mut retry = match dice.below(3) {
        0 => Retry::with_delay(Duration::ZERO),
        1 => Retry::with_delay(Duration::from_millis(dice.between(1, 3))),
        _ => Retry::with_backoff(|context| Duration::from_micros(u64::from(context.attempt) * 700)),
    };
    retry = retry.attempts(op.attempts).clock(world.clock.clone());
    if dice.one_in(2) {
        retry = retry.classify(|error| match error {
            Error::Task(_) => OutcomeClass::TransientFailure,
            Error::QueueFull | Error::WaitingRoomFull | Error::TimedOut { .. } => {
                OutcomeClass::Throttled
            }
            _ => OutcomeClass::Ignore,
        });
    }
    let ends = Arc::clone(&world.ends);
    retry.on_event(move |event| {
        let (id, end) = match event {
            RetryEvent::Succeeded { operation_id, .. } => (operation_id, "succeeded"),
            RetryEvent::Exhausted { operation_id, .. } => (operation_id, "exhausted"),
            RetryEvent::Stopped { operation_id, .. } => (operation_id, "stopped"),
            _ => return,
        };
        ends.lock()
            .unwrap()
            .entry(id.to_string())
            .or_default()
            .push(end);
    })
}

async fn operate(seed: u64, op: Op, world: World) -> Report {
    let mut dice = Dice::new(seed).fork(op.id + 1);
    let retry = retry(&mut dice, op, &world);
    let token = CancellationToken::new();
    let mut options = JobOptions::new().id(op.name()).cancellation(token.clone());
    if let Some(ms) = op.deadline {
        options = options.deadline(StartDeadline::within(Duration::from_millis(ms)));
    }
    if let Some(priority) = op.priority {
        options = options.priority(priority);
    }
    if let Some(delay) = op.fires {
        let clock = world.clock.clone();
        drop(tokio::spawn(async move {
            delay.pass(&clock).await;
            token.cancel();
        }));
    }
    let asked = Arc::new(AtomicU32::new(0));
    let ran = Arc::new(AtomicU32::new(0));
    let succeeded = Arc::new(AtomicBool::new(false));
    let (calls, began, good) = (Arc::clone(&asked), Arc::clone(&ran), Arc::clone(&succeeded));
    let ends_it = world.executions || op.fires.is_some() || op.abandons.is_some();
    let inside = world.clone();
    let operation = async move {
        retry
            .run_with(options, |attempt| {
                calls.fetch_add(1, Ordering::SeqCst);
                let (began, good) = (Arc::clone(&began), Arc::clone(&good));
                let (clock, meter) = (inside.clock.clone(), inside.meter.clone());
                let mut dice = dice.fork(u64::from(attempt.attempt) + 100);
                inside.limit.run_with(attempt.job_options(), async move {
                    began.fetch_add(1, Ordering::SeqCst);
                    good.store(false, Ordering::SeqCst);
                    let work = async {
                        match dice.below(10) {
                            0 => yields(dice.below(6)).await,
                            1..=3 => Delay::Ms(dice.between(1, 4)).pass(&clock).await,
                            4 if ends_it => pending().await,
                            _ => {}
                        }
                        if dice.one_in(2) {
                            return Err(op.id);
                        }
                        good.store(true, Ordering::SeqCst);
                        Ok(op.id)
                    };
                    meter.measure(work).await
                })
            })
            .await
    };
    let clock = world.clock.clone();
    let result = match op.abandons {
        None => Some(tokio::spawn(operation).await.unwrap()),
        Some(delay) => {
            let left = async move { delay.pass(&clock).await };
            let either = async move {
                match select(Box::pin(operation), Box::pin(left)).await {
                    Either::Left((result, _)) => Some(result),
                    Either::Right(_) => None,
                }
            };
            tokio::spawn(either).await.unwrap()
        }
    };
    Report {
        op,
        result,
        asked: asked.load(Ordering::SeqCst),
        ran: ran.load(Ordering::SeqCst),
        succeeded: succeeded.load(Ordering::SeqCst),
    }
}

/// An operation that fails once and then backs off for an hour.
async fn sleeper(
    world: World,
    token: CancellationToken,
    failed: Arc<AtomicBool>,
) -> Result<u64, Error<u64>> {
    let retry: Retry<u64> = Retry::with_delay(HOUR).clock(world.clock.clone());
    retry
        .run_with(JobOptions::new().cancellation(token), |attempt| {
            let failed = Arc::clone(&failed);
            world.limit.run_with(attempt.job_options(), async move {
                failed.store(true, Ordering::SeqCst);
                Err(0)
            })
        })
        .await
}

fn configure(
    dice: &mut Dice,
    clock: &ManualClock,
    ledger: &Ledger,
) -> (usize, bool, RateController) {
    let concurrency = usize::try_from(dice.between(1, 3)).unwrap();
    let overflow = match dice.below(3) {
        0 => Overflow::Reject,
        1 => Overflow::UnboundedWait,
        _ => Overflow::Wait { max_waiting: 4 },
    };
    let mut builder = RateController::builder(concurrency)
        .max_queued(usize::try_from(dice.below(6)).unwrap())
        .overflow(overflow)
        .clock(clock.clone())
        .on_event(ledger.listener());
    let execution = dice.maybe_ms(3, 2, 8);
    if let Some(timeout) = execution {
        builder = builder.execution_timeout(timeout);
    }
    if let Some(timeout) = dice.maybe_ms(4, 1, 8) {
        builder = builder.queue_wait_timeout(timeout);
    }
    (concurrency, execution.is_some(), builder.build().unwrap())
}

fn check(report: &Report, ends: &[&str], closed_early: bool) {
    let Report {
        op,
        result,
        asked,
        ran,
        succeeded,
    } = report;
    let context = format!("{report:?}, ends {ends:?}");
    assert!(ran <= asked && *asked <= op.attempts, "{context}");
    let Some(result) = result else {
        assert!(
            ends.is_empty(),
            "a dropped operation reported an end: {context}"
        );
        return;
    };
    assert_eq!(ends.len(), 1, "{context}");
    match result {
        Ok(value) => {
            assert_eq!((*value, ends[0]), (op.id, "succeeded"), "{context}");
            assert!(*succeeded, "{context}");
        }
        Err(Error::Cancelled { .. }) => {
            assert!(op.fires.is_some() || closed_early, "{context}");
            assert_eq!(ends[0], "stopped", "{context}");
        }
        Err(error) => {
            assert_ne!(ends[0], "succeeded", "{context}");
            if let Error::RetryExhausted { errors, .. } = error {
                assert!(
                    !errors.is_empty() && errors.len() <= op.attempts as usize,
                    "{context}"
                );
            }
        }
    }
}

async fn round(seed: u64) {
    let mut dice = Dice::new(seed);
    let clock = ManualClock::new();
    let ledger = Ledger::default();
    let (concurrency, executions, limit) = configure(&mut dice, &clock, &ledger);
    let world = World {
        limit: limit.clone(),
        clock: clock.clone(),
        meter: Meter::default(),
        ends: Ends::default(),
        executions,
    };
    // The controller is empty, so the sleeper's first attempt is accepted. Time
    // stands until that attempt is over, so that no timeout can end it.
    let (token, failed) = (CancellationToken::new(), Arc::new(AtomicBool::new(false)));
    let sleeping = tokio::spawn(sleeper(world.clone(), token.clone(), Arc::clone(&failed)));
    while !(failed.load(Ordering::SeqCst) && limit.snapshot().in_flight == 0) {
        assert!(
            !sleeping.is_finished(),
            "the sleeper ended before its backoff"
        );
        tokio::task::yield_now().await;
    }
    let stop = Arc::new(AtomicBool::new(false));
    let time = tokio::spawn(keep_moving(clock.clone(), Arc::clone(&stop)));

    let closed_early = dice.one_in(3);
    let closer = {
        let (limit, clock, mut dice) = (limit.clone(), clock.clone(), dice.fork(2));
        tokio::spawn(async move {
            if !closed_early {
                return;
            }
            Delay::Ms(dice.between(1, 20)).pass(&clock).await;
            limit.close(if dice.one_in(2) {
                Shutdown::Drain
            } else {
                Shutdown::CancelPending
            });
        })
    };
    let mut operating = JoinSet::new();
    for id in 1..=32 {
        operating.spawn(operate(seed, Op::random(&mut dice, id), world.clone()));
        if dice.one_in(3) {
            Delay::any(&mut dice).pass(&clock).await;
        }
    }
    let mut reports = Vec::new();
    while let Some(report) = operating.join_next().await {
        reports.push(report.unwrap());
    }
    closer.await.unwrap();
    // Everybody else is done, and the sleeper holds nothing while it sleeps.
    let now = limit.snapshot();
    assert_eq!(
        (now.in_flight, now.queued, now.waiting_for_queue),
        (0, 0, 0)
    );
    token.cancel();
    let slept = sleeping.await.unwrap();
    assert!(
        matches!(slept, Err(Error::Cancelled { .. })),
        "the sleeping retry ended with {slept:?}"
    );
    limit.close(Shutdown::Drain);
    limit.closed().await;
    ledger.check_complete_at_close();
    stop.store(true, Ordering::SeqCst);
    time.await.unwrap();

    assert!(world.meter.peak() <= concurrency);
    assert_eq!(world.meter.current(), 0);
    let told = ledger.jobs();
    let ends = world.ends.lock().unwrap();
    for report in &reports {
        let name = report.op.name();
        check(
            report,
            ends.get(&name).map_or(&[], Vec::as_slice),
            closed_early,
        );
        // Each attempt that was submitted ended once; all share the id.
        let jobs = told.get(&name).cloned().unwrap_or_default();
        let over = jobs.finished.len() + jobs.rejected.len();
        if report.result.is_some() {
            assert_eq!(over, report.asked as usize, "{report:?} {jobs:?}");
        } else {
            assert!(over <= report.asked as usize, "{report:?} {jobs:?}");
        }
        assert!(jobs.started as usize <= over, "{report:?} {jobs:?}");
    }
    assert_eq!(limit.snapshot().listener_panics, 0);
}

// RD-001, RD-007, RD-013, INV-6: many retried operations over one controller;
// no slot is held during a backoff and every operation ends once
#[test]
fn retried_operations_end_once_and_sleep_without_a_slot() {
    rounds(60, |seed| threads(4).block_on(round(seed)));
}
