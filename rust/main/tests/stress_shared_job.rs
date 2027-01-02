//! Shared calls (`share_job_by`) with callers that join and leave, cancel, run
//! out of time, over work that fails and panics, on several threads. Every
//! caller that stays is answered by the one job it attached to, no job outlives
//! its callers, and a job that was announced as ended is joined by nobody. See
//! `stress_support` for how to replay a seed.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;
mod stress_support;

use std::{
    collections::HashMap,
    future::{Future, pending},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    task::Poll,
    time::Duration,
};

use common::{Meter, threads};
use futures::{
    future::{Either, select},
    poll,
};
use limitful::{
    CancelCause, CancellationToken, Coalesced, ControllerEvent, ControllerState, Error, JobOptions,
    JobOutcome, ManualClock, Overflow, RateController, RejectReason, Shutdown, StartDeadline,
    TimeoutStage,
};
use stress_support::{Dice, Ledger, Told, boom, jobs::Delay, keep_moving, rounds, yields};
use tokio::task::JoinSet;

type Loaded = Pin<Box<dyn Future<Output = Result<u64, u64>> + Send>>;
type Load = Box<dyn Fn(u64) -> Loaded + Send + Sync>;
type Shared = Coalesced<u64, Load>;
type Outcome = Result<u64, Error<Arc<u64>>>;

#[derive(Debug, Clone, Copy)]
struct Config {
    concurrency: usize,
    timed_execution: bool,
}

#[derive(Debug, Clone, Copy)]
enum Style {
    Await,
    Lazy(u64),
    Abandon(Delay),
}

#[derive(Debug, Clone, Copy)]
struct Caller {
    id: u64,
    key: u64,
    deadline: Option<u64>,
    fires: Option<Delay>,
    /// Whether its token has fired before it calls.
    cancelled: bool,
    style: Style,
}

#[derive(Debug)]
enum Seen {
    Done(Outcome),
    Panicked,
    Left,
}

struct Heard {
    caller: Caller,
    seen: Seen,
    /// How many events had been delivered before it called.
    before: usize,
}

impl Caller {
    fn random(dice: &mut Dice, id: u64) -> Self {
        let style = match dice.below(8) {
            0..=4 => Style::Await,
            5 => Style::Lazy(dice.below(10)),
            _ => Style::Abandon(Delay::any(dice)),
        };
        let fires = dice.one_in(5).then(|| Delay::any(dice));
        Self {
            id,
            key: dice.below(3),
            deadline: dice.one_in(6).then(|| dice.between(0, 10)),
            fires,
            cancelled: dice.one_in(25),
            style,
        }
    }

    fn name(&self) -> String {
        self.id.to_string()
    }

    fn has_token(&self) -> bool {
        self.cancelled || self.fires.is_some()
    }
}

/// Work that ends the way its place in the order of executions says.
fn load(seed: u64, config: Config, clock: ManualClock, meter: Meter, ran: Arc<AtomicU64>) -> Load {
    Box::new(move |key| {
        let execution = ran.fetch_add(1, Ordering::SeqCst);
        let (clock, meter) = (clock.clone(), meter.clone());
        Box::pin(async move {
            let mut dice = Dice::new(seed).fork(1_000_000 + execution);
            let work = async move {
                match dice.below(8) {
                    0 => yields(dice.below(6)).await,
                    1..=4 => Delay::Ms(dice.between(1, 6)).pass(&clock).await,
                    5 if config.timed_execution => pending().await,
                    _ => {}
                }
                match dice.below(10) {
                    0 | 1 => Err(key),
                    2 => boom(key),
                    _ => Ok(key),
                }
            };
            meter.measure(work).await
        })
    })
}

async fn call(shared: Shared, caller: Caller, clock: ManualClock) -> Seen {
    let mut options = JobOptions::new().id(caller.name());
    if let Some(ms) = caller.deadline {
        options = options.deadline(StartDeadline::within(Duration::from_millis(ms)));
    }
    if caller.has_token() {
        let token = CancellationToken::new();
        options = options.cancellation(token.clone());
        if caller.cancelled {
            token.cancel();
        } else if let Some(delay) = caller.fires {
            let clock = clock.clone();
            drop(tokio::spawn(async move {
                delay.pass(&clock).await;
                token.cancel();
            }));
        }
    }
    let mut call = shared.call_with(caller.key, options);
    match caller.style {
        Style::Await => Seen::Done(call.await),
        Style::Lazy(times) => {
            if let Poll::Ready(outcome) = poll!(&mut call) {
                return Seen::Done(outcome);
            }
            yields(times).await;
            Seen::Done(call.await)
        }
        Style::Abandon(delay) => {
            if let Poll::Ready(outcome) = poll!(&mut call) {
                return Seen::Done(outcome);
            }
            match select(call, Box::pin(delay.pass(&clock))).await {
                Either::Left((outcome, _)) => Seen::Done(outcome),
                Either::Right(_) => Seen::Left,
            }
        }
    }
}

async fn hear(shared: Shared, caller: Caller, clock: ManualClock, ledger: Ledger) -> Heard {
    let before = ledger.all().len();
    let seen = match tokio::spawn(call(shared, caller, clock)).await {
        Ok(seen) => seen,
        Err(error) => {
            let panic = error.into_panic();
            let message = panic.downcast_ref::<String>().cloned();
            match message {
                Some(message) if message.starts_with("the shared job panicked") => Seen::Panicked,
                _ => std::panic::resume_unwind(panic),
            }
        }
    };
    Heard {
        caller,
        seen,
        before,
    }
}

/// Which job each caller joined, for those that did not start their own.
fn joins(events: &[ControllerEvent]) -> HashMap<String, String> {
    let mut joined = HashMap::new();
    for event in events {
        if let ControllerEvent::CallCoalesced {
            job_id, caller_id, ..
        } = event
        {
            let before = joined.insert(caller_id.to_string(), job_id.to_string());
            assert_eq!(before, None, "{caller_id} joined twice");
        }
    }
    joined
}

/// Nobody joins a job whose end had been announced before it called.
fn check_not_cached(heard: &Heard, job: &str, events: &[ControllerEvent]) {
    let over = events[..heard.before].iter().any(|event| match event {
        ControllerEvent::JobFinished { job_id, .. }
        | ControllerEvent::JobRejected { job_id, .. } => job_id.to_string() == job,
        _ => false,
    });
    assert!(!over, "{:?} joined {job}, which had ended", heard.caller);
}

/// What the caller saw is what became of its job, or something of its own.
fn check(heard: &Heard, job: &str, told: &Told) {
    let Heard { caller, seen, .. } = heard;
    let context = format!("{caller:?} of job {job} saw {seen:?}, told {told:?}");
    let outcome = told.outcome();
    let rejected = |reason| assert!(told.rejected.contains(&reason), "{context}");
    match seen {
        Seen::Done(Ok(key)) => {
            assert_eq!(
                (*key, outcome),
                (caller.key, Some(JobOutcome::Succeeded)),
                "{context}"
            );
        }
        Seen::Done(Err(Error::Task(key))) => {
            assert_eq!(
                (**key, outcome),
                (caller.key, Some(JobOutcome::Failed)),
                "{context}"
            );
        }
        Seen::Panicked => assert_eq!(outcome, Some(JobOutcome::Panicked), "{context}"),
        Seen::Done(Err(Error::TimedOut { stage })) => {
            let its_own = *stage == TimeoutStage::QueueWait && caller.deadline.is_some();
            let stage = *stage;
            assert!(
                its_own || outcome == Some(JobOutcome::TimedOut { stage }),
                "{context}"
            );
        }
        Seen::Done(Err(Error::Cancelled { .. })) => {
            let shutdown = matches!(
                outcome,
                Some(JobOutcome::Cancelled {
                    cause: CancelCause::Shutdown,
                    ..
                })
            );
            assert!(caller.has_token() || shutdown, "{context}");
        }
        Seen::Done(Err(Error::QueueFull)) => rejected(RejectReason::QueueFull),
        Seen::Done(Err(Error::WaitingRoomFull)) => rejected(RejectReason::WaitingRoomFull),
        Seen::Done(Err(Error::Closed)) => rejected(RejectReason::Closed),
        Seen::Done(Err(Error::DeadlineUnreachable)) => {
            assert!(caller.deadline.is_some(), "{context}");
        }
        Seen::Done(Err(_)) => panic!("an outcome that no caller here may have: {context}"),
        Seen::Left => {}
    }
}

/// Every job ended once. One exception: the first caller's deadline can be
/// refused while others have joined, and their job then keeps its id, so that
/// id is rejected once for the first caller and finished once for the others.
fn check_jobs(ledger: &Ledger, callers: &HashMap<String, Caller>) {
    for (id, told) in ledger.jobs() {
        assert!(told.queued <= 1 && told.started <= 1, "{id}: {told:?}");
        let its_deadline =
            told.rejected == [RejectReason::DeadlineUnreachable] && callers[&id].deadline.is_some();
        let ends = told.finished.len() + told.rejected.len();
        let expected = if its_deadline && !told.finished.is_empty() {
            2
        } else {
            1
        };
        assert_eq!(ends, expected, "{id} did not end once: {told:?}");
    }
}

async fn quiet(limit: &RateController, meter: &Meter) {
    let idle = async {
        loop {
            let now = limit.snapshot();
            if (now.in_flight, now.queued, now.waiting_for_queue) == (0, 0, 0) {
                return;
            }
            tokio::task::yield_now().await;
        }
    };
    let idled = tokio::time::timeout(Duration::from_secs(30), idle).await;
    assert!(
        idled.is_ok(),
        "jobs outlived their callers: {:?}, {} at work",
        limit.snapshot(),
        meter.current()
    );
}

fn configure(dice: &mut Dice, clock: &ManualClock, ledger: &Ledger) -> (Config, RateController) {
    let concurrency = usize::try_from(dice.between(1, 3)).unwrap();
    let max_queued = usize::try_from(dice.below(5)).unwrap();
    let overflow = match dice.below(3) {
        0 => Overflow::Reject,
        1 => Overflow::UnboundedWait,
        _ => Overflow::Wait {
            max_waiting: usize::try_from(dice.below(5)).unwrap(),
        },
    };
    let mut builder = RateController::builder(concurrency)
        .max_queued(max_queued)
        .overflow(overflow)
        .clock(clock.clone())
        .on_event(ledger.listener());
    // Refused by `build` where nobody waits for queue room.
    let pre = dice.maybe_ms(4, 1, 8);
    let pre = pre.filter(|_| overflow != Overflow::Reject);
    let queue = dice.maybe_ms(4, 1, 8);
    let execution = dice.maybe_ms(3, 2, 8);
    if let Some(timeout) = pre {
        builder = builder.pre_admission_timeout(timeout);
    }
    if let Some(timeout) = queue {
        builder = builder.queue_wait_timeout(timeout);
    }
    if let Some(timeout) = execution {
        builder = builder.execution_timeout(timeout);
    }
    if let Some(period) = dice.maybe_ms(4, 1, 8) {
        builder = builder.graceful_shutdown_period(period);
    }
    let config = Config {
        concurrency,
        timed_execution: execution.is_some(),
    };
    (config, builder.build().unwrap())
}

async fn round(seed: u64) {
    let mut dice = Dice::new(seed);
    let clock = ManualClock::new();
    let ledger = Ledger::default();
    let (config, limit) = configure(&mut dice, &clock, &ledger);
    let (meter, ran) = (Meter::default(), Arc::new(AtomicU64::new(0)));
    let work = load(seed, config, clock.clone(), meter.clone(), Arc::clone(&ran));
    let shared = limit
        .wrap(work)
        .name("load")
        .share_job_by(ToString::to_string);
    let stop = Arc::new(AtomicBool::new(false));
    let time = tokio::spawn(keep_moving(clock.clone(), Arc::clone(&stop)));
    let mode = dice.below(5);
    let closer = {
        let (limit, clock, mut dice) = (limit.clone(), clock.clone(), dice.fork(2));
        tokio::spawn(async move {
            if mode > 1 {
                return;
            }
            Delay::Ms(dice.between(1, 20)).pass(&clock).await;
            limit.close(if mode == 0 {
                Shutdown::Drain
            } else {
                Shutdown::CancelPending
            });
        })
    };

    let mut producers = JoinSet::new();
    let mut callers = HashMap::new();
    for producer in 0..4_u64 {
        let mut dice = dice.fork(10 + producer);
        let mine: Vec<Caller> = (0..16)
            .map(|n| Caller::random(&mut dice, producer * 100 + n))
            .collect();
        callers.extend(mine.iter().map(|caller| (caller.name(), *caller)));
        let (shared, clock, ledger) = (shared.clone(), clock.clone(), ledger.clone());
        producers.spawn(async move {
            let mut calling = JoinSet::new();
            for caller in mine {
                match dice.below(5) {
                    0 => yields(dice.below(4)).await,
                    1 => Delay::Ms(dice.between(1, 3)).pass(&clock).await,
                    _ => {}
                }
                calling.spawn(hear(shared.clone(), caller, clock.clone(), ledger.clone()));
            }
            let mut heard = Vec::new();
            while let Some(done) = calling.join_next().await {
                heard.push(done.unwrap());
            }
            heard
        });
    }
    let mut heard = Vec::new();
    while let Some(done) = producers.join_next().await {
        heard.extend(done.unwrap());
    }
    // Every caller has its answer or has left, so nothing is left to run.
    quiet(&limit, &meter).await;
    closer.await.unwrap();
    limit.close(Shutdown::Drain);
    limit.closed().await;
    ledger.check_complete_at_close();
    assert_eq!(meter.current(), 0);
    assert_eq!(limit.snapshot().state, ControllerState::Closed);
    stop.store(true, Ordering::SeqCst);
    time.await.unwrap();

    check_jobs(&ledger, &callers);
    let events = ledger.all();
    let (joined, jobs) = (joins(&events), ledger.jobs());
    for each in &heard {
        let own = each.caller.name();
        let job = joined.get(&own);
        if let Some(job) = job {
            check_not_cached(each, job, &events);
        }
        let job = job.unwrap_or(&own);
        match jobs.get(job) {
            Some(told) => check(each, job, told),
            // A caller that left before its first poll answered told nothing.
            None => panic!("no event for {:?}", each.caller),
        }
    }
    let count = |wanted: fn(&Told) -> bool| {
        let many = jobs.values().filter(|told| wanted(told)).count();
        u64::try_from(many).unwrap()
    };
    let ran = ran.load(Ordering::SeqCst);
    let started = count(|told| told.started == 1);
    let finished_work = count(|told| {
        matches!(
            told.outcome(),
            Some(JobOutcome::Succeeded | JobOutcome::Failed | JobOutcome::Panicked)
        )
    });
    assert!(
        finished_work <= ran && ran <= started,
        "{ran} executions for {started} starts and {finished_work} finished"
    );
    assert!(meter.peak() <= config.concurrency, "{config:?}");
}

// JO-031 to JO-038, INV-1: callers join and leave one job, cancel and time
// out, and everyone who stays hears what became of it
#[test]
fn every_caller_hears_of_the_job_it_joined() {
    rounds(60, |seed| threads(4).block_on(round(seed)));
}
