//! One randomly chosen job, every way a caller can submit and leave one, and
//! what its caller and the events may say about it afterwards.

use std::{
    future::pending,
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};

use futures::{
    future::{Either, select},
    poll,
};
use limitful::{
    CancelCause, CancellationToken, Clock, Controller, Error, JobOptions, JobOutcome, ManualClock,
    RejectReason, StartDeadline, TimeoutStage,
};
use tokio::task::JoinError;

use super::{Boom, Dice, Told, boom, yields};
use crate::common::Meter;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Work {
    Succeed,
    Fail,
    Yields(u64),
    Sleep(u64),
    Panic(u64),
    Forever,
}

#[derive(Debug, Clone, Copy)]
pub enum Delay {
    Yields(u64),
    Ms(u64),
}

impl Delay {
    pub fn any(dice: &mut Dice) -> Self {
        if dice.one_in(2) {
            Self::Yields(dice.below(12))
        } else {
            Self::Ms(dice.between(1, 8))
        }
    }

    pub async fn pass(self, clock: &ManualClock) {
        match self {
            Self::Yields(times) => yields(times).await,
            Self::Ms(ms) => {
                let until = clock.now() + Duration::from_millis(ms);
                clock.sleep_until(until).await;
            }
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub enum Style {
    /// `run_with`, awaited.
    Run,
    /// Polled once, left alone for a while, then awaited.
    Lazy(u64),
    /// Polled once and dropped after a while, unless it ended first.
    Abandon(Delay),
    Spawn,
    SpawnCancel(Delay),
    /// The handle is dropped at once.
    Detach,
    Wrapped,
    /// A wrapped call that refuses a queued duplicate of its key.
    Deduplicated(u8),
}

#[derive(Debug, Clone, Copy)]
pub struct Job {
    pub id: u64,
    pub priority: Option<i32>,
    pub deadline: Option<u64>,
    pub cost: Option<u32>,
    pub fires: Option<Delay>,
    pub work: Work,
    pub style: Style,
}

impl Job {
    /// A random job. Work that never ends is given only to a job that something
    /// will end: its token, its caller, or `execution_ends_it`.
    pub fn random(dice: &mut Dice, id: u64, execution_ends_it: bool) -> Self {
        let style = match dice.below(10) {
            0 | 1 => Style::Run,
            2 => Style::Lazy(dice.below(10)),
            3 => Style::Abandon(Delay::any(dice)),
            4 | 5 => Style::Spawn,
            6 => Style::SpawnCancel(Delay::any(dice)),
            7 => Style::Detach,
            8 => Style::Wrapped,
            _ => Style::Deduplicated(u8::try_from(dice.below(3)).unwrap()),
        };
        let fires = dice.one_in(4).then(|| Delay::any(dice));
        let work = match dice.below(12) {
            0 | 1 => Work::Fail,
            3..=5 => Work::Yields(dice.below(8)),
            6..=8 => Work::Sleep(dice.between(1, 6)),
            9 => Work::Panic(dice.below(4)),
            10 => Work::Forever,
            _ => Work::Succeed,
        };
        let ended = execution_ends_it
            || fires.is_some()
            || matches!(style, Style::Abandon(_) | Style::SpawnCancel(_));
        Self {
            id,
            priority: dice
                .one_in(3)
                .then(|| i32::try_from(dice.below(5)).unwrap() - 2),
            deadline: dice.one_in(6).then(|| dice.between(0, 10)),
            cost: None,
            fires,
            work: if work == Work::Forever && !ended {
                Work::Yields(2)
            } else {
                work
            },
            style,
        }
    }

    /// Whether anything but a shutdown may cancel it.
    fn caller_may_cancel(&self) -> bool {
        self.fires.is_some() || matches!(self.style, Style::Abandon(_) | Style::SpawnCancel(_))
    }
}

/// What the caller of a job saw.
#[derive(Debug)]
pub enum Seen {
    Done(Result<u64, Error<u64>>),
    Panicked,
    /// The caller left: a dropped future or a dropped handle.
    Left,
}

pub struct Report {
    pub job: Job,
    pub seen: Seen,
    /// How often its work began. Read it after the controller has closed: the
    /// work of a job whose caller left may still begin after `drive` returned.
    pub ran: Arc<AtomicU32>,
}

#[derive(Clone)]
pub struct World {
    pub clock: ManualClock,
    /// Counts all the work of the round.
    pub meter: Meter,
    /// Counts the work of one group, where a round has groups.
    pub group: Meter,
}

async fn work(job: Job, world: World, ran: Arc<AtomicU32>) -> Result<u64, u64> {
    ran.fetch_add(1, Ordering::SeqCst);
    let clock = world.clock.clone();
    let inside = async move {
        match job.work {
            Work::Succeed => Ok(job.id),
            Work::Fail => Err(job.id),
            Work::Yields(times) => {
                yields(times).await;
                Ok(job.id)
            }
            Work::Sleep(ms) => {
                Delay::Ms(ms).pass(&clock).await;
                Ok(job.id)
            }
            Work::Panic(times) => {
                yields(times).await;
                boom(job.id)
            }
            Work::Forever => pending().await,
        }
    };
    world.group.measure(world.meter.measure(inside)).await
}

async fn submit<C>(limit: C, job: Job, world: World, ran: Arc<AtomicU32>) -> Seen
where
    C: Controller + Send + Sync + 'static,
{
    let mut options = JobOptions::new().id(job.id.to_string());
    if let Some(priority) = job.priority {
        options = options.priority(priority);
    }
    if let Some(ms) = job.deadline {
        options = options.deadline(StartDeadline::within(Duration::from_millis(ms)));
    }
    if let Some(cost) = job.cost {
        options = options.cost(cost);
    }
    if let Some(delay) = job.fires {
        let token = CancellationToken::new();
        options = options.cancellation(token.clone());
        let clock = world.clock.clone();
        drop(tokio::spawn(async move {
            delay.pass(&clock).await;
            token.cancel();
        }));
    }
    let clock = world.clock.clone();
    let future = work(job, world.clone(), Arc::clone(&ran));
    match job.style {
        Style::Run => Seen::Done(limit.run_with(options, future).await),
        Style::Lazy(times) => {
            let mut run = pin!(limit.run_with(options, future));
            if let std::task::Poll::Ready(outcome) = poll!(run.as_mut()) {
                return Seen::Done(outcome);
            }
            yields(times).await;
            Seen::Done(run.await)
        }
        Style::Abandon(delay) => {
            let mut run = Box::pin(limit.run_with(options, future));
            if let std::task::Poll::Ready(outcome) = poll!(run.as_mut()) {
                return Seen::Done(outcome);
            }
            match select(run, pin!(delay.pass(&clock))).await {
                Either::Left((outcome, _)) => Seen::Done(outcome),
                Either::Right(_) => Seen::Left,
            }
        }
        Style::Spawn => Seen::Done(limit.spawn_with(options, future).await),
        Style::SpawnCancel(delay) => {
            let handle = limit.spawn_with(options, future);
            delay.pass(&clock).await;
            handle.cancel();
            Seen::Done(handle.await)
        }
        Style::Detach => {
            limit.spawn_with(options, future).detach();
            Seen::Left
        }
        Style::Wrapped => {
            let call = limit.wrap(move |job| work(job, world.clone(), Arc::clone(&ran)));
            Seen::Done(call.call_with(job, options).await)
        }
        Style::Deduplicated(key) => {
            let call = limit
                .wrap(move |job| work(job, world.clone(), Arc::clone(&ran)))
                .name("deduplicated")
                .deduplicate_by(move |_| key.to_string());
            Seen::Done(call.call_with(job, options).await)
        }
    }
}

/// Submits the job from a task of its own and waits for what its caller sees.
/// A panic that is not the job's own fails the test.
pub async fn drive<C>(limit: C, job: Job, world: World) -> Report
where
    C: Controller + Send + Sync + 'static,
{
    let ran = Arc::new(AtomicU32::new(0));
    let seen = match tokio::spawn(submit(limit, job, world, Arc::clone(&ran))).await {
        Ok(seen) => seen,
        Err(error) => own_panic(error, job.id),
    };
    Report { job, seen, ran }
}

fn own_panic(error: JoinError, id: u64) -> Seen {
    let panic = error.into_panic();
    match panic.downcast_ref::<Boom>() {
        Some(Boom(of)) if *of == id => Seen::Panicked,
        _ => std::panic::resume_unwind(panic),
    }
}

/// What the controller of a round can answer besides success and failure.
#[derive(Debug, Clone, Copy, Default)]
#[allow(clippy::struct_excessive_bools, reason = "one switch per answer")]
pub struct Allowed {
    pub queue_full: bool,
    pub waiting_room_full: bool,
    pub pre_admission: bool,
    pub queue_wait: bool,
    pub execution: bool,
    /// A cost that the configuration of the moment cannot hold.
    pub invalid: bool,
    /// A dynamic controller that refuses a key, or has no place for a group.
    pub refused_groups: bool,
}

/// The caller's outcome and the events tell the same story, and it is one that
/// this round allows. `ran` is read again after the controller has closed, for
/// the jobs whose caller left.
pub fn check(report: &Report, told: Option<&Told>, allowed: Allowed) {
    let Report { job, seen, ran } = report;
    let ran = ran.load(Ordering::SeqCst);
    let told = told.unwrap_or_else(|| panic!("no event for {job:?}, which saw {seen:?}"));
    let context = format!("{job:?} saw {seen:?}, ran {ran}, told {told:?}");
    assert!(ran <= 1, "work ran twice: {context}");
    if told.started == 0 {
        assert_eq!(ran, 0, "work ran without a start: {context}");
    }
    let outcome = told.outcome();
    let rejected = |reason| assert_eq!(told.rejected, [reason], "{context}");
    let shutdown_unless_the_caller_did = || {
        if !job.caller_may_cancel() {
            assert!(
                !matches!(
                    outcome,
                    Some(JobOutcome::Cancelled {
                        cause: CancelCause::Caller,
                        ..
                    })
                ),
                "cancelled by a caller that never did: {context}"
            );
        }
    };
    shutdown_unless_the_caller_did();
    match outcome {
        Some(JobOutcome::TimedOut { stage }) => {
            let configured = match stage {
                TimeoutStage::PreAdmission => allowed.pre_admission,
                TimeoutStage::QueueWait => allowed.queue_wait || job.deadline.is_some(),
                TimeoutStage::Execution => allowed.execution,
            };
            assert!(configured, "a timeout nobody asked for: {context}");
        }
        Some(JobOutcome::Panicked) => assert!(matches!(job.work, Work::Panic(_)), "{context}"),
        _ => {}
    }
    match seen {
        Seen::Done(Ok(value)) => {
            assert_eq!(
                (*value, ran, outcome),
                (job.id, 1, Some(JobOutcome::Succeeded)),
                "{context}"
            );
        }
        Seen::Done(Err(Error::Task(value))) => {
            assert_eq!(
                (*value, ran, outcome),
                (job.id, 1, Some(JobOutcome::Failed)),
                "{context}"
            );
        }
        Seen::Panicked => {
            assert_eq!((ran, outcome), (1, Some(JobOutcome::Panicked)), "{context}");
        }
        Seen::Done(Err(Error::TimedOut { stage })) => {
            let stage = *stage;
            assert_eq!(outcome, Some(JobOutcome::TimedOut { stage }), "{context}");
        }
        Seen::Done(Err(Error::Cancelled { stage })) => {
            assert!(
                matches!(outcome, Some(JobOutcome::Cancelled { stage: said, .. }) if said == *stage),
                "{context}"
            );
        }
        Seen::Done(Err(Error::QueueFull)) => {
            assert!(allowed.queue_full, "{context}");
            rejected(RejectReason::QueueFull);
        }
        Seen::Done(Err(Error::WaitingRoomFull)) => {
            assert!(allowed.waiting_room_full, "{context}");
            rejected(RejectReason::WaitingRoomFull);
        }
        Seen::Done(Err(Error::Closed)) => rejected(RejectReason::Closed),
        Seen::Done(Err(Error::DeadlineUnreachable)) => {
            assert!(job.deadline.is_some(), "{context}");
            rejected(RejectReason::DeadlineUnreachable);
        }
        Seen::Done(Err(Error::AlreadyQueued { .. })) => {
            assert!(matches!(job.style, Style::Deduplicated(_)), "{context}");
            rejected(RejectReason::AlreadyQueued);
        }
        Seen::Done(Err(Error::InvalidJobOptions { .. })) => {
            assert!(allowed.invalid, "{context}");
            rejected(RejectReason::InvalidJobOptions);
        }
        Seen::Done(Err(Error::UnmatchedGroup { .. })) => {
            assert!(allowed.refused_groups, "{context}");
            rejected(RejectReason::UnmatchedGroup);
        }
        Seen::Done(Err(Error::GroupCapacityReached { .. })) => {
            assert!(allowed.refused_groups, "{context}");
            rejected(RejectReason::GroupCapacityReached);
        }
        Seen::Done(Err(_)) => panic!("an outcome that no job here may have: {context}"),
        Seen::Left => {}
    }
}
