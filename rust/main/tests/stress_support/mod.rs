//! Seeded choices, rounds with a time limit, and the event ledger of the
//! randomized stress tests.
//!
//! Every choice of a round comes from its seed. A failure prints the seed;
//! `LIMITFUL_STRESS_SEED=<seed>` runs that round alone, and
//! `LIMITFUL_STRESS_BASE=<n>` moves all seeds, for runs that look for more. The
//! schedule of the threads does not follow from the seed, so a replay may need
//! several tries.
#![allow(
    dead_code,
    unreachable_pub,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic
)]

pub mod jobs;

use std::{
    collections::HashMap,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use limitful::{
    CancelStage, ControllerEvent, ControllerState, JobOutcome, ManualClock, RejectReason,
    TimeoutStage,
};

use crate::common::{MS, within};

/// The limit of one round. Far more than any round needs: it turns a hang into
/// a failure.
const ROUND: Duration = Duration::from_secs(60);

/// A small seeded generator (splitmix64).
#[derive(Clone)]
pub struct Dice(u64);

impl Dice {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    /// A generator of its own for part `part` of the round.
    pub fn fork(&self, part: u64) -> Self {
        Self(Self(self.0 ^ part.wrapping_mul(0xA24B_AED4_963E_E407)).next())
    }

    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A number below `bound`, which is at least 1.
    pub fn below(&mut self, bound: u64) -> u64 {
        self.next() % bound
    }

    /// A number from `low` to `high`, both included.
    pub fn between(&mut self, low: u64, high: u64) -> u64 {
        low + self.below(high - low + 1)
    }

    /// True once in `n` on average.
    pub fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }

    /// Some duration of `low` to `high` milliseconds, once in `n`.
    pub fn maybe_ms(&mut self, n: u64, low: u64, high: u64) -> Option<Duration> {
        let ms = self.between(low, high);
        self.one_in(n).then(|| Duration::from_millis(ms))
    }
}

/// Runs `round` for `count` seeds, each under a time limit on threads of its
/// own, and names the seed of the round that failed.
pub fn rounds(count: u64, round: impl Fn(u64) + Send + Sync + 'static) {
    let number = |name: &str| std::env::var(name).ok().and_then(|n| n.parse().ok());
    let base: u64 = number("LIMITFUL_STRESS_BASE").unwrap_or(0);
    let seeds = match number("LIMITFUL_STRESS_SEED") {
        Some(seed) => vec![seed],
        None => (1..=count).map(|n| base.wrapping_add(n)).collect(),
    };
    let round = Arc::new(round);
    for seed in seeds {
        let round = Arc::clone(&round);
        let ran = catch_unwind(AssertUnwindSafe(|| within(ROUND, move || round(seed))));
        if let Err(panic) = ran {
            eprintln!("stress round failed: LIMITFUL_STRESS_SEED={seed}");
            resume_unwind(panic);
        }
    }
}

/// A panic of the test's own, which no hook reports and which can be told apart
/// from a panic of the library.
pub struct Boom(pub u64);

pub fn boom(id: u64) -> ! {
    resume_unwind(Box::new(Boom(id)))
}

/// Keeps `clock` moving, one millisecond at a time, until `stop` is set.
pub async fn keep_moving(clock: ManualClock, stop: Arc<AtomicBool>) {
    while !stop.load(Ordering::SeqCst) {
        clock.advance(MS).await;
        tokio::task::yield_now().await;
    }
}

pub async fn yields(times: u64) {
    for _ in 0..times {
        tokio::task::yield_now().await;
    }
}

/// Every event of a controller, in the order of delivery.
#[derive(Clone, Default)]
pub struct Ledger(Arc<Mutex<Vec<ControllerEvent>>>);

/// What the events said about one job id.
#[derive(Debug, Default, Clone)]
pub struct Told {
    pub queued: u32,
    pub started: u32,
    pub finished: Vec<JobOutcome>,
    pub rejected: Vec<RejectReason>,
}

impl Told {
    pub fn outcome(&self) -> Option<JobOutcome> {
        self.finished.first().copied()
    }
}

impl Ledger {
    pub fn note(&self, event: &ControllerEvent) {
        self.0.lock().unwrap().push(event.clone());
    }

    pub fn listener(&self) -> impl Fn(&ControllerEvent) + Send + Sync + 'static {
        let ledger = self.clone();
        move |event| ledger.note(event)
    }

    pub fn all(&self) -> Vec<ControllerEvent> {
        self.0.lock().unwrap().clone()
    }

    pub fn jobs(&self) -> HashMap<String, Told> {
        let mut jobs: HashMap<String, Told> = HashMap::new();
        for event in self.0.lock().unwrap().iter() {
            match event {
                ControllerEvent::JobQueued { job_id, .. } => {
                    jobs.entry(job_id.to_string()).or_default().queued += 1;
                }
                ControllerEvent::JobStarted { job_id, .. } => {
                    jobs.entry(job_id.to_string()).or_default().started += 1;
                }
                ControllerEvent::JobFinished {
                    job_id, outcome, ..
                } => {
                    let told = jobs.entry(job_id.to_string()).or_default();
                    told.finished.push(*outcome);
                }
                ControllerEvent::JobRejected { job_id, reason, .. } => {
                    let told = jobs.entry(job_id.to_string()).or_default();
                    told.rejected.push(*reason);
                }
                _ => {}
            }
        }
        jobs
    }

    /// Every job that was told about ended once, started at most once, and
    /// its outcome fits whether it started.
    pub fn check_lifecycles(&self) {
        for (id, told) in self.jobs() {
            assert!(told.queued <= 1, "{id} queued twice: {told:?}");
            assert!(told.started <= 1, "{id} started twice: {told:?}");
            let ends = told.finished.len() + told.rejected.len();
            assert_eq!(ends, 1, "{id} did not end exactly once: {told:?}");
            if !told.rejected.is_empty() {
                assert_eq!((told.queued, told.started), (0, 0), "{id}: {told:?}");
                continue;
            }
            let started = match told.finished[0] {
                JobOutcome::Succeeded | JobOutcome::Failed | JobOutcome::Panicked => true,
                JobOutcome::Cancelled { stage, .. } => stage == CancelStage::Executing,
                JobOutcome::TimedOut { stage } => stage == TimeoutStage::Execution,
                _ => panic!("{id}: an unknown outcome {told:?}"),
            };
            assert_eq!(told.started == 1, started, "{id}: {told:?}");
        }
    }

    /// To be called when `closed()` has just resolved: the listeners have heard
    /// of the end of every job that they heard was accepted, and of `Closed`.
    /// Jobs may share an id, as the attempts of a retry do.
    pub fn check_complete_at_close(&self) {
        for (id, told) in self.jobs() {
            let accepted = told.queued.max(told.started) as usize;
            assert!(
                told.finished.len() >= accepted,
                "{id} was accepted and had not ended when `closed()` resolved: {told:?}"
            );
        }
        let closed = self.0.lock().unwrap().iter().any(|event| {
            matches!(
                event,
                ControllerEvent::ControllerStateChanged {
                    to: ControllerState::Closed,
                    ..
                }
            )
        });
        assert!(
            closed,
            "`closed()` resolved before the listeners heard of it"
        );
    }
}
