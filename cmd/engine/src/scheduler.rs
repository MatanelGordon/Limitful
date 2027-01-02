//! The job scheduler behind `each` and `retry`: a deterministic state machine.
//!
//! Every method takes the clock value `now` (milliseconds) and returns the
//! decisions the host must carry out. Nothing here sleeps, spawns or reads a
//! system clock.

use std::collections::{BTreeMap, BTreeSet};

use serde::Serialize;

use crate::action::Action;
use crate::clock::{check_delay, check_now};
use crate::config::{Limits, SchedulerConfig};
use crate::error::{EngineError, EngineResult};
use crate::outcome::{JobResult, Outcome};
use crate::rate::{RateSpec, RateWindow};
use crate::retry::RetryPolicy;
use crate::rng::Rng;

#[cfg(test)]
mod tests;

/// Counters for the end-of-run summary (`3 done, 1 running, 6 not started`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
pub struct SchedulerStats {
    /// Waiting for a slot.
    pub queued: usize,
    /// Holding a slot (including jobs awaiting a permit).
    pub running: usize,
    /// Waiting out a retry delay (holding no slot).
    pub waiting_retry: usize,
    /// Finished with success.
    pub done: usize,
    /// Finished as failed.
    pub failed: usize,
    /// Finished as cancelled.
    pub cancelled: usize,
    /// Discarded before (re)starting.
    pub not_started: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Phase {
    Queued,
    AwaitingPermit,
    Running,
    Waiting,
}

#[derive(Debug, Clone)]
struct Job {
    group: Option<usize>,
    policy: Option<usize>,
    /// Attempts begun so far (the current one included while it runs).
    attempt: u32,
    phase: Phase,
    /// Position in the global first-come-first-served order while queued.
    seq: u64,
    /// When a waiting job re-enters admission.
    wake_at: f64,
    last_outcome: Option<Outcome>,
}

/// Fixed behaviour switches from the config.
#[derive(Debug, Clone, Copy)]
struct Options {
    keep_going: bool,
    permits: bool,
}

/// Whether the host may still submit jobs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Intake {
    Open,
    Closed,
}

/// Whether new attempts may still begin (`stopped_launching` and Ctrl+C end it for good).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Launching {
    Allowed,
    Stopped,
}

/// Order-preserving key for a non-negative-or-negative finite `f64`.
fn time_key(t: f64) -> u64 {
    let bits = t.to_bits();
    if bits >> 63 == 1 {
        !bits
    } else {
        bits | (1 << 63)
    }
}

fn to_usize(v: u32) -> usize {
    usize::try_from(v).unwrap_or(usize::MAX)
}

fn parse_index(value: i32, len: usize, what: &str) -> EngineResult<Option<usize>> {
    if value == -1 {
        return Ok(None);
    }
    usize::try_from(value)
        .ok()
        .filter(|&i| i < len)
        .map(Some)
        .ok_or_else(|| {
            EngineError::new(format!(
                "unknown {what} index {value} ({len} configured); use -1 for none"
            ))
        })
}

fn group_id(group: Option<usize>) -> i32 {
    group.map_or(-1, |g| i32::try_from(g).unwrap_or(i32::MAX))
}

/// The scheduler state machine.
#[derive(Debug)]
pub struct Scheduler {
    max_concurrency: usize,
    max_groups: Vec<usize>,
    max_rate: Option<RateSpec>,
    concurrency: usize,
    group_limits: Vec<usize>,
    rate: Option<RateWindow>,
    policies: Vec<RetryPolicy>,
    options: Options,
    rng: Rng,
    jobs: BTreeMap<u32, Job>,
    /// Index 0 holds jobs without a group; group `g` is index `g + 1`.
    queues: Vec<BTreeSet<(u64, u32)>>,
    /// `(due time, failure sequence, job)`: same-instant wakeups keep failure order.
    waiting: BTreeSet<(u64, u64, u32)>,
    next_failure: u64,
    running: usize,
    group_running: Vec<usize>,
    next_seq: u64,
    clock: f64,
    intake: Intake,
    launching: Launching,
    idled: bool,
    permit_block_until: f64,
    tally: SchedulerStats,
}

impl Scheduler {
    /// Builds a scheduler from a validated config.
    ///
    /// # Errors
    /// When the config is invalid.
    pub fn new(config: &SchedulerConfig) -> EngineResult<Self> {
        config.validate()?;
        let max_groups: Vec<usize> = config
            .groups
            .iter()
            .map(|g| to_usize(g.concurrency))
            .collect();
        let concurrency = to_usize(config.concurrency);
        Ok(Self {
            max_concurrency: concurrency,
            concurrency,
            group_limits: max_groups.clone(),
            group_running: vec![0; max_groups.len()],
            queues: vec![BTreeSet::new(); max_groups.len() + 1],
            max_groups,
            max_rate: config.rate,
            rate: config.rate.map(RateWindow::new),
            policies: config.retry_policies.clone(),
            options: Options {
                keep_going: config.keep_going,
                permits: config.permits,
            },
            rng: Rng::new(config.seed),
            jobs: BTreeMap::new(),
            waiting: BTreeSet::new(),
            next_failure: 0,
            running: 0,
            next_seq: 0,
            clock: f64::NEG_INFINITY,
            intake: Intake::Open,
            launching: Launching::Allowed,
            idled: false,
            permit_block_until: f64::NEG_INFINITY,
            tally: SchedulerStats::default(),
        })
    }

    /// Current counters.
    #[must_use]
    pub fn stats(&self) -> SchedulerStats {
        SchedulerStats {
            queued: self.queues.iter().map(BTreeSet::len).sum(),
            running: self.running,
            waiting_retry: self.waiting.len(),
            ..self.tally
        }
    }

    /// A new job. `group` and `retry_policy` are indexes into the config, or -1 for none.
    ///
    /// # Errors
    /// On an unknown group or policy index, a duplicate live job id, a closed
    /// input, or a non-finite `now`.
    pub fn submit(
        &mut self,
        now: f64,
        job: u32,
        group: i32,
        retry_policy: i32,
    ) -> EngineResult<Vec<Action>> {
        self.advance(now)?;
        if self.is_closed() {
            return Err(EngineError::new(format!(
                "cannot submit job {job}: input is closed"
            )));
        }
        if self.jobs.contains_key(&job) {
            return Err(EngineError::new(format!("job {job} is already submitted")));
        }
        let group = parse_index(group, self.group_limits.len(), "group")?;
        let policy = parse_index(retry_policy, self.policies.len(), "retry policy")?;
        let mut out = Vec::new();
        if self.is_stopped() {
            self.tally.not_started += 1;
            out.push(Action::JobDone {
                job,
                result: JobResult::NotStarted,
                attempts: 0,
                last_outcome: None,
            });
        } else {
            self.jobs.insert(
                job,
                Job {
                    group,
                    policy,
                    attempt: 0,
                    phase: Phase::Queued,
                    seq: 0,
                    wake_at: 0.0,
                    last_outcome: None,
                },
            );
            self.enqueue(job);
        }
        self.settle(&mut out);
        Ok(out)
    }

    /// An attempt ended.
    ///
    /// # Errors
    /// When the job is unknown or not running.
    pub fn job_finished(
        &mut self,
        now: f64,
        job: u32,
        outcome: Outcome,
    ) -> EngineResult<Vec<Action>> {
        self.advance(now)?;
        let (attempt, policy) = self.holding_slot(job)?;
        self.release_slot(job);
        let mut out = Vec::new();
        match outcome {
            Outcome::Cancelled => self.finish(job, JobResult::Cancelled, Some(outcome), &mut out),
            o if o.is_success() => self.finish(job, JobResult::Success, Some(outcome), &mut out),
            _ => {
                let delay = self.retry_delay(policy, attempt, outcome);
                if let Some(delay_ms) = delay {
                    out.push(Action::RetryScheduled {
                        job,
                        failed_attempt: attempt,
                        next_attempt: attempt.saturating_add(1),
                        delay_ms,
                    });
                    self.wait_out_retry(job, delay_ms, outcome);
                } else {
                    self.finish(job, JobResult::Failed, Some(outcome), &mut out);
                    if !self.options.keep_going && !self.is_stopped() {
                        self.launching = Launching::Stopped;
                        out.push(Action::StoppedLaunching);
                        self.discard_pending(&mut out);
                    }
                }
            }
        }
        self.settle(&mut out);
        Ok(out)
    }

    /// The synchronization provider granted the permit; the job may start.
    ///
    /// # Errors
    /// When the job is not awaiting a permit.
    pub fn permit_granted(&mut self, now: f64, job: u32) -> EngineResult<Vec<Action>> {
        self.advance(now)?;
        let entry = self.awaiting_permit(job)?;
        entry.phase = Phase::Running;
        let (attempt, group) = (entry.attempt, group_id(entry.group));
        let mut out = vec![Action::Start {
            job,
            attempt,
            group,
        }];
        self.settle(&mut out);
        Ok(out)
    }

    /// The provider refused. The job returns to its place in the queue and
    /// nothing is requested again before `retry_after_ms` has passed.
    ///
    /// # Errors
    /// When the job is not awaiting a permit or `retry_after_ms` is negative or not finite.
    pub fn permit_denied(
        &mut self,
        now: f64,
        job: u32,
        retry_after_ms: f64,
    ) -> EngineResult<Vec<Action>> {
        self.advance(now)?;
        let retry_after_ms = check_delay(retry_after_ms, "retry_after_ms")?;
        self.awaiting_permit(job)?;
        self.release_slot(job);
        if let Some(rate) = self.rate.as_mut() {
            rate.refund(job);
        }
        self.permit_block_until = self.permit_block_until.max(self.clock + retry_after_ms);
        let mut out = Vec::new();
        if let Some(entry) = self.jobs.get_mut(&job) {
            entry.attempt = entry.attempt.saturating_sub(1);
            entry.phase = Phase::Queued;
        }
        if self.is_stopped() {
            self.finish(job, JobResult::NotStarted, None, &mut out);
        } else if let Some(entry) = self.jobs.get(&job) {
            let key = (entry.seq, job);
            let queue = Self::queue_index(entry.group);
            if let Some(q) = self.queues.get_mut(queue) {
                q.insert(key);
            }
        }
        self.settle(&mut out);
        Ok(out)
    }

    /// The host changes the effective limits (loose synchronization). Values are
    /// clamped to `1..=configured`: a limit never drops to zero and never rises
    /// above what was configured.
    ///
    /// # Errors
    /// When more group limits are given than groups exist, or a rate is given
    /// but none was configured.
    pub fn set_limits(&mut self, now: f64, limits: &Limits) -> EngineResult<Vec<Action>> {
        self.advance(now)?;
        if let Some(groups) = &limits.groups {
            if groups.len() > self.group_limits.len() {
                return Err(EngineError::new(format!(
                    "set_limits gave {} group limits but only {} groups exist",
                    groups.len(),
                    self.group_limits.len()
                )));
            }
        }
        let rate = match (&limits.rate, self.max_rate) {
            (Some(spec), Some(max)) => Some(spec.clamped_to(&max)?),
            (Some(_), None) => {
                return Err(EngineError::new(
                    "set_limits gave a rate but no rate was configured",
                ))
            }
            (None, _) => None,
        };
        if let Some(c) = limits.concurrency {
            self.concurrency = to_usize(c).clamp(1, self.max_concurrency);
        }
        if let Some(groups) = &limits.groups {
            for (i, &g) in groups.iter().enumerate() {
                if let (Some(slot), Some(&max)) =
                    (self.group_limits.get_mut(i), self.max_groups.get(i))
                {
                    *slot = to_usize(g).clamp(1, max);
                }
            }
        }
        if let (Some(spec), Some(window)) = (rate, self.rate.as_mut()) {
            window.set_spec(spec);
        }
        let mut out = Vec::new();
        self.settle(&mut out);
        Ok(out)
    }

    /// The host's timer fired (or any time passed): wakes retries that are due.
    ///
    /// # Errors
    /// When `now` is not finite.
    pub fn tick(&mut self, now: f64) -> EngineResult<Vec<Action>> {
        self.advance(now)?;
        let mut out = Vec::new();
        self.settle(&mut out);
        Ok(out)
    }

    /// No more jobs will be submitted.
    ///
    /// # Errors
    /// When `now` is not finite.
    pub fn close_input(&mut self, now: f64) -> EngineResult<Vec<Action>> {
        self.advance(now)?;
        self.intake = Intake::Closed;
        let mut out = Vec::new();
        self.settle(&mut out);
        Ok(out)
    }

    /// Ctrl+C: discard everything queued or waiting, start nothing more, and
    /// close the input. Running jobs are reported by the host as `cancelled`.
    ///
    /// # Errors
    /// When `now` is not finite.
    pub fn cancel_all(&mut self, now: f64) -> EngineResult<Vec<Action>> {
        self.advance(now)?;
        self.launching = Launching::Stopped;
        self.intake = Intake::Closed;
        let mut out = Vec::new();
        self.discard_pending(&mut out);
        self.settle(&mut out);
        Ok(out)
    }

    fn is_closed(&self) -> bool {
        self.intake == Intake::Closed
    }

    fn is_stopped(&self) -> bool {
        self.launching == Launching::Stopped
    }

    fn advance(&mut self, now: f64) -> EngineResult<()> {
        let now = check_now(now)?;
        self.clock = self.clock.max(now);
        // Retries that became due while the host was busy re-enter the queue
        // before anything this event enqueues (first come, first served).
        self.wake_due();
        Ok(())
    }

    fn queue_index(group: Option<usize>) -> usize {
        group.map_or(0, |g| g + 1)
    }

    fn holding_slot(&self, job: u32) -> EngineResult<(u32, Option<usize>)> {
        match self.jobs.get(&job) {
            Some(j) if matches!(j.phase, Phase::Running | Phase::AwaitingPermit) => {
                Ok((j.attempt, j.policy))
            }
            Some(_) => Err(EngineError::new(format!("job {job} is not running"))),
            None => Err(EngineError::new(format!("unknown job {job}"))),
        }
    }

    fn awaiting_permit(&mut self, job: u32) -> EngineResult<&mut Job> {
        match self.jobs.get_mut(&job) {
            Some(j) if j.phase == Phase::AwaitingPermit => Ok(j),
            Some(_) => Err(EngineError::new(format!(
                "job {job} is not awaiting a permit"
            ))),
            None => Err(EngineError::new(format!("unknown job {job}"))),
        }
    }

    fn release_slot(&mut self, job: u32) {
        self.running = self.running.saturating_sub(1);
        let group = self.jobs.get(&job).and_then(|j| j.group);
        if let Some(count) = group.and_then(|g| self.group_running.get_mut(g)) {
            *count = count.saturating_sub(1);
        }
    }

    /// Puts a job at the back of its group queue (normal admission, D-015).
    fn enqueue(&mut self, job: u32) {
        let seq = self.next_seq;
        self.next_seq += 1;
        if let Some(entry) = self.jobs.get_mut(&job) {
            entry.seq = seq;
            entry.phase = Phase::Queued;
            let queue = Self::queue_index(entry.group);
            if let Some(q) = self.queues.get_mut(queue) {
                q.insert((seq, job));
            }
        }
    }

    fn retry_delay(
        &mut self,
        policy: Option<usize>,
        attempt: u32,
        outcome: Outcome,
    ) -> Option<f64> {
        let policy = policy.and_then(|i| self.policies.get(i))?;
        if self.is_stopped() || !policy.should_retry(attempt, outcome) {
            return None;
        }
        Some(policy.delay_for(attempt, &mut self.rng))
    }

    /// The slot is already released; park the job until its delay passes.
    fn wait_out_retry(&mut self, job: u32, delay_ms: f64, outcome: Outcome) {
        let wake_at = self.clock + delay_ms;
        if let Some(entry) = self.jobs.get_mut(&job) {
            entry.last_outcome = Some(outcome);
            entry.wake_at = wake_at;
            entry.phase = Phase::Waiting;
        }
        if delay_ms > 0.0 {
            let failure = self.next_failure;
            self.next_failure += 1;
            self.waiting.insert((time_key(wake_at), failure, job));
        } else {
            self.enqueue(job);
        }
    }

    fn finish(
        &mut self,
        job: u32,
        result: JobResult,
        outcome: Option<Outcome>,
        out: &mut Vec<Action>,
    ) {
        let Some(entry) = self.jobs.remove(&job) else {
            return;
        };
        match result {
            JobResult::Success => self.tally.done += 1,
            JobResult::Failed => self.tally.failed += 1,
            JobResult::Cancelled => self.tally.cancelled += 1,
            JobResult::NotStarted => self.tally.not_started += 1,
        }
        out.push(Action::JobDone {
            job,
            result,
            attempts: entry.attempt,
            last_outcome: outcome.or(entry.last_outcome),
        });
    }

    /// Every queued and waiting job becomes `not_started`, oldest first.
    fn discard_pending(&mut self, out: &mut Vec<Action>) {
        let mut queued: Vec<(u64, u32)> = self.queues.iter().flatten().copied().collect();
        queued.sort_unstable();
        for queue in &mut self.queues {
            queue.clear();
        }
        let waiting: Vec<u32> = std::mem::take(&mut self.waiting)
            .into_iter()
            .map(|(_, _, job)| job)
            .collect();
        for job in queued.into_iter().map(|(_, job)| job).chain(waiting) {
            self.finish(job, JobResult::NotStarted, None, out);
        }
    }

    /// After every event: wake due retries, start what may start, arm the timer, detect idle.
    fn settle(&mut self, out: &mut Vec<Action>) {
        self.wake_due();
        let rate_wait = self.pump(out);
        self.arm_timer(rate_wait, out);
        self.check_idle(out);
    }

    fn wake_due(&mut self) {
        while let Some(&(key, failure, job)) = self.waiting.first() {
            if self.jobs.get(&job).is_some_and(|j| j.wake_at > self.clock) {
                break;
            }
            self.waiting.remove(&(key, failure, job));
            self.enqueue(job);
        }
    }

    /// The globally longest-waiting job whose group is below its limit (D-186).
    fn pick(&self) -> Option<(usize, u64, u32)> {
        self.queues
            .iter()
            .enumerate()
            .filter(|&(q, _)| {
                q == 0
                    || self
                        .group_running
                        .get(q - 1)
                        .zip(self.group_limits.get(q - 1))
                        .is_some_and(|(r, l)| r < l)
            })
            .filter_map(|(q, set)| set.first().map(|&(seq, job)| (q, seq, job)))
            .min_by_key(|&(_, seq, _)| seq)
    }

    /// Starts every job that may start now; returns when the rate limit frees up, if it blocked.
    fn pump(&mut self, out: &mut Vec<Action>) -> Option<f64> {
        if self.is_stopped() {
            return None;
        }
        loop {
            if self.running >= self.concurrency || self.clock < self.permit_block_until {
                return None;
            }
            let (queue, seq, job) = self.pick()?;
            if let Some(until) = self.rate.as_mut().and_then(|r| r.blocked_until(self.clock)) {
                return Some(until);
            }
            if let Some(q) = self.queues.get_mut(queue) {
                q.remove(&(seq, job));
            }
            self.begin_attempt(job, out);
        }
    }

    fn begin_attempt(&mut self, job: u32, out: &mut Vec<Action>) {
        let Some(entry) = self.jobs.get_mut(&job) else {
            return;
        };
        entry.attempt += 1;
        let (attempt, group) = (entry.attempt, entry.group);
        self.running += 1;
        if let Some(count) = group.and_then(|g| self.group_running.get_mut(g)) {
            *count += 1;
        }
        if let Some(rate) = self.rate.as_mut() {
            rate.record(self.clock, job);
        }
        let group = group_id(group);
        if self.options.permits {
            entry.phase = Phase::AwaitingPermit;
            out.push(Action::RequestPermit {
                job,
                attempt,
                group,
            });
        } else {
            entry.phase = Phase::Running;
            out.push(Action::Start {
                job,
                attempt,
                group,
            });
        }
    }

    fn arm_timer(&self, rate_wait: Option<f64>, out: &mut Vec<Action>) {
        let retry_wake = self
            .waiting
            .first()
            .and_then(|&(_, _, job)| self.jobs.get(&job))
            .map(|j| j.wake_at);
        let has_queued = self.queues.iter().any(|q| !q.is_empty());
        let permit_wake =
            (has_queued && !self.is_stopped() && self.clock < self.permit_block_until)
                .then_some(self.permit_block_until);
        let earliest = [retry_wake, permit_wake, rate_wait]
            .into_iter()
            .flatten()
            .filter(|t| t.is_finite())
            .reduce(f64::min);
        if let Some(at_ms) = earliest {
            out.push(Action::WaitUntil { at_ms });
        }
    }

    fn check_idle(&mut self, out: &mut Vec<Action>) {
        let empty = self.running == 0
            && self.waiting.is_empty()
            && self.queues.iter().all(BTreeSet::is_empty);
        if self.is_closed() && empty && !self.idled {
            self.idled = true;
            out.push(Action::Idle);
        }
    }
}
