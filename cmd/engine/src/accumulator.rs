//! The batch accumulator behind `limitful batch`: a deterministic state machine.
//!
//! Inputs are de-duplicated in first-seen order and flushed as one batch when
//! the quiet window passes, `max` distinct inputs are waiting, or the input
//! closes. One batch runs at a time; inputs that arrive meanwhile (backoff
//! included) form the next batch. Nothing is dropped.

use std::collections::HashSet;

use serde::Serialize;

use crate::action::BatchAction;
use crate::config::AccumulatorConfig;
use crate::error::{EngineError, EngineResult};
use crate::outcome::{JobResult, Outcome};
use crate::retry::RetryPolicy;
use crate::rng::Rng;

#[cfg(test)]
mod tests;

/// Counters for the end-of-run summary.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize)]
pub struct AccumulatorStats {
    /// Distinct inputs waiting for the next batch.
    pub pending: usize,
    /// `1` while a batch is running or awaiting a permit.
    pub running: usize,
    /// `1` while a batch waits out a retry delay.
    pub waiting_retry: usize,
    /// Batches that succeeded.
    pub done: usize,
    /// Batches that failed after all attempts (the stdin-mode exit code needs this).
    pub failed: usize,
    /// Batches reported as cancelled.
    pub cancelled: usize,
    /// Batches discarded while waiting to retry after a cancel.
    pub not_started: usize,
    /// Inputs dropped by `cancel` (announced: Ctrl+C discards the queue).
    pub discarded_items: usize,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Phase {
    AwaitingPermit,
    Running,
    Backoff { until: f64 },
    PermitDenied { until: f64 },
}

#[derive(Debug, Clone)]
struct Current {
    id: u32,
    items: Vec<String>,
    /// Attempts begun so far.
    attempt: u32,
    phase: Phase,
    last_outcome: Option<Outcome>,
}

/// Whether inputs are still accepted. Cancelling closes the input for good and
/// also forbids further retries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Intake {
    Open,
    Closed,
    Cancelled,
}

/// The accumulator state machine.
#[derive(Debug)]
pub struct Accumulator {
    window_ms: Option<f64>,
    max: usize,
    policy: RetryPolicy,
    permits: bool,
    rng: Rng,
    pending: Vec<String>,
    seen: HashSet<String>,
    last_input: f64,
    current: Option<Current>,
    next_batch: u32,
    clock: f64,
    intake: Intake,
    idled: bool,
    tally: AccumulatorStats,
}

impl Accumulator {
    /// Builds an accumulator from a validated config.
    ///
    /// # Errors
    /// When the config is invalid.
    pub fn new(config: &AccumulatorConfig) -> EngineResult<Self> {
        config.validate()?;
        Ok(Self {
            window_ms: config.window_ms,
            max: usize::try_from(config.max).unwrap_or(usize::MAX),
            policy: config
                .retry_policy
                .clone()
                .unwrap_or_else(RetryPolicy::once),
            permits: config.permits,
            rng: Rng::new(config.seed),
            pending: Vec::new(),
            seen: HashSet::new(),
            last_input: f64::NEG_INFINITY,
            current: None,
            next_batch: 0,
            clock: f64::NEG_INFINITY,
            intake: Intake::Open,
            idled: false,
            tally: AccumulatorStats::default(),
        })
    }

    /// Current counters.
    #[must_use]
    pub fn stats(&self) -> AccumulatorStats {
        let phase = self.current.as_ref().map(|c| c.phase);
        AccumulatorStats {
            pending: self.pending.len(),
            running: usize::from(matches!(
                phase,
                Some(Phase::Running | Phase::AwaitingPermit | Phase::PermitDenied { .. })
            )),
            waiting_retry: usize::from(matches!(phase, Some(Phase::Backoff { .. }))),
            ..self.tally
        }
    }

    /// A new input. A duplicate of something already waiting is absorbed, but
    /// any arrival (new or duplicate) restarts the quiet window.
    ///
    /// # Errors
    /// When the input is closed or `now` is not finite.
    pub fn add(&mut self, now: f64, item: &str) -> EngineResult<Vec<BatchAction>> {
        self.advance(now)?;
        if self.intake != Intake::Open {
            return Err(EngineError::new("cannot add an input: input is closed"));
        }
        self.last_input = self.clock;
        if self.seen.insert(item.to_owned()) {
            self.pending.push(item.to_owned());
        }
        Ok(self.settle())
    }

    /// Time passed: flushes a batch whose window elapsed, wakes a due retry.
    ///
    /// # Errors
    /// When `now` is not finite.
    pub fn tick(&mut self, now: f64) -> EngineResult<Vec<BatchAction>> {
        self.advance(now)?;
        Ok(self.settle())
    }

    /// No more input: whatever is waiting flushes.
    ///
    /// # Errors
    /// When `now` is not finite.
    pub fn close_input(&mut self, now: f64) -> EngineResult<Vec<BatchAction>> {
        self.advance(now)?;
        self.intake = Intake::Closed;
        Ok(self.settle())
    }

    /// An attempt of batch `batch` ended.
    ///
    /// # Errors
    /// When `batch` is not the running batch.
    pub fn batch_finished(
        &mut self,
        now: f64,
        batch: u32,
        outcome: Outcome,
    ) -> EngineResult<Vec<BatchAction>> {
        self.advance(now)?;
        let current = self.running_batch(batch)?;
        let (attempt, id) = (current.attempt, current.id);
        let mut out = Vec::new();
        let retry = (self.intake != Intake::Cancelled
            && self.policy.should_retry(attempt, outcome))
        .then(|| self.policy.delay_for(attempt, &mut self.rng));
        match (outcome, retry) {
            (Outcome::Cancelled, _) => self.finish(JobResult::Cancelled, Some(outcome), &mut out),
            (o, _) if o.is_success() => self.finish(JobResult::Success, Some(outcome), &mut out),
            (_, Some(delay_ms)) => {
                out.push(BatchAction::RetryScheduled {
                    batch: id,
                    failed_attempt: attempt,
                    next_attempt: attempt.saturating_add(1),
                    delay_ms,
                });
                if let Some(c) = self.current.as_mut() {
                    c.last_outcome = Some(outcome);
                    c.phase = Phase::Backoff {
                        until: self.clock + delay_ms,
                    };
                }
            }
            (_, None) => self.finish(JobResult::Failed, Some(outcome), &mut out),
        }
        out.extend(self.settle());
        Ok(out)
    }

    /// The provider granted the permit: the batch runs.
    ///
    /// # Errors
    /// When the batch is not awaiting a permit.
    pub fn permit_granted(&mut self, now: f64, batch: u32) -> EngineResult<Vec<BatchAction>> {
        self.advance(now)?;
        let current = self.awaiting_permit(batch)?;
        current.phase = Phase::Running;
        let mut out = vec![BatchAction::RunBatch {
            batch,
            attempt: current.attempt,
            items: current.items.clone(),
        }];
        out.extend(self.settle());
        Ok(out)
    }

    /// The provider refused: ask again after `retry_after_ms`.
    ///
    /// # Errors
    /// When the batch is not awaiting a permit or the delay is negative or not finite.
    pub fn permit_denied(
        &mut self,
        now: f64,
        batch: u32,
        retry_after_ms: f64,
    ) -> EngineResult<Vec<BatchAction>> {
        self.advance(now)?;
        if !(retry_after_ms.is_finite() && retry_after_ms >= 0.0) {
            return Err(EngineError::new(
                "retry_after_ms must be a non-negative number of milliseconds",
            ));
        }
        let until = self.clock + retry_after_ms;
        let current = self.awaiting_permit(batch)?;
        current.attempt = current.attempt.saturating_sub(1);
        current.phase = Phase::PermitDenied { until };
        Ok(self.settle())
    }

    /// Ctrl+C: discard what is waiting, close the input, never retry again.
    /// A running batch is reported by the host as `cancelled`.
    ///
    /// # Errors
    /// When `now` is not finite.
    pub fn cancel(&mut self, now: f64) -> EngineResult<Vec<BatchAction>> {
        self.advance(now)?;
        self.intake = Intake::Cancelled;
        self.tally.discarded_items += self.pending.len();
        self.pending.clear();
        self.seen.clear();
        let mut out = Vec::new();
        if matches!(
            self.current.as_ref().map(|c| c.phase),
            Some(Phase::Backoff { .. } | Phase::PermitDenied { .. })
        ) {
            self.finish(JobResult::NotStarted, None, &mut out);
        }
        out.extend(self.settle());
        Ok(out)
    }

    fn advance(&mut self, now: f64) -> EngineResult<()> {
        if !now.is_finite() {
            return Err(EngineError::new(
                "now must be a finite number of milliseconds",
            ));
        }
        self.clock = self.clock.max(now);
        Ok(())
    }

    fn running_batch(&self, batch: u32) -> EngineResult<&Current> {
        match &self.current {
            Some(c)
                if c.id == batch && matches!(c.phase, Phase::Running | Phase::AwaitingPermit) =>
            {
                Ok(c)
            }
            Some(c) if c.id == batch => {
                Err(EngineError::new(format!("batch {batch} is not running")))
            }
            _ => Err(EngineError::new(format!("unknown batch {batch}"))),
        }
    }

    fn awaiting_permit(&mut self, batch: u32) -> EngineResult<&mut Current> {
        let known = self.current.as_ref().is_some_and(|c| c.id == batch);
        match self.current.as_mut() {
            Some(c) if known && c.phase == Phase::AwaitingPermit => Ok(c),
            _ if known => Err(EngineError::new(format!(
                "batch {batch} is not awaiting a permit"
            ))),
            _ => Err(EngineError::new(format!("unknown batch {batch}"))),
        }
    }

    fn finish(&mut self, result: JobResult, outcome: Option<Outcome>, out: &mut Vec<BatchAction>) {
        let Some(c) = self.current.take() else {
            return;
        };
        match result {
            JobResult::Success => self.tally.done += 1,
            JobResult::Failed => self.tally.failed += 1,
            JobResult::Cancelled => self.tally.cancelled += 1,
            JobResult::NotStarted => self.tally.not_started += 1,
        }
        out.push(BatchAction::BatchDone {
            batch: c.id,
            result,
            attempts: c.attempt,
            last_outcome: outcome.or(c.last_outcome),
        });
    }

    fn ready(&self) -> bool {
        !self.pending.is_empty()
            && (self.pending.len() >= self.max
                || self.intake != Intake::Open
                || self
                    .window_ms
                    .is_some_and(|w| self.clock >= self.last_input + w))
    }

    /// Runs or requests the current batch's next attempt.
    fn begin_attempt(&mut self, out: &mut Vec<BatchAction>) {
        let permits = self.permits;
        let Some(c) = self.current.as_mut() else {
            return;
        };
        c.attempt += 1;
        if permits {
            c.phase = Phase::AwaitingPermit;
            out.push(BatchAction::RequestPermit {
                batch: c.id,
                attempt: c.attempt,
            });
        } else {
            c.phase = Phase::Running;
            out.push(BatchAction::RunBatch {
                batch: c.id,
                attempt: c.attempt,
                items: c.items.clone(),
            });
        }
    }

    fn settle(&mut self) -> Vec<BatchAction> {
        let mut out = Vec::new();
        let due = match self.current.as_ref().map(|c| c.phase) {
            Some(Phase::Backoff { until } | Phase::PermitDenied { until }) => self.clock >= until,
            _ => false,
        };
        if due {
            self.begin_attempt(&mut out);
        }
        if self.current.is_none() && self.intake != Intake::Cancelled && self.ready() {
            let take = self.max.min(self.pending.len());
            let items: Vec<String> = self.pending.drain(..take).collect();
            for item in &items {
                self.seen.remove(item);
            }
            let id = self.next_batch;
            self.next_batch += 1;
            self.current = Some(Current {
                id,
                items,
                attempt: 0,
                phase: Phase::Running,
                last_outcome: None,
            });
            self.begin_attempt(&mut out);
        }
        self.arm_timer(&mut out);
        let empty = self.current.is_none() && self.pending.is_empty();
        if self.intake != Intake::Open && empty && !self.idled {
            self.idled = true;
            out.push(BatchAction::Idle);
        }
        out
    }

    fn arm_timer(&self, out: &mut Vec<BatchAction>) {
        let wake = match self.current.as_ref().map(|c| c.phase) {
            Some(Phase::Backoff { until } | Phase::PermitDenied { until }) => Some(until),
            Some(_) => None,
            None if self.pending.is_empty() || self.intake == Intake::Cancelled => None,
            None => self.window_ms.map(|w| self.last_input + w),
        };
        if let Some(at_ms) = wake.filter(|&t| t > self.clock) {
            out.push(BatchAction::WaitUntil { at_ms });
        }
    }
}
