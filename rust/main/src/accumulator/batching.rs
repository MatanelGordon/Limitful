//! Forming, running and finishing batches: the part of the state that turns
//! queued items into calls of the batch function.

use std::sync::Arc;

use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use super::{
    AccumulatorEvent, BatchReason,
    compensation::CompensationReason,
    correlate::Raw,
    plan::Planned,
    state::{Due, Effects, Entry, Limits, State, outcome_of},
    submit::{Settled, Slot},
};
use crate::{CancelCause, CancelStage, ControllerState, Error, JobId, JobOutcome, error::Refusal};

/// An item inside a running batch.
pub(super) struct Member<T, E> {
    pub(super) seq: u64,
    pub(super) job_id: JobId,
    /// `Some` until the caller has its outcome.
    pub(super) slot: Option<Arc<Slot<T, E>>>,
}

/// A batch whose batch function has been called and has not returned.
pub(super) struct Running<T, E> {
    pub(super) id: Arc<str>,
    pub(super) started: Instant,
    /// The lowest item number in the batch, for `flush`.
    pub(super) first_seq: u64,
    pub(super) token: CancellationToken,
    pub(super) members: Vec<Member<T, E>>,
    /// Why some callers did not get the batch's result, if any did not.
    pub(super) reason: Option<CompensationReason>,
    pub(super) callers_expire: Option<Instant>,
    pub(super) expires: Option<Instant>,
}

/// A formed batch, handed to the task that runs it.
pub(super) struct Claim<I> {
    pub(super) batch: u64,
    pub(super) inputs: Vec<I>,
    pub(super) token: CancellationToken,
    pub(super) total_weight: Option<u32>,
}

/// The batch at the head of the queue and whether it may close now.
pub(super) struct Next {
    pub(super) planned: Planned,
    pub(super) reason: Option<BatchReason>,
    window_ends: Option<Instant>,
}

/// Whether another batch task should start.
enum Readiness {
    Now,
    /// When the head item's window ends.
    At(Instant),
    Idle,
}

/// What a finished batch leaves for compensation: the outcomes of the items
/// whose callers did not receive them.
pub(super) struct Leftover<T, E> {
    pub(super) batch_id: Arc<str>,
    pub(super) reason: CompensationReason,
    /// Position in the batch, the item, and what the batch produced for it.
    pub(super) items: Vec<(usize, JobId, Raw<T, E>)>,
    /// Results that belong to no batch. They are only dropped, outside the lock.
    pub(super) _orphans: Vec<Raw<T, E>>,
}

impl<I, T, E> State<I, T, E> {
    /// The batch that starts at item `from`, or at the head of the queue.
    pub(super) fn next_batch(&self, limits: &Limits, from: Option<u64>) -> Option<Next> {
        let rest = match from {
            Some(seq) => self.queue.range(seq..),
            None => self.queue.range(..),
        };
        let (&head_seq, head) = rest.clone().next()?;
        let sized = from
            .is_none()
            .then(|| limits.bounds.plan_sized(self.queue.len()))
            .flatten();
        let mut planned = sized.unwrap_or_else(|| {
            limits
                .bounds
                .plan(rest.clone().map(|(_, entry)| entry.weight))
        });
        let window_ends = head.enqueued_at.checked_add(limits.interval);
        let flushed = self.flush_upto.filter(|upto| head_seq <= *upto);
        let reason = if planned.full.is_some() {
            planned.full
        } else if let Some(upto) = flushed {
            // A flush takes what was handed over before it, and no more.
            let before = rest.take_while(|(seq, _)| **seq <= upto);
            let (count, weight) = before.fold((0, 0_u32), |(count, weight), (_, entry)| {
                (count + 1, weight.saturating_add(entry.weight))
            });
            planned.count = count;
            planned.weight = weight;
            Some(BatchReason::Flush)
        } else if self.phase == ControllerState::Draining {
            Some(BatchReason::Shutdown)
        } else if window_ends.is_some_and(|at| at <= self.now) {
            Some(BatchReason::Interval)
        } else {
            None
        };
        Some(Next {
            planned,
            reason,
            window_ends,
        })
    }

    /// Whether the queue holds a batch that no started task will take.
    fn readiness(&self, limits: &Limits) -> Readiness {
        let mut from = None;
        for _ in 0..self.admitting.len() {
            let Some(next) = self.next_batch(limits, from) else {
                return Readiness::Idle;
            };
            if next.reason.is_none() {
                return Readiness::Idle;
            }
            let mut rest = match from {
                Some(seq) => self.queue.range(seq..),
                None => self.queue.range(..),
            };
            match rest.nth(next.planned.count) {
                Some((seq, _)) => from = Some(*seq),
                None => return Readiness::Idle,
            }
        }
        match self.next_batch(limits, from) {
            None => Readiness::Idle,
            Some(next) if next.reason.is_some() => Readiness::Now,
            Some(next) => next.window_ends.map_or(Readiness::Idle, Readiness::At),
        }
    }

    /// Takes a batching slot for each batch that is due, while slots are free.
    pub(super) fn launch(&mut self, limits: &Limits, effects: &mut Effects<I>) {
        self.window_at = None;
        if self.runtime.is_none() {
            return;
        }
        while self.slots_held < limits.max_concurrent {
            match self.readiness(limits) {
                Readiness::Now => {
                    self.tasks_started += 1;
                    let admission = CancellationToken::new();
                    self.admitting.insert(self.tasks_started, admission.clone());
                    self.slots_held += 1;
                    effects.launches.push((self.tasks_started, admission));
                }
                Readiness::At(at) => {
                    self.window_at = Some(at);
                    return;
                }
                Readiness::Idle => return,
            }
        }
    }

    /// Gives back the batching slot of a task that formed no batch.
    pub(super) fn release(&mut self, task: u64) {
        if self.admitting.remove(&task).is_some() {
            self.slots_held = self.slots_held.saturating_sub(1);
        }
    }

    /// Forms the batch that is due now, for the task whose turn it is. With
    /// nothing due, the task's slot is given back.
    pub(super) fn claim(
        &mut self,
        limits: &Limits,
        task: u64,
        effects: &mut Effects<I>,
    ) -> Option<Claim<I>> {
        loop {
            let due = self
                .next_batch(limits, None)
                .and_then(|next| Some((next.reason?, next)));
            let Some((reason, next)) = due else {
                self.release(task);
                return None;
            };
            // A token that fired is honoured here, even if its caller has not
            // been polled since: a cancelled item joins no batch.
            let fired = |entry: &Entry<I, T, E>| {
                let token = entry.cancellation.as_ref();
                token.is_some_and(CancellationToken::is_cancelled)
            };
            let members = self.queue.iter().take(next.planned.count);
            let cancelled: Vec<u64> = members
                .filter_map(|(seq, entry)| fired(entry).then_some(*seq))
                .collect();
            if cancelled.is_empty() {
                self.admitting.remove(&task);
                return Some(self.start_batch(limits, &next, reason));
            }
            for seq in cancelled {
                self.drop_cancelled(seq, effects);
            }
        }
    }

    /// Removes the planned items from the queue and makes them a running batch.
    fn start_batch(&mut self, limits: &Limits, next: &Next, reason: BatchReason) -> Claim<I> {
        self.batches_formed += 1;
        let batch = self.batches_formed;
        let id: Arc<str> = format!("{}-{batch}", limits.name).into();
        let size = next.planned.count;
        let weight = limits.bounds.weight.map(|_| next.planned.weight);
        let mut inputs = Vec::with_capacity(size);
        let mut members = Vec::with_capacity(size);
        while members.len() < size {
            let Some(seq) = self.queue.first_key_value().map(|(seq, _)| *seq) else {
                break;
            };
            let Some(entry) = self.take_queued(seq) else {
                break;
            };
            self.located.insert(seq, (batch, members.len()));
            members.push(Member {
                seq,
                job_id: entry.job_id,
                slot: Some(entry.slot),
            });
            inputs.push(entry.input);
        }
        let callers_expire = limits
            .item_execution_timeout
            .and_then(|limit| self.now.checked_add(limit));
        let expires = limits
            .batch_execution_timeout
            .and_then(|limit| self.now.checked_add(limit));
        self.timers
            .extend(callers_expire.map(|at| (at, Due::Callers(batch))));
        self.timers
            .extend(expires.map(|at| (at, Due::Batch(batch))));

        let size = members.len();
        self.hub.push(|| AccumulatorEvent::BatchStarted {
            batch_id: id.to_string(),
            size,
            reason,
        });
        if next.planned.full.is_some() {
            self.hub
                .push(|| AccumulatorEvent::MaxBatch { weight, size });
        }
        if let (true, Some(carried)) = (next.planned.exceeded, self.queue.values().next()) {
            self.hub.push(|| AccumulatorEvent::BatchExceeded {
                weight,
                carried_over: carried.job_id.clone(),
            });
        }
        let token = CancellationToken::new();
        let first_seq = members.first().map_or(0, |member| member.seq);
        self.running.insert(
            batch,
            Running {
                id,
                started: self.now,
                first_seq,
                token: token.clone(),
                members,
                reason: None,
                callers_expire,
                expires,
            },
        );
        Claim {
            batch,
            inputs,
            token,
            total_weight: weight,
        }
    }

    /// Removes the queued item `seq`, whose token has fired, before it can join a batch.
    fn drop_cancelled(&mut self, seq: u64, effects: &mut Effects<I>) {
        if let Some(entry) = self.take_queued(seq) {
            let refusal = Refusal::Cancelled {
                stage: CancelStage::Queued,
            };
            self.answer(entry, refusal, CancelCause::Caller, effects);
        }
    }

    /// Fails the batch at the head of the queue with `refusal`: the controller
    /// refused to run it.
    pub(super) fn refuse_batch(
        &mut self,
        limits: &Limits,
        refusal: &Refusal,
        effects: &mut Effects<I>,
    ) {
        let Some(next) = self.next_batch(limits, None) else {
            return;
        };
        if next.reason.is_none() {
            return;
        }
        for _ in 0..next.planned.count {
            let Some(seq) = self.queue.first_key_value().map(|(seq, _)| *seq) else {
                return;
            };
            if let Some(entry) = self.take_queued(seq) {
                self.answer(entry, refusal.clone(), CancelCause::Shutdown, effects);
            }
        }
    }

    /// Delivers a finished batch's outcomes and frees its slot. Returns what was
    /// produced for callers that had already left.
    pub(super) fn finish_batch(
        &mut self,
        batch: u64,
        results: Vec<Raw<T, E>>,
        ok: bool,
        effects: &mut Effects<I>,
    ) -> Leftover<T, E> {
        self.slots_held = self.slots_held.saturating_sub(1);
        effects.progress = true;
        let Some(running) = self.running.remove(&batch) else {
            return Leftover {
                batch_id: Arc::from(""),
                reason: CompensationReason::CallersGaveUp,
                items: Vec::new(),
                _orphans: results,
            };
        };
        if let Some(at) = running.callers_expire {
            self.timers.remove(&(at, Due::Callers(batch)));
        }
        if let Some(at) = running.expires {
            self.timers.remove(&(at, Due::Batch(batch)));
        }
        let mut reason = running.reason;
        let mut items = Vec::new();
        // One outcome per member by construction; a missing one still answers.
        let mut results = results.into_iter();
        for (position, member) in running.members.into_iter().enumerate() {
            let raw = results.next().unwrap_or_else(|| {
                Raw::Violation("the batch produced no outcome for this item".into())
            });
            self.located.remove(&member.seq);
            let Some(slot) = member.slot else {
                items.push((position, member.job_id, raw));
                continue;
            };
            let (settled, outcome, kept) = deliver(raw, &running.id);
            if let Some(Raw::Stopped(refusal)) = &kept {
                let stopped = match refusal {
                    Refusal::TimedOut { .. } => CompensationReason::BatchTimedOut,
                    _ => CompensationReason::InstanceCancelled,
                };
                reason = Some(reason.map_or(stopped, |old| old.max(stopped)));
            }
            let job_id = member.job_id.clone();
            self.hub
                .push(|| AccumulatorEvent::ItemFinished { job_id, outcome });
            effects.wakers.extend(slot.settle(settled));
            items.extend(kept.map(|raw| (position, member.job_id, raw)));
        }
        let duration = self.now.saturating_duration_since(running.started);
        self.hub.push(|| AccumulatorEvent::BatchFinished {
            batch_id: running.id.to_string(),
            ok,
            duration,
        });
        Leftover {
            batch_id: running.id,
            reason: reason.unwrap_or(CompensationReason::CallersGaveUp),
            items,
            _orphans: results.collect(),
        }
    }

    /// The task that ran this batch was dropped with its runtime. The batch
    /// ends here for every caller still waiting.
    pub(super) fn abandon(&mut self, batch: u64, effects: &mut Effects<I>) {
        let stopped = Refusal::Cancelled {
            stage: CancelStage::Executing,
        };
        let size = self
            .running
            .get(&batch)
            .map_or(0, |each| each.members.len());
        let results = (0..size).map(|_| Raw::Stopped(stopped.clone())).collect();
        // No runtime is left to run a compensation on, and a stopped batch
        // leaves no results behind.
        let _ = self.finish_batch(batch, results, false, effects);
    }
}

/// What a caller that is still waiting receives, how events name it, and the
/// outcome to keep for compensation when the caller did not get a result.
fn deliver<T, E>(raw: Raw<T, E>, batch_id: &str) -> (Settled<T, E>, JobOutcome, Option<Raw<T, E>>) {
    let failed = |error| (Settled::Done(Err(error)), JobOutcome::Failed, None);
    match raw {
        Raw::Completed(Ok(value)) => (Settled::Done(Ok(value)), JobOutcome::Succeeded, None),
        Raw::Completed(Err(error)) => failed(Error::Task(error)),
        Raw::Failed(error) => failed(Error::BatchFailed {
            batch_id: batch_id.to_owned(),
            error,
        }),
        Raw::Violation(reason) => failed(Error::ContractViolation {
            reason: reason.to_string(),
        }),
        Raw::Stopped(refusal) => (
            Settled::Done(Err(refusal.clone().widen())),
            outcome_of(&refusal, CancelCause::Shutdown),
            Some(Raw::Stopped(refusal)),
        ),
        Raw::Panicked(message) => (Settled::Panicked(message), JobOutcome::Panicked, None),
    }
}
