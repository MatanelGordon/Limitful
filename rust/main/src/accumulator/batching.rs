//! Forming, running and finishing batches: the part of the state that turns
//! queued items into calls of the batch function.

use std::sync::Arc;

use tokio::{runtime::Handle, time::Instant};
use tokio_util::sync::CancellationToken;

use super::{
    AccumulatorEvent, BatchReason,
    compensation::CompensationReason,
    correlate::Raw,
    plan::Planned,
    state::{Due, Effects, Launch, Limits, State, Work, earliest, fired, outcome_of},
    submit::{Late, Settled, Slot},
};
use crate::{CancelCause, CancelStage, ControllerState, Error, JobId, JobOutcome, error::Refusal};

/// An item inside a running batch.
pub(super) struct Member<T, E> {
    pub(super) seq: u64,
    pub(super) job_id: JobId,
    /// `Some` until the caller has its outcome.
    pub(super) slot: Option<Arc<Slot<T, E>>>,
    /// The runtime the item was handed over on.
    pub(super) runtime: Handle,
}

/// A batch that is formed and whose batch function has not returned.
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

/// Asked for each result that goes to a caller who still waits, with the
/// item's position in its batch, its id and the batch's id: what it returns
/// stays with the result until the caller has read it.
pub(super) type Keep<'a, T, E> = &'a mut dyn FnMut(usize, &JobId, &Arc<str>) -> Option<Late<T, E>>;

impl<I, T, E> State<I, T, E> {
    /// What the next batch would take from the queue now.
    pub(super) fn open_batch(&self) -> Planned {
        let whole = self.open.planned();
        let head = self.queue.first_key_value().map(|(seq, _)| *seq);
        let flushed = head.is_some_and(|head| self.flush_upto.is_some_and(|upto| head <= upto));
        // A flush takes what was handed over before it, and no more.
        let part = self.open.flushed();
        if whole.full.is_none() && flushed && part.count > 0 {
            part
        } else {
            whole
        }
    }
}

impl<I, T, E> State<I, T, E>
where
    I: Send + 'static,
{
    /// The batch at the head of the queue and why it may start now, if it may.
    pub(super) fn next(&self, limits: &Limits) -> Option<(BatchReason, Planned)> {
        let (&head_seq, head) = self.queue.first_key_value()?;
        let whole = self.open.planned();
        let covers = |upto: Option<u64>| upto.is_some_and(|upto| head_seq <= upto);
        let own = head.handed_over_at.checked_add(limits.interval);
        let window_ends = own.max(self.window_floor);
        if let Some(full) = whole.full {
            Some((full, whole))
        } else if covers(self.flush_upto) {
            Some((BatchReason::Flush, self.open_batch()))
        } else if self.phase == ControllerState::Draining {
            Some((BatchReason::Shutdown, whole))
        } else if window_ends.is_some_and(|at| at <= self.now) {
            Some((BatchReason::Interval, whole))
        } else if covers(self.backlog_upto) {
            // It waited for a batching slot, so it does not wait for a window.
            Some((BatchReason::Backlog, whole))
        } else {
            None
        }
    }

    /// Takes a batching slot for each batch that is due, while slots are free.
    ///
    /// Without a controller the batch is formed here, in the step that finds it
    /// due. With one, a task asks the controller first and the items stay
    /// queued meanwhile; one such task waits at a time.
    ///
    /// `preferred` is the runtime of a caller that is being polled right now,
    /// if this step comes from one: a runtime that is certainly being driven.
    pub(super) fn launch(
        &mut self,
        limits: &Limits,
        preferred: Option<&Handle>,
        effects: &mut Effects<I>,
    ) {
        while self.slots_held < limits.max_concurrent {
            if limits.gated {
                if self.admitting.is_some() || self.next(limits).is_none() {
                    return;
                }
                let Some(head) = self.queue.values().next() else {
                    return;
                };
                let runtime = preferred.unwrap_or(&head.runtime).clone();
                let admission = CancellationToken::new();
                self.tasks_started += 1;
                self.admitting = Some((self.tasks_started, admission.clone()));
                self.slots_held += 1;
                effects.launches.push(Launch {
                    task: self.tasks_started,
                    runtime,
                    work: Work::Admit(admission),
                });
                return;
            }
            let Some((claim, head)) = self.form(limits, effects) else {
                return;
            };
            self.tasks_started += 1;
            self.slots_held += 1;
            effects.launches.push(Launch {
                task: self.tasks_started,
                runtime: preferred.cloned().unwrap_or(head),
                work: Work::Run(claim),
            });
        }
    }

    /// Gives back a batching slot. What is queued at that moment while no slot
    /// was free, or waits for queue room, has waited for this one: it is a
    /// backlog, and starts at once.
    fn free_slot(&mut self, limits: &Limits) {
        if self.slots_held >= limits.max_concurrent {
            let waiting = self.waiting.keys().next_back().copied();
            let last = waiting.max(self.queue.keys().next_back().copied());
            if last.is_some() {
                self.backlog_upto = last;
            }
        }
        self.slots_held = self.slots_held.saturating_sub(1);
    }

    /// Gives back the batching slot of a task that formed no batch. No batch
    /// has run in it, so nothing queued has waited for one: it marks no
    /// backlog, and what is not due yet waits for its window.
    /// Whether `task` was still the one that asks: one whose wait was withdrawn
    /// holds nothing any more.
    pub(super) fn release(&mut self, task: u64) -> bool {
        let asking = self.admitting.as_ref().is_some_and(|(id, _)| *id == task);
        if asking {
            self.admitting = None;
            self.slots_held = self.slots_held.saturating_sub(1);
        }
        asking
    }

    /// Withdraws the wait for the controller once the queue has emptied: no
    /// credit is spent on nothing, and a drain does not wait for the
    /// controller. A cancel-pending shutdown has signalled the task itself, and
    /// waits for it.
    pub(super) fn withdraw_admission(&mut self, effects: &mut Effects<I>) {
        if !self.queue.is_empty() || self.phase == ControllerState::Cancelling {
            return;
        }
        if let Some((_, token)) = self.admitting.take() {
            effects.tokens.push(token);
            self.slots_held = self.slots_held.saturating_sub(1);
        }
    }

    /// Forms the batch that is due now for the task that the controller has
    /// admitted. With nothing due, the task's slot is given back.
    pub(super) fn claim(
        &mut self,
        limits: &Limits,
        task: u64,
        effects: &mut Effects<I>,
    ) -> Option<Claim<I>> {
        if self.admitting.as_ref().is_none_or(|(id, _)| *id != task) {
            return None;
        }
        if let Some((claim, _)) = self.form(limits, effects) {
            // The slot stays with the batch.
            self.admitting = None;
            // The controller serves again: its next busy moment is a new one.
            self.fresh_upto = 0;
            Some(claim)
        } else {
            self.release(task);
            None
        }
    }

    /// Forms the batch that is due now, if one is. Returns it with the runtime
    /// of its first item.
    fn form(&mut self, limits: &Limits, effects: &mut Effects<I>) -> Option<(Claim<I>, Handle)> {
        loop {
            let (reason, planned) = self.next(limits)?;
            // A token that fired is honoured here, even if its caller has not
            // been polled since: a cancelled item joins no batch.
            let members = self.queue.iter().take(planned.count);
            let cancelled: Vec<u64> = members
                .filter_map(|(seq, entry)| fired(entry.cancellation.as_ref()).then_some(*seq))
                .collect();
            if cancelled.is_empty() {
                return self.start_batch(limits, planned, reason, effects);
            }
            for seq in cancelled {
                if let Some(entry) = self.take_queued(seq) {
                    let refusal = Refusal::Cancelled {
                        stage: CancelStage::Queued,
                    };
                    self.answer(entry, refusal, CancelCause::Caller, effects);
                }
            }
        }
    }

    /// Removes the planned items from the queue and makes them a running batch.
    fn start_batch(
        &mut self,
        limits: &Limits,
        planned: Planned,
        reason: BatchReason,
        effects: &mut Effects<I>,
    ) -> Option<(Claim<I>, Handle)> {
        let carried_from = self.queue.len() > planned.count && planned.exceeded;
        let taken = self.take_head(planned.count);
        let head = taken.first().map(|(_, entry)| entry.runtime.clone())?;
        self.batches_formed += 1;
        let batch = self.batches_formed;
        let id: Arc<str> = format!("{}-{batch}", limits.name).into();
        let weight = limits.bounds.weight.map(|_| planned.weight);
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
        // From now on each caller waits for the batch's timeouts, if it has any.
        let due = earliest(callers_expire, expires);

        let mut inputs = Vec::with_capacity(taken.len());
        let mut members = Vec::with_capacity(taken.len());
        for (seq, entry) in taken {
            self.located.insert(seq, (batch, members.len()));
            effects.wakers.extend(entry.slot.schedule(due));
            members.push(Member {
                seq,
                job_id: entry.job_id,
                slot: Some(entry.slot),
                runtime: entry.runtime,
            });
            inputs.push(entry.input);
        }
        let size = members.len();
        self.hub.push(|| AccumulatorEvent::BatchStarted {
            batch_id: id.to_string(),
            size,
            reason,
        });
        if planned.full.is_some() {
            self.hub
                .push(|| AccumulatorEvent::MaxBatch { weight, size });
        }
        if let (true, Some(carried)) = (carried_from, self.queue.values().next()) {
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
        let claim = Claim {
            batch,
            inputs,
            token,
            total_weight: weight,
        };
        Some((claim, head))
    }

    /// Where else the task of batch `batch` can start: the runtime of its
    /// member at `position`, with that item's number.
    pub(super) fn member_runtime(&self, batch: u64, position: usize) -> Option<(u64, Handle)> {
        let members = &self.running.get(&batch)?.members;
        let member = members.get(position)?;
        Some((member.seq, member.runtime.clone()))
    }

    /// Where else a task that asks the controller can start: the runtime of the
    /// queued item at `position` of the batch it would form, with that item's
    /// number.
    pub(super) fn queued_runtime(&self, position: usize) -> Option<(u64, Handle)> {
        let mut planned = self.queue.iter().take(self.open.planned().count);
        let (seq, entry) = planned.nth(position)?;
        Some((*seq, entry.runtime.clone()))
    }

    /// Fails the batch at the head of the queue with `refusal`: the controller
    /// refused to run it. That also ends a backlog: no batch ran. What is left
    /// gets a [fresh window](Self::give_fresh_window).
    pub(super) fn refuse_batch(
        &mut self,
        limits: &Limits,
        refusal: &Refusal,
        effects: &mut Effects<I>,
    ) {
        let Some((_, planned)) = self.next(limits) else {
            return;
        };
        let batch = self.take_head(planned.count);
        let oldest = batch.first().map(|(seq, _)| *seq);
        for (_, entry) in batch {
            self.answer(entry, refusal.clone(), CancelCause::Shutdown, effects);
        }
        self.backlog_upto = None;
        self.give_fresh_window(limits, oldest);
    }

    /// After a batch that was refused, or whose admission panicked, what is
    /// still queued or waiting gets one interval before it is asked for again.
    /// Without it, callers that have used their window would be due as they
    /// enter the queue, and one busy moment would fail them all. A batch whose
    /// `oldest` item has had that interval gives no second one unless a batch
    /// has been formed since, so a controller that goes on refusing does not
    /// hold the waiting room for ever.
    fn give_fresh_window(&mut self, limits: &Limits, oldest: Option<u64>) {
        if oldest.is_none_or(|oldest| oldest <= self.fresh_upto) {
            return;
        }
        let waiting = self.waiting.keys().next_back();
        let Some(last) = waiting.max(self.queue.keys().next_back()).copied() else {
            return;
        };
        self.fresh_upto = last;
        self.window_floor = self.now.checked_add(limits.interval);
        self.rearm = true;
    }

    /// Tells every queued and waiting caller its next moment again after a
    /// fresh window was given: theirs may be over, and they may have seen it.
    /// Put off until nothing else drives the queue, so that a run of refused
    /// full batches costs one pass and not one for each.
    pub(super) fn rearm_callers(&mut self, limits: &Limits, effects: &mut Effects<I>) {
        let driven = self.admitting.is_some() || self.slots_held >= limits.max_concurrent;
        if !self.rearm || driven {
            return;
        }
        self.rearm = false;
        for entry in self.waiting.values() {
            let due = self.waiting_due(entry);
            effects.wakers.extend(entry.slot.schedule(due));
        }
        for (&seq, entry) in &self.queue {
            effects
                .wakers
                .extend(entry.slot.schedule(self.wake_at(seq)));
        }
    }

    /// A function behind the controller panicked while `task` asked it to
    /// admit the batch at the head of the queue: the callers of that batch see
    /// the panic, and the slot goes back. It ends a backlog as a refusal does.
    pub(super) fn panic_admission(
        &mut self,
        limits: &Limits,
        task: u64,
        message: &Arc<str>,
        effects: &mut Effects<I>,
    ) {
        if self.admitting.as_ref().is_none_or(|(id, _)| *id != task) {
            return;
        }
        let mut oldest = None;
        if let Some((_, planned)) = self.next(limits) {
            for (seq, entry) in self.take_head(planned.count) {
                oldest = oldest.or(Some(seq));
                let job_id = entry.job_id;
                let outcome = JobOutcome::Panicked;
                self.hub
                    .push(|| AccumulatorEvent::ItemFinished { job_id, outcome });
                let settled = Settled::Panicked(Arc::clone(message));
                let waker = entry.slot.settle_returning(settled, Box::new(entry.input));
                effects.wakers.extend(waker);
                effects.progress = true;
            }
        }
        self.backlog_upto = None;
        self.release(task);
        self.give_fresh_window(limits, oldest);
    }

    /// Fails the queued items up to number `upto` with `refusal`: their batch
    /// is due, and each of them was handed over on a runtime that is gone.
    pub(super) fn refuse_upto(&mut self, upto: u64, refusal: &Refusal, effects: &mut Effects<I>) {
        while let Some(seq) = self.queue.keys().next().copied().filter(|seq| *seq <= upto) {
            if let Some(entry) = self.take_queued(seq) {
                self.answer(entry, refusal.clone(), CancelCause::Shutdown, effects);
            }
        }
    }

    /// Delivers a finished batch's outcomes and frees its slot. Returns what was
    /// produced for callers that had already left.
    ///
    /// `keep` is asked for each result that goes to a caller who still waits:
    /// what it returns stays with that result until the caller has read it.
    pub(super) fn finish_batch(
        &mut self,
        limits: &Limits,
        batch: u64,
        results: Vec<Raw<T, E>>,
        ok: bool,
        keep: Keep<'_, T, E>,
        effects: &mut Effects<I>,
    ) -> Leftover<T, E> {
        effects.progress = true;
        let Some(running) = self.running.remove(&batch) else {
            return Leftover {
                batch_id: Arc::from(""),
                reason: CompensationReason::CallersGaveUp,
                items: Vec::new(),
                _orphans: results,
            };
        };
        self.free_slot(limits);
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
            // What the batch did for this caller is undone if the result is
            // never read; what is kept for compensation below already is.
            let late = match kept {
                None => keep(position, &member.job_id, &running.id),
                Some(_) => None,
            };
            let job_id = member.job_id.clone();
            self.hub
                .push(|| AccumulatorEvent::ItemFinished { job_id, outcome });
            effects.wakers.extend(slot.settle_keeping(settled, late));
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

    /// The task that ran this batch is gone without an outcome. The batch ends
    /// here for every caller still waiting, each with what `outcome` returns.
    pub(super) fn abandon(
        &mut self,
        limits: &Limits,
        batch: u64,
        outcome: &dyn Fn() -> Raw<T, E>,
        effects: &mut Effects<I>,
    ) -> Leftover<T, E> {
        let size = self
            .running
            .get(&batch)
            .map_or(0, |each| each.members.len());
        let results = (0..size).map(|_| outcome()).collect();
        self.finish_batch(limits, batch, results, false, &mut |_, _, _| None, effects)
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
