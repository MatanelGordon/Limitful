//! What ends an item other than its batch: its caller leaving, time, and a
//! shutdown.

use super::{
    compensation::CompensationReason,
    state::{Due, Effects, State, announce},
    submit::Settled,
};
use crate::{CancelCause, CancelStage, ControllerState, Shutdown, TimeoutStage, error::Refusal};

impl<I, T, E> State<I, T, E>
where
    I: Send + 'static,
{
    /// Answers every caller of a running batch that is still waiting. The batch
    /// itself is not touched.
    fn dismiss(
        &mut self,
        batch: u64,
        refusal: &Refusal,
        cause: CancelCause,
        reason: CompensationReason,
        effects: &mut Effects<I>,
    ) {
        let Some(running) = self.running.get_mut(&batch) else {
            return;
        };
        for member in &mut running.members {
            let Some(slot) = member.slot.take() else {
                continue;
            };
            self.located.remove(&member.seq);
            self.hub
                .push(|| announce(member.job_id.clone(), refusal, cause));
            let settled = Settled::Done(Err(refusal.clone().widen()));
            effects.wakers.extend(slot.settle(settled));
        }
        running.reason = Some(running.reason.map_or(reason, |old| old.max(reason)));
    }

    /// The caller of item `seq` cancelled or went away, wherever the item is.
    pub(super) fn withdraw(&mut self, seq: u64, effects: &mut Effects<I>) {
        let cancelled = |stage| Refusal::Cancelled { stage };
        if let Some(entry) = self.take_waiting(seq) {
            let refusal = cancelled(CancelStage::PreAdmission);
            self.answer(entry, refusal, CancelCause::Caller, effects);
        } else if let Some(entry) = self.take_queued(seq) {
            let refusal = cancelled(CancelStage::Queued);
            self.answer(entry, refusal, CancelCause::Caller, effects);
        } else if let Some((batch, position)) = self.located.remove(&seq) {
            let Some(running) = self.running.get_mut(&batch) else {
                return;
            };
            let member = running.members.get_mut(position);
            let Some((slot, job_id)) =
                member.and_then(|member| Some((member.slot.take()?, member.job_id.clone())))
            else {
                return;
            };
            let refusal = cancelled(CancelStage::Executing);
            self.hub
                .push(|| announce(job_id, &refusal, CancelCause::Caller));
            effects
                .wakers
                .extend(slot.settle(Settled::Done(Err(refusal.widen()))));
            let gave_up = CompensationReason::CallersGaveUp;
            running.reason = Some(running.reason.map_or(gave_up, |old| old.max(gave_up)));
        }
    }

    /// Acts on every moment that is over: before now, or up to and including
    /// now when `inclusive`. Returns whether an item left the queue or the
    /// waiting room.
    ///
    /// Each change first ends what was over before it, so that it takes no room
    /// from what arrives; what is due exactly now may still start now, and ends
    /// only after the batches of this moment are formed.
    pub(super) fn expire(&mut self, inclusive: bool, effects: &mut Effects<I>) -> bool {
        let timed_out = |stage| Refusal::TimedOut { stage };
        let mut removed = false;
        while let Some(&(at, due)) = self.timers.first() {
            if at > self.now || (at == self.now && !inclusive) {
                break;
            }
            self.timers.remove(&(at, due));
            match due {
                Due::Item(seq) => {
                    // The timer is already gone, so the entries are taken directly.
                    if let Some(entry) = self.waiting.remove(&seq) {
                        // A start deadline is the queue-wait guarantee wherever
                        // the item waits; only the stage timeout is its own stage.
                        let stage = if entry.start_by == Some(at) {
                            TimeoutStage::QueueWait
                        } else {
                            TimeoutStage::PreAdmission
                        };
                        self.answer(entry, timed_out(stage), CancelCause::Caller, effects);
                        removed = true;
                    } else if let Some(entry) = self.unqueue(seq) {
                        let refusal = timed_out(TimeoutStage::QueueWait);
                        self.answer(entry, refusal, CancelCause::Caller, effects);
                        removed = true;
                    }
                }
                Due::Callers(batch) => {
                    let refusal = timed_out(TimeoutStage::Execution);
                    let reason = CompensationReason::CallersGaveUp;
                    self.dismiss(batch, &refusal, CancelCause::Caller, reason, effects);
                }
                Due::Batch(batch) => {
                    let refusal = timed_out(TimeoutStage::Execution);
                    let reason = CompensationReason::BatchTimedOut;
                    self.dismiss(batch, &refusal, CancelCause::Caller, reason, effects);
                }
            }
        }
        removed
    }

    /// Begins or escalates a shutdown.
    pub(super) fn shut(&mut self, mode: Shutdown, effects: &mut Effects<I>) {
        use ControllerState::{Cancelling, Created, Draining, Running};
        self.phase = match (self.phase, mode) {
            (Created | Running, Shutdown::Drain) => Draining,
            (Created | Running | Draining, Shutdown::CancelPending) => Cancelling,
            _ => return,
        };
        // Nobody waits for room in a queue that takes nothing more.
        for (seq, entry) in std::mem::take(&mut self.waiting) {
            self.forget_timer(seq, &entry);
            self.answer(entry, Refusal::Closed, CancelCause::Shutdown, effects);
        }
        if self.phase == Cancelling {
            self.cancel_everything(effects);
        }
    }

    fn cancel_queue(&mut self, effects: &mut Effects<I>) {
        let count = self.queue.len();
        for (_, entry) in self.take_head(count) {
            let refusal = Refusal::Cancelled {
                stage: CancelStage::Queued,
            };
            self.answer(entry, refusal, CancelCause::Shutdown, effects);
        }
    }

    /// `CancelPending`: queued items are cancelled, and every running batch is
    /// signalled and its callers answered.
    fn cancel_everything(&mut self, effects: &mut Effects<I>) {
        self.cancel_queue(effects);
        let refusal = Refusal::Cancelled {
            stage: CancelStage::Executing,
        };
        let batches: Vec<u64> = self.running.keys().copied().collect();
        for batch in batches {
            let reason = CompensationReason::InstanceCancelled;
            self.dismiss(batch, &refusal, CancelCause::Shutdown, reason, effects);
        }
        let tokens = self.running.values().map(|running| running.token.clone());
        effects.tokens.extend(tokens);
        // A task still waiting for its controller has nothing left to run.
        let admitting = self.admitting.as_ref().map(|(_, token)| token.clone());
        effects.tokens.extend(admitting);
    }
}
