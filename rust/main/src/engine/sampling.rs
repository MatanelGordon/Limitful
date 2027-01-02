//! The concurrency sampler: when it is called, and what its value changes.

use std::panic::{AssertUnwindSafe, catch_unwind};

use tokio::time::Instant;

use super::{Effects, Engine, Gate, SampleContext, Sampler, State};
use crate::{CapacityReason, ControllerEvent, ControllerState};

/// Where the engine is with its samples.
#[derive(Default)]
pub(super) struct Sampling {
    started: bool,
    /// The first sample is being taken: nothing starts until it is known.
    pub(super) pending: bool,
    /// When the next sample is due.
    pub(super) next: Option<Instant>,
    /// Jobs that finished since the last sample.
    pub(super) completed: u64,
    pub(super) panics: u64,
}

impl Engine {
    /// Runs the sampler once before the first job, so its value applies from the
    /// start. This is not a change, so no event announces it.
    ///
    /// The sampler runs without the lock, so other jobs may be submitted
    /// meanwhile. None of them starts before the value is known: each follows
    /// the overflow policy like any job that cannot start at once, so it waits
    /// in the queue if the queue has room for it.
    pub(super) fn first_sample(&self) {
        let Some(sampler) = &self.sampler else { return };
        let context = {
            let mut state = self.lock();
            if state.sampling.started || state.phase == ControllerState::Closed {
                return;
            }
            state.sampling.started = true;
            state.sampling.pending = true;
            state.sample_context()
        };
        let sampled = self.call_sampler(sampler, context);
        self.commit(|engine, state, effects| {
            state.sampling.pending = false;
            state.sampling.next = state.now.checked_add(sampler.every);
            if let (Gate::Slots { limit, effective }, Some(sampled)) = (&mut state.gate, sampled) {
                *effective = sampled.clamp(1, *limit);
            }
            engine.pump(state, effects);
        });
    }

    pub(super) fn sample_if_due(&self) {
        let Some(sampler) = &self.sampler else { return };
        let now = self.clock.now();
        let context = {
            let mut state = self.lock();
            // A closed controller is over: its sampler is not called again.
            let closed = state.phase == ControllerState::Closed;
            if closed || state.sampling.next.is_none_or(|next| next > now) {
                return;
            }
            state.sampling.next = now.checked_add(sampler.every);
            state.sample_context()
        };
        let sampled = self.call_sampler(sampler, context);
        self.commit(|engine, state, effects| {
            engine.apply_sample(state, effects, sampled, sampler.max_delta);
        });
    }

    /// A panicking sampler holds the current value and is counted.
    fn call_sampler(&self, sampler: &Sampler, context: SampleContext) -> Option<usize> {
        let sampled = catch_unwind(AssertUnwindSafe(|| (sampler.sample)(&context)));
        sampled.unwrap_or_else(|payload| {
            crate::events::drop_quietly(payload);
            self.lock().sampling.panics += 1;
            None
        })
    }

    fn apply_sample(
        &self,
        state: &mut State,
        effects: &mut Effects,
        sampled: Option<usize>,
        max_delta: usize,
    ) {
        // The controller closed while the sampler ran: nothing is left to report.
        if state.phase == ControllerState::Closed {
            return;
        }
        let (queued, in_flight) = (state.queue.len(), state.in_flight);
        self.announce(state, |controller_id, occurred_at| {
            ControllerEvent::Sample {
                controller_id,
                occurred_at,
                queued,
                in_flight,
            }
        });
        let (Gate::Slots { limit, effective }, Some(sampled)) = (&mut state.gate, sampled) else {
            return;
        };
        let from = *effective;
        let to = sampled.clamp(1, *limit).clamp(
            from.saturating_sub(max_delta),
            from.saturating_add(max_delta),
        );
        if to == from {
            return;
        }
        *effective = to;
        self.announce(state, |controller_id, occurred_at| {
            ControllerEvent::EffectiveConcurrencyChanged {
                controller_id,
                occurred_at,
                from,
                to,
                reason: CapacityReason::Sampled,
            }
        });
        self.pump(state, effects);
    }
}

impl State {
    fn sample_context(&mut self) -> SampleContext {
        let (concurrency, effective_concurrency) = match self.gate {
            Gate::Slots { limit, effective } => (limit, effective),
            Gate::Credits(_) => (usize::MAX, usize::MAX),
        };
        SampleContext {
            concurrency,
            effective_concurrency,
            in_flight: self.in_flight,
            queued: self.queue.len(),
            completed_since_last_sample: std::mem::take(&mut self.sampling.completed),
        }
    }
}
