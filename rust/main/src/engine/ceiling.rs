//! One in-flight limit shared by several engines.

use std::{
    collections::BTreeMap,
    sync::{Mutex, MutexGuard, PoisonError, Weak},
};

use super::Engine;

/// Slots that every group of a dynamic controller draws from.
///
/// When slots are short, the engine whose next job was submitted first gets the
/// next one. Locks are taken in the order engine, then ceiling.
pub(crate) struct Ceiling {
    limit: usize,
    state: Mutex<State>,
}

struct State {
    used: usize,
    /// Engines waiting for a slot, by the submission number of their next job.
    waiting: BTreeMap<u64, Weak<Engine>>,
}

impl Ceiling {
    #[expect(dead_code, reason = "used by dynamic groups")]
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            limit,
            state: Mutex::new(State {
                used: 0,
                waiting: BTreeMap::new(),
            }),
        }
    }

    #[expect(dead_code, reason = "used by dynamic groups")]
    pub(crate) fn limit(&self) -> usize {
        self.limit
    }

    /// Takes a slot for job `seq`, unless an older job is waiting for one.
    pub(super) fn try_acquire(&self, seq: u64) -> bool {
        let mut state = self.lock();
        let older_waits = state
            .waiting
            .first_key_value()
            .is_some_and(|(&first, _)| first < seq);
        let free = state.used < self.limit && !older_waits;
        if free {
            state.used += 1;
            state.waiting.remove(&seq);
        }
        free
    }

    /// Whether job `seq` could take a slot now. Takes nothing.
    pub(super) fn has_room(&self, seq: u64) -> bool {
        let state = self.lock();
        let older_waits = state
            .waiting
            .first_key_value()
            .is_some_and(|(&first, _)| first < seq);
        state.used < self.limit && !older_waits
    }

    /// Returns a slot. Follow it with [`wake`](Self::wake), with no lock held.
    pub(super) fn release(&self) {
        let mut state = self.lock();
        state.used = state.used.saturating_sub(1);
    }

    pub(super) fn register(&self, seq: u64, engine: Weak<Engine>) {
        self.lock().waiting.insert(seq, engine);
    }

    pub(super) fn deregister(&self, seq: u64) {
        self.lock().waiting.remove(&seq);
    }

    /// Lets waiting engines use the free slots, oldest job first.
    ///
    /// Each turn removes one registration. An engine that still cannot start
    /// registers again, which happens only when the slots ran out or an older job
    /// is waiting, so the loop always moves forward.
    pub(super) fn wake(&self) {
        loop {
            let next = {
                let mut state = self.lock();
                if state.used >= self.limit {
                    return;
                }
                state.waiting.pop_first()
            };
            let Some((_, engine)) = next else { return };
            if let Some(engine) = engine.upgrade() {
                engine.resume();
            }
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
