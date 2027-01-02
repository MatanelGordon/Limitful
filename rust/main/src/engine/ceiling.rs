//! One in-flight limit shared by several engines.

use std::{
    collections::BTreeMap,
    sync::{Mutex, MutexGuard, PoisonError, Weak},
};

use super::Engine;

/// Slots that every group of a dynamic controller draws from.
///
/// When slots are short, the engine whose oldest waiting job was submitted first
/// gets the next one: that number is its turn. Locks are taken in the order
/// engine, then ceiling.
pub(crate) struct Ceiling {
    limit: usize,
    state: Mutex<State>,
}

struct State {
    used: usize,
    /// Engines waiting for a slot, by their turn: the submission number of the
    /// oldest job that waits there.
    waiting: BTreeMap<u64, Weak<Engine>>,
    /// One thread is passing free slots on. Whoever else is asked to leaves it
    /// to that thread, which looks again before it stops.
    waking: bool,
    /// Counts the changes, so a waking thread can tell an engine that answered
    /// from one that did nothing.
    changes: u64,
}

impl State {
    fn has_room(&self, limit: usize, seq: u64) -> bool {
        let older_waits = self
            .waiting
            .first_key_value()
            .is_some_and(|(&first, _)| first < seq);
        self.used < limit && !older_waits
    }
}

impl Ceiling {
    pub(crate) fn new(limit: usize) -> Self {
        Self {
            limit,
            state: Mutex::new(State {
                used: 0,
                waiting: BTreeMap::new(),
                waking: false,
                changes: 0,
            }),
        }
    }

    pub(crate) fn limit(&self) -> usize {
        self.limit
    }

    /// Takes a slot for job `seq`, unless none is free or an older job is
    /// waiting for one: then the engine is noted as waiting for it.
    ///
    /// Both happen in one step. A slot that is given back in between would
    /// otherwise find nobody to wake, and the job would wait for ever.
    pub(super) fn acquire_or_register(&self, seq: u64, engine: &Weak<Engine>) -> bool {
        let mut state = self.lock();
        state.changes += 1;
        let free = state.has_room(self.limit, seq);
        if free {
            state.used += 1;
            state.waiting.remove(&seq);
        } else {
            state.waiting.insert(seq, engine.clone());
        }
        free
    }

    /// Whether job `seq` could take a slot now. Takes nothing.
    pub(crate) fn has_room(&self, seq: u64) -> bool {
        self.lock().has_room(self.limit, seq)
    }

    /// Returns a slot. Follow it with [`wake`](Self::wake), with no lock held.
    pub(super) fn release(&self) {
        let mut state = self.lock();
        state.changes += 1;
        state.used = state.used.saturating_sub(1);
    }

    /// Forgets that job `seq` waits, and says whether it did. Follow a `true`
    /// with [`wake`](Self::wake): younger jobs may have waited behind it.
    pub(super) fn deregister(&self, seq: u64) -> bool {
        let mut state = self.lock();
        state.changes += 1;
        state.waiting.remove(&seq).is_some()
    }

    /// Lets waiting engines use the free slots, oldest job first.
    ///
    /// The oldest stays noted as waiting until its engine has answered, so a job
    /// submitted meanwhile cannot take the slot from it. Resuming an engine may
    /// lead back here, from the same thread or from another: that call returns at
    /// once and this loop goes on to the next engine, so the stack does not grow
    /// with the number of engines.
    ///
    /// No listener is called in here. Deliver the events after it returns.
    pub(super) fn wake(&self) {
        {
            let mut state = self.lock();
            if state.waking {
                return;
            }
            state.waking = true;
        }
        let mut waking = Waking {
            ceiling: self,
            done: false,
        };
        // The job offered a slot last, and the changes counted at that moment.
        let mut offered = None;
        loop {
            let next = {
                let mut state = self.lock();
                let first = state.waiting.first_key_value().map(|(&seq, _)| seq);
                // Every engine answers an offer: it takes the slot, waits on, or
                // withdraws. One that did none of these is not waiting.
                if offered.is_some() && offered == first.map(|seq| (seq, state.changes)) {
                    state.waiting.pop_first();
                }
                let first = state.waiting.first_key_value();
                let next = first
                    .filter(|_| state.used < self.limit)
                    .map(|(&seq, engine)| (seq, engine.clone()));
                if next.is_none() {
                    // Decided under the lock: whoever changes something after
                    // this finds nobody waking, and wakes.
                    state.waking = false;
                    waking.done = true;
                }
                offered = next.as_ref().map(|&(seq, _)| (seq, state.changes));
                next
            };
            let Some((seq, engine)) = next else { return };
            match engine.upgrade() {
                Some(engine) => engine.resume_for_ceiling(),
                None => {
                    self.deregister(seq);
                }
            }
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Ends a thread's turn at waking when it unwinds out of one, so that a panic
/// in a caller's clock does not stop the ceiling for good.
struct Waking<'a> {
    ceiling: &'a Ceiling,
    done: bool,
}

impl Drop for Waking<'_> {
    fn drop(&mut self) {
        if !self.done {
            self.ceiling.lock().waking = false;
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::{ManualClock, builder::QueueOptions, engine::Gate, events::Hub};

    /// An engine with no job, to stand for a group.
    fn idle_engine(ceiling: &Arc<Ceiling>) -> Arc<Engine> {
        let settings = QueueOptions::new(1).settings("owner".into(), Some("group".into()));
        let gate = Gate::Slots {
            limit: 1,
            effective: 1,
        };
        let (clock, ceiling) = (Arc::new(ManualClock::new()), Some(Arc::clone(ceiling)));
        Engine::new(settings, gate, clock, Hub::new(None), ceiling, None)
    }

    // DGC-018, D-186: a job that gets no slot is waiting from that same step on.
    // A slot given back right after it, before the job's engine does anything
    // else, finds the job first in line.
    #[test]
    fn a_refused_job_waits_from_the_same_step() {
        let ceiling = Arc::new(Ceiling::new(1));
        let engine = Arc::downgrade(&idle_engine(&ceiling));
        assert!(ceiling.acquire_or_register(1, &engine));
        assert!(!ceiling.acquire_or_register(2, &engine));

        ceiling.release();
        assert!(!ceiling.has_room(3), "a younger job would overtake it");
        assert!(ceiling.acquire_or_register(2, &engine));
        assert!(!ceiling.has_room(3), "and the slot is taken again");
    }

    // DGC-018: an engine that is offered a slot and neither takes it nor says
    // that it waits on is not asked for ever: the next in line gets the slot
    #[test]
    fn an_engine_that_does_not_answer_is_passed_over() {
        let ceiling = Arc::new(Ceiling::new(1));
        let silent = idle_engine(&ceiling);
        assert!(ceiling.acquire_or_register(1, &Arc::downgrade(&silent)));
        // The engine holds no job 2: resuming it changes nothing.
        assert!(!ceiling.acquire_or_register(2, &Arc::downgrade(&silent)));
        assert!(!ceiling.acquire_or_register(3, &Weak::new()));

        ceiling.release();
        ceiling.wake();
        assert!(ceiling.has_room(4), "nobody is left in line");
    }
}
