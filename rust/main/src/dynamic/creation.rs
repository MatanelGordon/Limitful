//! One creation of a child at a time for each key, without a lock around the
//! caller's `configure_group`.

use std::{
    sync::{Arc, Condvar, Mutex, PoisonError},
    thread::{self, ThreadId},
};

use super::registry::{Owner, Registry};
use crate::DynamicKey;

/// A child that one thread is creating, for the other threads that want the
/// same key: they wait for it instead of asking `configure_group` again.
pub(super) struct Pending {
    by: ThreadId,
    done: Mutex<bool>,
    changed: Condvar,
}

impl Pending {
    pub(super) fn new() -> Self {
        Self {
            by: thread::current().id(),
            done: Mutex::new(false),
            changed: Condvar::new(),
        }
    }

    /// Whether this thread is the one creating the child. Waiting would then
    /// never end: `configure_group` submitted work for its own key.
    pub(super) fn is_mine(&self) -> bool {
        self.by == thread::current().id()
    }

    /// Blocks until the creation has ended, whichever way.
    pub(super) fn wait(&self) {
        let mut done = self.done.lock().unwrap_or_else(PoisonError::into_inner);
        while !*done {
            done = self
                .changed
                .wait(done)
                .unwrap_or_else(PoisonError::into_inner);
        }
    }

    fn finish(&self) {
        *self.done.lock().unwrap_or_else(PoisonError::into_inner) = true;
        self.changed.notify_all();
    }
}

/// The group slot held while a child is created.
///
/// Dropping it gives the slot back, unless the child took it, and wakes the
/// threads waiting for the key. That holds for a panic in `configure_group` too.
pub(super) struct Reservation<'a, K: DynamicKey> {
    pub(super) owner: &'a Owner<K>,
    pub(super) key: &'a K,
    pub(super) pending: Arc<Pending>,
}

impl<K: DynamicKey> Reservation<'_, K> {
    /// Gives the slot back. Does nothing the second time.
    pub(super) fn release(&self, registry: &mut Registry<K>) {
        let mine = registry
            .creating
            .get(self.key)
            .is_some_and(|pending| Arc::ptr_eq(pending, &self.pending));
        if mine {
            registry.creating.remove(self.key);
        }
    }
}

impl<K: DynamicKey> Drop for Reservation<'_, K> {
    fn drop(&mut self) {
        self.release(&mut self.owner.write());
        self.pending.finish();
    }
}
