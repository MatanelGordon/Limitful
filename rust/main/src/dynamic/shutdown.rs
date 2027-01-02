//! Closing a dynamic controller: every group is told, and the last one to
//! finish closes the controller.

use std::{
    collections::HashMap,
    future::{Future, poll_fn},
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    pin::pin,
    sync::{Arc, atomic::Ordering},
    task::Poll,
};

use asyncband::completion::Completer;
use tokio::time::Instant;

use super::registry::{Creation, Group, Owner};
use crate::{ControllerState, DynamicKey, Shutdown, engine::Engine};

/// What the end of a shutdown leaves to be done with no lock held.
struct Finished<K> {
    closer: Option<Completer<()>>,
    /// The groups, to be dropped with whatever their policies owned.
    groups: HashMap<K, Group>,
    /// The controller's hold on itself. It goes last: nothing may use the
    /// controller after it.
    keep: Option<Arc<Owner<K>>>,
}

impl<K: DynamicKey> Owner<K> {
    /// Begins shutdown in every group and returns at once.
    ///
    /// A panic of the caller's code in one group (its clock) does not keep the
    /// others from being told: it goes on to the caller afterwards. A repeat
    /// while the shutdown runs tells every group again, which changes nothing
    /// in a group that heard it.
    pub(super) fn close(&self, mode: Shutdown) {
        let now = self.config.clock.now();
        let (engines, mode, finished) = {
            let mut guard = self.creation();
            let creation = &mut *guard;
            let phase = self.live().phase;
            let (target, first) = match (phase, mode) {
                (ControllerState::Created | ControllerState::Running, Shutdown::Drain) => {
                    (ControllerState::Draining, true)
                }
                (ControllerState::Created | ControllerState::Running, Shutdown::CancelPending) => {
                    (ControllerState::Cancelling, true)
                }
                (ControllerState::Draining, Shutdown::CancelPending) => {
                    (ControllerState::Cancelling, false)
                }
                (ControllerState::Draining | ControllerState::Cancelling, _) => (phase, false),
                _ => return,
            };
            // What the groups are told is what the controller now does: a
            // repeated `Drain` never softens a cancellation.
            let mode = match target {
                ControllerState::Cancelling => Shutdown::CancelPending,
                _ => Shutdown::Drain,
            };
            // No group is added from here on: that needs the lock held here,
            // and finds the new phase.
            let engines = self.engines();
            if target == ControllerState::Cancelling {
                // The children are told one after the other, and a slot that one
                // gives back must not start a job in the next. So all of them stop
                // starting first, and a start that was under way is over, and
                // announced, before the shutdown is.
                self.cancelling.store(true, Ordering::SeqCst);
                for engine in &engines {
                    engine.settle();
                }
            }
            if target != phase {
                self.enter(target, now);
                self.closing.notify_waiters();
            }
            let nothing_to_wait_for = first && engines.is_empty();
            if first && !nothing_to_wait_for {
                creation.closing = engines.len();
                // Jobs hold their child, not the controller. It stays until the
                // last child has reported, so that the end is announced even if
                // the application lets go of every handle first.
                creation.keep = self.me.upgrade();
            }
            let finished = nothing_to_wait_for.then(|| self.finish(creation, now));
            (engines, mode, finished)
        };
        // Each child tells `child_closed` when it is done, perhaps during this call.
        let mut panicked = None;
        for engine in engines {
            let told = catch_unwind(AssertUnwindSafe(|| engine.close(mode)));
            if let Err(panic) = told {
                panicked.get_or_insert(panic);
            }
        }
        self.end(finished);
        if let Some(panic) = panicked {
            resume_unwind(panic);
        }
    }

    /// A child finished its shutdown. The last one closes the controller.
    pub(super) fn child_closed(&self) {
        let now = self.config.clock.now();
        let finished = {
            let mut guard = self.creation();
            let creation = &mut *guard;
            match creation.closing.checked_sub(1) {
                Some(0) => Some(self.finish(creation, now)),
                Some(left) => {
                    creation.closing = left;
                    None
                }
                None => None,
            }
        };
        self.end(finished);
    }

    /// Resolves once every group has closed.
    ///
    /// The caller times the groups' shutdown as well: every job of a group may
    /// sit on a runtime that nobody drives, and then no timer task acts.
    pub(super) async fn closed(&self) {
        // The completer lives in `self`, so it cannot be abandoned while we wait.
        let mut done = pin!(self.closed.wait());
        // Listen before looking, so that no close slips in between.
        let mut begun = pin!(self.closing.notified());
        begun.as_mut().enable();
        if self.is_open() {
            let over = poll_fn(|cx| {
                if done.as_mut().poll(cx).is_ready() {
                    Poll::Ready(true)
                } else {
                    begun.as_mut().poll(cx).map(|()| false)
                }
            })
            .await;
            if over {
                return;
            }
        }
        // Groups are made until the close, so they are listed only after it.
        let engines = self.engines();
        let groups = engines.iter().map(|engine| Box::pin(engine.closed()));
        let mut groups: Vec<_> = groups.collect();
        poll_fn(|cx| {
            groups.retain_mut(|group| group.as_mut().poll(cx).is_pending());
            done.as_mut().poll(cx).map(|_| ())
        })
        .await;
    }

    fn is_open(&self) -> bool {
        matches!(
            self.live().phase,
            ControllerState::Created | ControllerState::Running
        )
    }

    fn engines(&self) -> Vec<Arc<Engine>> {
        let live = self.live();
        let groups = live.groups.values();
        groups.map(|group| Arc::clone(&group.engine)).collect()
    }

    /// Every child has closed. Call it with `creation` held and `live` not.
    fn finish(&self, creation: &mut Creation<K>, now: Instant) -> Finished<K> {
        self.enter(ControllerState::Closed, now);
        creation.closing = 0;
        creation.sweep.clear();
        creation.throughput_groups = 0;
        creation.rate_slots = 0;
        Finished {
            closer: creation.closer.take(),
            groups: std::mem::take(&mut self.live_mut().groups),
            keep: creation.keep.take(),
        }
    }

    /// Delivers what a step of the shutdown announced and, if it was the last
    /// step, resolves `closed()`. Call it with no lock held.
    fn end(&self, finished: Option<Finished<K>>) {
        let (closer, groups, keep) = match finished {
            Some(finished) => (finished.closer, Some(finished.groups), finished.keep),
            None => (None, None, None),
        };
        drop(groups);
        if let Some(closer) = closer {
            // Behind every event so far, so that `closed()` resolves only once
            // the listeners have seen everything, whichever thread delivers it.
            self.config.hub.push_then(move || {
                let _ = closer.complete(());
            });
        }
        self.config.hub.deliver();
        drop(keep);
    }
}
