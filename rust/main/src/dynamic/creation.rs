//! Creating the child of a key: one creation at a time for each key, with no
//! lock around the caller's `configure_group`, and nothing evicted before a
//! usable policy exists.

use std::{
    cell::Cell,
    sync::{Arc, Condvar, Mutex, PoisonError},
};

use tokio::time::Instant;

use super::{
    policy::{Blueprint, GroupPolicy},
    registry::{Creating, Creation, Group, Owner},
};
use crate::{
    ControllerEvent, ControllerState, DynamicKey, Error,
    engine::{Engine, Parent},
    error::Refusal,
};

thread_local! {
    /// How many `configure_group` calls this thread is inside.
    static CONFIGURING: Cell<usize> = const { Cell::new(0) };
}

/// Marks this thread as inside `configure_group` until it is dropped, a panic
/// in that call included.
struct Configuring;

impl Configuring {
    fn begin() -> Self {
        let _ = CONFIGURING.try_with(|depth| depth.set(depth.get() + 1));
        Self
    }

    /// Whether this thread is inside a `configure_group` call of any dynamic
    /// controller.
    fn is_under_way() -> bool {
        CONFIGURING
            .try_with(|depth| depth.get() > 0)
            .unwrap_or(false)
    }
}

impl Drop for Configuring {
    fn drop(&mut self) {
        let _ = CONFIGURING.try_with(|depth| depth.set(depth.get().saturating_sub(1)));
    }
}

/// A child that one thread is creating, for the other threads that want the
/// same key: they wait for it instead of asking `configure_group` again.
#[derive(Default)]
pub(super) struct Pending {
    done: Mutex<bool>,
    changed: Condvar,
}

impl Pending {
    /// Blocks until the creation has ended, whichever way.
    fn wait(&self) {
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

/// What is held while a child is created: a group slot, or the claim on an
/// idle group's place.
///
/// Dropping it gives that back, unless the child took it, and wakes the
/// threads waiting for the key. That holds for a panic in `configure_group` too.
struct Reservation<'a, K: DynamicKey> {
    owner: &'a Owner<K>,
    key: &'a K,
    pending: Arc<Pending>,
}

impl<K: DynamicKey> Reservation<'_, K> {
    /// Gives the slot or the claim back. Does nothing the second time.
    fn release(&self, creation: &mut Creation<K>) {
        let held = creation.creating.get(self.key);
        if held.is_some_and(|mine| Arc::ptr_eq(&mine.pending, &self.pending)) {
            let mine = creation.creating.remove(self.key);
            if let Some(candidate) = mine.and_then(|mine| mine.stands_on) {
                creation.claimed.remove(&candidate);
            }
        }
    }
}

impl<K: DynamicKey> Drop for Reservation<'_, K> {
    fn drop(&mut self) {
        self.release(&mut self.owner.creation());
        self.pending.finish();
    }
}

/// What the first locked step of finding a child decided.
enum Step {
    Live(Arc<Engine>),
    /// Another thread is creating the child.
    Wait(Arc<Pending>),
    /// This thread creates it, and room is held for it.
    Create(Arc<Pending>),
    /// Every group is in use. The refusal is counted and announced.
    Full,
    Closed,
    /// The key's child is being created and this thread is inside
    /// `configure_group`. It does not wait: that creation may wait for it.
    Nested,
}

/// What became of a child that was ready to be added.
enum Added {
    /// It is live. An idle group that made room for it is dropped by the caller.
    Live(Option<Group>),
    /// Shutdown began while the caller's code ran.
    Closed(Group),
    /// The idle group it counted on got work meanwhile, and no other is idle.
    /// The refusal is counted and announced.
    Full(Group),
}

impl<K: DynamicKey> Owner<K> {
    /// The child that takes work for `key`, created now if the key has none.
    ///
    /// The caller must be ready for the child to have been evicted in the
    /// meantime, and ask again.
    pub(super) fn resolve(&self, key: &K) -> Result<Arc<Engine>, Refusal> {
        loop {
            if let Some(found) = self.find(key) {
                return found;
            }
            let now = self.config.clock.now();
            // What `begin` announces is delivered by this thread or by nobody,
            // also when a key's code panics on the way.
            let _delivery = self.config.hub.delivery();
            // Printing a key is the caller's code: it runs before the lock.
            let label = key.to_string();
            let outcome = match self.begin(key, &label, now) {
                // A creation delivers its events once the child exists: a
                // listener that submits work for this key must not find it
                // half made.
                Step::Create(pending) => return self.create(key, label, pending),
                Step::Live(engine) => Ok(engine),
                Step::Closed => Err(Error::Closed),
                Step::Full => Err(self.full()),
                Step::Nested => Err(Error::InvalidGroupConfiguration {
                    group: label,
                    reason:
                        "`configure_group` submitted work for a key whose group is being created"
                            .into(),
                }),
                Step::Wait(pending) => {
                    self.config.hub.deliver();
                    pending.wait();
                    continue;
                }
            };
            self.config.hub.deliver();
            return outcome;
        }
    }

    /// Asks the caller's `configure_group` for the policy of `key`, with no
    /// lock held.
    pub(super) fn ask(&self, key: &K) -> GroupPolicy {
        let _configuring = Configuring::begin();
        (self.config.configure)(key)
    }

    /// [`ask`](Self::ask) for a query, which has no answer to give from inside
    /// `configure_group`: asking it again there could recurse without end.
    pub(super) fn ask_for_query(&self, key: &K) -> Option<GroupPolicy> {
        (!Configuring::is_under_way()).then(|| self.ask(key))
    }

    /// Finds the child of `key`, or holds room for a new one: a free group
    /// slot, or else the place of an idle group, which stays until the new
    /// child exists.
    fn begin(&self, key: &K, label: &str, now: Instant) -> Step {
        let mut guard = self.creation();
        let creation = &mut *guard;
        let (phase, found, groups) = {
            let live = self.live();
            let found = live.groups.get(key);
            let found = found.map(|group| Arc::clone(&group.engine));
            (live.phase, found, live.groups.len())
        };
        match phase {
            ControllerState::Created => self.enter(ControllerState::Running, now),
            ControllerState::Running => {}
            ControllerState::Draining | ControllerState::Cancelling | ControllerState::Closed => {
                return Step::Closed;
            }
        }
        if let Some(engine) = found {
            return Step::Live(engine);
        }
        // The thread that creates the child may itself be waiting for this one,
        // inside its own `configure_group`: such a thread does not wait.
        let nested = Configuring::is_under_way();
        if let Some(other) = creation.creating.get(key) {
            return if nested {
                Step::Nested
            } else {
                Step::Wait(Arc::clone(&other.pending))
            };
        }
        let mut stands_on = None;
        if creation.used(groups) >= self.config.max_active_groups {
            stands_on = self.evictable(creation, now);
            if stands_on.is_none() {
                creation.refusals += 1;
                self.announce_full(label, now, groups);
                return Step::Full;
            }
        }
        let pending = Arc::new(Pending::default());
        creation.claimed.extend(stands_on.clone());
        let creating = Creating {
            pending: Arc::clone(&pending),
            stands_on,
        };
        creation.creating.insert(key.clone(), creating);
        Step::Create(pending)
    }

    /// Asks `configure_group` and adds the child, with no lock held while the
    /// caller's code runs.
    fn create(
        &self,
        key: &K,
        label: String,
        pending: Arc<Pending>,
    ) -> Result<Arc<Engine>, Refusal> {
        // `begin` may have announced the controller's start, and this thread is
        // the only one to deliver it, however this ends. Declared first, so it
        // delivers after the room is given back.
        let _delivery = self.config.hub.delivery();
        // Gives the room back and wakes the waiting threads however this ends,
        // a panic in `configure_group` included.
        let reservation = Reservation {
            owner: self,
            key,
            pending,
        };
        let policy = self.ask(key);
        let blueprint = match policy.blueprint() {
            Ok(Some(blueprint)) => blueprint,
            Ok(None) => return Err(Error::UnmatchedGroup { group: label }),
            Err(invalid) => {
                return Err(Error::InvalidGroupConfiguration {
                    group: label,
                    reason: invalid.to_string(),
                });
            }
        };
        let group = self.child(label.into(), &blueprint);
        let engine = Arc::clone(&group.engine);
        let now = self.config.clock.now();
        let added = self.add(&reservation, group, policy, now);
        drop(reservation);
        // Whatever is left over is dropped here, outside the locks, with
        // whatever its policy owned.
        match added {
            Added::Live(_evicted) => Ok(engine),
            Added::Closed(_unused) => Err(Error::Closed),
            Added::Full(_unused) => Err(self.full()),
        }
    }

    /// Adds a created child in place of its reservation. This is where an idle
    /// group makes room, if no slot is free: not before.
    fn add(
        &self,
        reservation: &Reservation<'_, K>,
        group: Group,
        policy: GroupPolicy,
        now: Instant,
    ) -> Added {
        let mut guard = self.creation();
        let creation = &mut *guard;
        reservation.release(creation);
        let (phase, groups) = {
            let live = self.live();
            (live.phase, live.groups.len())
        };
        if phase != ControllerState::Running {
            return Added::Closed(group);
        }
        let mut evicted = None;
        if creation.used(groups) >= self.config.max_active_groups {
            evicted = self.evict_one(creation, now);
            if evicted.is_none() {
                creation.refusals += 1;
                self.announce_full(&group.label, now, groups);
                return Added::Full(group);
            }
        }
        match group.concurrency {
            Some(concurrency) => creation.rate_slots += concurrency as u128,
            None => creation.throughput_groups += 1,
        }
        let config = &self.config;
        let label = Arc::clone(&group.label);
        // Queued before the child can be found. Another thread may still
        // deliver what the child does before this one delivers this (D-268).
        config.hub.push(|| ControllerEvent::GroupCreated {
            controller_id: Arc::clone(&config.name),
            occurred_at: now,
            group: label.to_string(),
            policy,
        });
        let live_groups = {
            let mut live = self.live_mut();
            live.groups.insert(reservation.key.clone(), group);
            live.groups.len()
        };
        creation.high_water_mark = creation.high_water_mark.max(live_groups);
        Added::Live(evicted)
    }

    /// Queues the event for a key that found every group in use. Call it with
    /// `creation` held, where the refusal is counted: a shutdown that follows
    /// then waits for this event before `closed` resolves.
    fn announce_full(&self, label: &str, now: Instant, active_groups: usize) {
        let config = &self.config;
        config.hub.push(|| ControllerEvent::GroupCapacityReached {
            controller_id: Arc::clone(&config.name),
            occurred_at: now,
            group: label.to_owned(),
            active_groups,
        });
    }

    fn full(&self) -> Refusal {
        Error::GroupCapacityReached {
            max_active_groups: self.config.max_active_groups,
        }
    }

    fn child(&self, label: Arc<str>, blueprint: &Blueprint) -> Group {
        let config = &self.config;
        let own_clock = blueprint.clock.clone();
        let owner = self.me.clone();
        let parent = Parent {
            clock: own_clock.as_ref().map(|_| Arc::clone(&config.clock)),
            closed: Box::new(move || {
                if let Some(owner) = owner.upgrade() {
                    owner.child_closed();
                }
            }),
            cancelling: Arc::clone(&self.cancelling),
        };
        let mut settings = blueprint
            .queue
            .settings(Arc::clone(&config.name), Some(Arc::clone(&label)));
        settings.parent = Some(parent);
        let clock = own_clock.unwrap_or_else(|| Arc::clone(&config.clock));
        let gate = blueprint.gate(clock.now());
        let (hub, ceiling) = (Arc::clone(&config.hub), config.ceiling.clone());
        Group {
            engine: Engine::new(settings, gate, clock, hub, ceiling, None),
            label,
            concurrency: blueprint.concurrency,
        }
    }
}
