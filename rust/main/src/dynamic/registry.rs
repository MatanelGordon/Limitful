//! The groups of a dynamic controller: which exist, which may be created, and
//! which leave.
//!
//! One read-write lock guards the groups. It is taken before an engine's lock,
//! never after one, and no engine commits while it is held. `configure_group`,
//! listeners, clocks and a key's `Display` are all called without it.

use std::{
    collections::{HashMap, VecDeque},
    sync::{
        Arc, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use asyncband::completion::{Completer, Completion};
use tokio::time::Instant;

use super::{
    creation::{Pending, Reservation},
    policy::{Blueprint, GroupPolicy},
};
use crate::{
    AggregateExposure, Clock, ControllerEvent, ControllerState, DynamicKey, DynamicSnapshot, Error,
    Shutdown,
    engine::{Ceiling, Engine, Parent},
    error::Refusal,
    events::Hub,
};

/// What a builder decided, fixed for the controller's life.
pub(super) struct Config<K> {
    pub(super) name: Arc<str>,
    pub(super) configure: Box<dyn Fn(&K) -> GroupPolicy + Send + Sync>,
    pub(super) idle_time_to_live: Duration,
    pub(super) max_active_groups: usize,
    pub(super) ceiling: Option<Arc<Ceiling>>,
    pub(super) clock: Arc<dyn Clock>,
    pub(super) hub: Arc<Hub<ControllerEvent>>,
}

/// The state every handle of one dynamic controller shares.
pub(super) struct Owner<K> {
    me: Weak<Self>,
    pub(super) config: Config<K>,
    closed: Completion<()>,
    /// Set when pending work is being cancelled: every child reads it.
    cancelling: Arc<AtomicBool>,
    registry: RwLock<Registry<K>>,
}

pub(super) struct Registry<K> {
    phase: ControllerState,
    groups: HashMap<K, Group>,
    /// Children being created, each holding one group slot.
    pub(super) creating: HashMap<K, Arc<Pending>>,
    sweep: Sweep<K>,
    high_water_mark: usize,
    evictions: u64,
    refusals: u64,
    throughput_groups: usize,
    /// The sum of the live rate groups' ceilings.
    rate_slots: u128,
    /// Children that have not closed yet, during a shutdown.
    closing: usize,
    closer: Option<Completer<()>>,
}

/// One live group.
pub(super) struct Group {
    pub(super) engine: Arc<Engine>,
    label: Arc<str>,
    /// The ceiling of a rate child. `None` for a throughput child.
    pub(super) concurrency: Option<usize>,
}

/// Where to look for a group to evict, so a refusal does not scan every group.
///
/// A scan lists the groups that are idle, oldest first. A group that is not on
/// the list was in use at the scan, so it cannot be evictable before a whole time
/// to live has passed since: only then is the next scan worth making.
struct Sweep<K> {
    candidates: VecDeque<(Instant, K)>,
    scanned_at: Option<Instant>,
}

impl<K> Default for Sweep<K> {
    fn default() -> Self {
        Self {
            candidates: VecDeque::new(),
            scanned_at: None,
        }
    }
}

/// What the first locked step of finding a child decided.
enum Step {
    Live(Arc<Engine>),
    /// Another thread is creating the child.
    Wait(Arc<Pending>),
    /// This thread creates it, and a group slot is held for it.
    Create(Arc<Pending>),
    Full {
        active_groups: usize,
    },
    Closed,
}

/// What a query may assume about a key.
pub(super) enum Peek {
    Live(Arc<Engine>),
    /// No child exists, and one could be created now.
    Room,
    /// No child exists and none can be created: the controller is closing, or
    /// every group slot is taken by a group in use.
    NoRoom,
}

impl<K: DynamicKey> Owner<K> {
    pub(super) fn new(config: Config<K>) -> Arc<Self> {
        let (closer, closed) = asyncband::completion::new();
        Arc::new_cyclic(|me| Self {
            me: me.clone(),
            config,
            closed,
            cancelling: Arc::default(),
            registry: RwLock::new(Registry {
                phase: ControllerState::Created,
                groups: HashMap::new(),
                creating: HashMap::new(),
                sweep: Sweep::default(),
                high_water_mark: 0,
                evictions: 0,
                refusals: 0,
                throughput_groups: 0,
                rate_slots: 0,
                closing: 0,
                closer: Some(closer),
            }),
        })
    }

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
            // An evicted child is dropped when this turn ends, outside the lock,
            // with whatever its policy owned.
            let mut evicted = None;
            let step = self.write().begin(&self.config, key, now, &mut evicted);
            // A creation delivers its events once the child exists: a listener
            // that submits work for this key must not find it half made.
            if !matches!(step, Step::Create(_)) {
                self.config.hub.deliver();
            }
            match step {
                Step::Live(engine) => return Ok(engine),
                Step::Closed => return Err(Error::Closed),
                Step::Full { active_groups } => {
                    self.config
                        .hub
                        .push(|| ControllerEvent::GroupCapacityReached {
                            controller_id: Arc::clone(&self.config.name),
                            occurred_at: now,
                            group: key.to_string(),
                            active_groups,
                        });
                    return Err(Error::GroupCapacityReached {
                        max_active_groups: self.config.max_active_groups,
                    });
                }
                Step::Wait(pending) if pending.is_mine() => {
                    return Err(Error::InvalidGroupConfiguration {
                        group: key.to_string(),
                        reason: "`configure_group` submitted work for the key it was configuring"
                            .into(),
                    });
                }
                Step::Wait(pending) => pending.wait(),
                Step::Create(pending) => return self.create(key, pending),
            }
        }
    }

    /// The fast path: the child of a key that has one.
    fn find(&self, key: &K) -> Option<Result<Arc<Engine>, Refusal>> {
        let registry = self.read();
        match registry.phase {
            ControllerState::Running => {
                let group = registry.groups.get(key)?;
                Some(Ok(Arc::clone(&group.engine)))
            }
            ControllerState::Created => None,
            ControllerState::Draining | ControllerState::Cancelling | ControllerState::Closed => {
                Some(Err(Error::Closed))
            }
        }
    }

    /// Asks `configure_group` and adds the child, all with no lock held while
    /// the caller's code runs.
    fn create(&self, key: &K, pending: Arc<Pending>) -> Result<Arc<Engine>, Refusal> {
        // Gives the slot back and wakes the waiting threads however this ends,
        // a panic in `configure_group` included.
        let reservation = Reservation {
            owner: self,
            key,
            pending,
        };
        let label = key.to_string();
        let policy = (self.config.configure)(key);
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
        let unused = self
            .write()
            .insert(&self.config, &reservation, group, policy, now);
        drop(reservation);
        self.config.hub.deliver();
        match unused {
            None => Ok(engine),
            // Shutdown began while the caller's code ran.
            Some(_child) => Err(Error::Closed),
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

    /// The child of `key`, if it has one that takes work.
    pub(super) fn live(&self, key: &K) -> Option<Arc<Engine>> {
        self.find(key)?.ok()
    }

    /// The child of `key` and its ceiling, whatever the controller's state.
    pub(super) fn group(&self, key: &K) -> Option<(Arc<Engine>, Option<usize>)> {
        let registry = self.read();
        let group = registry.groups.get(key)?;
        Some((Arc::clone(&group.engine), group.concurrency))
    }

    /// Whether `key` has a child, or could get one now. Changes nothing.
    pub(super) fn peek(&self, key: &K) -> Peek {
        let now = self.config.clock.now();
        let registry = self.read();
        let open = matches!(
            registry.phase,
            ControllerState::Created | ControllerState::Running
        );
        if !open {
            return Peek::NoRoom;
        }
        if let Some(group) = registry.groups.get(key) {
            return Peek::Live(Arc::clone(&group.engine));
        }
        let time_to_live = self.config.idle_time_to_live;
        let evictable = |group: &Group| {
            let since = group.engine.idle_since(now);
            since.is_some_and(|since| now.saturating_duration_since(since) >= time_to_live)
        };
        if registry.used() < self.config.max_active_groups
            || registry.groups.values().any(evictable)
        {
            Peek::Room
        } else {
            Peek::NoRoom
        }
    }

    pub(super) fn snapshot(&self) -> DynamicSnapshot {
        let registry = self.read();
        let exposure = match &self.config.ceiling {
            Some(ceiling) => AggregateExposure::Bounded(ceiling.limit()),
            None if registry.throughput_groups > 0 => AggregateExposure::Unbounded,
            None => AggregateExposure::Computed(
                usize::try_from(registry.rate_slots).unwrap_or(usize::MAX),
            ),
        };
        DynamicSnapshot {
            state: registry.phase,
            active_groups: registry.groups.len(),
            rate_groups: registry
                .groups
                .len()
                .saturating_sub(registry.throughput_groups),
            throughput_groups: registry.throughput_groups,
            high_water_mark: registry.high_water_mark,
            evictions: registry.evictions,
            refusals: registry.refusals,
            exposure,
            listener_panics: self.config.hub.panics(),
        }
    }

    /// Begins shutdown in every group and returns at once.
    pub(super) fn close(&self, mode: Shutdown) {
        let now = self.config.clock.now();
        let (engines, finished) = {
            let mut registry = self.write();
            let (target, first) = match (registry.phase, mode) {
                (ControllerState::Created | ControllerState::Running, Shutdown::Drain) => {
                    (ControllerState::Draining, true)
                }
                (ControllerState::Created | ControllerState::Running, Shutdown::CancelPending) => {
                    (ControllerState::Cancelling, true)
                }
                (ControllerState::Draining, Shutdown::CancelPending) => {
                    (ControllerState::Cancelling, false)
                }
                _ => return,
            };
            let engines: Vec<_> = registry
                .groups
                .values()
                .map(|group| Arc::clone(&group.engine))
                .collect();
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
            registry.enter(&self.config, target, now);
            if first {
                registry.closing = engines.len();
            }
            let nothing_to_wait_for = first && engines.is_empty();
            let finished = nothing_to_wait_for.then(|| registry.finish(&self.config, now));
            (engines, finished)
        };
        if let Some((closer, _groups)) = finished {
            complete(closer);
        }
        // Each child tells `child_closed` when it is done, perhaps during this call.
        for engine in engines {
            engine.close(mode);
        }
        self.config.hub.deliver();
    }

    /// A child finished its shutdown. The last one closes the controller.
    fn child_closed(&self) {
        let now = self.config.clock.now();
        let (closer, _groups) = {
            let mut registry = self.write();
            match registry.closing.checked_sub(1) {
                Some(0) => registry.finish(&self.config, now),
                Some(left) => {
                    registry.closing = left;
                    return;
                }
                None => return,
            }
        };
        complete(closer);
        self.config.hub.deliver();
    }

    pub(super) async fn closed(&self) {
        // The completer lives in `self`, so it cannot be abandoned while we wait.
        let _ = self.closed.wait().await;
    }

    fn read(&self) -> RwLockReadGuard<'_, Registry<K>> {
        self.registry.read().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn write(&self) -> RwLockWriteGuard<'_, Registry<K>> {
        self.registry
            .write()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

fn complete(closer: Option<Completer<()>>) {
    if let Some(closer) = closer {
        let _ = closer.complete(());
    }
}

impl<K: DynamicKey> Registry<K> {
    /// Group slots taken, by a group or by one being created.
    fn used(&self) -> usize {
        self.groups.len() + self.creating.len()
    }

    /// Finds the child of `key`, or holds a group slot for a new one.
    fn begin(
        &mut self,
        config: &Config<K>,
        key: &K,
        now: Instant,
        evicted: &mut Option<Group>,
    ) -> Step {
        match self.phase {
            ControllerState::Created => self.enter(config, ControllerState::Running, now),
            ControllerState::Running => {}
            ControllerState::Draining | ControllerState::Cancelling | ControllerState::Closed => {
                return Step::Closed;
            }
        }
        if let Some(group) = self.groups.get(key) {
            return Step::Live(Arc::clone(&group.engine));
        }
        if let Some(pending) = self.creating.get(key) {
            return Step::Wait(Arc::clone(pending));
        }
        if self.used() >= config.max_active_groups {
            *evicted = self.evict_one(config, now);
            if evicted.is_none() {
                self.refusals += 1;
                return Step::Full {
                    active_groups: self.groups.len(),
                };
            }
        }
        let pending = Arc::new(Pending::new());
        self.creating.insert(key.clone(), Arc::clone(&pending));
        Step::Create(pending)
    }

    /// Adds a created child in place of its reservation. Gives the child back
    /// when shutdown has begun.
    fn insert(
        &mut self,
        config: &Config<K>,
        reservation: &Reservation<'_, K>,
        group: Group,
        policy: GroupPolicy,
        now: Instant,
    ) -> Option<Group> {
        reservation.release(self);
        if self.phase != ControllerState::Running {
            return Some(group);
        }
        match group.concurrency {
            Some(concurrency) => self.rate_slots += concurrency as u128,
            None => self.throughput_groups += 1,
        }
        let label = Arc::clone(&group.label);
        self.groups.insert(reservation.key.clone(), group);
        self.high_water_mark = self.high_water_mark.max(self.groups.len());
        config.hub.push(|| ControllerEvent::GroupCreated {
            controller_id: Arc::clone(&config.name),
            occurred_at: now,
            group: label.to_string(),
            policy,
        });
        None
    }

    /// Removes the group that has been idle longest, if that is at least the
    /// time to live. The group is returned to be dropped outside the lock.
    fn evict_one(&mut self, config: &Config<K>, now: Instant) -> Option<Group> {
        let time_to_live = config.idle_time_to_live;
        if let Some(evicted) = self.evict_candidate(config, now) {
            return Some(evicted);
        }
        let fresh = self
            .sweep
            .scanned_at
            .is_some_and(|at| now.saturating_duration_since(at) < time_to_live);
        if fresh {
            return None;
        }
        let mut idle: Vec<_> = self
            .groups
            .iter()
            .filter_map(|(key, group)| Some((group.engine.idle_since(now)?, key.clone())))
            .collect();
        idle.sort_by_key(|&(since, _)| since);
        self.sweep = Sweep {
            candidates: idle.into(),
            scanned_at: Some(now),
        };
        self.evict_candidate(config, now)
    }

    /// Evicts the first listed group that is still idle for long enough.
    fn evict_candidate(&mut self, config: &Config<K>, now: Instant) -> Option<Group> {
        let time_to_live = config.idle_time_to_live;
        loop {
            let &(since, _) = self.sweep.candidates.front()?;
            if now.saturating_duration_since(since) < time_to_live {
                return None;
            }
            let (_, key) = self.sweep.candidates.pop_front()?;
            // The engine decides, under its own lock: work may have arrived
            // since the scan, and none can arrive once it has retired.
            let retired = self
                .groups
                .get(&key)
                .and_then(|group| group.engine.retire_if_idle(now, time_to_live));
            let Some(idle_for) = retired else { continue };
            let group = self.groups.remove(&key)?;
            match group.concurrency {
                Some(concurrency) => {
                    self.rate_slots = self.rate_slots.saturating_sub(concurrency as u128);
                }
                None => self.throughput_groups = self.throughput_groups.saturating_sub(1),
            }
            self.evictions += 1;
            config.hub.push(|| ControllerEvent::GroupEvicted {
                controller_id: Arc::clone(&config.name),
                occurred_at: now,
                group: group.label.to_string(),
                idle_for,
            });
            return Some(group);
        }
    }

    fn enter(&mut self, config: &Config<K>, to: ControllerState, now: Instant) {
        let from = std::mem::replace(&mut self.phase, to);
        config.hub.push(|| ControllerEvent::ControllerStateChanged {
            controller_id: Arc::clone(&config.name),
            occurred_at: now,
            from,
            to,
        });
    }

    /// Every child has closed. The groups are returned to be dropped outside
    /// the lock.
    fn finish(
        &mut self,
        config: &Config<K>,
        now: Instant,
    ) -> (Option<Completer<()>>, HashMap<K, Group>) {
        self.enter(config, ControllerState::Closed, now);
        self.closing = 0;
        self.sweep = Sweep::default();
        self.throughput_groups = 0;
        self.rate_slots = 0;
        (self.closer.take(), std::mem::take(&mut self.groups))
    }
}
