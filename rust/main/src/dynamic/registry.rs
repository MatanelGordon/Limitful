//! The groups of a dynamic controller, and the two locks that guard them.
//!
//! `live` holds the groups for lookups. It is taken for writing only to add
//! one group, to remove one, or to change the phase, so work for a key that
//! has a group never waits for a creation, an eviction or a scan. `creation`
//! guards everything that decides about group slots, and every change of
//! `live` is made while it is held.
//!
//! The order is `creation`, then `live`, then an engine's lock, and none is
//! taken while a later one is held. No engine commits while either is held.
//! `configure_group`, listeners, clocks and a key's `Display` are all called
//! with neither.

use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, Mutex, MutexGuard, PoisonError, RwLock, RwLockReadGuard, RwLockWriteGuard, Weak,
        atomic::AtomicBool,
    },
    time::Duration,
};

use asyncband::completion::{Completer, Completion};
use tokio::sync::Notify;

use super::{creation::Pending, policy::GroupPolicy, sweep::Sweep};
use crate::{
    AggregateExposure, Clock, ControllerEvent, ControllerState, DynamicKey, DynamicSnapshot, Error,
    engine::{Ceiling, Engine},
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
    pub(super) me: Weak<Self>,
    pub(super) config: Config<K>,
    pub(super) closed: Completion<()>,
    /// Wakes the callers of `closed` when a shutdown begins.
    pub(super) closing: Notify,
    /// Set when pending work is being cancelled: every child reads it.
    pub(super) cancelling: Arc<AtomicBool>,
    live: RwLock<Live<K>>,
    creation: Mutex<Creation<K>>,
}

/// What a lookup reads.
pub(super) struct Live<K> {
    pub(super) phase: ControllerState,
    pub(super) groups: HashMap<K, Group>,
}

/// What creating, evicting, refusing and closing decide on.
pub(super) struct Creation<K> {
    /// Children being created. Each holds a group slot, or counts on the
    /// place of the idle group it names in `claimed`.
    pub(super) creating: HashMap<K, Creating<K>>,
    /// Idle groups whose place a child being created counts on. They stay in
    /// use like any group; each is evicted only once that child exists.
    pub(super) claimed: HashSet<K>,
    pub(super) sweep: Sweep<K>,
    pub(super) high_water_mark: usize,
    pub(super) evictions: u64,
    pub(super) refusals: u64,
    pub(super) throughput_groups: usize,
    /// The sum of the live rate groups' ceilings.
    pub(super) rate_slots: u128,
    /// Children that have not closed yet, during a shutdown.
    pub(super) closing: usize,
    pub(super) closer: Option<Completer<()>>,
    /// The controller itself, from the start of a shutdown to its end: the
    /// children report to it, also when the application holds no handle any more.
    pub(super) keep: Option<Arc<Owner<K>>>,
}

/// One child that a thread is creating.
pub(super) struct Creating<K> {
    pub(super) pending: Arc<Pending>,
    /// The idle group whose place it takes if no slot is free by then.
    pub(super) stands_on: Option<K>,
}

/// One live group.
pub(super) struct Group {
    pub(super) engine: Arc<Engine>,
    pub(super) label: Arc<str>,
    /// The ceiling of a rate child. `None` for a throughput child.
    pub(super) concurrency: Option<usize>,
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

impl<K> Creation<K> {
    /// Group slots taken, by the `groups` that exist and by those being
    /// created that do not count on an idle group's place.
    pub(super) fn used(&self, groups: usize) -> usize {
        (groups + self.creating.len()).saturating_sub(self.claimed.len())
    }
}

impl<K: DynamicKey> Owner<K> {
    pub(super) fn new(config: Config<K>) -> Arc<Self> {
        let (closer, closed) = asyncband::completion::new();
        Arc::new_cyclic(|me| Self {
            me: me.clone(),
            config,
            closed,
            closing: Notify::new(),
            cancelling: Arc::default(),
            live: RwLock::new(Live {
                phase: ControllerState::Created,
                groups: HashMap::new(),
            }),
            creation: Mutex::new(Creation {
                creating: HashMap::new(),
                claimed: HashSet::new(),
                sweep: Sweep::default(),
                high_water_mark: 0,
                evictions: 0,
                refusals: 0,
                throughput_groups: 0,
                rate_slots: 0,
                closing: 0,
                closer: Some(closer),
                keep: None,
            }),
        })
    }

    /// The fast path: the child of a key that has one. `None` when the key has
    /// no child and the controller is open.
    pub(super) fn find(&self, key: &K) -> Option<Result<Arc<Engine>, Refusal>> {
        let live = self.live();
        match live.phase {
            ControllerState::Running => {
                let group = live.groups.get(key)?;
                Some(Ok(Arc::clone(&group.engine)))
            }
            ControllerState::Created => None,
            ControllerState::Draining | ControllerState::Cancelling | ControllerState::Closed => {
                Some(Err(Error::Closed))
            }
        }
    }

    /// The child of `key`, if it has one that takes work.
    pub(super) fn live_child(&self, key: &K) -> Option<Arc<Engine>> {
        self.find(key)?.ok()
    }

    /// The child of `key`, whatever the controller's state.
    pub(super) fn engine_of(&self, key: &K) -> Option<Arc<Engine>> {
        let live = self.live();
        live.groups.get(key).map(|group| Arc::clone(&group.engine))
    }

    /// The child of `key` and its ceiling, whatever the controller's state.
    pub(super) fn group(&self, key: &K) -> Option<(Arc<Engine>, Option<usize>)> {
        let live = self.live();
        let group = live.groups.get(key)?;
        Some((Arc::clone(&group.engine), group.concurrency))
    }

    pub(super) fn snapshot(&self) -> DynamicSnapshot {
        // Both locks, so that the counts are of one moment.
        let creation = self.creation();
        let live = self.live();
        let exposure = match &self.config.ceiling {
            Some(ceiling) => AggregateExposure::Bounded(ceiling.limit()),
            None if creation.throughput_groups > 0 => AggregateExposure::Unbounded,
            None => AggregateExposure::Computed(
                usize::try_from(creation.rate_slots).unwrap_or(usize::MAX),
            ),
        };
        let active_groups = live.groups.len();
        DynamicSnapshot {
            state: live.phase,
            active_groups,
            rate_groups: active_groups.saturating_sub(creation.throughput_groups),
            throughput_groups: creation.throughput_groups,
            high_water_mark: creation.high_water_mark,
            evictions: creation.evictions,
            refusals: creation.refusals,
            exposure,
            listener_panics: self.config.hub.panics(),
        }
    }

    /// Moves to another lifecycle state and announces it. Call it with
    /// `creation` held and `live` not.
    pub(super) fn enter(&self, to: ControllerState, now: tokio::time::Instant) {
        let from = std::mem::replace(&mut self.live_mut().phase, to);
        let config = &self.config;
        config.hub.push(|| ControllerEvent::ControllerStateChanged {
            controller_id: Arc::clone(&config.name),
            occurred_at: now,
            from,
            to,
        });
    }

    pub(super) fn live(&self) -> RwLockReadGuard<'_, Live<K>> {
        self.live.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// Call it with `creation` held, and keep it for one small change.
    pub(super) fn live_mut(&self) -> RwLockWriteGuard<'_, Live<K>> {
        self.live.write().unwrap_or_else(PoisonError::into_inner)
    }

    pub(super) fn creation(&self) -> MutexGuard<'_, Creation<K>> {
        self.creation.lock().unwrap_or_else(PoisonError::into_inner)
    }
}
