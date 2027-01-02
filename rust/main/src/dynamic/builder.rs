//! The options of a dynamic controller, two of them required at compile time.

use std::{fmt, marker::PhantomData, sync::Arc, time::Duration};

use super::{
    DynamicGroupController,
    policy::GroupPolicy,
    registry::{Config, Owner},
};
use crate::{
    Clock, ConfigError, ControllerEvent, DynamicKey, Set, TokioClock, Unset,
    builder::name_or_generated,
    engine::Ceiling,
    events::{Hub, Listener},
};

// DGC-007: the `compile_fail` examples below are the tests of the two
// required options.
/// Configures a [`DynamicGroupController`].
///
/// [`idle_time_to_live`](Self::idle_time_to_live) and
/// [`max_active_groups`](Self::max_active_groups) are required, in any order:
/// `build` compiles only once both are set, and the error names the one that
/// is missing. Without them the number of groups would have no bound.
///
/// ```
/// use limitful::{DynamicGroupController, GroupPolicy};
/// use std::time::Duration;
///
/// let tenants = DynamicGroupController::builder(|_: &u64| GroupPolicy::rate(8).max_queued(100))
///     .max_active_groups(5_000)
///     .idle_time_to_live(Duration::from_secs(600))
///     .build();
/// assert!(tenants.is_ok());
/// ```
///
/// Without a time to live `build` does not compile:
///
/// ```compile_fail,E0277
/// use limitful::{DynamicGroupController, GroupPolicy};
///
/// let tenants = DynamicGroupController::builder(|_: &u64| GroupPolicy::rate(8).max_queued(100))
///     .max_active_groups(5_000)
///     .build();
/// ```
///
/// Nor without a bound on the groups:
///
/// ```compile_fail,E0277
/// use limitful::{DynamicGroupController, GroupPolicy};
/// use std::time::Duration;
///
/// let tenants = DynamicGroupController::builder(|_: &u64| GroupPolicy::rate(8).max_queued(100))
///     .idle_time_to_live(Duration::from_secs(600))
///     .build();
/// ```
#[must_use = "a builder does nothing until `build`"]
pub struct DynamicBuilder<K, Ttl = Unset, Max = Unset> {
    configure: Box<dyn Fn(&K) -> GroupPolicy + Send + Sync>,
    /// Zero until it is set, which `build` would refuse.
    idle_time_to_live: Duration,
    /// Zero until it is set, which `build` would refuse.
    max_active_groups: usize,
    global_concurrency: Option<usize>,
    clock: Arc<dyn Clock>,
    name: Option<Arc<str>>,
    listeners: Vec<Listener<ControllerEvent>>,
    required: PhantomData<fn() -> (Ttl, Max)>,
}

mod sealed {
    pub trait Sealed {}
    impl Sealed for crate::Set {}
}

/// Says that a [`DynamicBuilder`] has its `idle_time_to_live`.
///
/// Only [`Set`] implements it. It exists so that a `build()` without the
/// option is a compile error that names the option.
#[diagnostic::on_unimplemented(
    message = "`idle_time_to_live` is required, and this builder has none yet",
    label = "call `.idle_time_to_live(..)` before `.build()`",
    note = "without a time to live, groups that nobody uses would keep their place for ever"
)]
pub trait IdleTimeToLiveIsSet: sealed::Sealed {}

impl IdleTimeToLiveIsSet for Set {}

/// Says that a [`DynamicBuilder`] has its `max_active_groups`.
///
/// Only [`Set`] implements it. It exists so that a `build()` without the
/// option is a compile error that names the option.
#[diagnostic::on_unimplemented(
    message = "`max_active_groups` is required, and this builder has none yet",
    label = "call `.max_active_groups(..)` before `.build()`",
    note = "without a bound, every new key would add a group"
)]
pub trait MaxActiveGroupsIsSet: sealed::Sealed {}

impl MaxActiveGroupsIsSet for Set {}

impl<K: DynamicKey> DynamicBuilder<K> {
    pub(super) fn new(configure: Box<dyn Fn(&K) -> GroupPolicy + Send + Sync>) -> Self {
        Self {
            configure,
            idle_time_to_live: Duration::ZERO,
            max_active_groups: 0,
            global_concurrency: None,
            clock: Arc::new(TokioClock),
            name: None,
            listeners: Vec::new(),
            required: PhantomData,
        }
    }
}

impl<K: DynamicKey, Ttl, Max> DynamicBuilder<K, Ttl, Max> {
    /// How long a group must have been without work before it may make room
    /// for another key. **Required.** It must be longer than zero, and no value
    /// means "never".
    ///
    /// A group is without work when nothing of it is queued, running, or
    /// waiting for room in its queue. An idle group stays until a new key needs
    /// its place.
    pub fn idle_time_to_live(mut self, time_to_live: Duration) -> DynamicBuilder<K, Set, Max> {
        self.idle_time_to_live = time_to_live;
        self.retype()
    }

    /// How many groups may exist at once. **Required.** It must be at least 1,
    /// and no value means "unlimited".
    ///
    /// When every group is in use, work for a new key is refused with
    /// [`Error::GroupCapacityReached`](crate::Error::GroupCapacityReached). A
    /// group in use is never removed to make room.
    pub fn max_active_groups(mut self, max_active_groups: usize) -> DynamicBuilder<K, Ttl, Set> {
        self.max_active_groups = max_active_groups;
        self.retype()
    }

    /// Bounds the jobs in flight across all groups together. Not set by
    /// default, and then the groups' own limits add up.
    ///
    /// When groups compete for it, the next start goes to the group whose
    /// oldest waiting job was submitted first. Which job of that group starts
    /// is the group's own order, so `priority` counts within a group only.
    pub fn global_concurrency(mut self, global_concurrency: usize) -> Self {
        self.global_concurrency = Some(global_concurrency);
        self
    }

    /// Reads time from `clock` instead of tokio's. Groups use it too, unless
    /// their policy names another, and it always times their idleness.
    pub fn clock(mut self, clock: impl Clock) -> Self {
        self.clock = Arc::new(clock);
        self
    }

    /// Names the controller in events. Generated when not set.
    pub fn name(mut self, name: impl Into<Arc<str>>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Attaches a listener that sees every event from the first one.
    ///
    /// Call it once per listener: each call adds one, and they are called in
    /// the order they were added.
    ///
    /// The controller's timer tasks call them too, for a timed start, a timeout
    /// or a sample. While a listener runs on one, that task times nothing.
    pub fn on_event(mut self, listener: impl Fn(&ControllerEvent) + Send + Sync + 'static) -> Self {
        self.listeners.push(Arc::new(listener));
        self
    }

    fn retype<T, M>(self) -> DynamicBuilder<K, T, M> {
        DynamicBuilder {
            configure: self.configure,
            idle_time_to_live: self.idle_time_to_live,
            max_active_groups: self.max_active_groups,
            global_concurrency: self.global_concurrency,
            clock: self.clock,
            name: self.name,
            listeners: self.listeners,
            required: PhantomData,
        }
    }
}

impl<K: DynamicKey, Ttl, Max> DynamicBuilder<K, Ttl, Max> {
    /// Checks the options and creates the controller. Nothing runs yet, and
    /// `configure_group` is not called: each key's policy is checked when its
    /// group is created.
    ///
    /// It compiles only once `idle_time_to_live` and `max_active_groups` are
    /// set, which is what its two bounds say.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Invalid`] names the first option that cannot be used:
    ///
    /// - an `idle_time_to_live` of zero or of `Duration::MAX`;
    /// - a `max_active_groups` of zero or of `usize::MAX`;
    /// - a `global_concurrency` of zero.
    ///
    /// ```
    /// use limitful::{ConfigError, DynamicGroupController, GroupPolicy};
    /// use std::time::Duration;
    ///
    /// let never_expires = DynamicGroupController::builder(|_: &u64| {
    ///     GroupPolicy::rate(8).max_queued(100)
    /// })
    /// .idle_time_to_live(Duration::MAX)
    /// .max_active_groups(5_000)
    /// .build();
    /// let option = "idle_time_to_live";
    /// assert!(matches!(never_expires, Err(ConfigError::Invalid { option: o, .. }) if o == option));
    /// ```
    pub fn build(self) -> Result<DynamicGroupController<K>, ConfigError>
    where
        Ttl: IdleTimeToLiveIsSet,
        Max: MaxActiveGroupsIsSet,
    {
        let unbounded = |option, required: &str| {
            let reason = format!("must be {required}: no value removes the bound");
            Err(ConfigError::invalid(option, reason))
        };
        let time_to_live = self.idle_time_to_live;
        if time_to_live.is_zero() {
            return unbounded("idle_time_to_live", "longer than zero");
        }
        if time_to_live == Duration::MAX {
            return unbounded("idle_time_to_live", "shorter than `Duration::MAX`");
        }
        let groups = self.max_active_groups;
        if groups == 0 {
            return unbounded("max_active_groups", "at least 1");
        }
        if groups == usize::MAX {
            return unbounded("max_active_groups", "less than `usize::MAX`");
        }
        if self.global_concurrency == Some(0) {
            return Err(ConfigError::invalid(
                "global_concurrency",
                "must be at least 1",
            ));
        }
        let hub = Hub::new(None);
        for listener in self.listeners {
            hub.subscribe(move |event| listener(event)).detach();
        }
        let owner = Owner::new(Config {
            name: name_or_generated(self.name, "dynamic"),
            configure: self.configure,
            idle_time_to_live: time_to_live,
            max_active_groups: groups,
            ceiling: self
                .global_concurrency
                .map(|limit| Arc::new(Ceiling::new(limit))),
            clock: self.clock,
            hub,
        });
        Ok(DynamicGroupController { owner })
    }
}

impl<K, Ttl, Max> fmt::Debug for DynamicBuilder<K, Ttl, Max> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DynamicBuilder")
            .field("idle_time_to_live", &self.idle_time_to_live)
            .field("max_active_groups", &self.max_active_groups)
            .field("global_concurrency", &self.global_concurrency)
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}
