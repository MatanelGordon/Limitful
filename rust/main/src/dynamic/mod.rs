//! One child controller per key, created on first use and evicted when idle.

mod admission;
mod builder;
mod creation;
mod policy;
mod registry;
mod shutdown;
mod sweep;
mod woken;

use std::{fmt, future::Future, hash::Hash, sync::Arc, time::Duration};

pub use builder::DynamicBuilder;
pub use policy::{GroupPolicy, RateGroup, ThroughputGroup};

use crate::{
    Controller, ControllerEvent, ControllerState, JobOptions, Run, Shutdown, Subscription,
    controller::{
        admission_methods, request,
        sealed::{Sealed, Token},
    },
    engine::Admission,
};
use admission::Seat;
use registry::Owner;

/// What a key of a [`DynamicGroupController`] must be: cheap to clone, usable
/// in a map, and printable, because its `Display` form names the group in
/// events.
///
/// It is implemented for every type that qualifies, such as `u64`, `String`,
/// `Arc<str>`, or an id type or enum of your own. Use an identifier, never a
/// secret.
///
/// ```
/// use limitful::DynamicKey;
/// use std::fmt;
///
/// /// An account id from your authentication layer.
/// #[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
/// struct AccountId(u64);
///
/// impl fmt::Display for AccountId {
///     fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
///         write!(f, "account-{}", self.0)
///     }
/// }
///
/// fn is_a_key<K: DynamicKey>(_key: &K) {}
/// is_a_key(&AccountId(7)); // nothing to implement: the derives and `Display` are enough
/// is_a_key(&String::from("eu-west"));
/// ```
pub trait DynamicKey: Clone + Eq + Hash + fmt::Display + Send + Sync + 'static {}

impl<K: Clone + Eq + Hash + fmt::Display + Send + Sync + 'static> DynamicKey for K {}

/// A limit per key, for keys that are not known in advance: a tenant, an
/// account, a client address.
///
/// The first job for a key asks `configure_group` for the key's
/// [`GroupPolicy`] and creates a child with that limit and a queue of its own.
/// A group that has been without work for the time to live makes room when a
/// new key needs it. A group in use is never removed: when all are in use, the
/// new key is refused with
/// [`Error::GroupCapacityReached`](crate::Error::GroupCapacityReached).
///
/// Clones are handles to the same controller. It needs a tokio runtime with
/// time enabled as soon as a timeout or a throughput limit has to wait.
///
/// ```
/// use limitful::{DynamicGroupController, Error, GroupPolicy};
/// use std::time::Duration;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// // Each tenant: 8 jobs in flight and 100 waiting.
/// let tenants = DynamicGroupController::builder(|_tenant: &u64| {
///     GroupPolicy::rate(8).max_queued(100)
/// })
/// .idle_time_to_live(Duration::from_secs(600))
/// .max_active_groups(5_000)
/// .global_concurrency(200)
/// .build()?;
///
/// match tenants.run(42, async { Ok::<_, std::io::Error>("done") }).await {
///     Ok(value) => assert_eq!(value, "done"),
///     Err(Error::GroupCapacityReached { .. }) => eprintln!("too many tenants at once"),
///     Err(error) => eprintln!("failed: {error}"),
/// }
/// assert_eq!(tenants.snapshot().active_groups, 1);
/// # Ok(())
/// # }
/// ```
///
/// A set of groups that is known in advance is the same controller with an
/// enum as its key, and one group slot per variant:
///
/// ```
/// use limitful::{DynamicGroupController, GroupPolicy};
/// use std::{fmt, time::Duration};
///
/// #[derive(Clone, Copy, PartialEq, Eq, Hash)]
/// enum Tier {
///     Premium,
///     Free,
/// }
///
/// impl fmt::Display for Tier {
///     fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
///         f.write_str(match self {
///             Self::Premium => "premium",
///             Self::Free => "free",
///         })
///     }
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let tiers = DynamicGroupController::builder(|tier: &Tier| match tier {
///     Tier::Premium => GroupPolicy::rate(32).max_queued(500),
///     Tier::Free => GroupPolicy::rate(4).max_queued(20),
/// })
/// .idle_time_to_live(Duration::from_secs(3600))
/// .max_active_groups(2) // one per variant, so no tier is ever refused
/// .build()?;
///
/// tiers.run(Tier::Free, async { Ok::<_, std::io::Error>(()) }).await?;
/// assert_eq!(tiers.group(Tier::Free).snapshot().concurrency, Some(4));
/// # Ok(())
/// # }
/// ```
pub struct DynamicGroupController<K> {
    owner: Arc<Owner<K>>,
}

impl<K: DynamicKey> DynamicGroupController<K> {
    /// Starts a controller whose groups get the policy `configure_group`
    /// returns for their key.
    ///
    /// `configure_group` is called once for each group that is created: on the
    /// first submission for a key, and again for a key whose group was evicted.
    /// A key that it refuses, or whose policy cannot be used, gets no group, so
    /// it is asked again on that key's every submission. It is also called,
    /// creating nothing, when [`can_start_now`](DynamicGroup::can_start_now) or
    /// [`estimated_start_at`](DynamicGroup::estimated_start_at) asks about a key
    /// that has no group, and when a shared call
    /// ([`share_job_by`](crate::Controlled::share_job_by)) is the first to
    /// reach such a key, to learn which clock the group will read.
    ///
    /// It must be quick and do no I/O. It is called with no lock held, so work
    /// for keys that have a group never waits for it, but other first
    /// submissions for the same key block their thread until it returns, and
    /// then use the group it made.
    ///
    /// It may use the controller for other keys, and that may create their
    /// groups. Work for a key that is still being configured is refused with
    /// [`Error::InvalidGroupConfiguration`](crate::Error::InvalidGroupConfiguration)
    /// instead of waiting for it. Inside it,
    /// [`can_start_now`](DynamicGroup::can_start_now) and
    /// [`estimated_start_at`](DynamicGroup::estimated_start_at) for a key with no
    /// group do not ask it, and answer `false` and `None`.
    /// Do not make it wait for another thread that uses the controller
    /// for the same key (a thread it starts and joins, say): that thread waits
    /// for the group, and neither ever returns.
    ///
    /// Only a key with a usable policy can make an idle group leave: at the
    /// group limit, a key that is refused, or for which `configure_group`
    /// panics, evicts nobody.
    ///
    /// # Panics
    ///
    /// The builder itself does not panic. If `configure_group` panics later,
    /// the panic reaches the caller whose submission asked it: the future of
    /// [`run`](Self::run) when it is polled, or
    /// [`spawn`](DynamicGroup::spawn) itself, which submits at once. No group
    /// is created, and the controller stays usable.
    ///
    /// It returns a [`RateGroup`] or a [`ThroughputGroup`] whose `max_queued` is
    /// set, or a [`GroupPolicy`]. A closure whose arms return different kinds
    /// declares `-> GroupPolicy` and ends each arm with `.into()`.
    ///
    /// # Examples
    ///
    /// ```
    /// use limitful::{DynamicGroupController, GroupPolicy, ThroughputStrategy};
    /// use std::time::Duration;
    ///
    /// let per_host = DynamicGroupController::builder(|host: &String| -> GroupPolicy {
    ///     match host.as_str() {
    ///         // A partner that allows 50 requests a second.
    ///         "partner.example" => {
    ///             let strategy = ThroughputStrategy::SlidingWindow;
    ///             GroupPolicy::throughput(50, Duration::from_secs(1), strategy)
    ///                 .max_queued(200)
    ///                 .into()
    ///         }
    ///         "blocked.example" => GroupPolicy::reject(),
    ///         _ => GroupPolicy::rate(4).max_queued(50).into(),
    ///     }
    /// })
    /// .idle_time_to_live(Duration::from_secs(300))
    /// .max_active_groups(1_000)
    /// .build()?;
    /// # let _ = per_host;
    /// # Ok::<(), limitful::ConfigError>(())
    /// ```
    pub fn builder<P: Into<GroupPolicy>>(
        configure_group: impl Fn(&K) -> P + Send + Sync + 'static,
    ) -> DynamicBuilder<K> {
        DynamicBuilder::new(Box::new(move |key| configure_group(key).into()))
    }

    /// A handle to one key's group, for code that takes any
    /// [`Controller`].
    ///
    /// It stores the key, not the group: it creates nothing, keeps no group
    /// alive, and after an eviction its next job creates the group again.
    ///
    /// # Examples
    ///
    /// ```
    /// use limitful::{Controller, DynamicGroupController, Error, GroupPolicy};
    /// use std::time::Duration;
    ///
    /// /// Knows nothing about tenants: it takes any controller.
    /// async fn export<C: Controller>(limit: &C) -> Result<u32, Error<std::io::Error>> {
    ///     limit.run(async { Ok(1) }).await
    /// }
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let tenants = DynamicGroupController::builder(|_: &u64| GroupPolicy::rate(8).max_queued(100))
    ///     .idle_time_to_live(Duration::from_secs(600))
    ///     .max_active_groups(5_000)
    ///     .build()?;
    ///
    /// let tenant_42 = tenants.group(42);
    /// assert_eq!(tenants.snapshot().active_groups, 0); // a handle creates nothing
    /// assert_eq!(export(&tenant_42).await?, 1);
    /// assert_eq!(tenants.snapshot().active_groups, 1);
    /// # Ok(())
    /// # }
    /// ```
    pub fn group(&self, key: K) -> DynamicGroup<K> {
        let owner = Arc::clone(&self.owner);
        DynamicGroup {
            seat: Arc::new(Seat { owner, key }),
        }
    }

    /// Runs `work` once the group of `key` admits it, in the task that awaits
    /// the returned future.
    ///
    /// Nothing happens before the first poll, which creates the group if the
    /// key has none and submits the job. `work` may borrow: it needs neither
    /// `Send` nor `'static`. Dropping the returned future cancels the job.
    ///
    /// # Errors
    ///
    /// What [`RateController::run`](crate::RateController::run) resolves to,
    /// from the key's group, and three refusals of the key itself. The work
    /// never started after any of the three:
    ///
    /// - [`Error::GroupCapacityReached`](crate::Error::GroupCapacityReached):
    ///   the key has no group, and every group is in use.
    /// - [`Error::UnmatchedGroup`](crate::Error::UnmatchedGroup):
    ///   `configure_group` returned [`GroupPolicy::reject`] for the key.
    /// - [`Error::InvalidGroupConfiguration`](crate::Error::InvalidGroupConfiguration):
    ///   `configure_group` returned a policy that cannot be used.
    ///
    /// # Examples
    ///
    /// ```
    /// use limitful::{DynamicGroupController, Error, GroupPolicy};
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), limitful::ConfigError> {
    /// let tenants = DynamicGroupController::builder(|tenant: &u64| match tenant {
    ///     0 => GroupPolicy::reject(),
    ///     _ => GroupPolicy::rate(8).max_queued(100).into(),
    /// })
    /// .idle_time_to_live(Duration::from_secs(600))
    /// .max_active_groups(5_000)
    /// .build()?;
    ///
    /// let served = tenants.run(42, async { Ok::<_, std::io::Error>("served") }).await;
    /// assert!(matches!(served, Ok("served")));
    ///
    /// let refused = tenants.run(0, async { Ok::<_, std::io::Error>("served") }).await;
    /// assert!(matches!(refused, Err(Error::UnmatchedGroup { .. })));
    /// # Ok(())
    /// # }
    /// ```
    pub fn run<F, T, E>(&self, key: K, work: F) -> Run<F>
    where
        F: Future<Output = Result<T, E>>,
    {
        self.run_with(key, JobOptions::new(), work)
    }

    /// [`run`](Self::run) with an id, a priority, a cost, a start deadline or a
    /// cancellation token.
    ///
    /// # Errors
    ///
    /// Like [`run`](Self::run). Options the key's group cannot honor, such as
    /// a cost in a group limited by concurrency, resolve to
    /// [`Error::InvalidJobOptions`](crate::Error::InvalidJobOptions).
    pub fn run_with<F, T, E>(&self, key: K, options: JobOptions, work: F) -> Run<F>
    where
        F: Future<Output = Result<T, E>>,
    {
        let owner = Arc::clone(&self.owner);
        Run::new(Arc::new(Seat { owner, key }), request(options), work)
    }

    /// Attaches a listener until the returned [`Subscription`] is dropped. It
    /// sees the events of every group, each naming its group.
    ///
    /// Each thread calls the listeners for what it did, with no lock held, so
    /// calls may overlap and events may arrive out of order.
    ///
    /// The controller's timer tasks call them too, for a timed start, a timeout
    /// or a sample. While a listener runs on one, that task times nothing.
    pub fn subscribe(
        &self,
        listener: impl Fn(&ControllerEvent) + Send + Sync + 'static,
    ) -> Subscription {
        self.owner.config.hub.subscribe(listener)
    }

    /// The controller's state now, as a value that never changes. It counts
    /// groups and never lists keys.
    ///
    /// # Examples
    ///
    /// ```
    /// use limitful::{AggregateExposure, DynamicGroupController, GroupPolicy};
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let tenants = DynamicGroupController::builder(|_: &u64| GroupPolicy::rate(8).max_queued(100))
    ///     .idle_time_to_live(Duration::from_secs(600))
    ///     .max_active_groups(5_000)
    ///     .global_concurrency(200)
    ///     .build()?;
    /// tenants.run(42, async { Ok::<_, std::io::Error>(()) }).await?;
    ///
    /// let now = tenants.snapshot();
    /// assert_eq!((now.active_groups, now.rate_groups, now.evictions), (1, 1, 0));
    /// assert_eq!(now.exposure, AggregateExposure::Bounded(200));
    /// # Ok(())
    /// # }
    /// ```
    #[must_use]
    pub fn snapshot(&self) -> DynamicSnapshot {
        self.owner.snapshot()
    }

    /// Begins shutdown in every group and returns at once. From now on every
    /// submission gets [`Error::Closed`](crate::Error::Closed), and no group is
    /// created.
    ///
    /// A later `CancelPending` escalates a drain. Any other repeat does nothing.
    ///
    /// # Panics
    ///
    /// If a group's clock panics while the groups are told, the panic comes out
    /// of this call after every other group has been told. Call `close` again
    /// to tell the group that was left out.
    pub fn close(&self, mode: Shutdown) {
        self.owner.close(mode);
    }

    /// Resolves once every group has finished its shutdown. It does not start
    /// one.
    ///
    /// # Cancel safety
    ///
    /// Dropping it stops the wait, not the shutdown.
    ///
    /// # Examples
    ///
    /// ```
    /// use limitful::{ControllerState, DynamicGroupController, Error, GroupPolicy, Shutdown};
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), limitful::ConfigError> {
    /// let tenants = DynamicGroupController::builder(|_: &u64| GroupPolicy::rate(8).max_queued(100))
    ///     .idle_time_to_live(Duration::from_secs(600))
    ///     .max_active_groups(5_000)
    ///     .build()?;
    ///
    /// tenants.close(Shutdown::Drain); // every group finishes what it accepted
    /// tenants.closed().await;
    /// assert_eq!(tenants.snapshot().state, ControllerState::Closed);
    ///
    /// let late = tenants.run(42, async { Ok::<_, std::io::Error>(()) }).await;
    /// assert!(matches!(late, Err(Error::Closed)));
    /// # Ok(())
    /// # }
    /// ```
    pub async fn closed(&self) {
        self.owner.closed().await;
    }
}

impl<K> Clone for DynamicGroupController<K> {
    fn clone(&self) -> Self {
        Self {
            owner: Arc::clone(&self.owner),
        }
    }
}

impl<K: DynamicKey> fmt::Debug for DynamicGroupController<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("DynamicGroupController")
            .field(&self.snapshot())
            .finish()
    }
}

/// One key's group of a [`DynamicGroupController`], as a [`Controller`].
///
/// It stores the key and finds the group for every job, so holding it keeps no
/// group alive. Shutdown and events belong to the controller that made it.
///
/// [`DynamicGroupController::group`] makes one. It has the methods every
/// controller has: `run`, `run_with`, `spawn`, `spawn_with`, `wrap`,
/// `can_start_now` and `estimated_start_at`.
///
/// ```
/// use limitful::{DynamicGroupController, GroupPolicy};
/// use std::time::Duration;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let tenants = DynamicGroupController::builder(|_: &u64| GroupPolicy::rate(8).max_queued(100))
///     .idle_time_to_live(Duration::from_secs(600))
///     .max_active_groups(5_000)
///     .build()?;
///
/// // A function bound to tenant 42's budget, like `RateController::wrap`.
/// let render = tenants
///     .group(42)
///     .wrap(|page: u32| async move { Ok::<_, std::io::Error>(page + 1) })
///     .name("render");
/// assert_eq!(render.call(1).await?, 2);
/// assert_eq!(tenants.group(42).snapshot().concurrency, Some(8));
/// # Ok(())
/// # }
/// ```
pub struct DynamicGroup<K> {
    seat: Arc<Seat<K>>,
}

impl<K: DynamicKey> DynamicGroup<K> {
    admission_methods!();

    /// The group's state now. For a key without a group, everything is zero
    /// and `concurrency` is `None`.
    #[must_use]
    pub fn snapshot(&self) -> GroupSnapshot {
        let owner = &self.seat.owner;
        let group = owner.group(&self.seat.key);
        let reading = group.as_ref().map(|(engine, _)| engine.read());
        GroupSnapshot {
            concurrency: group.and_then(|(_, concurrency)| concurrency),
            in_flight: reading.as_ref().map_or(0, |reading| reading.in_flight),
            queued: reading.as_ref().map_or(0, |reading| reading.queued),
            waiting_for_queue: reading.as_ref().map_or(0, |reading| reading.waiting),
            listener_panics: owner.config.hub.panics(),
        }
    }
}

impl<K> Clone for DynamicGroup<K> {
    fn clone(&self) -> Self {
        Self {
            seat: Arc::clone(&self.seat),
        }
    }
}

impl<K: DynamicKey> Sealed for DynamicGroup<K> {
    #[allow(private_interfaces)]
    fn admission(&self, _: Token) -> Arc<dyn Admission> {
        Arc::clone(&self.seat) as Arc<dyn Admission>
    }

    fn estimate(&self, options: &JobOptions, _: Token) -> Option<Duration> {
        self.seat.estimate(options)
    }
}

impl<K: DynamicKey> Controller for DynamicGroup<K> {}

impl<K: DynamicKey> fmt::Debug for DynamicGroup<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DynamicGroup")
            .field("key", &format_args!("{}", self.seat.key))
            .finish_non_exhaustive()
    }
}

/// How much work a [`DynamicGroupController`] may have in flight at once.
///
/// [`DynamicSnapshot::exposure`] reports it. Without a `global_concurrency`
/// the bound is the sum of the groups' own limits, which grows with every new
/// key:
///
/// ```
/// use limitful::{AggregateExposure, DynamicGroupController, GroupPolicy};
/// use std::time::Duration;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let tenants = DynamicGroupController::builder(|_: &u64| GroupPolicy::rate(8).max_queued(100))
///     .idle_time_to_live(Duration::from_secs(600))
///     .max_active_groups(5_000)
///     .build()?;
/// tenants.run(1, async { Ok::<_, std::io::Error>(()) }).await?;
/// tenants.run(2, async { Ok::<_, std::io::Error>(()) }).await?;
/// assert_eq!(tenants.snapshot().exposure, AggregateExposure::Computed(16));
/// # Ok(())
/// # }
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum AggregateExposure {
    /// At most this many jobs: the `global_concurrency`.
    Bounded(usize),
    /// At most this many jobs now: the sum of the live groups' ceilings. It
    /// grows with every group, up to `max_active_groups` of them.
    Computed(usize),
    /// No bound: a throughput group limits starts, not the jobs in flight, and
    /// no `global_concurrency` is set.
    Unbounded,
}

/// A [`DynamicGroupController`]'s state at one moment.
///
/// It is a plain value: reading it holds no lock, and it does not change when
/// the controller does. [`DynamicGroupController::snapshot`] returns it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct DynamicSnapshot {
    /// The lifecycle state.
    pub state: ControllerState,
    /// Groups that exist now.
    pub active_groups: usize,
    /// Those limited by concurrency.
    pub rate_groups: usize,
    /// Those limited by starts per period.
    pub throughput_groups: usize,
    /// The most groups that ever existed at once.
    pub high_water_mark: usize,
    /// Idle groups removed to make room for a new key.
    pub evictions: u64,
    /// Jobs refused because every group was in use.
    pub refusals: u64,
    /// How much work may be in flight at once.
    pub exposure: AggregateExposure,
    /// Listener calls that panicked.
    pub listener_panics: u64,
}

/// One group's state at one moment. [`DynamicGroup::snapshot`] returns it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct GroupSnapshot {
    /// The ceiling of a group limited by concurrency. `None` for a group
    /// limited by starts per period, and for a key that has no group now.
    pub concurrency: Option<usize>,
    /// Jobs running.
    pub in_flight: usize,
    /// Jobs in the queue.
    pub queued: usize,
    /// Callers waiting for room in the queue.
    pub waiting_for_queue: usize,
    /// Listener calls that panicked, in the whole controller.
    pub listener_panics: u64,
}
