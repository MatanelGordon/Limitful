//! What `configure_group` answers: the limit of one group.

use std::{fmt, marker::PhantomData, sync::Arc, time::Duration};

use tokio::time::Instant;

use crate::{
    Clock, ConfigError, Quota, Set, ThroughputStrategy, Unset,
    builder::{QueueOptions, queue_methods},
    engine::Gate,
    throughput::{CreditOptions, credit_methods},
};

// DGC-035: the `compile_fail` examples below are the tests of the required
// queue bound.
/// The limit of one group of a
/// [`DynamicGroupController`](crate::DynamicGroupController).
///
/// `configure_group` returns one for each key. Every policy that limits states
/// how many jobs may wait, because that bound is multiplied by the number of
/// groups:
///
/// ```
/// use limitful::{ConfigError, GroupPolicy, ThroughputStrategy};
/// use std::time::Duration;
///
/// # fn main() -> Result<(), ConfigError> {
/// // Eight jobs in flight and a hundred waiting. `build` checks the values now.
/// let by_concurrency: GroupPolicy = GroupPolicy::rate(8).max_queued(100).build()?;
/// // Twenty starts a second. `into` leaves the check to the group's creation.
/// let strategy = ThroughputStrategy::SlidingWindow;
/// let by_rate: GroupPolicy = GroupPolicy::throughput(20, Duration::from_secs(1), strategy)
///     .max_queued(200)
///     .into();
/// let nobody = GroupPolicy::reject();
/// # let _ = (by_concurrency, by_rate, nobody);
/// # Ok(())
/// # }
/// ```
///
/// Without `max_queued` a policy is not a `GroupPolicy` yet, and the compile
/// error says which call is missing:
///
/// ```compile_fail,E0277
/// use limitful::GroupPolicy;
///
/// let policy: GroupPolicy = GroupPolicy::rate(8).into();
/// ```
///
/// ```compile_fail,E0277
/// use limitful::GroupPolicy;
///
/// let policy = GroupPolicy::rate(8).build();
/// ```
///
/// ```compile_fail,E0277
/// use limitful::{GroupPolicy, ThroughputStrategy};
/// use std::time::Duration;
///
/// let strategy = ThroughputStrategy::SlidingWindow;
/// let policy: GroupPolicy = GroupPolicy::throughput(20, Duration::from_secs(1), strategy).into();
/// ```
#[derive(Clone)]
pub struct GroupPolicy(Kind);

#[derive(Clone)]
enum Kind {
    Rate {
        concurrency: usize,
        common: Common,
    },
    Throughput {
        credits: CreditOptions,
        common: Common,
    },
    Reject,
}

mod sealed {
    pub trait Sealed {}
    impl Sealed for crate::Set {}
}

/// Says that a [`RateGroup`] or a [`ThroughputGroup`] has its `max_queued`.
///
/// Only [`Set`] implements it. It exists so that a policy without a queue
/// bound is a compile error that names the missing call.
#[diagnostic::on_unimplemented(
    message = "a group policy must state `max_queued`, and this one has not yet",
    label = "call `.max_queued(n)` on this policy first",
    note = "there is no default: the bound is multiplied by the number of groups"
)]
pub trait MaxQueuedIsSet: sealed::Sealed {}

impl MaxQueuedIsSet for Set {}

/// What both kinds of child take.
#[derive(Clone)]
struct Common {
    queue: QueueOptions,
    clock: Option<Arc<dyn Clock>>,
}

/// The queue options before `max_queued` replaces the bound. No policy exists
/// without that call, so the zero is never used.
fn unbounded_yet() -> QueueOptions {
    QueueOptions::new(0)
}

/// A checked policy, ready to become a child.
pub(super) struct Blueprint {
    pub(super) queue: QueueOptions,
    /// The group's own clock, if the policy names one.
    pub(super) clock: Option<Arc<dyn Clock>>,
    /// The ceiling of a rate child. `None` for a throughput child.
    pub(super) concurrency: Option<usize>,
    credits: Option<CreditOptions>,
}

impl Blueprint {
    /// The child's gate as it is at `now`, by the child's clock.
    pub(super) fn gate(&self, now: Instant) -> Gate {
        match (&self.credits, self.concurrency) {
            (Some(credits), _) => credits.open(now),
            (None, concurrency) => {
                let limit = concurrency.unwrap_or(1);
                Gate::Slots {
                    limit,
                    effective: limit,
                }
            }
        }
    }
}

impl GroupPolicy {
    /// A group that keeps at most `concurrency` jobs in flight, like a
    /// [`RateController`](crate::RateController). Zero is refused when the
    /// policy is checked.
    pub fn rate(concurrency: usize) -> RateGroup {
        RateGroup {
            concurrency,
            queue: unbounded_yet(),
            clock: None,
            bound: PhantomData,
        }
    }

    /// A group that lets `limit` credits start per `per`, like a
    /// [`ThroughputController`](crate::ThroughputController). It does not bound
    /// the jobs in flight.
    ///
    /// An evicted group forgets what it counted: its window, its tokens and its
    /// quota start again when the key returns. A group is evicted only when
    /// every group slot is taken and it has been idle for the time to live, so
    /// keep `idle_time_to_live` longer than `per` and than a quota's period.
    pub fn throughput(limit: u32, per: Duration, strategy: ThroughputStrategy) -> ThroughputGroup {
        ThroughputGroup {
            credits: CreditOptions::new(limit, per, strategy),
            queue: unbounded_yet(),
            clock: None,
            bound: PhantomData,
        }
    }

    /// Refuses the key: its submissions get
    /// [`Error::UnmatchedGroup`](crate::Error::UnmatchedGroup) and no group is
    /// created.
    #[must_use]
    pub fn reject() -> Self {
        Self(Kind::Reject)
    }

    fn check(&self) -> Result<(), ConfigError> {
        match &self.0 {
            Kind::Rate {
                concurrency,
                common,
            } => {
                if *concurrency == 0 {
                    return Err(ConfigError::invalid("concurrency", "must be at least 1"));
                }
                common.queue.check()
            }
            Kind::Throughput { credits, common } => {
                credits.check()?;
                // Only `ThroughputController::adjust_quota` changes a manual
                // quota, and a group has no such method: once spent, the group
                // would never start a job again.
                if matches!(credits.quota, Some(Quota::Manual { .. })) {
                    return Err(ConfigError::invalid(
                        "quota",
                        "a group cannot use `Quota::Manual`, because nothing can adjust a \
                         group's quota; use `Quota::Refill` or `Quota::Reset`",
                    ));
                }
                common.queue.check()
            }
            Kind::Reject => Ok(()),
        }
    }

    /// The child this policy asks for: `None` when it refuses the key, and an
    /// error when its values cannot be used.
    pub(super) fn blueprint(&self) -> Result<Option<Blueprint>, ConfigError> {
        self.check()?;
        Ok(match &self.0 {
            Kind::Rate {
                concurrency,
                common,
            } => Some(Blueprint {
                queue: common.queue.clone(),
                clock: common.clock.clone(),
                concurrency: Some(*concurrency),
                credits: None,
            }),
            Kind::Throughput { credits, common } => Some(Blueprint {
                queue: common.queue.clone(),
                clock: common.clock.clone(),
                concurrency: None,
                credits: Some(*credits),
            }),
            Kind::Reject => None,
        })
    }
}

impl fmt::Debug for GroupPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.0 {
            Kind::Rate {
                concurrency,
                common,
            } => f
                .debug_struct("Rate")
                .field("concurrency", concurrency)
                .field("queue", &common.queue)
                .field("own_clock", &common.clock.is_some())
                .finish(),
            Kind::Throughput { credits, common } => f
                .debug_struct("Throughput")
                .field("credits", credits)
                .field("queue", &common.queue)
                .field("own_clock", &common.clock.is_some())
                .finish(),
            Kind::Reject => f.write_str("Reject"),
        }
    }
}

/// The options both kinds of group take, for a type with a `queue` and a
/// `clock` field.
macro_rules! common_methods {
    ($group:ident) => {
        /// How many jobs may wait in this group. **Required**: the policy is not
        /// a [`GroupPolicy`] without it. Zero means a job starts at once or
        /// overflows.
        ///
        /// The bound applies to each group, so up to `max_queued` times
        /// `max_active_groups` jobs can wait in total.
        pub fn max_queued(mut self, max_queued: usize) -> $group<Set> {
            self.queue.max_queued = max_queued;
            self.retype()
        }

        /// Reads this group's time from `clock` instead of the owner's. The
        /// owner's clock still decides when the group has been idle for long
        /// enough.
        pub fn clock(mut self, clock: impl Clock) -> Self {
            self.clock = Some(Arc::new(clock));
            self
        }
    };
}

// DGC-033: the `compile_fail` example below is the test that a rate group has
// no throughput option.
/// A group limited by concurrency, made by [`GroupPolicy::rate`].
///
/// It becomes a [`GroupPolicy`] once [`max_queued`](Self::max_queued) is set:
/// with `.into()`, by being returned from `configure_group`, or checked at once
/// with [`build`](RateGroup::build). It has no throughput options:
///
/// ```compile_fail,E0599
/// use limitful::{GroupPolicy, Pacing};
///
/// let policy = GroupPolicy::rate(8).max_queued(100).pacing(Pacing::Smooth);
/// ```
#[must_use = "a policy does nothing until `configure_group` returns it"]
pub struct RateGroup<Queue = Unset> {
    concurrency: usize,
    queue: QueueOptions,
    clock: Option<Arc<dyn Clock>>,
    bound: PhantomData<fn() -> Queue>,
}

impl<Queue> RateGroup<Queue> {
    common_methods!(RateGroup);
    queue_methods!();

    fn retype<Q>(self) -> RateGroup<Q> {
        RateGroup {
            concurrency: self.concurrency,
            queue: self.queue,
            clock: self.clock,
            bound: PhantomData,
        }
    }
}

impl<Queue> RateGroup<Queue> {
    /// Checks the policy now, for a startup that should fail early. Return
    /// clones of the result from `configure_group`. It compiles only once
    /// `max_queued` is set.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Invalid`] names the first option that cannot be used.
    pub fn build(self) -> Result<GroupPolicy, ConfigError>
    where
        Queue: MaxQueuedIsSet,
    {
        let policy = GroupPolicy::from(self);
        policy.check()?;
        Ok(policy)
    }
}

/// Defers the check to the creation of the group, where an invalid policy is
/// [`Error::InvalidGroupConfiguration`](crate::Error::InvalidGroupConfiguration).
impl<Queue: MaxQueuedIsSet> From<RateGroup<Queue>> for GroupPolicy {
    fn from(group: RateGroup<Queue>) -> Self {
        Self(Kind::Rate {
            concurrency: group.concurrency,
            common: Common {
                queue: group.queue,
                clock: group.clock,
            },
        })
    }
}

impl<Queue> fmt::Debug for RateGroup<Queue> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RateGroup")
            .field("concurrency", &self.concurrency)
            .field("queue", &self.queue)
            .finish_non_exhaustive()
    }
}

/// A group limited by starts per period, made by [`GroupPolicy::throughput`].
///
/// It becomes a [`GroupPolicy`] once [`max_queued`](Self::max_queued) is set:
/// with `.into()`, by being returned from `configure_group`, or checked at once
/// with [`build`](ThroughputGroup::build).
///
/// It takes the options of a
/// [`ThroughputBuilder`](crate::ThroughputBuilder) that concern one group. Its
/// quota is a [`Quota::Refill`] or a [`Quota::Reset`]: a group has no
/// `adjust_quota`, so a [`Quota::Manual`] could never be refilled, and a policy
/// with one is refused as invalid.
///
/// ```
/// use limitful::{GroupPolicy, Quota, ThroughputStrategy};
/// use std::time::Duration;
///
/// let manual = Quota::Manual {
///     capacity: 100,
///     initial_credits: 100,
/// };
/// let policy = GroupPolicy::throughput(20, Duration::from_secs(1), ThroughputStrategy::SlidingWindow)
///     .max_queued(200)
///     .quota(manual)
///     .build();
/// assert!(policy.is_err());
/// ```
///
/// A policy that can be used:
///
/// ```
/// use limitful::{DynamicGroupController, GroupPolicy, Pacing, ThroughputStrategy};
/// use std::time::Duration;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// // Each API key: 20 starts a second, spread evenly, and 200 waiting.
/// let per_key = DynamicGroupController::builder(|_: &String| {
///     let strategy = ThroughputStrategy::SlidingWindow;
///     GroupPolicy::throughput(20, Duration::from_secs(1), strategy)
///         .pacing(Pacing::Smooth)
///         .max_queued(200)
/// })
/// .idle_time_to_live(Duration::from_secs(600))
/// .max_active_groups(10_000)
/// .build()?;
///
/// per_key.run(String::from("key-1"), async { Ok::<_, std::io::Error>(()) }).await?;
/// assert_eq!(per_key.snapshot().throughput_groups, 1);
/// # Ok(())
/// # }
/// ```
#[must_use = "a policy does nothing until `configure_group` returns it"]
pub struct ThroughputGroup<Queue = Unset> {
    credits: CreditOptions,
    queue: QueueOptions,
    clock: Option<Arc<dyn Clock>>,
    bound: PhantomData<fn() -> Queue>,
}

impl<Queue> ThroughputGroup<Queue> {
    common_methods!(ThroughputGroup);
    queue_methods!();
    credit_methods!();

    fn retype<Q>(self) -> ThroughputGroup<Q> {
        ThroughputGroup {
            credits: self.credits,
            queue: self.queue,
            clock: self.clock,
            bound: PhantomData,
        }
    }
}

impl<Queue> ThroughputGroup<Queue> {
    /// Checks the policy now, for a startup that should fail early. Return
    /// clones of the result from `configure_group`. It compiles only once
    /// `max_queued` is set.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Invalid`] names the first option that cannot be used.
    pub fn build(self) -> Result<GroupPolicy, ConfigError>
    where
        Queue: MaxQueuedIsSet,
    {
        let policy = GroupPolicy::from(self);
        policy.check()?;
        Ok(policy)
    }
}

/// Defers the check to the creation of the group, where an invalid policy is
/// [`Error::InvalidGroupConfiguration`](crate::Error::InvalidGroupConfiguration).
impl<Queue: MaxQueuedIsSet> From<ThroughputGroup<Queue>> for GroupPolicy {
    fn from(group: ThroughputGroup<Queue>) -> Self {
        Self(Kind::Throughput {
            credits: group.credits,
            common: Common {
                queue: group.queue,
                clock: group.clock,
            },
        })
    }
}

impl<Queue> fmt::Debug for ThroughputGroup<Queue> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ThroughputGroup")
            .field("credits", &self.credits)
            .field("queue", &self.queue)
            .finish_non_exhaustive()
    }
}
