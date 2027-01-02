//! Limits on how much work starts per period.

use std::{fmt, sync::Arc, time::Duration};

use crate::{
    Clock, ConfigError, Controller, ControllerEvent, ControllerState, JobOptions, Shutdown,
    Subscription, TokioClock, Totals,
    builder::{DEFAULT_MAX_QUEUED, QueueOptions, name_or_generated, positive, queue_methods},
    controller::{
        admission_methods,
        sealed::{Sealed, Token},
    },
    engine::{Admission, Balance, Change, Credits, Engine, Gate, Rate, Rule, Spacing},
    events::{Hub, Listener},
};

/// How a throughput limit counts starts. There is no default: each one allows
/// different bursts, so pick the one that matches the limit you must respect.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ThroughputStrategy {
    /// At most `limit` credits in each period. Periods follow one another from
    /// the controller's creation. Up to twice the limit can start around a boundary.
    FixedWindow,
    /// At most `limit` credits in **any** span of one period.
    ///
    /// Up to 4,096 distinct start moments per period are remembered exactly. A
    /// busier window remembers each further start up to `per / 4096` late, so a
    /// later job may wait that much longer than the exact rule asks. No job ever
    /// starts early.
    SlidingWindow,
    /// Credits arrive steadily at `limit` per period and are stored up to
    /// `capacity`, which is the largest burst.
    TokenBucket {
        /// The most credits the bucket holds.
        capacity: u32,
        /// What the bucket holds at creation.
        start: Start,
    },
}

impl ThroughputStrategy {
    /// A token bucket that holds at most `capacity` credits.
    #[must_use]
    pub fn token_bucket(capacity: u32, start: Start) -> Self {
        Self::TokenBucket { capacity, start }
    }
}

/// A token bucket's level at creation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Start {
    /// No credits: a restart cannot repeat a burst the other side still remembers.
    Empty,
    /// A full bucket: the first burst may start at once.
    Full,
    /// This many credits, at most the capacity.
    Tokens(u32),
}

/// Whether starts are spread over the period.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Pacing {
    /// Jobs start as soon as there are credits.
    #[default]
    Burst,
    /// A job of cost `c` keeps the next one away for `c × per / limit`.
    ///
    /// The gap counts from the moment the job really started, and it ends when
    /// the clock's timer fires, which tokio rounds up to a whole millisecond. So
    /// a gap that is not a whole number of milliseconds becomes the next one, and
    /// no more than one job starts per millisecond: 600 per second runs at 500,
    /// and nothing runs faster than 1,000. Use `Burst` for higher rates.
    Smooth,
}

/// A stored allowance that applies next to the strategy. The stricter one wins.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Quota {
    /// Changes only through [`adjust_quota`](ThroughputController::adjust_quota).
    Manual {
        /// The most credits it holds.
        capacity: u32,
        /// The balance at creation.
        initial_credits: u32,
    },
    /// Adds `credits` every `every`, up to `capacity`.
    Refill {
        /// The most credits it holds.
        capacity: u32,
        /// The balance at creation.
        initial_credits: u32,
        /// Credits added each time.
        credits: u32,
        /// The interval, counted from creation.
        every: Duration,
    },
    /// Replaces the balance with `credits` every `every`. Unused credits are lost.
    Reset {
        /// The most credits it holds, when `adjust_quota` raises the balance.
        capacity: u32,
        /// The balance at creation and after each reset.
        credits: u32,
        /// The interval, counted from creation.
        every: Duration,
    },
}

impl Quota {
    pub(crate) fn capacity(self) -> u32 {
        match self {
            Self::Manual { capacity, .. }
            | Self::Refill { capacity, .. }
            | Self::Reset { capacity, .. } => capacity,
        }
    }

    pub(crate) fn opening_balance(self) -> u32 {
        match self {
            Self::Manual {
                initial_credits, ..
            }
            | Self::Refill {
                initial_credits, ..
            } => initial_credits,
            Self::Reset { credits, .. } => credits,
        }
    }

    pub(crate) fn every(self) -> Option<Duration> {
        match self {
            Self::Manual { .. } => None,
            Self::Refill { every, .. } | Self::Reset { every, .. } => Some(every),
        }
    }

    fn check(self) -> Result<(), ConfigError> {
        let invalid = |reason: &str| Err(ConfigError::invalid("quota", reason));
        if self.capacity() == 0 {
            return invalid("`capacity` must be at least 1");
        }
        if self.opening_balance() > self.capacity() {
            return invalid("the starting balance must not exceed `capacity`");
        }
        if self.every() == Some(Duration::ZERO) {
            return invalid("`every` must be longer than zero");
        }
        match self {
            Self::Refill { credits: 0, .. } | Self::Reset { credits: 0, .. } => {
                invalid("`credits` must be at least 1")
            }
            _ => Ok(()),
        }
    }
}

/// A change of a quota's balance.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum QuotaAdjustment {
    /// Adds credits, up to the capacity.
    Add(u32),
    /// Removes exactly this many, or fails and changes nothing.
    Subtract(u32),
    /// Removes up to this many, stopping at zero.
    SubtractAtMost(u32),
    /// Replaces the balance, up to the capacity.
    Set(u32),
}

/// Why [`adjust_quota`](ThroughputController::adjust_quota) changed nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum QuotaAdjustmentError {
    /// The controller has no quota.
    NoQuota,
    /// [`QuotaAdjustment::Subtract`] asked for more than there is.
    InsufficientBalance {
        /// The balance, unchanged.
        balance: u32,
    },
    /// The controller is closed.
    Closed,
}

impl fmt::Display for QuotaAdjustmentError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::NoQuota => f.write_str("the controller has no quota"),
            Self::InsufficientBalance { balance } => {
                write!(f, "the quota holds only {balance} credits")
            }
            Self::Closed => f.write_str("the controller is closed"),
        }
    }
}

impl std::error::Error for QuotaAdjustmentError {}

/// A new configuration for a running [`ThroughputController`].
///
/// The rate is always replaced. Every other setting keeps its current value
/// unless it is set here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThroughputUpdate {
    rule: Rule,
    expected_generation: Option<u64>,
    max_queued: Option<usize>,
    pacing: Option<Pacing>,
    minimum_start_spacing: Option<Setting<Duration>>,
    quota: Option<QuotaChange>,
}

impl ThroughputUpdate {
    /// Replaces the limit, the period and the strategy.
    ///
    /// A token bucket that stays a token bucket keeps its credits, whatever
    /// [`Start`] says here.
    #[must_use]
    pub fn new(limit: u32, per: Duration, strategy: ThroughputStrategy) -> Self {
        Self {
            rule: Rule {
                limit,
                per,
                strategy,
            },
            expected_generation: None,
            max_queued: None,
            pacing: None,
            minimum_start_spacing: None,
            quota: None,
        }
    }

    /// Fails with [`UpdateError::StaleGeneration`] unless the controller is still
    /// at this [generation](ThroughputSnapshot::generation).
    #[must_use]
    pub fn expected_generation(mut self, generation: u64) -> Self {
        self.expected_generation = Some(generation);
        self
    }

    /// Changes the queue bound at once. Jobs already queued stay.
    #[must_use]
    pub fn max_queued(mut self, max_queued: usize) -> Self {
        self.max_queued = Some(max_queued);
        self
    }

    /// Changes the pacing.
    #[must_use]
    pub fn pacing(mut self, pacing: Pacing) -> Self {
        self.pacing = Some(pacing);
        self
    }

    /// Changes the minimum start spacing. Zero is an error, as on the builder:
    /// [`without_minimum_start_spacing`](Self::without_minimum_start_spacing)
    /// removes it.
    #[must_use]
    pub fn minimum_start_spacing(mut self, spacing: Duration) -> Self {
        self.minimum_start_spacing = Some(Setting::To(spacing));
        self
    }

    /// Removes the minimum start spacing. The next start still keeps the old
    /// distance from the last one.
    #[must_use]
    pub fn without_minimum_start_spacing(mut self) -> Self {
        self.minimum_start_spacing = Some(Setting::Remove);
        self
    }

    /// Changes the quota's rules at its next interval and keeps its balance. A
    /// smaller capacity applies at once. Without a quota so far, this adds one at
    /// once, with its starting balance.
    #[must_use]
    pub fn quota(mut self, quota: Quota) -> Self {
        self.quota = Some(QuotaChange::To(quota));
        self
    }

    /// Removes the quota at its next interval, or at once if it is manual.
    #[must_use]
    pub fn without_quota(mut self) -> Self {
        self.quota = Some(QuotaChange::Remove);
        self
    }
}

/// What an update does to a setting that may be absent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Setting<T> {
    To(T),
    Remove,
}
pub(crate) type QuotaChange = Setting<Quota>;

/// Why [`update`](ThroughputController::update) changed nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum UpdateError {
    /// Another update came first.
    StaleGeneration {
        /// The generation in force.
        current: u64,
    },
    /// The named setting has an invalid value.
    Invalid {
        /// The setting.
        option: &'static str,
        /// What is wrong and what is accepted.
        reason: String,
    },
    /// The controller is closed.
    Closed,
}

impl fmt::Display for UpdateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::StaleGeneration { current } => {
                write!(f, "the configuration is already at generation {current}")
            }
            Self::Invalid { option, reason } => write!(f, "invalid `{option}`: {reason}"),
            Self::Closed => f.write_str("the controller is closed"),
        }
    }
}

impl std::error::Error for UpdateError {}

impl From<ConfigError> for UpdateError {
    fn from(error: ConfigError) -> Self {
        let ConfigError::Invalid { option, reason } = error;
        Self::Invalid { option, reason }
    }
}

fn check_rule(rule: Rule) -> Result<(), ConfigError> {
    if rule.limit == 0 {
        return Err(ConfigError::invalid("limit", "must be at least 1"));
    }
    positive("per", Some(rule.per))?;
    if u64::try_from(rule.per.as_nanos()).is_err() {
        return Err(ConfigError::invalid(
            "per",
            "must be shorter than 500 years",
        ));
    }
    if let ThroughputStrategy::TokenBucket { capacity, start } = rule.strategy {
        if capacity == 0 {
            return Err(ConfigError::invalid(
                "strategy",
                "`capacity` must be at least 1",
            ));
        }
        if matches!(start, Start::Tokens(tokens) if tokens > capacity) {
            return Err(ConfigError::invalid(
                "strategy",
                "`Start::Tokens` must not exceed `capacity`",
            ));
        }
    }
    Ok(())
}

/// The gates of a throughput limit before they are checked.
#[derive(Debug, Clone, Copy)]
pub(crate) struct CreditOptions {
    pub(crate) rule: Rule,
    pub(crate) pacing: Pacing,
    pub(crate) minimum_start_spacing: Option<Duration>,
    pub(crate) quota: Option<Quota>,
}

impl CreditOptions {
    pub(crate) fn new(limit: u32, per: Duration, strategy: ThroughputStrategy) -> Self {
        Self {
            rule: Rule {
                limit,
                per,
                strategy,
            },
            pacing: Pacing::Burst,
            minimum_start_spacing: None,
            quota: None,
        }
    }

    pub(crate) fn check(&self) -> Result<(), ConfigError> {
        check_rule(self.rule)?;
        positive("minimum_start_spacing", self.minimum_start_spacing)?;
        self.quota.map_or(Ok(()), Quota::check)
    }

    /// The gates as they are at creation.
    pub(crate) fn open(&self, now: tokio::time::Instant) -> Gate {
        Gate::Credits(Box::new(Credits {
            rate: Rate::new(self.rule, now),
            spacing: Spacing::new(self.pacing, self.minimum_start_spacing),
            quota: self.quota.map(|quota| Balance::new(quota, now)),
            generation: 1,
        }))
    }
}

/// The credit options as builder methods, for a builder with a `credits` field.
macro_rules! credit_methods {
    () => {
        /// Whether starts are spread over the period. The default is
        /// `Pacing::Burst`: they are not.
        pub fn pacing(mut self, pacing: $crate::Pacing) -> Self {
            self.credits.pacing = pacing;
            self
        }

        /// The shortest time between two starts, whatever they cost. Not set by
        /// default. Like [`Pacing::Smooth`]($crate::Pacing::Smooth), the gap
        /// ends when the clock's timer fires, which tokio rounds up to a whole
        /// millisecond.
        pub fn minimum_start_spacing(mut self, spacing: ::std::time::Duration) -> Self {
            self.credits.minimum_start_spacing = Some(spacing);
            self
        }

        /// Adds a stored allowance, such as a daily budget. Not set by default.
        pub fn quota(mut self, quota: $crate::Quota) -> Self {
            self.credits.quota = Some(quota);
            self
        }
    };
}

pub(crate) use credit_methods;

/// Limits how many credits' worth of work **starts** per period.
///
/// A job spends its cost (`1` unless [`JobOptions::cost`] says otherwise) the
/// moment it starts, and never gets it back. Slow jobs may pile up: run them
/// inside a [`RateController`](crate::RateController) to bound that too.
///
/// A job that is too expensive right now holds back the cheaper ones behind it.
///
/// A start is counted at the moment the controller grants it. The work of
/// [`run`](Self::run) begins when its future is next polled, so a caller that
/// does not poll for a while (a `buffer_unordered` stream whose consumer is busy
/// between items) lets jobs that were granted one by one begin together. When
/// the limit must hold at the moment the work begins, use
/// [`spawn`](Self::spawn), or drive the stream from a task of its own.
///
/// Clones are handles to the same controller. It needs a tokio runtime with time
/// enabled.
///
/// ```
/// use limitful::{ThroughputController, ThroughputStrategy};
/// use std::time::Duration;
///
/// # #[tokio::main(flavor = "current_thread", start_paused = true)]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let strategy = ThroughputStrategy::SlidingWindow;
/// let pace = ThroughputController::builder(2, Duration::from_secs(1), strategy).build()?;
/// let started = tokio::time::Instant::now();
/// for _ in 0..3 {
///     pace.run(async { Ok::<_, std::io::Error>(()) }).await?;
/// }
/// assert_eq!(started.elapsed(), Duration::from_secs(1));
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct ThroughputController {
    engine: Arc<Engine>,
}

impl ThroughputController {
    /// Starts a controller that lets `limit` credits start per `per`.
    ///
    /// No policy raises the limit. A token bucket can also spend its stored burst.
    pub fn builder(limit: u32, per: Duration, strategy: ThroughputStrategy) -> ThroughputBuilder {
        ThroughputBuilder {
            credits: CreditOptions::new(limit, per, strategy),
            queue: QueueOptions::new(DEFAULT_MAX_QUEUED),
            clock: Arc::new(TokioClock),
            name: None,
            listeners: Vec::new(),
        }
    }

    admission_methods!();

    /// Replaces the configuration while jobs run and wait, and returns its
    /// generation.
    ///
    /// No job starts earlier than both the old and the new rules allow. A fixed
    /// window finishes first. A sliding window enforces the old limit too for one
    /// more old period, and a longer period assumes that the limits so far were
    /// used in full where the old window has forgotten its starts. A token bucket
    /// keeps its credits. A change of strategy waits for the end of the fixed
    /// window, or else until every sliding limit still enforced has run out, and
    /// counts the starts the old strategy still remembers. Sending the same
    /// change again does not put that moment off.
    ///
    /// The generation counts accepted updates, so it goes up at once. The
    /// snapshot's `limit`, `per` and `strategy` are the rule in force, which is
    /// the old one until a staged change lands.
    ///
    /// # Errors
    ///
    /// Every error leaves the configuration as it was. [`UpdateError::Invalid`]
    /// names the option at fault. That includes an update after which a queued
    /// job could no longer start by waiting: it costs more than the new limit,
    /// bucket or quota ever holds, or more than a [`Quota::Reset`] resets to.
    ///
    /// # Examples
    ///
    /// ```
    /// use limitful::{ThroughputController, ThroughputStrategy, ThroughputUpdate, UpdateError};
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread", start_paused = true)]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let (second, strategy) = (Duration::from_secs(1), ThroughputStrategy::FixedWindow);
    /// let pace = ThroughputController::builder(100, second, strategy).build()?;
    ///
    /// // The provider raised the limit. A new controller is at generation 1.
    /// let raised = ThroughputUpdate::new(200, second, strategy).expected_generation(1);
    /// assert_eq!(pace.update(raised.clone()).await?, 2);
    ///
    /// // The same update again was made for a generation that is gone.
    /// let stale = pace.update(raised).await;
    /// assert_eq!(stale, Err(UpdateError::StaleGeneration { current: 2 }));
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Cancel safety
    ///
    /// The change is made in the first poll, so a dropped future that was never
    /// polled changed nothing.
    // `async` leaves room for shared limits, which must wait.
    #[allow(unknown_lints, clippy::unused_async, clippy::unused_async_trait_impl)]
    pub async fn update(&self, update: ThroughputUpdate) -> Result<u64, UpdateError> {
        check_rule(update.rule)?;
        if let Some(Setting::To(spacing)) = update.minimum_start_spacing {
            positive("minimum_start_spacing", Some(spacing))?;
        }
        if let Some(QuotaChange::To(quota)) = update.quota {
            quota.check()?;
        }
        self.engine.reconfigure(UpdateError::Closed, |parts| {
            let Gate::Credits(credits) = &mut *parts.gate else {
                return Err(UpdateError::Closed);
            };
            let from_generation = credits.generation;
            if update
                .expected_generation
                .is_some_and(|expected| expected != from_generation)
            {
                return Err(UpdateError::StaleGeneration {
                    current: from_generation,
                });
            }
            let mut next = credits.clone();
            let change = Change {
                rule: update.rule,
                pacing: update.pacing,
                minimum: update.minimum_start_spacing,
                quota: update.quota,
            };
            next.update(&change, parts.now);
            let stranded = parts.largest_queued.and_then(|cost| credits.strands(&next, cost));
            if let Some((cost, option, most)) = stranded {
                let reason = format!(
                    "a queued job costs {cost} and could no longer start by waiting: at most {most} credits would ever be available at once"
                );
                return Err(UpdateError::Invalid { option, reason });
            }
            let to_generation = next.generation;
            *credits = next;
            if let Some(max_queued) = update.max_queued {
                *parts.max_queued = max_queued;
            }
            let event =
                Box::new(
                    move |controller_id, occurred_at| ControllerEvent::ConfigurationUpdated {
                        controller_id,
                        occurred_at,
                        from_generation,
                        to_generation,
                    },
                );
            Ok((to_generation, event))
        })
    }

    /// Changes the quota's balance at once, starts what it now allows, and returns
    /// the new balance. It does not change the configuration's generation.
    ///
    /// # Errors
    ///
    /// Every error leaves the balance as it was:
    ///
    /// - [`QuotaAdjustmentError::NoQuota`]: the controller has no quota.
    /// - [`QuotaAdjustmentError::InsufficientBalance`]:
    ///   [`QuotaAdjustment::Subtract`] asked for more than the balance holds.
    /// - [`QuotaAdjustmentError::Closed`]: the controller is closed.
    ///
    /// # Examples
    ///
    /// ```
    /// use limitful::{Quota, QuotaAdjustment, QuotaAdjustmentError};
    /// use limitful::{ThroughputController, ThroughputStrategy};
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread", start_paused = true)]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let prepaid = Quota::Manual {
    ///     capacity: 1_000,
    ///     initial_credits: 0,
    /// };
    /// let strategy = ThroughputStrategy::FixedWindow;
    /// let sms = ThroughputController::builder(10, Duration::from_secs(1), strategy)
    ///     .quota(prepaid)
    ///     .build()?;
    ///
    /// // The customer bought 500 messages.
    /// assert_eq!(sms.adjust_quota(QuotaAdjustment::Add(500)).await?, 500);
    ///
    /// // `Subtract` takes all of it or nothing.
    /// let refund = sms.adjust_quota(QuotaAdjustment::Subtract(600)).await;
    /// assert_eq!(refund, Err(QuotaAdjustmentError::InsufficientBalance { balance: 500 }));
    /// assert_eq!(sms.snapshot().quota_balance, Some(500));
    /// # Ok(())
    /// # }
    /// ```
    ///
    /// # Cancel safety
    ///
    /// The change is made in the first poll, so a dropped future that was never
    /// polled changed nothing.
    // `async` leaves room for shared limits, which must wait.
    #[allow(unknown_lints, clippy::unused_async, clippy::unused_async_trait_impl)]
    pub async fn adjust_quota(
        &self,
        adjustment: QuotaAdjustment,
    ) -> Result<u32, QuotaAdjustmentError> {
        self.engine
            .reconfigure(QuotaAdjustmentError::Closed, |parts| {
                let Gate::Credits(credits) = &mut *parts.gate else {
                    return Err(QuotaAdjustmentError::NoQuota);
                };
                credits.roll(parts.now);
                let Some(quota) = &mut credits.quota else {
                    return Err(QuotaAdjustmentError::NoQuota);
                };
                let old = quota.credits;
                let new = match adjustment {
                    QuotaAdjustment::Add(credits) => old.saturating_add(credits),
                    QuotaAdjustment::Subtract(credits) => old
                        .checked_sub(credits)
                        .ok_or(QuotaAdjustmentError::InsufficientBalance { balance: old })?,
                    QuotaAdjustment::SubtractAtMost(credits) => old.saturating_sub(credits),
                    QuotaAdjustment::Set(credits) => credits,
                };
                let balance = new.min(quota.capacity());
                quota.credits = balance;
                let event =
                    Box::new(
                        move |controller_id, occurred_at| ControllerEvent::QuotaAdjusted {
                            controller_id,
                            occurred_at,
                            balance,
                        },
                    );
                Ok((balance, event))
            })
    }

    /// Attaches a listener until the returned [`Subscription`] is dropped.
    ///
    /// Listeners run one at a time, in commit order, with no lock held.
    ///
    /// A listener that owns a handle to this controller keeps it alive, and the
    /// controller keeps the listener, also after `close`. Drop the
    /// [`Subscription`] when you are done, or let the listener own a `Weak` or
    /// a channel instead of the handle.
    pub fn subscribe(
        &self,
        listener: impl Fn(&ControllerEvent) + Send + Sync + 'static,
    ) -> Subscription {
        self.engine.hub().subscribe(listener)
    }

    /// The controller's state now, as a value that never changes.
    #[must_use]
    pub fn snapshot(&self) -> ThroughputSnapshot {
        let reading = self.engine.read();
        let next_eligible_in = self.engine.next_start_in();
        self.engine.with_gate(|gate, now| {
            let Gate::Credits(credits) = gate else {
                unreachable!("a throughput controller is built with a credit gate")
            };
            let credits_available = credits.available(now);
            ThroughputSnapshot {
                state: reading.state,
                limit: credits.rate.rule.limit,
                per: credits.rate.rule.per,
                strategy: credits.rate.rule.strategy,
                credits_available,
                quota_balance: credits.quota.as_ref().map(|quota| quota.credits),
                next_eligible_in,
                in_flight: reading.in_flight,
                queued: reading.queued,
                waiting_for_queue: reading.waiting,
                generation: credits.generation,
                totals: Totals {
                    rejected: reading.rejected,
                },
                listener_panics: self.engine.hub().panics(),
            }
        })
    }

    /// Begins shutdown and returns at once. From now on every submission gets
    /// [`Error::Closed`](crate::Error::Closed).
    ///
    /// `Drain` still keeps to the limit, so it takes as long as the queue needs. A
    /// later `CancelPending` escalates it. Any other repeat does nothing.
    pub fn close(&self, mode: Shutdown) {
        self.engine.close(mode);
    }

    /// Resolves once shutdown has finished and every listener has been called
    /// for every event up to the `Closed` state change. It does not start a
    /// shutdown.
    ///
    /// A listener must not wait for it: the listener is one of the calls it
    /// waits for.
    ///
    /// # Cancel safety
    ///
    /// Dropping it stops the wait, not the shutdown.
    pub async fn closed(&self) {
        self.engine.closed().await;
    }
}

impl Sealed for ThroughputController {
    #[allow(private_interfaces)]
    fn admission(&self, _: Token) -> Arc<dyn Admission> {
        Arc::clone(&self.engine) as Arc<dyn Admission>
    }

    fn estimate(&self, options: &JobOptions, _: Token) -> Option<Duration> {
        self.engine.estimate(options)
    }
}

impl Controller for ThroughputController {}

impl fmt::Debug for ThroughputController {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ThroughputController")
            .field(&self.snapshot())
            .finish()
    }
}

/// Configures a [`ThroughputController`].
#[must_use = "a builder does nothing until `build`"]
pub struct ThroughputBuilder {
    credits: CreditOptions,
    queue: QueueOptions,
    clock: Arc<dyn Clock>,
    name: Option<Arc<str>>,
    listeners: Vec<Listener<ControllerEvent>>,
}

impl ThroughputBuilder {
    /// How many jobs may wait. The default is 1,024. Zero means a job starts at
    /// once or overflows.
    pub fn max_queued(mut self, max_queued: usize) -> Self {
        self.queue.max_queued = max_queued;
        self
    }

    queue_methods!();
    credit_methods!();

    /// Reads time from `clock` instead of tokio's.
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
    /// the order they were added. A listener that owns a handle to this
    /// controller keeps it alive; see [`Subscription`].
    pub fn on_event(mut self, listener: impl Fn(&ControllerEvent) + Send + Sync + 'static) -> Self {
        self.listeners.push(Arc::new(listener));
        self
    }

    /// Checks the options and creates the controller. Periods count from now.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Invalid`] names the first option that cannot be used:
    ///
    /// - a `limit` of zero;
    /// - a `per` of zero, or one too long to count in nanoseconds (about 584
    ///   years);
    /// - a token bucket with a `capacity` of zero, or with more
    ///   [`Start::Tokens`] than its `capacity`;
    /// - a `minimum_start_spacing`, a timeout or a grace period of zero;
    /// - a quota with a `capacity`, `credits` or `every` of zero, or with a
    ///   starting balance above its `capacity`;
    /// - `pre_admission_timeout` with `Overflow::Reject`, under which nobody
    ///   waits.
    pub fn build(self) -> Result<ThroughputController, ConfigError> {
        self.credits.check()?;
        self.queue.check()?;
        let settings = self
            .queue
            .settings(name_or_generated(self.name, "throughput"), None);
        let gate = self.credits.open(self.clock.now());
        let hub = Hub::new(self.listeners);
        Ok(ThroughputController {
            engine: Engine::new(settings, gate, self.clock, hub, None, None),
        })
    }
}

impl fmt::Debug for ThroughputBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ThroughputBuilder")
            .field("credits", &self.credits)
            .field("queue", &self.queue)
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

/// A [`ThroughputController`]'s state at one moment.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ThroughputSnapshot {
    /// The lifecycle state.
    pub state: ControllerState,
    /// Credits per period. After an update, the value in force now: a staged
    /// change shows when it lands.
    pub limit: u32,
    /// The period.
    pub per: Duration,
    /// The strategy.
    pub strategy: ThroughputStrategy,
    /// Credits a job could spend now, by the strategy and the quota.
    pub credits_available: u32,
    /// The quota's balance, if there is a quota.
    pub quota_balance: Option<u32>,
    /// How long until the next queued job may start. `None` when none waits for
    /// time to pass.
    pub next_eligible_in: Option<Duration>,
    /// Jobs running. Not limited by this controller.
    pub in_flight: usize,
    /// Jobs in the queue.
    pub queued: usize,
    /// Callers waiting for room in the queue.
    pub waiting_for_queue: usize,
    /// Goes up by one with every accepted update, at once, also when the new rule
    /// is staged for later. The first is `1`.
    pub generation: u64,
    /// Counts since creation.
    pub totals: Totals,
    /// Listener calls that panicked.
    pub listener_panics: u64,
}
