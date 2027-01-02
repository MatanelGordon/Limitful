//! The builder: required options checked by the compiler, values checked at `build`.

use std::{fmt, future::Future, marker::PhantomData, sync::Arc, time::Duration};

use super::{
    AccumulatorEvent, AsyncAccumulator, Batch, OverMaxPolicy,
    compensation::{Compensation, CompensationError, Compensator},
    core::{self, Inner, Parts, Weigh},
    correlate::Correlation,
    plan::{Bounds, WeightBound},
    state::Limits,
};
use crate::{
    Clock, ConfigError, Controller, Overflow, Set, TokioClock, Unset,
    builder::{DEFAULT_MAX_QUEUED, name_or_generated, positive},
    events::{Hub, Listener},
};

/// Configures an [`AsyncAccumulator`].
///
/// A batch bound and the accumulation interval are required, in any order:
/// `build` compiles only once [`max_batch_size`](Self::max_batch_size) or
/// [`weigh_by`](Self::weigh_by), and
/// [`accumulation_interval`](Self::accumulation_interval), have been called.
/// Every other option has a default.
///
/// ```
/// use limitful::{AsyncAccumulator, Batch};
/// use std::time::Duration;
///
/// let lookups = AsyncAccumulator::builder(|ids: Batch<u32>| async move {
///     Ok::<_, std::io::Error>(ids.iter().map(|id| Ok(id * 2)).collect())
/// })
/// .accumulation_interval(Duration::from_millis(20))
/// .max_batch_size(100)
/// .build()?;
/// # let _ = lookups;
/// # Ok::<(), limitful::ConfigError>(())
/// ```
///
/// Without the interval `build` does not compile:
///
/// ```compile_fail,E0277
/// use limitful::{AsyncAccumulator, Batch};
///
/// let lookups = AsyncAccumulator::builder(|ids: Batch<u32>| async move {
///     Ok::<_, std::io::Error>(ids.iter().map(|id| Ok(id * 2)).collect())
/// })
/// .max_batch_size(100)
/// .build();
/// ```
///
/// Without a batch bound it does not either:
///
/// ```compile_fail,E0277
/// use limitful::{AsyncAccumulator, Batch};
/// use std::time::Duration;
///
/// let lookups = AsyncAccumulator::builder(|ids: Batch<u32>| async move {
///     Ok::<_, std::io::Error>(ids.iter().map(|id| Ok(id * 2)).collect())
/// })
/// .accumulation_interval(Duration::from_millis(20))
/// .build();
/// ```
///
/// Nor with neither of the two:
///
/// ```compile_fail,E0277
/// use limitful::{AsyncAccumulator, Batch};
///
/// let lookups = AsyncAccumulator::builder(|ids: Batch<u32>| async move {
///     Ok::<_, std::io::Error>(ids.iter().map(|id| Ok(id * 2)).collect())
/// })
/// .max_queued(10)
/// .build();
/// ```
#[must_use = "a builder does nothing until `build` is called"]
pub struct AccumulatorBuilder<I, T, E, Bound = Unset, Interval = Unset> {
    config: Config<I, T, E>,
    required: PhantomData<fn() -> (Bound, Interval)>,
}

mod sealed {
    pub trait Sealed {}
    impl Sealed for crate::Set {}
}

/// Says that an [`AccumulatorBuilder`] has a batch bound.
///
/// Only [`Set`] implements it. It exists so that a `build()` without a bound
/// is a compile error that names the options.
#[diagnostic::on_unimplemented(
    message = "`max_batch_size` or `weigh_by` is required, and this builder has neither yet",
    label = "call `.max_batch_size(..)` or `.weigh_by(..)` before `.build()`",
    note = "without a bound, a batch would take everything that is queued"
)]
pub trait BatchBoundIsSet: sealed::Sealed {}

impl BatchBoundIsSet for Set {}

/// Says that an [`AccumulatorBuilder`] has its `accumulation_interval`.
///
/// Only [`Set`] implements it. It exists so that a `build()` without the
/// option is a compile error that names the option.
#[diagnostic::on_unimplemented(
    message = "`accumulation_interval` is required, and this builder has none yet",
    label = "call `.accumulation_interval(..)` before `.build()`",
    note = "it says how long a batch that is not full waits for more items"
)]
pub trait AccumulationIntervalIsSet: sealed::Sealed {}

impl AccumulationIntervalIsSet for Set {}

struct Config<I, T, E> {
    parts: Parts<I, T, E>,
    max_batch_size: Option<usize>,
    weight: Option<WeightBound>,
    interval: Duration,
    max_queued: usize,
    max_concurrent_batches: usize,
    overflow: Overflow,
    pre_admission_timeout: Option<Duration>,
    queue_wait_timeout: Option<Duration>,
    item_execution_timeout: Option<Duration>,
    batch_execution_timeout: Option<Duration>,
    clock: Option<Arc<dyn Clock>>,
    name: Option<Arc<str>>,
    listeners: Vec<Listener<AccumulatorEvent>>,
}

impl<I, T, E> AccumulatorBuilder<I, T, E>
where
    I: Send + 'static,
    T: Send + 'static,
    E: Send + Sync + 'static,
{
    pub(super) fn new<Fut>(batch: impl Fn(Batch<I>) -> Fut + Send + Sync + 'static) -> Self
    where
        Fut: Future<Output = Result<Vec<Result<T, E>>, E>> + Send + 'static,
    {
        Self {
            config: Config {
                parts: Parts {
                    batch: Box::new(move |inputs| Box::pin(batch(inputs))),
                    weigh: None,
                    correlation: Correlation::positional(),
                    compensator: None,
                    gate: None,
                },
                max_batch_size: None,
                weight: None,
                interval: Duration::ZERO,
                max_queued: DEFAULT_MAX_QUEUED,
                max_concurrent_batches: 1,
                overflow: Overflow::Reject,
                pre_admission_timeout: None,
                queue_wait_timeout: None,
                item_execution_timeout: None,
                batch_execution_timeout: None,
                clock: None,
                name: None,
                listeners: Vec::new(),
            },
            required: PhantomData,
        }
    }
}

impl<I, T, E, Bound, Interval> AccumulatorBuilder<I, T, E, Bound, Interval> {
    fn with<B, W>(
        mut self,
        change: impl FnOnce(&mut Config<I, T, E>),
    ) -> AccumulatorBuilder<I, T, E, B, W> {
        change(&mut self.config);
        AccumulatorBuilder {
            config: self.config,
            required: PhantomData,
        }
    }

    /// Closes a batch when it holds this many items. At least 1.
    ///
    /// Together with [`weigh_by`](Self::weigh_by), both bounds hold: a batch
    /// closes on whichever it reaches first.
    pub fn max_batch_size(self, value: usize) -> AccumulatorBuilder<I, T, E, Set, Interval> {
        self.with(|config| config.max_batch_size = Some(value))
    }

    /// Closes batches on a weight budget, such as tokens, bytes or rows.
    ///
    /// `weight` runs once per item, on the submitting task, before the item is
    /// queued; it must return at least 1. A batch closes when the next item
    /// would take it above `max_batch_weight`, and that item leads the next
    /// batch. `over_max` decides what happens to an item that is above the
    /// budget on its own.
    ///
    /// # Examples
    ///
    /// ```
    /// use limitful::{AsyncAccumulator, Batch, OverMaxPolicy};
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread", start_paused = true)]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// // Each caller learns the weight of the batch its text travelled in.
    /// let weights = AsyncAccumulator::builder(|texts: Batch<String>| async move {
    ///     let weight = texts.total_weight();
    ///     Ok::<_, std::io::Error>(texts.iter().map(|_| Ok(weight)).collect())
    /// })
    /// .weigh_by(
    ///     |text: &String| u32::try_from(text.len()).unwrap_or(u32::MAX),
    ///     8, // at most 8 bytes per call
    ///     OverMaxPolicy::Reject,
    /// )
    /// .accumulation_interval(Duration::from_millis(10))
    /// .build()?;
    ///
    /// // 3 + 5 bytes fill one batch. The next text leads the following batch.
    /// let (a, b, c) = tokio::join!(
    ///     weights.submit(String::from("abc")),
    ///     weights.submit(String::from("defgh")),
    ///     weights.submit(String::from("ij")),
    /// );
    /// assert_eq!((a?, b?, c?), (Some(8), Some(8), Some(2)));
    /// # Ok(())
    /// # }
    /// ```
    pub fn weigh_by(
        self,
        weight: impl Fn(&I) -> u32 + Send + Sync + 'static,
        max_batch_weight: u32,
        over_max: OverMaxPolicy,
    ) -> AccumulatorBuilder<I, T, E, Set, Interval> {
        let weigh: Weigh<I> = Box::new(weight);
        self.with(|config| {
            config.parts.weigh = Some(weigh);
            config.weight = Some(WeightBound {
                max: max_batch_weight,
                over_max,
            });
        })
    }

    /// How long a batch may wait for more items, counted from the moment its
    /// first item was handed over. Nothing counts down while the queue is
    /// empty. An item that had to wait for queue room has been counting since
    /// then: after a whole window it goes with the next free slot.
    pub fn accumulation_interval(self, value: Duration) -> AccumulatorBuilder<I, T, E, Bound, Set> {
        self.with(|config| config.interval = value)
    }

    /// How many items may wait for a batch. The default is 1024.
    ///
    /// It must be at least [`max_batch_size`](Self::max_batch_size): a queue
    /// that cannot hold one full batch would refuse items while it waits for
    /// a window to end. That also holds for the default, so a batch size above
    /// 1024 needs a `max_queued` of its own.
    pub fn max_queued(self, value: usize) -> Self {
        self.with(|config| config.max_queued = value)
    }

    /// How many batches may run at once. The default is 1.
    ///
    /// A batch holds its slot from the moment it is due until its batch
    /// function returns. What is queued while every slot is busy starts as
    /// soon as one is free, without waiting for a window.
    pub fn max_concurrent_batches(self, value: usize) -> Self {
        self.with(|config| config.max_concurrent_batches = value)
    }

    /// What a full queue does with a new item. The default is
    /// [`Overflow::Reject`].
    pub fn overflow(self, overflow: Overflow) -> Self {
        self.with(|config| config.overflow = overflow)
    }

    /// How long a caller may wait for room in a full queue. Needs an
    /// [`overflow`](Self::overflow) mode that waits. Not limited by default.
    pub fn pre_admission_timeout(self, timeout: Duration) -> Self {
        self.with(|config| config.pre_admission_timeout = Some(timeout))
    }

    /// How long an item may stay queued. An expired item is removed and joins
    /// no batch. Not limited by default.
    pub fn queue_wait_timeout(self, timeout: Duration) -> Self {
        self.with(|config| config.queue_wait_timeout = Some(timeout))
    }

    /// How long a caller waits for its batch, counted from the start of the
    /// batch. The caller gets `TimedOut`; the batch runs on for the others.
    /// Not limited by default.
    pub fn item_execution_timeout(self, timeout: Duration) -> Self {
        self.with(|config| config.item_execution_timeout = Some(timeout))
    }

    /// How long a batch function may run before every caller still waiting
    /// gets `TimedOut`. The function is not stopped and keeps its batching
    /// slot until it returns. Not limited by default.
    pub fn batch_execution_timeout(self, timeout: Duration) -> Self {
        self.with(|config| config.batch_execution_timeout = Some(timeout))
    }

    /// How results are matched to inputs. The default is
    /// [`Correlation::positional`].
    pub fn correlation(self, correlation: Correlation<I, T, E>) -> Self {
        self.with(|config| config.parts.correlation = correlation)
    }

    /// Where the accumulator reads the time and waits for it. The default is
    /// [`TokioClock`].
    pub fn clock(self, clock: impl Clock) -> Self {
        self.with(|config| config.clock = Some(Arc::new(clock)))
    }

    /// The accumulator's name, which starts every batch id. Generated by default.
    pub fn name(self, name: impl Into<Arc<str>>) -> Self {
        self.with(|config| config.name = Some(name.into()))
    }

    /// Attaches a listener for the accumulator's whole life. Each call adds
    /// one: the listeners given earlier stay.
    ///
    /// Each thread calls the listeners for what it did, with no lock held, so
    /// calls may overlap and events may arrive out of order. The task that
    /// caused an event calls them: keep them cheap. Call it once per listener:
    /// each call adds one, and they are called in the order they were added.
    pub fn on_event(self, listener: impl Fn(&AccumulatorEvent) + Send + Sync + 'static) -> Self {
        self.with(|config| config.listeners.push(Arc::new(listener)))
    }
}

impl<I, T, E, Bound, Interval> AccumulatorBuilder<I, T, E, Bound, Interval>
where
    I: Send + 'static,
    T: Send + 'static,
    E: Send + Sync + 'static,
{
    /// Runs every batch call as one job of `controller`, which decides when the
    /// call may start.
    ///
    /// A batch is formed when the controller admits it, so items stay queued,
    /// and can still be cancelled or time out, while it waits. One batch asks
    /// the controller at a time. The accumulator never closes the controller.
    ///
    /// If the controller refuses a batch, the items of that batch fail with
    /// its refusal, as does every batch that is due while it goes on refusing:
    /// full batches, and what a `flush` or a drain covers. Everything else,
    /// still queued or waiting for queue room, gets one fresh
    /// [`accumulation_interval`](Self::accumulation_interval) before it is
    /// asked for again; a controller that still refuses then fails it, and one
    /// that has admitted a batch meanwhile earns it another. When every queued
    /// item leaves while its batch waits, the wait is withdrawn, which the
    /// controller reports as a job that was cancelled while queued.
    ///
    /// A refusal includes a controller that is only busy: a
    /// `QueueFull` or `WaitingRoomFull` of the controller reaches items that
    /// this accumulator had accepted, so give the controller a queue that
    /// holds the batches you let wait. If the controller stops a batch that is
    /// running, every caller still waiting gets the controller's error.
    ///
    /// The controller sees how each call ended: a batch function that returns
    /// `Err` is a failed job, and one that panics a panicked job.
    ///
    /// # Examples
    ///
    /// ```
    /// use limitful::{AsyncAccumulator, Batch, RateController};
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread", start_paused = true)]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// // The database takes 4 statements at once, bulk inserts included.
    /// let database = RateController::builder(4).build()?;
    /// let inserts = AsyncAccumulator::builder(|rows: Batch<u32>| async move {
    ///     Ok::<_, std::io::Error>(rows.iter().map(|row| Ok(*row)).collect())
    /// })
    /// .max_batch_size(500)
    /// .accumulation_interval(Duration::from_millis(10))
    /// .controller(database.clone()) // a clone shares the 4 slots
    /// .build()?;
    ///
    /// assert_eq!(inserts.submit(7).await?, 7);
    /// # Ok(())
    /// # }
    /// ```
    pub fn controller(self, controller: impl Controller) -> Self {
        self.with(|config| {
            config.parts.gate = Some(core::gate(controller));
        })
    }

    /// Calls `f` once for each batch that produced something for a caller who
    /// did not receive it: a caller that cancelled, was dropped or timed out
    /// after the batch started, or every caller of a batch that was cancelled
    /// or timed out as a whole.
    ///
    /// The call happens after the batch function has returned. A result that
    /// had reached its [`Submit`](super::Submit) is the caller's: if that
    /// future is then dropped before it was polled again, nobody read the
    /// result, and `f` is called for it alone, with
    /// [`CompensationReason::CallersGaveUp`](super::CompensationReason::CallersGaveUp).
    /// That call is started on the runtime of the task that dropped the
    /// future, and may come after the batch's own call.
    ///
    /// A failure or a
    /// panic of `f` is reported as
    /// [`AccumulatorEvent::CompensationFailed`] and nothing else: it is not
    /// retried and changes no outcome. [`closed`](AsyncAccumulator::closed)
    /// waits for calls that are still running.
    ///
    /// `f` must be safe to call when there is nothing to undo: the batch may
    /// not have done its work at all. See [`Compensation`] for an example of
    /// such a function.
    pub fn compensate<Fut>(
        self,
        f: impl Fn(Compensation<I, T, E>) -> Fut + Send + Sync + 'static,
    ) -> Self
    where
        I: Clone,
        Fut: Future<Output = Result<(), CompensationError>> + Send + 'static,
    {
        self.with(|config| config.parts.compensator = Some(Compensator::new(f)))
    }
}

impl<I, T, E, Bound, Interval> AccumulatorBuilder<I, T, E, Bound, Interval>
where
    I: Send + 'static,
    T: Send + 'static,
    E: Send + Sync + 'static,
{
    /// Checks the values and builds the accumulator. Nothing is spawned and
    /// nothing counts down before the first submission.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Invalid`] names the first option with an unusable value:
    ///
    /// - a `max_batch_size`, `max_batch_weight`, `max_queued` or
    ///   `max_concurrent_batches` of zero;
    /// - an `accumulation_interval` or a timeout of zero;
    /// - a `max_queued`, given or default, below `max_batch_size`;
    /// - `pre_admission_timeout` with `Overflow::Reject`, under which nobody
    ///   waits.
    ///
    /// ```
    /// use limitful::{AsyncAccumulator, Batch, ConfigError};
    /// use std::time::Duration;
    ///
    /// let no_window = AsyncAccumulator::builder(|numbers: Batch<u32>| async move {
    ///     Ok::<_, std::io::Error>(numbers.iter().map(|n| Ok(*n)).collect())
    /// })
    /// .max_batch_size(100)
    /// .accumulation_interval(Duration::ZERO)
    /// .build();
    /// let option = "accumulation_interval";
    /// assert!(matches!(no_window, Err(ConfigError::Invalid { option: o, .. }) if o == option));
    /// ```
    pub fn build(self) -> Result<AsyncAccumulator<I, T, E>, ConfigError>
    where
        Bound: BatchBoundIsSet,
        Interval: AccumulationIntervalIsSet,
    {
        let config = self.config;
        let at_least_one = |option, value: usize| {
            if value == 0 {
                return Err(ConfigError::invalid(option, "must be at least 1"));
            }
            Ok(())
        };
        at_least_one("max_batch_size", config.max_batch_size.unwrap_or(1))?;
        if config.weight.is_some_and(|weight| weight.max == 0) {
            return Err(ConfigError::invalid(
                "max_batch_weight",
                "must be at least 1",
            ));
        }
        positive("accumulation_interval", Some(config.interval))?;
        at_least_one("max_queued", config.max_queued)?;
        if let Some(size) = config
            .max_batch_size
            .filter(|size| *size > config.max_queued)
        {
            return Err(ConfigError::invalid(
                "max_queued",
                format!(
                    "the queue holds {} items, fewer than `max_batch_size` {size}, so no batch could fill; raise `max_queued` to at least {size} or lower `max_batch_size`",
                    config.max_queued
                ),
            ));
        }
        at_least_one("max_concurrent_batches", config.max_concurrent_batches)?;
        positive("pre_admission_timeout", config.pre_admission_timeout)?;
        positive("queue_wait_timeout", config.queue_wait_timeout)?;
        positive("item_execution_timeout", config.item_execution_timeout)?;
        positive("batch_execution_timeout", config.batch_execution_timeout)?;
        if config.pre_admission_timeout.is_some() && config.overflow == Overflow::Reject {
            return Err(ConfigError::invalid(
                "pre_admission_timeout",
                "nobody waits for queue room under `Overflow::Reject`; set `overflow` to a waiting mode or remove the timeout",
            ));
        }
        let limits = Limits {
            name: name_or_generated(config.name, "accumulator"),
            bounds: Bounds {
                max_size: config.max_batch_size,
                weight: config.weight,
            },
            interval: config.interval,
            max_queued: config.max_queued,
            max_concurrent: config.max_concurrent_batches,
            overflow: config.overflow,
            pre_admission_timeout: config.pre_admission_timeout,
            queue_wait_timeout: config.queue_wait_timeout,
            item_execution_timeout: config.item_execution_timeout,
            batch_execution_timeout: config.batch_execution_timeout,
            gated: config.parts.gate.is_some(),
        };
        let clock = config.clock.unwrap_or_else(|| Arc::new(TokioClock));
        let hub = Hub::new(config.listeners);
        Ok(AsyncAccumulator::from_inner(Inner::new(
            limits,
            config.parts,
            clock,
            hub,
        )))
    }
}

impl<I, T, E, Bound, Interval> fmt::Debug for AccumulatorBuilder<I, T, E, Bound, Interval> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let config = &self.config;
        f.debug_struct("AccumulatorBuilder")
            .field("name", &config.name)
            .field("max_batch_size", &config.max_batch_size)
            .field("max_batch_weight", &config.weight.map(|weight| weight.max))
            .field("accumulation_interval", &config.interval)
            .field("max_queued", &config.max_queued)
            .field("max_concurrent_batches", &config.max_concurrent_batches)
            .field("overflow", &config.overflow)
            .finish_non_exhaustive()
    }
}
