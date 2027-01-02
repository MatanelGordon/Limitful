//! At most `N` jobs in flight.

use std::{fmt, sync::Arc, time::Duration};

use crate::{
    Clock, ConfigError, Controller, ControllerEvent, ControllerState, JobOptions, SampleContext,
    Shutdown, Subscription, TokioClock,
    builder::{DEFAULT_MAX_QUEUED, QueueOptions, name_or_generated, positive, queue_methods},
    controller::{
        admission_methods,
        sealed::{Sealed, Token},
    },
    engine::{Admission, Engine, Gate, GateReading, Sampler},
    events::{Hub, Listener},
};

/// Keeps at most `N` jobs in flight and the rest in a bounded queue.
///
/// Clones are handles to the same controller and share its slots and queue.
/// Build it once and keep it: a controller built per request limits nothing.
///
/// A job takes a slot when it starts and gives it back when its work has
/// ended, whatever way it ended. It never retries, and it limits by
/// concurrency only: for starts per period use a
/// [`ThroughputController`](crate::ThroughputController).
///
/// ```
/// use limitful::RateController;
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let limit = RateController::builder(8).max_queued(100).build()?;
/// let name = String::from("ada");
/// // The work may borrow, and it starts only once a slot is free.
/// let length = limit.run(async { Ok::<_, std::io::Error>(name.len()) }).await?;
/// assert_eq!(length, 3);
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct RateController {
    engine: Arc<Engine>,
}

impl RateController {
    /// Starts a controller that allows `concurrency` jobs in flight.
    ///
    /// That number is a ceiling nothing exceeds. Zero is refused by
    /// [`build`](RateBuilder::build).
    ///
    /// # Examples
    ///
    /// ```
    /// use limitful::RateController;
    ///
    /// // 16 database connections in use at most, and 500 callers in line.
    /// let limit = RateController::builder(16).max_queued(500).build()?;
    /// assert_eq!(limit.snapshot().concurrency, 16);
    /// # Ok::<(), limitful::ConfigError>(())
    /// ```
    pub fn builder(concurrency: usize) -> RateBuilder {
        RateBuilder {
            concurrency,
            queue: QueueOptions::new(DEFAULT_MAX_QUEUED),
            sampler: None,
            sample_interval: None,
            max_scaling_delta: None,
            clock: Arc::new(TokioClock),
            name: None,
            listeners: Vec::new(),
        }
    }

    admission_methods!();

    /// Attaches a listener until the returned [`Subscription`] is dropped.
    ///
    /// Each thread calls the listeners for what it did, with no lock held, so
    /// calls may overlap and events may arrive out of order. The thread that is
    /// changing the controller calls them, so keep them quick. One that panics
    /// is isolated and counted in
    /// [`RateSnapshot::listener_panics`].
    ///
    /// The controller's timer tasks call them too, for a timed start, a timeout
    /// or a sample. While a listener runs on one, that task times nothing.
    ///
    /// A listener that owns a handle to this controller keeps it alive, and the
    /// controller keeps the listener, also after `close`. Drop the
    /// [`Subscription`] when you are done, or let the listener own a `Weak` or
    /// a channel instead of the handle.
    ///
    /// # Examples
    ///
    /// ```
    /// use limitful::{ControllerEvent, RateController};
    /// use std::sync::{Arc, Mutex};
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
    /// let limit = RateController::builder(8).build()?;
    /// let started = Arc::new(Mutex::new(Vec::new()));
    /// let sink = Arc::clone(&started);
    /// let subscription = limit.subscribe(move |event| {
    ///     if let ControllerEvent::JobStarted { job_id, .. } = event {
    ///         sink.lock().unwrap().push(job_id.to_string());
    ///     }
    /// });
    ///
    /// let options = limitful::JobOptions::new().id("report-42");
    /// limit.run_with(options, async { Ok::<_, std::io::Error>(()) }).await?;
    /// assert_eq!(*started.lock().unwrap(), ["report-42"]);
    /// drop(subscription); // detaches the listener
    /// # Ok(())
    /// # }
    /// ```
    pub fn subscribe(
        &self,
        listener: impl Fn(&ControllerEvent) + Send + Sync + 'static,
    ) -> Subscription {
        self.engine.hub().subscribe(listener)
    }

    /// The controller's state now, as a value that never changes.
    ///
    /// # Examples
    ///
    /// ```
    /// use limitful::{ControllerState, RateController};
    ///
    /// let limit = RateController::builder(8).max_queued(100).build()?;
    /// let now = limit.snapshot();
    /// assert_eq!(now.state, ControllerState::Created); // no job yet
    /// assert_eq!((now.concurrency, now.in_flight, now.queued), (8, 0, 0));
    /// # Ok::<(), limitful::ConfigError>(())
    /// ```
    #[must_use]
    pub fn snapshot(&self) -> RateSnapshot {
        let reading = self.engine.read();
        let (concurrency, effective_concurrency) = match reading.gate {
            GateReading::Slots { limit, effective } => (limit, effective),
            // The builder always makes a slot gate.
            GateReading::Credits { .. } => (usize::MAX, usize::MAX),
        };
        RateSnapshot {
            state: reading.state,
            concurrency,
            effective_concurrency,
            in_flight: reading.in_flight,
            queued: reading.queued,
            waiting_for_queue: reading.waiting,
            totals: Totals {
                rejected: reading.rejected,
            },
            listener_panics: self.engine.hub().panics(),
            sampler_panics: reading.sampler_panics,
        }
    }

    /// Begins shutdown and returns at once. From now on every submission gets
    /// [`Error::Closed`](crate::Error::Closed).
    ///
    /// A later `CancelPending` escalates a drain. Any other repeat does nothing.
    ///
    /// Callers waiting for room in a full queue get `Error::Closed` as well.
    /// See [`Shutdown`] for what each mode does with queued and running jobs,
    /// and [`closed`](Self::closed) to wait for the end.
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
    ///
    /// # Examples
    ///
    /// ```
    /// use limitful::{RateController, Shutdown};
    /// use std::time::Duration;
    ///
    /// # #[tokio::main(flavor = "current_thread")]
    /// # async fn main() -> Result<(), limitful::ConfigError> {
    /// let limit = RateController::builder(8).build()?;
    /// limit.close(Shutdown::Drain);
    /// // Bound the wait yourself: a drain takes as long as the accepted work.
    /// let drained = tokio::time::timeout(Duration::from_secs(25), limit.closed()).await;
    /// assert!(drained.is_ok());
    /// # Ok(())
    /// # }
    /// ```
    pub async fn closed(&self) {
        self.engine.closed().await;
    }
}

impl Sealed for RateController {
    #[allow(private_interfaces)]
    fn admission(&self, _: Token) -> Arc<dyn Admission> {
        Arc::clone(&self.engine) as Arc<dyn Admission>
    }

    fn estimate(&self, options: &JobOptions, _: Token) -> Option<Duration> {
        // A slot frees when your work ends, which nobody can compute.
        self.engine.estimate(options)
    }
}

impl Controller for RateController {}

impl fmt::Debug for RateController {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("RateController")
            .field(&self.snapshot())
            .finish()
    }
}

/// Configures a [`RateController`].
///
/// Every option has a default, so `RateController::builder(n).build()` is a
/// complete controller: a queue of 1,024 jobs that rejects when full, and no
/// timeouts.
///
/// ```
/// use limitful::{Overflow, RateController};
/// use std::time::Duration;
///
/// let limit = RateController::builder(32)
///     .name("payments")
///     .max_queued(2_000)
///     .overflow(Overflow::Wait { max_waiting: 500 })
///     .pre_admission_timeout(Duration::from_secs(1))
///     .queue_wait_timeout(Duration::from_secs(2))
///     .execution_timeout(Duration::from_secs(10))
///     .graceful_shutdown_period(Duration::from_secs(20))
///     .build()?;
/// # let _ = limit;
/// # Ok::<(), limitful::ConfigError>(())
/// ```
#[must_use = "a builder does nothing until `build`"]
pub struct RateBuilder {
    concurrency: usize,
    queue: QueueOptions,
    sampler: Option<crate::engine::SampleFn>,
    sample_interval: Option<Duration>,
    max_scaling_delta: Option<usize>,
    clock: Arc<dyn Clock>,
    name: Option<Arc<str>>,
    listeners: Vec<Listener<ControllerEvent>>,
}

impl RateBuilder {
    /// How many jobs may wait. The default is 1,024. Zero means a job starts at
    /// once or overflows.
    ///
    /// With a [`concurrency_sampler`](Self::concurrency_sampler), a job that
    /// arrives while the first sample is being taken cannot start at once, so
    /// with zero it overflows: it is refused with
    /// [`Error::QueueFull`](crate::Error::QueueFull), or waits outside under an
    /// [`overflow`](Self::overflow) mode that waits.
    pub fn max_queued(mut self, max_queued: usize) -> Self {
        self.queue.max_queued = max_queued;
        self
    }

    queue_methods!();

    /// Lowers the number of jobs in flight while the controller runs.
    ///
    /// It is called before the first job and then once per
    /// [`sample_interval`](Self::sample_interval), until the controller has
    /// closed. A job submitted while the first call runs cannot start yet and
    /// follows the [`overflow`](Self::overflow) policy like any job that has to
    /// wait: it waits in the queue for the value when the queue has room. The
    /// value is clamped to `1..=concurrency`; `None` keeps the current one. The
    /// first call runs in the first submitter's task and the later ones on a
    /// timer, so it must be quick and do no I/O. A panic keeps the current
    /// value and is counted in the snapshot.
    ///
    /// # Examples
    ///
    /// ```
    /// use limitful::RateController;
    /// use std::sync::{
    ///     Arc,
    ///     atomic::{AtomicBool, Ordering},
    /// };
    ///
    /// // Your own task keeps this flag up to date.
    /// let replica_lagging = Arc::new(AtomicBool::new(false));
    /// let lagging = Arc::clone(&replica_lagging);
    ///
    /// let limit = RateController::builder(64) // the ceiling; the sampler only goes below it
    ///     .concurrency_sampler(move |sample| {
    ///         let wanted = if lagging.load(Ordering::Relaxed) { 8 } else { sample.concurrency };
    ///         Some(wanted)
    ///     })
    ///     .max_scaling_delta(8) // move by at most 8 per sample
    ///     .build()?;
    /// # let _ = limit;
    /// # Ok::<(), limitful::ConfigError>(())
    /// ```
    pub fn concurrency_sampler(
        mut self,
        sampler: impl Fn(&SampleContext) -> Option<usize> + Send + Sync + 'static,
    ) -> Self {
        self.sampler = Some(Box::new(sampler));
        self
    }

    /// How often the sampler runs. The default is one second. It needs a
    /// [`concurrency_sampler`](Self::concurrency_sampler), and zero is refused
    /// by [`build`](Self::build).
    pub fn sample_interval(mut self, interval: Duration) -> Self {
        self.sample_interval = Some(interval);
        self
    }

    /// The largest change one sample may make. The default is one. It needs a
    /// [`concurrency_sampler`](Self::concurrency_sampler), and zero is refused
    /// by [`build`](Self::build).
    pub fn max_scaling_delta(mut self, delta: usize) -> Self {
        self.max_scaling_delta = Some(delta);
        self
    }

    /// Reads time from `clock` instead of tokio's. Tests pass a
    /// [`ManualClock`](crate::ManualClock) to step through timeouts.
    pub fn clock(mut self, clock: impl Clock) -> Self {
        self.clock = Arc::new(clock);
        self
    }

    /// Names the controller in events, as `controller_id`. Generated when not
    /// set.
    pub fn name(mut self, name: impl Into<Arc<str>>) -> Self {
        self.name = Some(name.into());
        self
    }

    /// Attaches a listener that sees every event from the first one. It stays
    /// for the controller's life; use [`RateController::subscribe`] for one
    /// that can be detached.
    ///
    /// Call it once per listener: each call adds one, and they are called in
    /// the order they were added. A listener that owns a handle to this
    /// controller keeps it alive; see [`Subscription`].
    ///
    /// The controller's timer tasks call them too, for a timed start, a timeout
    /// or a sample. While a listener runs on one, that task times nothing.
    pub fn on_event(mut self, listener: impl Fn(&ControllerEvent) + Send + Sync + 'static) -> Self {
        self.listeners.push(Arc::new(listener));
        self
    }

    /// Checks the options and creates the controller. Nothing runs yet.
    ///
    /// # Errors
    ///
    /// [`ConfigError::Invalid`] names the first option that cannot be used:
    ///
    /// - a `concurrency` of zero;
    /// - a timeout, a grace period or a `sample_interval` of zero;
    /// - `pre_admission_timeout` with `Overflow::Reject`, under which nobody
    ///   waits;
    /// - a `max_scaling_delta` of zero;
    /// - `sample_interval` or `max_scaling_delta` without a
    ///   `concurrency_sampler`.
    pub fn build(self) -> Result<RateController, ConfigError> {
        if self.concurrency == 0 {
            return Err(ConfigError::invalid("concurrency", "must be at least 1"));
        }
        self.queue.check()?;
        positive("sample_interval", self.sample_interval)?;
        if self.max_scaling_delta == Some(0) {
            return Err(ConfigError::invalid(
                "max_scaling_delta",
                "must be at least 1",
            ));
        }
        if self.sampler.is_none() {
            let unused = self
                .sample_interval
                .map(|_| "sample_interval")
                .or(self.max_scaling_delta.map(|_| "max_scaling_delta"));
            if let Some(option) = unused {
                return Err(ConfigError::invalid(
                    option,
                    "has no effect without `concurrency_sampler`",
                ));
            }
        }
        let sampler = self.sampler.map(|sample| Sampler {
            sample,
            every: self.sample_interval.unwrap_or(Duration::from_secs(1)),
            max_delta: self.max_scaling_delta.unwrap_or(1),
        });
        let gate = Gate::Slots {
            limit: self.concurrency,
            effective: self.concurrency,
        };
        let settings = self
            .queue
            .settings(name_or_generated(self.name, "rate"), None);
        let hub = Hub::new(self.listeners);
        Ok(RateController {
            engine: Engine::new(settings, gate, self.clock, hub, None, sampler),
        })
    }
}

impl fmt::Debug for RateBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RateBuilder")
            .field("concurrency", &self.concurrency)
            .field("queue", &self.queue)
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

/// Counts since the controller was created.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct Totals {
    /// Jobs refused at admission.
    pub rejected: u64,
}

/// A [`RateController`]'s state at one moment.
///
/// It is a plain value: reading it holds no lock, and it does not change when
/// the controller does. [`RateController::snapshot`] returns it.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct RateSnapshot {
    /// The lifecycle state.
    pub state: ControllerState,
    /// The ceiling given to the builder.
    pub concurrency: usize,
    /// Jobs allowed in flight now, at or below the ceiling.
    pub effective_concurrency: usize,
    /// Jobs running.
    pub in_flight: usize,
    /// Jobs in the queue.
    pub queued: usize,
    /// Callers waiting for room in the queue.
    pub waiting_for_queue: usize,
    /// Counts since creation.
    pub totals: Totals,
    /// Listener calls that panicked.
    pub listener_panics: u64,
    /// Sampler calls that panicked.
    pub sampler_panics: u64,
}
