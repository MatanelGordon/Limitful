//! [OpenTelemetry](opentelemetry) metric instruments for [Limitful](limitful)
//! controllers.
//!
//! [`ControllerMetrics`] creates the instruments on a meter of yours. Its
//! [`listener`](ControllerMetrics::listener) records counters and histograms from
//! a controller's events, and [`observe_rate`](ControllerMetrics::observe_rate)
//! registers gauges that read a [`RateController`]
//! whenever the SDK collects.
//!
//! ```
//! use limitful::RateController;
//! use limitful_opentelemetry::ControllerMetrics;
//! use opentelemetry::KeyValue;
//!
//! # fn main() -> Result<(), limitful::ConfigError> {
//! let meter = opentelemetry::global::meter("payments-service");
//! let metrics = ControllerMetrics::new(&meter)
//!     .attributes([KeyValue::new("component", "payments")])
//!     .allow_task_names(["charge", "refund"]);
//!
//! let limit = RateController::builder(16)
//!     .on_event(metrics.listener()) // counters and histograms
//!     .build()?;
//! metrics.observe_rate(&limit).detach(); // gauges, read on collection
//! # Ok(())
//! # }
//! ```
//!
//! You configure the OpenTelemetry SDK and its exporter; this crate only
//! records. Without an SDK the meter is a no-op and so is everything here.
//! Removing the listener and the gauges changes telemetry and nothing else.
//!
//! # Instruments
//!
//! | Name | Kind | Unit | Recorded | Own attributes |
//! | --- | --- | --- | --- | --- |
//! | `limitful.jobs.started` | counter | `{job}` | A job started | `task_name` |
//! | `limitful.jobs.finished` | counter | `{job}` | A job reached its outcome | `outcome`, `task_name` |
//! | `limitful.jobs.rejected` | counter | `{job}` | Admission refused a job | `reason`, `task_name` |
//! | `limitful.queue_wait` | histogram | `s` | A job started: submission to start | `task_name` |
//! | `limitful.job` | histogram | `s` | Work that started has ended: its running time | `task_name` |
//! | `limitful.in_flight` | observable gauge | `{job}` | Jobs running, at collection | |
//! | `limitful.queued` | observable gauge | `{job}` | Jobs in the queue, at collection | |
//! | `limitful.effective_concurrency` | observable gauge | `{job}` | Jobs allowed in flight, at collection | |
//!
//! Exported to Prometheus, these are the names `limitful-telemetry` uses for the
//! `metrics` facade: `limitful_jobs_started_total`, `limitful_queue_wait_seconds`,
//! `limitful_job_seconds`, `limitful_in_flight` and so on.
//!
//! Every measurement also carries the attributes given to
//! [`attributes`](ControllerMetrics::attributes).
//!
//! - `outcome` is `succeeded`, `failed`, `panicked`, `cancelled` or `timed_out`.
//! - `reason` is the rejection reason in `snake_case`, such as `queue_full` or
//!   `closed`.
//! - `task_name` is present only for names given to
//!   [`allow_task_names`](ControllerMetrics::allow_task_names).
//!
//! Both histograms record seconds, and ask the SDK for these bucket boundaries,
//! in seconds, from a millisecond to ten minutes:
//!
//! `0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30,
//! 60, 120, 300, 600`
//!
//! A view of yours on the SDK's meter provider replaces them.
//!
//! A value of `outcome` or `reason` newer than this crate is reported as `other`.
//! A job that was cancelled or timed out before it started is counted in
//! `limitful.jobs.finished` and adds nothing to `limitful.job`.
//!
//! Job ids and group keys never become attributes: they are unbounded.

#![forbid(unsafe_code)]

mod gauges;
mod labels;

use std::{collections::HashSet, sync::Arc};

use limitful::{ControllerEvent, RateController, Subscription};
use opentelemetry::{
    KeyValue,
    metrics::{Counter, Histogram, Meter},
};

// The example of the README is compiled and run as a test.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeExamples;

const TASK_NAME: &str = "task_name";
const OUTCOME: &str = "outcome";
const REASON: &str = "reason";

/// The unit of every count of jobs.
const JOBS: &str = "{job}";
const SECONDS: &str = "s";

/// The bucket boundaries of both histograms, in seconds: a millisecond to ten
/// minutes. The SDK's default boundaries, 0 to 10 000, suit milliseconds and
/// would put every wait under five seconds in one bucket.
const SECONDS_BOUNDARIES: [f64; 18] = [
    0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
    120.0, 300.0, 600.0,
];

/// The instruments of one or more controllers, with the attributes they record.
///
/// [`new`](Self::new) creates the instruments once. Cloning is cheap, and every
/// clone and every [`listener`](Self::listener) records into the same
/// instruments.
///
/// One set can serve several controllers. Give each controller its own set, with
/// its own [`attributes`](Self::attributes), to tell them apart.
#[derive(Clone, Debug)]
pub struct ControllerMetrics {
    meter: Meter,
    started: Counter<u64>,
    finished: Counter<u64>,
    rejected: Counter<u64>,
    queue_wait: Histogram<f64>,
    job: Histogram<f64>,
    attributes: Arc<[KeyValue]>,
    task_names: Arc<HashSet<Arc<str>>>,
}

impl ControllerMetrics {
    /// Creates the counters and histograms on `meter`.
    #[must_use]
    pub fn new(meter: &Meter) -> Self {
        let counter = |name: &'static str, description: &'static str| {
            meter
                .u64_counter(name)
                .with_unit(JOBS)
                .with_description(description)
                .build()
        };
        let histogram = |name: &'static str, description: &'static str| {
            meter
                .f64_histogram(name)
                .with_unit(SECONDS)
                .with_description(description)
                .with_boundaries(SECONDS_BOUNDARIES.to_vec())
                .build()
        };
        Self {
            meter: meter.clone(),
            started: counter("limitful.jobs.started", "Jobs admitted and started"),
            finished: counter("limitful.jobs.finished", "Jobs that reached their outcome"),
            rejected: counter("limitful.jobs.rejected", "Jobs refused at admission"),
            queue_wait: histogram(
                "limitful.queue_wait",
                "Time from a job's submission to its start",
            ),
            job: histogram("limitful.job", "Running time of work that started"),
            attributes: Arc::from([]),
            task_names: Arc::default(),
        }
    }

    /// Sets the attributes recorded with every measurement, replacing any given
    /// before. Use them to tell controllers apart, for example
    /// `component = "payments"`.
    ///
    /// Keep them bounded: never a job id, a tenant or another open-ended value.
    #[must_use]
    pub fn attributes(mut self, attributes: impl IntoIterator<Item = KeyValue>) -> Self {
        self.attributes = attributes.into_iter().collect();
        self
    }

    /// Records a job's wrapper name as the `task_name` attribute, but only for
    /// these names. It replaces any list given before.
    ///
    /// Without a list no name is recorded, because names are yours and may be
    /// unbounded. A job with another name, or with none, is recorded without the
    /// attribute.
    #[must_use]
    pub fn allow_task_names<'a>(mut self, names: impl IntoIterator<Item = &'a str>) -> Self {
        self.task_names = Arc::new(names.into_iter().map(Arc::from).collect());
        self
    }

    /// A listener that records the counters and histograms from a controller's
    /// events.
    ///
    /// Pass it to the controller's `on_event` or `subscribe`. It holds the
    /// instruments, the attributes and the allow-list as they are now; later
    /// changes to this set do not reach it.
    pub fn listener(&self) -> impl Fn(&ControllerEvent) + Send + Sync + 'static + use<> {
        let metrics = self.clone();
        move |event| metrics.record(event)
    }

    /// Registers the gauges `limitful.in_flight`, `limitful.queued` and
    /// `limitful.effective_concurrency`, which read `limit.snapshot()` each time
    /// the SDK collects. They carry this set's [`attributes`](Self::attributes).
    ///
    /// Dropping the returned [`Subscription`] stops them; call
    /// [`detach`](Subscription::detach) to keep them for the controller's
    /// lifetime. They also stop once the controller has closed.
    ///
    /// Until they stop, the gauges hold a handle to the controller, which keeps it
    /// alive. OpenTelemetry cannot remove a callback, so a stopped gauge stays
    /// registered with the SDK and reports nothing.
    pub fn observe_rate(&self, limit: &RateController) -> Subscription {
        gauges::observe(&self.meter, limit.clone(), &self.attributes)
    }

    fn record(&self, event: &ControllerEvent) {
        match event {
            ControllerEvent::JobStarted {
                task_name,
                queued_for,
                ..
            } => {
                let attributes = self.with(task_name.as_ref(), None);
                self.started.add(1, &attributes);
                self.queue_wait
                    .record(queued_for.as_secs_f64(), &attributes);
            }
            ControllerEvent::JobFinished {
                task_name,
                outcome,
                duration,
                ..
            } => {
                let outcome_label = KeyValue::new(OUTCOME, labels::outcome(*outcome));
                self.finished
                    .add(1, &self.with(task_name.as_ref(), Some(outcome_label)));
                if labels::started(*outcome) {
                    self.job
                        .record(duration.as_secs_f64(), &self.with(task_name.as_ref(), None));
                }
            }
            ControllerEvent::JobRejected {
                task_name, reason, ..
            } => {
                let reason_label = KeyValue::new(REASON, labels::reason(*reason));
                self.rejected
                    .add(1, &self.with(task_name.as_ref(), Some(reason_label)));
            }
            _ => {}
        }
    }

    /// The set's attributes, plus the task name if it is allowed, plus `extra`.
    fn with(&self, task_name: Option<&Arc<str>>, extra: Option<KeyValue>) -> Vec<KeyValue> {
        let allowed = task_name.and_then(|name| self.task_names.get(&**name));
        let mut attributes = Vec::with_capacity(self.attributes.len() + 2);
        attributes.extend_from_slice(&self.attributes);
        attributes.extend(allowed.map(|name| KeyValue::new(TASK_NAME, Arc::clone(name))));
        attributes.extend(extra);
        attributes
    }
}
