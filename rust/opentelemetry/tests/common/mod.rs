//! An SDK meter provider whose exports the tests can read. Nothing here sleeps.
#![allow(dead_code, unreachable_pub, clippy::unwrap_used, clippy::expect_used)]

use std::{collections::BTreeMap, sync::Arc, time::Duration};

use limitful::{ControllerEvent, JobId, JobOutcome, RejectReason};
use opentelemetry::{
    KeyValue,
    metrics::{Meter, MeterProvider},
};
use opentelemetry_sdk::metrics::{
    InMemoryMetricExporter, Instrument as SdkInstrument, PeriodicReader, SdkMeterProvider, Stream,
    data::{AggregatedMetrics, MetricData, ScopeMetrics},
};
use tokio::time::Instant;

/// The attributes of one data point, sorted.
pub type Attributes = Vec<(String, String)>;

/// The data points of one instrument, by attributes.
#[derive(Debug, Clone, PartialEq)]
pub enum Points {
    /// A monotonic sum: the count so far.
    Counter(BTreeMap<Attributes, u64>),
    /// The number of observations and their sum.
    Histogram(BTreeMap<Attributes, (u64, f64)>),
    Gauge(BTreeMap<Attributes, u64>),
    Unexpected(String),
}

#[derive(Debug, Clone, PartialEq)]
pub struct Instrument {
    pub unit: String,
    pub described: bool,
    pub points: Points,
}

pub struct Sdk {
    provider: SdkMeterProvider,
    exporter: InMemoryMetricExporter,
    pub meter: Meter,
}

pub fn sdk() -> Sdk {
    let exporter = InMemoryMetricExporter::default();
    // Nothing is exported unless a test asks: the interval never elapses.
    let reader = PeriodicReader::builder(exporter.clone())
        .with_interval(Duration::from_secs(86_400))
        .build();
    let provider = SdkMeterProvider::builder().with_reader(reader).build();
    let meter = provider.meter("limitful-tests");
    Sdk {
        provider,
        exporter,
        meter,
    }
}

fn attributes<'a>(attributes: impl Iterator<Item = &'a KeyValue>) -> Attributes {
    let mut all: Attributes = attributes
        .map(|each| (each.key.to_string(), each.value.to_string()))
        .collect();
    all.sort();
    all
}

impl Sdk {
    /// Collects now, and returns every instrument that reported, by name.
    pub fn collect(&self) -> BTreeMap<String, Instrument> {
        self.exporter.reset();
        self.provider.force_flush().expect("the flush succeeds");
        let mut instruments = BTreeMap::new();
        for resource in self.exporter.get_finished_metrics().expect("readable") {
            for metric in resource.scope_metrics().flat_map(ScopeMetrics::metrics) {
                let points = match metric.data() {
                    AggregatedMetrics::U64(MetricData::Sum(sum)) if sum.is_monotonic() => {
                        Points::Counter(
                            sum.data_points()
                                .map(|point| (attributes(point.attributes()), point.value()))
                                .collect(),
                        )
                    }
                    AggregatedMetrics::F64(MetricData::Histogram(histogram)) => Points::Histogram(
                        histogram
                            .data_points()
                            .map(|point| {
                                (attributes(point.attributes()), (point.count(), point.sum()))
                            })
                            .collect(),
                    ),
                    AggregatedMetrics::U64(MetricData::Gauge(gauge)) => Points::Gauge(
                        gauge
                            .data_points()
                            .map(|point| (attributes(point.attributes()), point.value()))
                            .collect(),
                    ),
                    other => Points::Unexpected(format!("{other:?}")),
                };
                let instrument = Instrument {
                    unit: metric.unit().to_owned(),
                    described: !metric.description().is_empty(),
                    points,
                };
                instruments.insert(metric.name().to_owned(), instrument);
            }
        }
        instruments
    }
}

/// The buckets of one histogram data point.
#[derive(Debug, Clone, PartialEq)]
pub struct Buckets {
    /// The upper bounds, in the instrument's unit.
    pub bounds: Vec<f64>,
    /// One count per bucket: one more than there are bounds.
    pub counts: Vec<u64>,
}

impl Sdk {
    /// Collects now, and returns the buckets of every histogram, by name. Each
    /// histogram must have one data point.
    pub fn buckets(&self) -> BTreeMap<String, Buckets> {
        self.exporter.reset();
        self.provider.force_flush().expect("the flush succeeds");
        let mut histograms = BTreeMap::new();
        for resource in self.exporter.get_finished_metrics().expect("readable") {
            for metric in resource.scope_metrics().flat_map(ScopeMetrics::metrics) {
                if let AggregatedMetrics::F64(MetricData::Histogram(histogram)) = metric.data() {
                    let mut points = histogram.data_points().map(|point| Buckets {
                        bounds: point.bounds().collect(),
                        counts: point.bucket_counts().collect(),
                    });
                    let only = points.next().expect("a data point");
                    assert!(points.next().is_none(), "one data point");
                    histograms.insert(metric.name().to_owned(), only);
                }
            }
        }
        histograms
    }
}

/// An SDK whose `view` may replace the stream of an instrument.
pub fn sdk_with_view(
    view: impl Fn(&SdkInstrument) -> Option<Stream> + Send + Sync + 'static,
) -> Sdk {
    let exporter = InMemoryMetricExporter::default();
    let reader = PeriodicReader::builder(exporter.clone())
        .with_interval(Duration::from_secs(86_400))
        .build();
    let provider = SdkMeterProvider::builder()
        .with_reader(reader)
        .with_view(view)
        .build();
    let meter = provider.meter("limitful-tests");
    Sdk {
        provider,
        exporter,
        meter,
    }
}

pub fn attrs<const N: usize>(pairs: [(&str, &str); N]) -> Attributes {
    let mut all: Attributes = pairs
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .collect();
    all.sort();
    all
}

pub fn counter<const N: usize>(points: [(Attributes, u64); N]) -> Instrument {
    Instrument {
        unit: "{job}".to_owned(),
        described: true,
        points: Points::Counter(BTreeMap::from(points)),
    }
}

pub fn seconds<const N: usize>(points: [(Attributes, (u64, f64)); N]) -> Instrument {
    Instrument {
        unit: "s".to_owned(),
        described: true,
        points: Points::Histogram(BTreeMap::from(points)),
    }
}

pub fn gauge<const N: usize>(points: [(Attributes, u64); N]) -> Instrument {
    Instrument {
        unit: "{job}".to_owned(),
        described: true,
        points: Points::Gauge(BTreeMap::from(points)),
    }
}

pub fn started(task_name: Option<&str>, queued_for: Duration) -> ControllerEvent {
    ControllerEvent::JobStarted {
        controller_id: Arc::from("rate-1"),
        occurred_at: Instant::now(),
        task_name: task_name.map(Arc::from),
        group: Some(Arc::from("tenant-a")),
        job_id: JobId::from("job-1"),
        queued_for,
    }
}

pub fn finished(
    task_name: Option<&str>,
    outcome: JobOutcome,
    duration: Duration,
) -> ControllerEvent {
    ControllerEvent::JobFinished {
        controller_id: Arc::from("rate-1"),
        occurred_at: Instant::now(),
        task_name: task_name.map(Arc::from),
        group: None,
        job_id: JobId::from("job-1"),
        outcome,
        duration,
    }
}

pub fn rejected(task_name: Option<&str>, reason: RejectReason) -> ControllerEvent {
    ControllerEvent::JobRejected {
        controller_id: Arc::from("rate-1"),
        occurred_at: Instant::now(),
        task_name: task_name.map(Arc::from),
        group: None,
        job_id: JobId::from("job-1"),
        reason,
    }
}
