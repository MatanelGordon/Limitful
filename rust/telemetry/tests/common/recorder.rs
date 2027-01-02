//! A `metrics` recorder whose series the tests can read.

use std::collections::BTreeMap;

use metrics::Unit;
use metrics_util::{
    MetricKind,
    debugging::{DebugValue, DebuggingRecorder, Snapshotter},
};

/// One series: its name and its labels, sorted.
pub type Series = (String, Vec<(String, String)>);

#[derive(Debug, PartialEq)]
pub struct Recorded {
    pub kind: MetricKind,
    pub unit: Option<Unit>,
    pub described: bool,
    pub value: DebugValue,
}

/// Everything the recorder holds, by series. Reading drains it.
pub fn read(recorder: &DebuggingRecorder) -> BTreeMap<Series, Recorded> {
    read_from(&recorder.snapshotter())
}

/// The same, for a recorder that was installed and is no longer at hand.
pub fn read_from(snapshotter: &Snapshotter) -> BTreeMap<Series, Recorded> {
    snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .map(|(key, unit, description, value)| {
            let mut labels: Vec<_> = key
                .key()
                .labels()
                .map(|label| (label.key().to_owned(), label.value().to_owned()))
                .collect();
            labels.sort();
            let recorded = Recorded {
                kind: key.kind(),
                unit,
                described: description.is_some_and(|text| !text.is_empty()),
                value,
            };
            ((key.key().name().to_owned(), labels), recorded)
        })
        .collect()
}

pub fn series<const N: usize>(name: &str, labels: [(&str, &str); N]) -> Series {
    let mut labels: Vec<_> = labels
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .collect();
    labels.sort();
    (name.to_owned(), labels)
}

pub fn counter(value: u64) -> Recorded {
    Recorded {
        kind: MetricKind::Counter,
        unit: Some(Unit::Count),
        described: true,
        value: DebugValue::Counter(value),
    }
}

pub fn seconds<const N: usize>(values: [f64; N]) -> Recorded {
    Recorded {
        kind: MetricKind::Histogram,
        unit: Some(Unit::Seconds),
        described: true,
        value: DebugValue::Histogram(values.into_iter().map(Into::into).collect()),
    }
}

pub fn gauge(value: f64) -> Recorded {
    Recorded {
        kind: MetricKind::Gauge,
        unit: Some(Unit::Count),
        described: true,
        value: DebugValue::Gauge(value.into()),
    }
}
