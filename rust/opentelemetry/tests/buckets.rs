//! The bucket boundaries of the two histograms, which record seconds.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::time::Duration;

use common::{finished, sdk, sdk_with_view, started};
use limitful::JobOutcome;
use limitful_opentelemetry::ControllerMetrics;
use opentelemetry_sdk::metrics::{Aggregation, Stream};

const HISTOGRAMS: [&str; 2] = ["limitful.queue_wait", "limitful.job"];

/// The boundaries the crate documents, in seconds: a millisecond to ten minutes.
const DOCUMENTED: [f64; 18] = [
    0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
    120.0, 300.0, 600.0,
];

/// Records each duration as one queue wait and as one running time.
fn record(metrics: &ControllerMetrics, durations: &[Duration]) {
    let listener = metrics.listener();
    for duration in durations {
        listener(&started(None, *duration));
        listener(&finished(None, JobOutcome::Succeeded, *duration));
    }
}

// OB-001: the histograms record seconds, so their buckets are in seconds
#[test]
fn both_histograms_have_the_documented_boundaries() {
    let sdk = sdk();
    record(&ControllerMetrics::new(&sdk.meter), &[Duration::ZERO]);
    let buckets = sdk.buckets();
    for name in HISTOGRAMS {
        assert_eq!(buckets[name].bounds, DOCUMENTED, "{name}");
    }
}

// OB-001: ten milliseconds and four seconds are told apart
#[test]
fn ten_milliseconds_and_four_seconds_fall_in_different_buckets() {
    let sdk = sdk();
    record(
        &ControllerMetrics::new(&sdk.meter),
        &[Duration::from_millis(10), Duration::from_secs(4)],
    );
    let buckets = sdk.buckets();
    for name in HISTOGRAMS {
        let counts = &buckets[name].counts;
        assert_eq!(counts.iter().sum::<u64>(), 2, "{name}");
        assert!(counts.iter().all(|count| *count < 2), "{name}: {counts:?}");
        // (5 ms, 10 ms] and (2.5 s, 5 s]
        assert_eq!((counts[3], counts[11]), (1, 1), "{name}: {counts:?}");
    }
}

// OB-001: from under a millisecond to over ten minutes, each step has its own bucket
#[test]
fn a_millisecond_to_minutes_is_told_apart() {
    let sdk = sdk();
    let durations: Vec<_> = [
        0.000_5, 0.002, 0.004, 0.008, 0.02, 0.04, 0.08, 0.2, 0.4, 0.8, 2.0, 4.0, 8.0, 20.0, 40.0,
        90.0, 200.0, 400.0, 900.0,
    ]
    .map(Duration::from_secs_f64)
    .to_vec();
    record(&ControllerMetrics::new(&sdk.meter), &durations);
    let buckets = sdk.buckets();
    for name in HISTOGRAMS {
        assert_eq!(buckets[name].counts, [1; 19], "{name}");
    }
}

// The boundaries are the instruments' advice: a view of the SDK's owner replaces them
#[test]
fn a_view_replaces_the_boundaries() {
    let sdk = sdk_with_view(|instrument| {
        (instrument.name() == "limitful.job").then(|| {
            Stream::builder()
                .with_aggregation(Aggregation::ExplicitBucketHistogram {
                    boundaries: vec![1.0, 60.0],
                    record_min_max: true,
                })
                .build()
                .unwrap()
        })
    });
    record(&ControllerMetrics::new(&sdk.meter), &[Duration::ZERO]);
    let buckets = sdk.buckets();
    assert_eq!(buckets["limitful.job"].bounds, [1.0, 60.0]);
    assert_eq!(buckets["limitful.queue_wait"].bounds, DOCUMENTED);
}
