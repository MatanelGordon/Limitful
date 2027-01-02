//! The `metrics` listener on a multi-threaded runtime (review R09b-10).
//!
//! Events are delivered on the worker threads, so the recorder is the global
//! one of this test binary: the file holds one test.
#![cfg(feature = "metrics")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{convert::Infallible, time::Duration};

use common::recorder::{counter, gauge, read_from, series};
use limitful::{RateController, Shutdown};
use limitful_telemetry::metrics::{controller_listener, record_rate_snapshot};
use metrics_util::debugging::{DebugValue, DebuggingRecorder};

const OWNERS: u64 = 8;
const JOBS_EACH: u64 = 250;
/// The time limit of each wait: a deadlock fails the test, it does not hang it.
const LIMIT: Duration = Duration::from_secs(60);

// OB-001, review R09b-10: on four worker threads, with snapshots recorded from
// all of them, every job is counted once and the listener never panics
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_multi_threaded_run_counts_every_job_once() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    recorder
        .install()
        .expect("the only global recorder of this binary");
    let limit = RateController::builder(3)
        .on_event(controller_listener("threads"))
        .build()
        .unwrap();

    let owners: Vec<_> = (0..OWNERS)
        .map(|_| {
            let limit = limit.clone();
            tokio::spawn(async move {
                for _ in 0..JOBS_EACH {
                    let job = limit.run(async {
                        tokio::task::yield_now().await;
                        Ok::<_, Infallible>(())
                    });
                    job.await.unwrap();
                    record_rate_snapshot("threads", &limit.snapshot());
                }
            })
        })
        .collect();
    let all = async {
        for owner in owners {
            owner.await.unwrap();
        }
    };
    tokio::time::timeout(LIMIT, all).await.expect("no deadlock");
    limit.close(Shutdown::Drain);
    tokio::time::timeout(LIMIT, limit.closed())
        .await
        .expect("the controller closes");
    record_rate_snapshot("threads", &limit.snapshot());
    assert_eq!(limit.snapshot().listener_panics, 0);

    let recorded = read_from(&snapshotter);
    let component = [("component", "threads")];
    let jobs = OWNERS * JOBS_EACH;
    assert_eq!(
        recorded[&series("limitful_jobs_started_total", component)],
        counter(jobs)
    );
    let succeeded = [("component", "threads"), ("outcome", "succeeded")];
    assert_eq!(
        recorded[&series("limitful_jobs_finished_total", succeeded)],
        counter(jobs)
    );
    for histogram in ["limitful_queue_wait_seconds", "limitful_job_seconds"] {
        let DebugValue::Histogram(values) = &recorded[&series(histogram, component)].value else {
            panic!("{histogram} is a histogram");
        };
        assert_eq!(u64::try_from(values.len()).unwrap(), jobs, "{histogram}");
    }
    for idle in ["limitful_in_flight", "limitful_queued"] {
        assert_eq!(recorded[&series(idle, component)], gauge(0.0), "{idle}");
    }
}
