//! The listener and the gauges on a multi-threaded runtime, while another
//! thread collects without a pause (review R09b-10).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use common::{Points, attrs, sdk};
use limitful::{RateController, Shutdown};
use limitful_opentelemetry::ControllerMetrics;

const OWNERS: usize = 8;
const ROUNDS: usize = 50;
const JOBS: usize = 20;
/// The time limit of the run: a deadlock fails the test, it does not hang it.
const LIMIT: Duration = Duration::from_secs(60);

/// One owner: controllers that come, run their jobs and go. Every other one is
/// closed with its observation detached, the rest end with their subscription.
/// Returns the listener panics it saw.
async fn own(metrics: ControllerMetrics, owner: usize) -> u64 {
    let mut panics = 0;
    for round in 0..ROUNDS {
        let limit = RateController::builder(3)
            .on_event(metrics.listener())
            .build()
            .unwrap();
        let observed = metrics.observe_rate(&limit);
        let jobs: Vec<_> = (0..JOBS)
            .map(|_| {
                limit.spawn(async {
                    tokio::task::yield_now().await;
                    Ok::<_, Infallible>(())
                })
            })
            .collect();
        for job in jobs {
            job.await.unwrap();
        }
        if (owner + round) % 2 == 0 {
            observed.detach();
            limit.close(Shutdown::Drain);
            limit.closed().await;
        }
        panics += limit.snapshot().listener_panics;
    }
    panics
}

// OB-001, OB-004, review R09b-10, R09b-1: on four worker threads, with
// controllers observed, closed and dropped while a thread collects all the
// time, every job is counted once, nothing panics and nothing deadlocks
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_multi_threaded_run_counts_every_job_once() {
    let sdk = Arc::new(sdk());
    let metrics = ControllerMetrics::new(&sdk.meter);
    let stop = Arc::new(AtomicBool::new(false));
    let collector = {
        let (sdk, stop) = (Arc::clone(&sdk), Arc::clone(&stop));
        std::thread::spawn(move || {
            let mut collections = 0_u64;
            while !stop.load(Ordering::Relaxed) {
                sdk.collect();
                collections += 1;
            }
            collections
        })
    };

    let owners: Vec<_> = (0..OWNERS)
        .map(|owner| tokio::spawn(own(metrics.clone(), owner)))
        .collect();
    let all = async {
        let mut panics = 0;
        for owner in owners {
            panics += owner.await.unwrap();
        }
        panics
    };
    let panics = tokio::time::timeout(LIMIT, all).await;
    stop.store(true, Ordering::Relaxed);
    assert_eq!(panics.expect("no deadlock"), 0);
    assert!(collector.join().unwrap() > 0, "collections ran meanwhile");

    let collected = sdk.collect();
    let jobs = u64::try_from(OWNERS * ROUNDS * JOBS).unwrap();
    let Points::Counter(started) = &collected["limitful.jobs.started"].points else {
        panic!("a counter: {collected:?}");
    };
    assert_eq!(started[&attrs([])], jobs);
    let Points::Counter(finished) = &collected["limitful.jobs.finished"].points else {
        panic!("a counter: {collected:?}");
    };
    assert_eq!(finished[&attrs([("outcome", "succeeded")])], jobs);
    assert!(
        !collected.contains_key("limitful.in_flight"),
        "every observation has ended"
    );
}
