//! The loop that the documentation gives for refreshing the gauges.
#![cfg(feature = "metrics")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{convert::Infallible, sync::Arc, time::Duration};

use common::recorder::{gauge, read, series};
use limitful::{ControllerState, RateController, Shutdown};
use limitful_telemetry::metrics::{controller_listener, record_rate_snapshot};
use metrics_util::debugging::DebuggingRecorder;

/// The loop in the rustdoc of `record_rate_snapshot` and in the `metrics`
/// section of the observability page. Keep the three in step.
fn export(limit: RateController) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut every = tokio::time::interval(Duration::from_secs(10));
        let closed = limit.closed();
        tokio::pin!(closed);
        loop {
            tokio::select! {
                () = &mut closed => break,
                _ = every.tick() => record_rate_snapshot("payments", &limit.snapshot()),
            }
        }
        // A gauge keeps its last value: leave the closed controller's, not a busy one.
        record_rate_snapshot("payments", &limit.snapshot());
    })
}

// OB-004, review R09-5: after the controller has closed, the gauges of the
// documented loop say what its snapshot says, not what the last tick saw
#[tokio::test(start_paused = true)]
async fn the_documented_export_loop_leaves_the_closed_controller_s_values() {
    let recorder = DebuggingRecorder::new();
    let _local = metrics::set_default_local_recorder(&recorder);
    let limit = RateController::builder(2).max_queued(5).build().unwrap();
    let exporting = export(limit.clone());

    // Three jobs of 15 s: the tick at 10 s sees two running and one waiting.
    let jobs: Vec<_> = (0..3)
        .map(|_| {
            limit.spawn(async {
                tokio::time::sleep(Duration::from_secs(15)).await;
                Ok::<_, Infallible>(())
            })
        })
        .collect();
    tokio::time::sleep(Duration::from_secs(12)).await;
    let component = [("component", "payments")];
    let in_flight = series("limitful_in_flight", component);
    let queued = series("limitful_queued", component);
    let busy = read(&recorder);
    assert_eq!(
        (&busy[&in_flight], &busy[&queued]),
        (&gauge(2.0), &gauge(1.0))
    );

    // The controller drains and closes between two ticks.
    limit.close(Shutdown::Drain);
    for job in jobs {
        job.await.unwrap();
    }
    tokio::time::timeout(Duration::from_secs(60), exporting)
        .await
        .expect("the loop ends once the controller has closed")
        .unwrap();

    let snapshot = limit.snapshot();
    assert_eq!(
        (snapshot.state, snapshot.in_flight, snapshot.queued),
        (ControllerState::Closed, 0, 0)
    );
    let left = read(&recorder);
    assert_eq!(
        (&left[&in_flight], &left[&queued]),
        (&gauge(0.0), &gauge(0.0))
    );
    // The capacity is reported as the snapshot has it: a closed controller keeps it.
    assert_eq!(snapshot.effective_concurrency, 2);
    assert_eq!(
        left[&series("limitful_effective_concurrency", component)],
        gauge(2.0)
    );
}

// OB-002, review R09-13: with no recorder installed, a controller with the
// listener attached and its snapshots recorded behaves as one without them
#[tokio::test]
async fn without_a_recorder_the_controller_works_as_without_the_adapter() {
    let outcomes = |limit: RateController, exported: bool| async move {
        let export = || {
            if exported {
                record_rate_snapshot("payments", &limit.snapshot());
            }
        };
        let (release, held) = tokio::sync::oneshot::channel::<()>();
        let busy = limit.spawn(async move {
            held.await.ok();
            Ok::<_, Infallible>(1)
        });
        export();
        let refused = limit.run(async { Ok::<_, Infallible>(2) }).await;
        release.send(()).unwrap();
        let ran = busy.await;
        let after = limit.run(async { Ok::<_, Infallible>(3) }).await;
        export();
        let snapshot = limit.snapshot();
        (
            (refused, ran, after),
            (snapshot.in_flight, snapshot.queued, snapshot.totals),
            // Core catches a listener's panic and counts it here.
            snapshot.listener_panics,
        )
    };
    let builder = || RateController::builder(1).max_queued(0);
    let plain = builder().build().unwrap();
    let observed = builder()
        .on_event(controller_listener("payments"))
        .build()
        .unwrap();

    let with_adapter = outcomes(observed, true).await;
    assert_eq!(with_adapter, outcomes(plain, false).await);
    assert_eq!(with_adapter.0.0, Err(limitful::Error::QueueFull));
    assert_eq!(with_adapter.2, 0);
}

// Review R09b-5. What the docs of the loop say: it owns a handle, so a
// controller that is dropped and never closed lives on in it and is still
// recorded. Aborting the task lets go of the controller
#[tokio::test(start_paused = true)]
async fn the_documented_loop_holds_its_controller_until_the_task_is_aborted() {
    let recorder = DebuggingRecorder::new();
    let _local = metrics::set_default_local_recorder(&recorder);
    let owned = Arc::new(());
    let alive = Arc::downgrade(&owned);
    let limit = RateController::builder(2)
        .on_event(move |_| {
            let _ = &owned;
        })
        .build()
        .unwrap();
    let exporting = export(limit.clone());

    drop(limit);
    tokio::time::sleep(Duration::from_secs(3_600)).await;
    assert!(!exporting.is_finished(), "the loop ends on close only");
    assert!(alive.upgrade().is_some(), "the loop holds a handle");
    let recorded = read(&recorder);
    let component = [("component", "payments")];
    assert_eq!(
        recorded[&series("limitful_effective_concurrency", component)],
        gauge(2.0)
    );

    exporting.abort();
    let ended = tokio::time::timeout(Duration::from_secs(60), exporting).await;
    assert!(
        ended
            .expect("an aborted task ends")
            .unwrap_err()
            .is_cancelled()
    );
    assert!(alive.upgrade().is_none());
}
