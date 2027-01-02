//! Observable gauges that read a controller's snapshot when the SDK collects.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{collections::BTreeMap, convert::Infallible};

use common::{attrs, gauge, sdk};
use limitful::{JobHandle, RateController, Shutdown};
use limitful_opentelemetry::ControllerMetrics;
use opentelemetry::KeyValue;
use tokio::sync::watch;

/// Jobs that run until the sender says so.
fn hold(
    limit: &RateController,
    jobs: usize,
) -> (watch::Sender<bool>, Vec<JobHandle<(), Infallible>>) {
    let (release, held) = watch::channel(false);
    let jobs = (0..jobs)
        .map(|_| {
            let mut held = held.clone();
            limit.spawn(async move {
                held.wait_for(|released| *released).await.ok();
                Ok(())
            })
        })
        .collect();
    (release, jobs)
}

fn gauges(in_flight: u64, queued: u64, effective: u64) -> BTreeMap<String, common::Instrument> {
    let component = attrs([("component", "payments")]);
    BTreeMap::from([
        (
            "limitful.in_flight".to_owned(),
            gauge([(component.clone(), in_flight)]),
        ),
        (
            "limitful.queued".to_owned(),
            gauge([(component.clone(), queued)]),
        ),
        (
            "limitful.effective_concurrency".to_owned(),
            gauge([(component, effective)]),
        ),
    ])
}

fn payments(sdk: &common::Sdk) -> ControllerMetrics {
    ControllerMetrics::new(&sdk.meter).attributes([KeyValue::new("component", "payments")])
}

// OB-004: each collection reads the controller's state at that moment
#[tokio::test]
async fn the_gauges_read_the_snapshot_at_collection() {
    let sdk = sdk();
    let limit = RateController::builder(3).max_queued(5).build().unwrap();
    let _observed = payments(&sdk).observe_rate(&limit);
    assert_eq!(sdk.collect(), gauges(0, 0, 3));

    let (release, jobs) = hold(&limit, 5);
    assert_eq!(sdk.collect(), gauges(3, 2, 3));

    release.send(true).unwrap();
    for job in jobs {
        job.await.unwrap();
    }
    assert_eq!(sdk.collect(), gauges(0, 0, 3));
}

// Dropping the subscription stops the gauges; nothing else about the controller changes
#[tokio::test]
async fn dropping_the_subscription_stops_the_gauges() {
    let sdk = sdk();
    let limit = RateController::builder(2).build().unwrap();
    let observed = payments(&sdk).observe_rate(&limit);
    assert_eq!(sdk.collect(), gauges(0, 0, 2));

    drop(observed);
    assert_eq!(sdk.collect(), BTreeMap::new());
    assert_eq!(limit.run(async { Ok::<_, Infallible>(7) }).await, Ok(7));
    assert_eq!(sdk.collect(), BTreeMap::new());
}

// A detached subscription keeps reporting, until the controller has closed
#[tokio::test]
async fn detached_gauges_report_until_the_controller_is_closed() {
    let sdk = sdk();
    let limit = RateController::builder(2).build().unwrap();
    payments(&sdk).observe_rate(&limit).detach();
    let (release, jobs) = hold(&limit, 1);
    assert_eq!(sdk.collect(), gauges(1, 0, 2));

    // Draining is not closed: the running job is still reported.
    limit.close(Shutdown::Drain);
    assert_eq!(sdk.collect(), gauges(1, 0, 2));

    release.send(true).unwrap();
    for job in jobs {
        job.await.unwrap();
    }
    limit.closed().await;
    assert_eq!(sdk.collect(), BTreeMap::new());
}

// Each controller is observed under its own attributes
#[tokio::test]
async fn two_controllers_are_two_sets_of_points() {
    let sdk = sdk();
    let (payments, search) = (
        RateController::builder(2).build().unwrap(),
        RateController::builder(9).build().unwrap(),
    );
    let component = |name: &'static str| {
        ControllerMetrics::new(&sdk.meter).attributes([KeyValue::new("component", name)])
    };
    let _payments = component("payments").observe_rate(&payments);
    let _search = component("search").observe_rate(&search);
    let (_release, _jobs) = hold(&search, 4);

    let collected = sdk.collect();
    let by = |name| attrs([("component", name)]);
    assert_eq!(
        collected["limitful.in_flight"],
        gauge([(by("payments"), 0), (by("search"), 4)])
    );
    assert_eq!(
        collected["limitful.effective_concurrency"],
        gauge([(by("payments"), 2), (by("search"), 9)])
    );
}

// The allow-list is about job events; the gauges carry the given attributes only
#[tokio::test]
async fn the_gauges_carry_no_task_name() {
    let sdk = sdk();
    let limit = RateController::builder(1).build().unwrap();
    let _observed = ControllerMetrics::new(&sdk.meter)
        .allow_task_names(["charge"])
        .observe_rate(&limit);
    assert_eq!(sdk.collect()["limitful.queued"], gauge([(attrs([]), 0)]));
}
