//! Observable gauges that read a controller's snapshot when the SDK collects.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    collections::BTreeMap,
    convert::Infallible,
    sync::{
        Arc, Weak,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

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

/// A controller, and a witness that is gone once the controller is.
fn tracked(concurrency: usize) -> (RateController, Weak<()>) {
    let owned = Arc::new(());
    let alive = Arc::downgrade(&owned);
    let limit = RateController::builder(concurrency)
        .on_event(move |_| {
            let _ = &owned;
        })
        .build()
        .unwrap();
    (limit, alive)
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

// OB-004, review R09-4: one set reports the sum over the controllers it observes,
// so none is lost
#[tokio::test]
async fn one_set_reports_the_sum_over_its_controllers() {
    let sdk = sdk();
    let metrics = payments(&sdk);
    let cards = RateController::builder(8).build().unwrap();
    let transfers = RateController::builder(4).max_queued(2).build().unwrap();
    let _cards = metrics.observe_rate(&cards);
    // A clone is the same set.
    let transfers_observed = metrics.clone().observe_rate(&transfers);
    let (_release_cards, _card_jobs) = hold(&cards, 3);
    assert_eq!(
        (cards.snapshot().in_flight, transfers.snapshot().in_flight),
        (3, 0)
    );
    assert_eq!(sdk.collect(), gauges(3, 0, 12));

    let (_release_transfers, _transfer_jobs) = hold(&transfers, 6);
    assert_eq!(sdk.collect(), gauges(7, 2, 12));

    drop(transfers_observed);
    assert_eq!(sdk.collect(), gauges(3, 0, 8));
}

// OB-004: a controller that has closed leaves the sum, and the others stay in it
#[tokio::test]
async fn a_closed_controller_leaves_the_sum() {
    let sdk = sdk();
    let metrics = payments(&sdk);
    let (cards, transfers) = (
        RateController::builder(8).build().unwrap(),
        RateController::builder(4).build().unwrap(),
    );
    metrics.observe_rate(&cards).detach();
    metrics.observe_rate(&transfers).detach();
    let (_release, _jobs) = hold(&cards, 2);
    assert_eq!(sdk.collect(), gauges(2, 0, 12));

    transfers.close(Shutdown::Drain);
    transfers.closed().await;
    assert_eq!(sdk.collect(), gauges(2, 0, 8));
}

// Attributes given later start a set of their own: its gauges are not added to the first
#[tokio::test]
async fn a_set_with_other_attributes_is_not_added_in() {
    let sdk = sdk();
    let metrics = ControllerMetrics::new(&sdk.meter);
    let (payments, search) = (
        RateController::builder(2).build().unwrap(),
        RateController::builder(9).build().unwrap(),
    );
    let component = |name: &'static str| {
        metrics
            .clone()
            .attributes([KeyValue::new("component", name)])
    };
    let _payments = component("payments").observe_rate(&payments);
    let _search = component("search").observe_rate(&search);

    let by = |name| attrs([("component", name)]);
    assert_eq!(
        sdk.collect()["limitful.effective_concurrency"],
        gauge([(by("payments"), 2), (by("search"), 9)])
    );
}

// Review R09-3. The guard owns the observation: it keeps a controller that was
// dropped without being closed alive and reported, and dropping the guard
// releases it
#[tokio::test]
async fn the_guard_keeps_a_dropped_controller_until_it_is_dropped_itself() {
    let sdk = sdk();
    let (limit, alive) = tracked(2);
    let observed = payments(&sdk).observe_rate(&limit);

    drop(limit);
    assert!(alive.upgrade().is_some(), "the guard holds a handle");
    assert_eq!(sdk.collect(), gauges(0, 0, 2));

    drop(observed);
    assert!(alive.upgrade().is_none(), "the guard held the last handle");
    assert_eq!(sdk.collect(), BTreeMap::new());
}

// Review R09-3, R09b-1: a detached observation ends at the first collection
// after the controller has closed. The collection drops nothing: the set's next
// call of the caller's lets go of the controller (`release.rs` has each of them)
#[tokio::test]
async fn a_detached_observation_releases_the_controller_once_it_has_closed() {
    let sdk = sdk();
    let (limit, alive) = tracked(2);
    let metrics = payments(&sdk);
    metrics.observe_rate(&limit).detach();
    assert_eq!(sdk.collect(), gauges(0, 0, 2));

    limit.close(Shutdown::Drain);
    limit.closed().await;
    drop(limit);

    assert_eq!(sdk.collect(), BTreeMap::new());
    drop(metrics);
    assert!(alive.upgrade().is_none());
}

// Review R09-3: a detached observation of a controller that is dropped and never
// closed is never released, which is why the guard is kept for such a controller
#[tokio::test]
async fn a_detached_observation_of_a_controller_never_closed_stays() {
    let sdk = sdk();
    let (limit, alive) = tracked(2);
    payments(&sdk).observe_rate(&limit).detach();

    drop(limit);
    assert_eq!(sdk.collect(), gauges(0, 0, 2));
    assert_eq!(sdk.collect(), gauges(0, 0, 2));
    assert!(alive.upgrade().is_some());
}

// OB-002, review R09-3: without an SDK nothing would ever read the controller, so
// an observation holds nothing, detached or kept
#[tokio::test]
async fn without_an_sdk_an_observation_holds_no_controller() {
    let meter = opentelemetry::global::meter("limitful-tests");
    let metrics = ControllerMetrics::new(&meter);

    let (limit, alive) = tracked(2);
    metrics.observe_rate(&limit).detach();
    drop(limit);
    assert!(alive.upgrade().is_none());

    let (limit, alive) = tracked(2);
    let _observed = metrics.observe_rate(&limit);
    drop(limit);
    assert!(alive.upgrade().is_none());
}

// The limit that the docs of `ControllerMetrics` state: sets made separately with
// equal attributes are not one set. The SDK keeps one value for each gauge and
// attributes, so one of the two controllers is exported, not their sum
#[tokio::test]
async fn separately_made_sets_with_equal_attributes_are_not_summed() {
    let sdk = sdk();
    let (cards, transfers) = (
        RateController::builder(8).build().unwrap(),
        RateController::builder(4).build().unwrap(),
    );
    let _cards = payments(&sdk).observe_rate(&cards);
    let _transfers = payments(&sdk).observe_rate(&transfers);

    let exported = &sdk.collect()["limitful.effective_concurrency"];
    let one_of_them = [8, 4].map(|one| gauge([(attrs([("component", "payments")]), one)]));
    assert!(one_of_them.contains(exported), "{exported:?}");
}

// Review R09b-2. The limit that the docs of `observe_rate` state: a set cannot
// tell two handles of one controller apart, so a controller observed twice
// through one set is in every sum twice. Core has no public identity of a
// controller that the set could compare
#[tokio::test]
async fn a_controller_observed_twice_through_one_set_is_counted_twice() {
    let sdk = sdk();
    let metrics = payments(&sdk);
    let limit = RateController::builder(8).build().unwrap();
    let first = metrics.observe_rate(&limit);
    // A clone is the same set.
    let _second = metrics.clone().observe_rate(&limit);
    assert_eq!(sdk.collect(), gauges(0, 0, 16));

    drop(first);
    assert_eq!(sdk.collect(), gauges(0, 0, 8));
}

/// How often a controller's sampler is called in the hour after the caller's
/// last handle is dropped, the controller never closed.
async fn samples_after_the_last_handle(observe: impl FnOnce(&RateController)) -> usize {
    let calls = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&calls);
    let limit = RateController::builder(4)
        .concurrency_sampler(move |_| {
            count.fetch_add(1, Ordering::SeqCst);
            None
        })
        .build()
        .unwrap();
    // The sampler starts with the first job.
    limit.run(async { Ok::<_, Infallible>(()) }).await.unwrap();
    observe(&limit);
    tokio::time::sleep(Duration::from_secs(10)).await;
    assert!(calls.load(Ordering::SeqCst) > 0, "the sampler runs");

    drop(limit);
    tokio::time::sleep(Duration::from_secs(2)).await;
    let before = calls.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_secs(3_600)).await;
    calls.load(Ordering::SeqCst) - before
}

// Review R09b-3. The exception that the crate docs state to "changes telemetry
// and nothing else": an observation holds its controller, so one that is dropped
// and never closed lives on, and its sampler is still called
#[tokio::test(start_paused = true)]
async fn an_observation_keeps_the_sampler_of_a_dropped_controller_running() {
    let sdk = sdk();
    let metrics = payments(&sdk);
    assert_eq!(samples_after_the_last_handle(|_| {}).await, 0);
    let observed = samples_after_the_last_handle(|limit| metrics.observe_rate(limit).detach());
    assert!(observed.await > 0);
}
