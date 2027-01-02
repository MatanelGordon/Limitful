//! Counters and histograms recorded from controller events, read from the SDK.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{collections::BTreeMap, convert::Infallible, sync::Arc, time::Duration};

use common::{attrs, counter, finished, rejected, sdk, seconds, started};
use limitful::{
    CancelCause, CancelStage, CapacityReason, ControllerEvent, ControllerState, GroupPolicy, JobId,
    JobOutcome, RateController, RejectReason, TimeoutStage,
};
use limitful_opentelemetry::ControllerMetrics;
use opentelemetry::KeyValue;
use tokio::time::Instant;

const MS: fn(u64) -> Duration = Duration::from_millis;

// OB-001: a start counts one job and observes its queue wait in seconds
#[test]
fn a_started_job_is_counted_and_its_queue_wait_observed() {
    let sdk = sdk();
    let listener = ControllerMetrics::new(&sdk.meter).listener();
    listener(&started(None, Duration::ZERO));
    listener(&started(Some("charge"), MS(1_500)));
    assert_eq!(
        sdk.collect(),
        BTreeMap::from([
            (
                "limitful.jobs.started".to_owned(),
                counter([(attrs([]), 2)])
            ),
            (
                "limitful.queue_wait".to_owned(),
                seconds([(attrs([]), (2, 1.5))])
            ),
        ])
    );
}

// OB-001, OB-008: a finished job is counted by outcome; only work that ran has a run time
#[test]
fn a_finished_job_is_counted_by_outcome() {
    let sdk = sdk();
    let listener = ControllerMetrics::new(&sdk.meter).listener();
    let cancelled = |stage| JobOutcome::Cancelled {
        stage,
        cause: CancelCause::Shutdown,
    };
    let timed_out = |stage| JobOutcome::TimedOut { stage };
    for (outcome, duration) in [
        (JobOutcome::Succeeded, MS(250)),
        (JobOutcome::Succeeded, MS(500)),
        (JobOutcome::Failed, MS(1_000)),
        (JobOutcome::Panicked, MS(2_000)),
        (cancelled(CancelStage::Executing), MS(4_000)),
        (timed_out(TimeoutStage::Execution), MS(8_000)),
        // These never started, so they have no run time to observe.
        (cancelled(CancelStage::Queued), Duration::ZERO),
        (cancelled(CancelStage::PreAdmission), Duration::ZERO),
        (timed_out(TimeoutStage::QueueWait), Duration::ZERO),
        (timed_out(TimeoutStage::PreAdmission), Duration::ZERO),
    ] {
        listener(&finished(None, outcome, duration));
    }
    let outcome = |outcome| attrs([("outcome", outcome)]);
    assert_eq!(
        sdk.collect(),
        BTreeMap::from([
            (
                "limitful.jobs.finished".to_owned(),
                counter([
                    (outcome("succeeded"), 2),
                    (outcome("failed"), 1),
                    (outcome("panicked"), 1),
                    (outcome("cancelled"), 3),
                    (outcome("timed_out"), 3),
                ])
            ),
            (
                "limitful.job".to_owned(),
                seconds([(attrs([]), (6, 15.75))])
            ),
        ])
    );
}

// OB-001: a rejection is counted by reason, one attribute value per reason
#[test]
fn a_rejection_is_counted_by_reason() {
    let sdk = sdk();
    let listener = ControllerMetrics::new(&sdk.meter).listener();
    let reasons = [
        (RejectReason::QueueFull, "queue_full"),
        (RejectReason::WaitingRoomFull, "waiting_room_full"),
        (RejectReason::DeadlineUnreachable, "deadline_unreachable"),
        (RejectReason::AlreadyQueued, "already_queued"),
        (RejectReason::InvalidJobOptions, "invalid_job_options"),
        (RejectReason::Closed, "closed"),
        (RejectReason::UnmatchedGroup, "unmatched_group"),
        (RejectReason::GroupCapacityReached, "group_capacity_reached"),
        (
            RejectReason::InvalidGroupConfiguration,
            "invalid_group_configuration",
        ),
    ];
    for (reason, _) in reasons {
        listener(&rejected(None, reason));
    }
    listener(&rejected(None, RejectReason::QueueFull));
    let expected = reasons.map(|(_, label)| {
        let count = if label == "queue_full" { 2 } else { 1 };
        (attrs([("reason", label)]), count)
    });
    assert_eq!(
        sdk.collect(),
        BTreeMap::from([("limitful.jobs.rejected".to_owned(), counter(expected))])
    );
}

// The attributes given once are on every measurement
#[test]
fn the_given_attributes_are_on_every_measurement() {
    let sdk = sdk();
    let listener = ControllerMetrics::new(&sdk.meter)
        .attributes([
            KeyValue::new("component", "payments"),
            KeyValue::new("region", "eu"),
        ])
        .listener();
    listener(&started(None, MS(500)));
    listener(&finished(None, JobOutcome::Succeeded, MS(250)));
    listener(&rejected(None, RejectReason::Closed));

    let base = [("component", "payments"), ("region", "eu")];
    let with = |key, value| attrs([base[0], base[1], (key, value)]);
    assert_eq!(
        sdk.collect(),
        BTreeMap::from([
            (
                "limitful.jobs.started".to_owned(),
                counter([(attrs(base), 1)])
            ),
            (
                "limitful.queue_wait".to_owned(),
                seconds([(attrs(base), (1, 0.5))])
            ),
            (
                "limitful.jobs.finished".to_owned(),
                counter([(with("outcome", "succeeded"), 1)])
            ),
            (
                "limitful.job".to_owned(),
                seconds([(attrs(base), (1, 0.25))])
            ),
            (
                "limitful.jobs.rejected".to_owned(),
                counter([(with("reason", "closed"), 1)])
            ),
        ])
    );
}

// Cardinality: only allow-listed wrapper names become attribute values
#[test]
fn only_allowed_task_names_become_attributes() {
    let sdk = sdk();
    let listener = ControllerMetrics::new(&sdk.meter)
        .allow_task_names(["charge", "refund"])
        .listener();
    for name in [
        Some("charge"),
        Some("charge"),
        Some("refund"),
        Some("tenant-7f3a"),
        None,
    ] {
        listener(&started(name, Duration::ZERO));
    }
    listener(&finished(Some("refund"), JobOutcome::Failed, MS(250)));
    listener(&finished(Some("tenant-7f3a"), JobOutcome::Failed, MS(250)));
    listener(&rejected(Some("charge"), RejectReason::QueueFull));

    let task = |name| attrs([("task_name", name)]);
    let collected = sdk.collect();
    assert_eq!(
        collected["limitful.jobs.started"],
        counter([(task("charge"), 2), (task("refund"), 1), (attrs([]), 2)])
    );
    assert_eq!(
        collected["limitful.queue_wait"],
        seconds([
            (task("charge"), (2, 0.0)),
            (task("refund"), (1, 0.0)),
            (attrs([]), (2, 0.0))
        ])
    );
    assert_eq!(
        collected["limitful.jobs.finished"],
        counter([
            (attrs([("outcome", "failed"), ("task_name", "refund")]), 1),
            (attrs([("outcome", "failed")]), 1),
        ])
    );
    assert_eq!(
        collected["limitful.job"],
        seconds([(task("refund"), (1, 0.25)), (attrs([]), (1, 0.25))])
    );
    assert_eq!(
        collected["limitful.jobs.rejected"],
        counter([(
            attrs([("reason", "queue_full"), ("task_name", "charge")]),
            1
        )])
    );
}

// Cardinality: without an allow-list no task name is ever an attribute, and job
// ids and group keys never are
#[test]
fn without_an_allow_list_no_name_is_an_attribute() {
    let sdk = sdk();
    let listener = ControllerMetrics::new(&sdk.meter).listener();
    listener(&started(Some("charge"), Duration::ZERO));
    assert_eq!(
        sdk.collect()["limitful.jobs.started"],
        counter([(attrs([]), 1)])
    );
}

// Cardinality, review R09b-10: the other events record nothing, the group events of
// a `DynamicGroupController` among them, so no group key becomes an attribute
#[test]
fn other_events_record_nothing() {
    let sdk = sdk();
    let listener = ControllerMetrics::new(&sdk.meter).listener();
    let now = Instant::now();
    let id = || Arc::<str>::from("rate-1");
    for event in [
        ControllerEvent::JobQueued {
            controller_id: id(),
            occurred_at: now,
            task_name: Some(Arc::from("charge")),
            group: None,
            job_id: JobId::from("job-1"),
            queue_depth: 1,
        },
        ControllerEvent::CallCoalesced {
            controller_id: id(),
            occurred_at: now,
            task_name: None,
            group: None,
            job_id: JobId::from("job-1"),
            caller_id: JobId::from("job-2"),
        },
        ControllerEvent::CreditsSpent {
            controller_id: id(),
            occurred_at: now,
            group: None,
            cost: 1,
            remaining: None,
        },
        ControllerEvent::EligibilityDelayed {
            controller_id: id(),
            occurred_at: now,
            group: None,
            until: now,
        },
        ControllerEvent::QuotaAdjusted {
            controller_id: id(),
            occurred_at: now,
            balance: 1,
        },
        ControllerEvent::ConfigurationUpdated {
            controller_id: id(),
            occurred_at: now,
            from_generation: 1,
            to_generation: 2,
        },
        ControllerEvent::EffectiveConcurrencyChanged {
            controller_id: id(),
            occurred_at: now,
            from: 2,
            to: 1,
            reason: CapacityReason::Sampled,
        },
        ControllerEvent::ControllerStateChanged {
            controller_id: id(),
            occurred_at: now,
            from: ControllerState::Created,
            to: ControllerState::Running,
        },
        ControllerEvent::Sample {
            controller_id: id(),
            occurred_at: now,
            queued: 1,
            in_flight: 1,
        },
        ControllerEvent::GroupCreated {
            controller_id: id(),
            occurred_at: now,
            group: "tenant-a".to_owned(),
            policy: GroupPolicy::rate(8).max_queued(100).into(),
        },
        ControllerEvent::GroupEvicted {
            controller_id: id(),
            occurred_at: now,
            group: "tenant-a".to_owned(),
            idle_for: Duration::from_secs(90),
        },
        ControllerEvent::GroupCapacityReached {
            controller_id: id(),
            occurred_at: now,
            group: "tenant-z".to_owned(),
            active_groups: 5_000,
        },
    ] {
        listener(&event);
    }
    assert_eq!(sdk.collect(), BTreeMap::new());
}

// OB-001: attached to a real controller under virtual time, the recorded seconds are exact
#[tokio::test(start_paused = true)]
async fn a_controller_s_jobs_are_measured_in_virtual_seconds() {
    let sdk = sdk();
    let metrics =
        ControllerMetrics::new(&sdk.meter).attributes([KeyValue::new("component", "payments")]);
    let limit = RateController::builder(1)
        .max_queued(1)
        .on_event(metrics.listener())
        .build()
        .unwrap();

    // The first runs for 2 s; the second waits those 2 s, then fails after 2 s more;
    // the third finds the queue full.
    let (first, second, third) = tokio::join!(
        limit.run(async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            Ok::<_, Infallible>(())
        }),
        limit.run(async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            Err::<(), _>("declined")
        }),
        limit.run(async { Ok::<_, Infallible>(()) }),
    );
    assert!(first.is_ok() && second.is_err() && third.is_err());

    let base = [("component", "payments")];
    let with = |key, value| attrs([base[0], (key, value)]);
    assert_eq!(
        sdk.collect(),
        BTreeMap::from([
            (
                "limitful.jobs.started".to_owned(),
                counter([(attrs(base), 2)])
            ),
            (
                "limitful.queue_wait".to_owned(),
                seconds([(attrs(base), (2, 2.0))])
            ),
            (
                "limitful.jobs.finished".to_owned(),
                counter([
                    (with("outcome", "succeeded"), 1),
                    (with("outcome", "failed"), 1)
                ])
            ),
            (
                "limitful.job".to_owned(),
                seconds([(attrs(base), (2, 4.0))])
            ),
            (
                "limitful.jobs.rejected".to_owned(),
                counter([(with("reason", "queue_full"), 1)])
            ),
        ])
    );
}

// Two listeners of one `ControllerMetrics` record into the same instruments
#[test]
fn listeners_of_one_set_share_its_instruments() {
    let sdk = sdk();
    let metrics = ControllerMetrics::new(&sdk.meter);
    let (one, two) = (metrics.listener(), metrics.clone().listener());
    drop(metrics);
    one(&started(None, Duration::ZERO));
    two(&started(None, Duration::ZERO));
    assert_eq!(
        sdk.collect()["limitful.jobs.started"],
        counter([(attrs([]), 2)])
    );
}

// OB-002: with no SDK installed the meter is a no-op, and a controller with the
// listener and the gauges attached behaves as one without them
#[tokio::test]
async fn without_an_sdk_the_controller_works_as_without_the_adapter() {
    let meter = opentelemetry::global::meter("limitful-tests");
    let metrics = ControllerMetrics::new(&meter).allow_task_names(["charge"]);
    metrics.listener()(&started(Some("charge"), Duration::ZERO));

    let outcomes = |limit: RateController| async move {
        let (release, held) = tokio::sync::oneshot::channel::<()>();
        let busy = limit.spawn(async move {
            held.await.ok();
            Ok::<_, Infallible>(1)
        });
        let refused = limit.run(async { Ok::<_, Infallible>(2) }).await;
        release.send(()).unwrap();
        let ran = busy.await;
        let after = limit.run(async { Ok::<_, Infallible>(3) }).await;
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
    let observed = builder().on_event(metrics.listener()).build().unwrap();
    let gauges = metrics.observe_rate(&observed);

    let with_adapter = outcomes(observed).await;
    assert_eq!(with_adapter, outcomes(plain).await);
    assert_eq!(with_adapter.0.0, Err(limitful::Error::QueueFull));
    assert_eq!(with_adapter.2, 0);
    drop(gauges);
}

// The listener fits `on_event` and `subscribe`; the set can be shared between threads
#[test]
fn the_listener_and_the_set_are_send_and_sync() {
    fn assert_listener(_: impl Fn(&ControllerEvent) + Send + Sync + 'static) {}
    fn assert_shared<T: Send + Sync + Clone + std::fmt::Debug + 'static>() {}
    let sdk = sdk();
    let names = [String::from("charge")];
    let metrics =
        ControllerMetrics::new(&sdk.meter).allow_task_names(names.iter().map(String::as_str));
    drop(names);
    let listener = metrics.listener();
    drop(metrics);
    assert_listener(listener);
    assert_shared::<ControllerMetrics>();
}
