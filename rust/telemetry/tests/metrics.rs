//! Controller events and snapshots as `metrics`, read back through a recorder.
#![cfg(feature = "metrics")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{collections::BTreeMap, convert::Infallible, sync::Arc, time::Duration};

use common::recorder::{Recorded, Series, counter, gauge, read, seconds, series};

use limitful::{
    CancelCause, CancelStage, CapacityReason, ControllerEvent, ControllerState, GroupPolicy, JobId,
    JobOutcome, RateController, RejectReason, TimeoutStage,
};
use limitful_telemetry::metrics::{controller_listener, record_rate_snapshot};
use metrics_util::debugging::DebuggingRecorder;
use tokio::time::Instant;

/// What a listener for `component` records for `events`.
fn recorded(component: &str, events: &[ControllerEvent]) -> BTreeMap<Series, Recorded> {
    let recorder = DebuggingRecorder::new();
    metrics::with_local_recorder(&recorder, || {
        let listener = controller_listener(component);
        events.iter().for_each(listener);
    });
    read(&recorder)
}

fn started(queued_for: Duration) -> ControllerEvent {
    ControllerEvent::JobStarted {
        controller_id: Arc::from("rate-1"),
        occurred_at: Instant::now(),
        task_name: Some(Arc::from("charge")),
        group: Some(Arc::from("tenant-a")),
        job_id: JobId::from("job-1"),
        queued_for,
    }
}

fn finished(outcome: JobOutcome, duration: Duration) -> ControllerEvent {
    ControllerEvent::JobFinished {
        controller_id: Arc::from("rate-1"),
        occurred_at: Instant::now(),
        task_name: None,
        group: None,
        job_id: JobId::from("job-1"),
        outcome,
        duration,
    }
}

fn rejected(reason: RejectReason) -> ControllerEvent {
    ControllerEvent::JobRejected {
        controller_id: Arc::from("rate-1"),
        occurred_at: Instant::now(),
        task_name: None,
        group: None,
        job_id: JobId::from("job-1"),
        reason,
    }
}

// OB-001: a start counts one job and observes its queue wait in seconds
#[test]
fn a_started_job_is_counted_and_its_queue_wait_observed() {
    let events = [
        started(Duration::ZERO),
        started(Duration::from_millis(1_500)),
    ];
    let component = [("component", "payments")];
    assert_eq!(
        recorded("payments", &events),
        BTreeMap::from([
            (series("limitful_jobs_started_total", component), counter(2)),
            (
                series("limitful_queue_wait_seconds", component),
                seconds([0.0, 1.5])
            ),
        ])
    );
}

// OB-001, OB-008: a finished job is counted by outcome; only work that ran has a run time
#[test]
fn a_finished_job_is_counted_by_outcome() {
    let ms = Duration::from_millis;
    let cancelled = |stage| JobOutcome::Cancelled {
        stage,
        cause: CancelCause::Caller,
    };
    let events = [
        finished(JobOutcome::Succeeded, ms(250)),
        finished(JobOutcome::Succeeded, ms(500)),
        finished(JobOutcome::Failed, ms(100)),
        finished(JobOutcome::Panicked, ms(50)),
        finished(cancelled(CancelStage::Executing), ms(2_000)),
        finished(
            JobOutcome::TimedOut {
                stage: TimeoutStage::Execution,
            },
            ms(3_000),
        ),
        // These never started, so they have no run time to observe.
        finished(cancelled(CancelStage::Queued), Duration::ZERO),
        finished(cancelled(CancelStage::PreAdmission), Duration::ZERO),
        finished(
            JobOutcome::TimedOut {
                stage: TimeoutStage::QueueWait,
            },
            Duration::ZERO,
        ),
        finished(
            JobOutcome::TimedOut {
                stage: TimeoutStage::PreAdmission,
            },
            Duration::ZERO,
        ),
    ];
    let by_outcome = |outcome| {
        series(
            "limitful_jobs_finished_total",
            [("component", "payments"), ("outcome", outcome)],
        )
    };
    assert_eq!(
        recorded("payments", &events),
        BTreeMap::from([
            (by_outcome("succeeded"), counter(2)),
            (by_outcome("failed"), counter(1)),
            (by_outcome("panicked"), counter(1)),
            (by_outcome("cancelled"), counter(3)),
            (by_outcome("timed_out"), counter(3)),
            (
                series("limitful_job_seconds", [("component", "payments")]),
                seconds([0.25, 0.5, 0.1, 0.05, 2.0, 3.0])
            ),
        ])
    );
}

// OB-001: a rejection is counted by reason, one label value per reason
#[test]
fn a_rejection_is_counted_by_reason() {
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
    let mut events: Vec<_> = reasons
        .iter()
        .map(|(reason, _)| rejected(*reason))
        .collect();
    events.push(rejected(RejectReason::QueueFull));
    let expected = reasons
        .iter()
        .map(|(_, label)| {
            let count = if *label == "queue_full" { 2 } else { 1 };
            (
                series(
                    "limitful_jobs_rejected_total",
                    [("component", "payments"), ("reason", label)],
                ),
                counter(count),
            )
        })
        .collect();
    assert_eq!(recorded("payments", &events), expected);
}

// Cardinality, review R09b-10: job ids, task names and group keys never become
// labels, and the other events record nothing, the group events of a
// `DynamicGroupController` among them
#[test]
fn other_events_record_nothing() {
    let now = Instant::now();
    let id = || Arc::<str>::from("rate-1");
    let events = [
        ControllerEvent::JobQueued {
            controller_id: id(),
            occurred_at: now,
            task_name: Some(Arc::from("charge")),
            group: Some(Arc::from("tenant-a")),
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
    ];
    assert_eq!(recorded("payments", &events), BTreeMap::new());
}

// Each listener owns its component label, so two controllers are two sets of series
#[test]
fn each_component_has_its_own_series() {
    let recorder = DebuggingRecorder::new();
    metrics::with_local_recorder(&recorder, || {
        let payments = controller_listener("payments");
        let search = controller_listener(&String::from("search"));
        payments(&started(Duration::ZERO));
        search(&started(Duration::ZERO));
        search(&started(Duration::ZERO));
    });
    let read = read(&recorder);
    let count_of = |component| series("limitful_jobs_started_total", [("component", component)]);
    assert_eq!(read[&count_of("payments")], counter(1));
    assert_eq!(read[&count_of("search")], counter(2));
}

// OB-004: the gauges are the snapshot's values, set once per call
#[tokio::test]
async fn a_rate_snapshot_sets_the_three_gauges() {
    let limit = RateController::builder(3).max_queued(5).build().unwrap();
    let (release, held) = tokio::sync::watch::channel(false);
    let jobs: Vec<_> = (0..5)
        .map(|_| {
            let mut held = held.clone();
            limit.spawn(async move {
                held.wait_for(|released| *released).await.ok();
                Ok::<_, Infallible>(())
            })
        })
        .collect();
    let snapshot = limit.snapshot();
    assert_eq!((snapshot.in_flight, snapshot.queued), (3, 2));

    let recorder = DebuggingRecorder::new();
    metrics::with_local_recorder(&recorder, || record_rate_snapshot("payments", &snapshot));
    let component = [("component", "payments")];
    assert_eq!(
        read(&recorder),
        BTreeMap::from([
            (series("limitful_in_flight", component), gauge(3.0)),
            (series("limitful_queued", component), gauge(2.0)),
            (
                series("limitful_effective_concurrency", component),
                gauge(3.0)
            ),
        ])
    );

    release.send(true).unwrap();
    for job in jobs {
        job.await.unwrap();
    }
    metrics::with_local_recorder(&recorder, || {
        record_rate_snapshot("payments", &limit.snapshot());
    });
    assert_eq!(
        read(&recorder)[&series("limitful_in_flight", component)],
        gauge(0.0)
    );
}

// OB-001: attached to a real controller under virtual time, the recorded seconds are exact
#[tokio::test(start_paused = true)]
async fn a_controller_s_jobs_are_measured_in_virtual_seconds() {
    let recorder = DebuggingRecorder::new();
    let _local = metrics::set_default_local_recorder(&recorder);
    let limit = RateController::builder(1)
        .max_queued(1)
        .on_event(controller_listener("payments"))
        .build()
        .unwrap();

    let work = || async {
        tokio::time::sleep(Duration::from_secs(2)).await;
        Ok::<_, Infallible>(())
    };
    // The first runs for 2 s; the second waits those 2 s, then fails after 2 s more;
    // the third finds the queue full.
    let (first, second, third) = tokio::join!(
        limit.run(work()),
        limit.run(async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            Err::<(), _>("declined")
        }),
        limit.run(work()),
    );
    assert!(first.is_ok() && second.is_err() && third.is_err());

    let component = [("component", "payments")];
    let outcome = |outcome| {
        series(
            "limitful_jobs_finished_total",
            [("component", "payments"), ("outcome", outcome)],
        )
    };
    assert_eq!(
        read(&recorder),
        BTreeMap::from([
            (series("limitful_jobs_started_total", component), counter(2)),
            (
                series("limitful_queue_wait_seconds", component),
                seconds([0.0, 2.0])
            ),
            (outcome("succeeded"), counter(1)),
            (outcome("failed"), counter(1)),
            (
                series("limitful_job_seconds", component),
                seconds([2.0, 2.0])
            ),
            (
                series(
                    "limitful_jobs_rejected_total",
                    [("component", "payments"), ("reason", "queue_full")]
                ),
                counter(1)
            ),
        ])
    );
}

// The listener fits `on_event` and `subscribe`, and owns its label
#[test]
fn the_listener_is_send_sync_and_static() {
    fn assert_listener(_: impl Fn(&ControllerEvent) + Send + Sync + 'static) {}
    let component = String::from("payments");
    let listener = controller_listener(&component);
    drop(component);
    assert_listener(listener);
}

// Review R09b-6. The limit that the docs of `record_rate_snapshot` state: a
// gauge holds one value for each `component`, so of two controllers that share
// one the last recorded wins, while their counters add up
#[tokio::test]
async fn two_controllers_of_one_component_overwrite_each_other_s_gauges() {
    let recorder = DebuggingRecorder::new();
    let _local = metrics::set_default_local_recorder(&recorder);
    let controller = |concurrency| {
        RateController::builder(concurrency)
            .on_event(controller_listener("payments"))
            .build()
            .unwrap()
    };
    let (cards, transfers) = (controller(8), controller(4));
    let _busy = cards.spawn(std::future::pending::<Result<(), Infallible>>());
    transfers
        .run(async { Ok::<_, Infallible>(()) })
        .await
        .unwrap();

    record_rate_snapshot("payments", &cards.snapshot());
    record_rate_snapshot("payments", &transfers.snapshot());

    let recorded = read(&recorder);
    let component = [("component", "payments")];
    assert_eq!(cards.snapshot().in_flight, 1);
    assert_eq!(
        (
            &recorded[&series("limitful_in_flight", component)],
            &recorded[&series("limitful_effective_concurrency", component)],
        ),
        (&gauge(0.0), &gauge(4.0)),
        "the values of `transfers`, recorded last"
    );
    assert_eq!(
        recorded[&series("limitful_jobs_started_total", component)],
        counter(2)
    );
}
