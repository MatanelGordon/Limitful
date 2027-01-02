//! Where a span-aware subscriber files the events: never in a request's span.
#![cfg(feature = "tracing")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{convert::Infallible, sync::Arc, time::Duration};

use common::capture::Capture;
use limitful::{
    CapacityReason, ControllerEvent, ControllerState, GroupPolicy, JobId, JobOutcome,
    RateController, RejectReason,
};
use limitful_telemetry::tracing::controller_listener;
use tokio::time::Instant;
use tracing::Instrument;

fn controller_id() -> Arc<str> {
    Arc::from("payments")
}

/// One event of every variant.
fn one_of_each() -> Vec<ControllerEvent> {
    [job_events(), controller_wide_events()].concat()
}

fn job_events() -> Vec<ControllerEvent> {
    let occurred_at = Instant::now();
    let task_name = || Some(Arc::<str>::from("charge"));
    let group = || Some(Arc::<str>::from("tenant-a"));
    let job_id = || JobId::from("job-7");
    vec![
        ControllerEvent::JobQueued {
            controller_id: controller_id(),
            occurred_at,
            task_name: task_name(),
            group: group(),
            job_id: job_id(),
            queue_depth: 3,
        },
        ControllerEvent::JobStarted {
            controller_id: controller_id(),
            occurred_at,
            task_name: task_name(),
            group: group(),
            job_id: job_id(),
            queued_for: Duration::from_secs(1),
        },
        ControllerEvent::JobFinished {
            controller_id: controller_id(),
            occurred_at,
            task_name: task_name(),
            group: group(),
            job_id: job_id(),
            outcome: JobOutcome::Succeeded,
            duration: Duration::from_secs(1),
        },
        ControllerEvent::JobRejected {
            controller_id: controller_id(),
            occurred_at,
            task_name: task_name(),
            group: group(),
            job_id: job_id(),
            reason: RejectReason::QueueFull,
        },
        ControllerEvent::CallCoalesced {
            controller_id: controller_id(),
            occurred_at,
            task_name: task_name(),
            group: group(),
            job_id: job_id(),
            caller_id: JobId::from("job-8"),
        },
    ]
}

fn controller_wide_events() -> Vec<ControllerEvent> {
    let occurred_at = Instant::now();
    vec![
        ControllerEvent::CreditsSpent {
            controller_id: controller_id(),
            occurred_at,
            group: None,
            cost: 1,
            remaining: Some(2),
        },
        ControllerEvent::EligibilityDelayed {
            controller_id: controller_id(),
            occurred_at,
            group: None,
            until: occurred_at + Duration::from_secs(1),
        },
        ControllerEvent::QuotaAdjusted {
            controller_id: controller_id(),
            occurred_at,
            balance: 9,
        },
        ControllerEvent::ConfigurationUpdated {
            controller_id: controller_id(),
            occurred_at,
            from_generation: 1,
            to_generation: 2,
        },
        ControllerEvent::EffectiveConcurrencyChanged {
            controller_id: controller_id(),
            occurred_at,
            from: 8,
            to: 6,
            reason: CapacityReason::Sampled,
        },
        ControllerEvent::GroupCreated {
            controller_id: controller_id(),
            occurred_at,
            group: "tenant-a".to_owned(),
            policy: GroupPolicy::rate(8).max_queued(100).into(),
        },
        ControllerEvent::GroupEvicted {
            controller_id: controller_id(),
            occurred_at,
            group: "tenant-a".to_owned(),
            idle_for: Duration::from_secs(90),
        },
        ControllerEvent::GroupCapacityReached {
            controller_id: controller_id(),
            occurred_at,
            group: "tenant-z".to_owned(),
            active_groups: 5_000,
        },
        ControllerEvent::ControllerStateChanged {
            controller_id: controller_id(),
            occurred_at,
            from: ControllerState::Running,
            to: ControllerState::Draining,
        },
        ControllerEvent::Sample {
            controller_id: controller_id(),
            occurred_at,
            queued: 12,
            in_flight: 8,
        },
    ]
}

// D-092, review R09-6: whatever span is entered where an event is delivered, the
// event is a root: the thread that delivers it is often not the job's own
#[test]
fn every_event_is_recorded_outside_the_span_it_is_delivered_in() {
    let capture = Capture::default();
    let events = one_of_each();
    tracing::subscriber::with_default(capture.clone(), || {
        let request = tracing::info_span!("someone_else_s_request");
        let _entered = request.enter();
        events.iter().for_each(controller_listener());
        // The capture does see the span: an event of the application lands in it.
        tracing::info!("the application's own event");
    });

    let traced = capture.all();
    assert_eq!(traced.len(), events.len() + 1);
    let (own, from_limitful) = traced.split_last().unwrap();
    assert_eq!(own.span, Some("someone_else_s_request"));
    for each in from_limitful {
        assert_eq!(each.target, "limitful");
        assert_ne!(each.message, "controller event", "a variant has no arm");
        assert_eq!(each.span, None, "{each:?}");
    }
}

// D-092, review R09-6: when one request's job ends and admits the next, the
// ending request's task delivers the other job's start. That start must not
// land in the ending request's span
#[tokio::test(start_paused = true)]
async fn a_job_s_events_never_land_in_another_request_s_span() {
    let capture = Capture::default();
    let _default = tracing::subscriber::set_default(capture.clone());
    let limit = RateController::builder(1)
        .name("payments")
        .max_queued(1)
        .on_event(controller_listener())
        .build()
        .unwrap();

    let (release, held) = tokio::sync::oneshot::channel::<()>();
    let request_a = limit
        .run(async move {
            held.await.ok();
            Ok::<_, Infallible>("a")
        })
        .instrument(tracing::info_span!("request_a"));
    let request_b = limit
        .run(async { Ok::<_, Infallible>("b") })
        .instrument(tracing::info_span!("request_b"));
    // In this order: a starts, b is queued behind it, then a is let go. Polled
    // again inside "request_a", a's job ends and hands its slot to b's job.
    let (a, b, ()) = tokio::join!(request_a, request_b, async {
        release.send(()).unwrap();
    });
    assert_eq!((a, b), (Ok("a"), Ok("b")));

    let traced = capture.all();
    let placed: Vec<_> = traced
        .iter()
        .filter(|each| each.message.starts_with("job "))
        .map(|each| (each.message.as_str(), each.span))
        .collect();
    // D-268: b's start is delivered ahead of the end that freed its slot.
    assert_eq!(
        placed,
        [
            ("job started", None),
            ("job queued", None),
            ("job started", None),
            ("job finished", None),
            ("job finished", None),
        ]
    );
    assert!(traced.iter().all(|each| each.span.is_none()));
}
