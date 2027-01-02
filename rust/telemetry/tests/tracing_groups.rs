//! The group events of a `DynamicGroupController` as `tracing` events.
#![cfg(feature = "tracing")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{convert::Infallible, sync::Arc, time::Duration};

use common::capture::{Capture, Value, fields, shown, text, traced};
use limitful::{ControllerEvent, DynamicGroupController, Error, GroupPolicy};
use limitful_telemetry::tracing::controller_listener;
use tokio::time::Instant;
use tracing::Level;

fn id() -> Arc<str> {
    Arc::from("tenants")
}

// OB-001, DGC: a created group is named with the policy it was given
#[test]
fn group_created_carries_the_key_and_the_policy() {
    let policy: GroupPolicy = GroupPolicy::rate(8).max_queued(100).into();
    let policy_shown = format!("{policy:?}");
    let traced = traced(&ControllerEvent::GroupCreated {
        controller_id: id(),
        occurred_at: Instant::now(),
        group: "tenant-a".to_owned(),
        policy,
    });
    assert_eq!(
        (traced.level, traced.message.as_str()),
        (Level::DEBUG, "group created")
    );
    assert!(policy_shown.contains("concurrency: 8"), "{policy_shown}");
    assert_eq!(
        traced.fields,
        fields([
            ("controller_id", text("tenants")),
            ("group", text("tenant-a")),
            ("policy", shown(&policy_shown)),
        ])
    );
}

// OB-001, DGC: an evicted group is named with its idle time in seconds
#[test]
fn group_evicted_carries_the_key_and_the_idle_seconds() {
    let traced = traced(&ControllerEvent::GroupEvicted {
        controller_id: id(),
        occurred_at: Instant::now(),
        group: "tenant-a".to_owned(),
        idle_for: Duration::from_millis(90_500),
    });
    assert_eq!(
        (traced.level, traced.message.as_str()),
        (Level::DEBUG, "group evicted")
    );
    assert_eq!(
        traced.fields,
        fields([
            ("controller_id", text("tenants")),
            ("group", text("tenant-a")),
            ("idle_for_seconds", Value::F64(90.5)),
        ])
    );
}

// OB-001, DGC: a refused group is a warning, as a rejected job is
#[test]
fn group_capacity_reached_is_a_warning() {
    let traced = traced(&ControllerEvent::GroupCapacityReached {
        controller_id: id(),
        occurred_at: Instant::now(),
        group: "tenant-z".to_owned(),
        active_groups: 5_000,
    });
    assert_eq!(
        (traced.level, traced.message.as_str()),
        (Level::WARN, "group capacity reached")
    );
    assert_eq!(
        traced.fields,
        fields([
            ("controller_id", text("tenants")),
            ("group", text("tenant-z")),
            ("active_groups", Value::U64(5_000)),
        ])
    );
}

// OB-001, DGC: attached to a real dynamic controller, its group events are traced
// in order, and the jobs of its groups carry their key
#[tokio::test(start_paused = true)]
async fn a_dynamic_controller_s_group_events_are_traced() {
    const TIME_TO_LIVE: Duration = Duration::from_secs(60);
    let capture = Capture::default();
    let _default = tracing::subscriber::set_default(capture.clone());
    let tenants =
        DynamicGroupController::builder(|_: &&'static str| GroupPolicy::rate(1).max_queued(0))
            .idle_time_to_live(TIME_TO_LIVE)
            .max_active_groups(1)
            .name("tenants")
            .on_event(controller_listener())
            .build()
            .unwrap();

    // "a" takes the only group slot, and "b" is refused while "a" has work.
    let (release, held) = tokio::sync::oneshot::channel::<()>();
    let busy = tenants.group("a").spawn(async move {
        held.await.ok();
        Ok::<_, Infallible>(())
    });
    let refused = tenants.run("b", async { Ok::<_, Infallible>(()) }).await;
    assert!(matches!(refused, Err(Error::GroupCapacityReached { .. })));
    release.send(()).unwrap();
    busy.await.unwrap();

    // Once "a" has been idle for the time to live, "b" takes its slot.
    tokio::time::sleep(TIME_TO_LIVE + Duration::from_secs(5)).await;
    assert_eq!(
        tenants.run("b", async { Ok::<_, Infallible>(7) }).await,
        Ok(7)
    );

    let traced = capture.all();
    let about_groups: Vec<_> = traced
        .iter()
        .filter(|each| each.message.starts_with("group "))
        .map(|each| {
            let group = each.fields["group"].clone();
            (each.level, each.message.as_str(), group)
        })
        .collect();
    assert_eq!(
        about_groups,
        [
            (Level::DEBUG, "group created", text("a")),
            (Level::WARN, "group capacity reached", text("b")),
            (Level::DEBUG, "group evicted", text("a")),
            (Level::DEBUG, "group created", text("b")),
        ]
    );
    let evicted = traced
        .iter()
        .find(|each| each.message == "group evicted")
        .unwrap();
    assert!(
        matches!(evicted.fields["idle_for_seconds"], Value::F64(idle) if idle >= 60.0),
        "{evicted:?}"
    );
    // No event of a newer kind than the adapter knows fell through to the catch-all.
    assert!(traced.iter().all(|each| each.message != "controller event"));
    let started: Vec<_> = traced
        .iter()
        .filter(|each| each.message == "job started")
        .map(|each| each.fields["group"].clone())
        .collect();
    assert_eq!(started, [text("a"), text("b")]);
}
