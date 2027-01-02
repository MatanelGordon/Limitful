//! Controller events as `tracing` events, read back through a capturing subscriber.
#![cfg(feature = "tracing")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::{
    collections::BTreeMap,
    convert::Infallible,
    fmt,
    sync::{Arc, Mutex},
    time::Duration,
};

use limitful::{
    CancelCause, CancelStage, CapacityReason, ControllerEvent, ControllerState, JobId, JobOutcome,
    RateController, RejectReason, Shutdown,
};
use limitful_telemetry::tracing::controller_listener;
use tokio::time::Instant;
use tracing::{
    Event, Level, Metadata, Subscriber,
    field::{Field, Visit},
    span,
};

/// One field of a captured event, with the type it was recorded as.
#[derive(Debug, Clone, PartialEq)]
enum Value {
    Str(String),
    U64(u64),
    /// Recorded through `Debug` or `Display`.
    Shown(String),
    Other(String),
}

fn text(value: &str) -> Value {
    Value::Str(value.to_owned())
}

fn shown(value: &str) -> Value {
    Value::Shown(value.to_owned())
}

#[derive(Debug, Clone, PartialEq)]
struct Captured {
    target: String,
    level: Level,
    message: String,
    fields: BTreeMap<&'static str, Value>,
}

#[derive(Default)]
struct Reader {
    message: String,
    fields: BTreeMap<&'static str, Value>,
}

impl Visit for Reader {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            self.message = format!("{value:?}");
        } else {
            self.fields
                .insert(field.name(), Value::Shown(format!("{value:?}")));
        }
    }

    fn record_str(&mut self, field: &Field, value: &str) {
        self.fields.insert(field.name(), text(value));
    }

    fn record_u64(&mut self, field: &Field, value: u64) {
        self.fields.insert(field.name(), Value::U64(value));
    }

    fn record_i64(&mut self, field: &Field, value: i64) {
        self.fields
            .insert(field.name(), Value::Other(value.to_string()));
    }

    fn record_bool(&mut self, field: &Field, value: bool) {
        self.fields
            .insert(field.name(), Value::Other(value.to_string()));
    }

    fn record_f64(&mut self, field: &Field, value: f64) {
        self.fields
            .insert(field.name(), Value::Other(value.to_string()));
    }
}

/// A subscriber that keeps every event it is given.
#[derive(Clone, Default)]
struct Capture(Arc<Mutex<Vec<Captured>>>);

impl Capture {
    fn all(&self) -> Vec<Captured> {
        self.0.lock().unwrap().clone()
    }
}

impl Subscriber for Capture {
    fn enabled(&self, _: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }

    fn record(&self, _: &span::Id, _: &span::Record<'_>) {}

    fn record_follows_from(&self, _: &span::Id, _: &span::Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut reader = Reader::default();
        event.record(&mut reader);
        self.0.lock().unwrap().push(Captured {
            target: event.metadata().target().to_owned(),
            level: *event.metadata().level(),
            message: reader.message,
            fields: reader.fields,
        });
    }

    fn enter(&self, _: &span::Id) {}

    fn exit(&self, _: &span::Id) {}
}

/// The one `tracing` event that `event` becomes.
fn traced(event: &ControllerEvent) -> Captured {
    let capture = Capture::default();
    tracing::subscriber::with_default(capture.clone(), || controller_listener()(event));
    let mut all = capture.all();
    assert_eq!(all.len(), 1, "one tracing event per controller event");
    let only = all.remove(0);
    assert_eq!(only.target, "limitful");
    only
}

fn fields<const N: usize>(fields: [(&'static str, Value); N]) -> BTreeMap<&'static str, Value> {
    BTreeMap::from(fields)
}

fn id() -> Arc<str> {
    Arc::from("payments")
}

// OB-001: a queued job, with every field it carries
#[test]
fn job_queued_is_a_debug_event() {
    let event = ControllerEvent::JobQueued {
        controller_id: id(),
        occurred_at: Instant::now(),
        task_name: Some(Arc::from("charge")),
        group: Some(Arc::from("tenant-a")),
        job_id: JobId::from("job-7"),
        queue_depth: 3,
    };
    let traced = traced(&event);
    assert_eq!(
        (traced.level, traced.message.as_str()),
        (Level::DEBUG, "job queued")
    );
    assert_eq!(
        traced.fields,
        fields([
            ("controller_id", text("payments")),
            ("job_id", shown("job-7")),
            ("task_name", text("charge")),
            ("group", text("tenant-a")),
            ("queue_depth", Value::U64(3)),
        ])
    );
}

// OB-001: an absent task name or group is an absent field, not an empty one
#[test]
fn job_started_carries_queued_for() {
    let event = ControllerEvent::JobStarted {
        controller_id: id(),
        occurred_at: Instant::now(),
        task_name: None,
        group: None,
        job_id: JobId::from("job-7"),
        queued_for: Duration::from_millis(1_500),
    };
    let traced = traced(&event);
    assert_eq!(
        (traced.level, traced.message.as_str()),
        (Level::DEBUG, "job started")
    );
    assert_eq!(
        traced.fields,
        fields([
            ("controller_id", text("payments")),
            ("job_id", shown("job-7")),
            ("queued_for", shown("1.5s")),
        ])
    );
}

// OB-001, OB-008: every outcome is reported with its stage and cause
#[test]
fn job_finished_carries_outcome_and_duration() {
    let finished = |outcome| ControllerEvent::JobFinished {
        controller_id: id(),
        occurred_at: Instant::now(),
        task_name: Some(Arc::from("charge")),
        group: None,
        job_id: JobId::from("job-7"),
        outcome,
        duration: Duration::from_millis(250),
    };
    let traced_ok = traced(&finished(JobOutcome::Succeeded));
    assert_eq!(
        (traced_ok.level, traced_ok.message.as_str()),
        (Level::DEBUG, "job finished")
    );
    assert_eq!(
        traced_ok.fields,
        fields([
            ("controller_id", text("payments")),
            ("job_id", shown("job-7")),
            ("task_name", text("charge")),
            ("outcome", shown("Succeeded")),
            ("duration", shown("250ms")),
        ])
    );

    let cancelled = traced(&finished(JobOutcome::Cancelled {
        stage: CancelStage::Queued,
        cause: CancelCause::Shutdown,
    }));
    assert_eq!(
        cancelled.fields["outcome"],
        shown("Cancelled { stage: Queued, cause: Shutdown }")
    );
    let timed_out = traced(&finished(JobOutcome::TimedOut {
        stage: limitful::TimeoutStage::QueueWait,
    }));
    assert_eq!(
        timed_out.fields["outcome"],
        shown("TimedOut { stage: QueueWait }")
    );
}

// OB-001: a rejection is a warning, with its reason
#[test]
fn job_rejected_is_a_warning_with_its_reason() {
    let event = ControllerEvent::JobRejected {
        controller_id: id(),
        occurred_at: Instant::now(),
        task_name: None,
        group: None,
        job_id: JobId::from("job-9"),
        reason: RejectReason::QueueFull,
    };
    let traced = traced(&event);
    assert_eq!(
        (traced.level, traced.message.as_str()),
        (Level::WARN, "job rejected")
    );
    assert_eq!(
        traced.fields,
        fields([
            ("controller_id", text("payments")),
            ("job_id", shown("job-9")),
            ("reason", shown("QueueFull")),
        ])
    );
}

// OB-001, D-252: a coalesced call names the shared job and the joining caller
#[test]
fn call_coalesced_names_both_ids() {
    let event = ControllerEvent::CallCoalesced {
        controller_id: id(),
        occurred_at: Instant::now(),
        task_name: Some(Arc::from("quote")),
        group: None,
        job_id: JobId::from("job-1"),
        caller_id: JobId::from("job-2"),
    };
    let traced = traced(&event);
    assert_eq!(
        (traced.level, traced.message.as_str()),
        (Level::DEBUG, "call coalesced")
    );
    assert_eq!(
        traced.fields,
        fields([
            ("controller_id", text("payments")),
            ("job_id", shown("job-1")),
            ("caller_id", shown("job-2")),
            ("task_name", text("quote")),
        ])
    );
}

// OB-001: the throughput events
#[test]
fn throughput_events_carry_their_numbers() {
    let now = Instant::now();
    let spent = traced(&ControllerEvent::CreditsSpent {
        controller_id: id(),
        occurred_at: now,
        group: None,
        cost: 4,
        remaining: Some(6),
    });
    assert_eq!(
        (spent.level, spent.message.as_str()),
        (Level::TRACE, "credits spent")
    );
    assert_eq!(
        spent.fields,
        fields([
            ("controller_id", text("payments")),
            ("cost", Value::U64(4)),
            ("remaining", Value::U64(6)),
        ])
    );
    let no_quota = traced(&ControllerEvent::CreditsSpent {
        controller_id: id(),
        occurred_at: now,
        group: None,
        cost: 1,
        remaining: None,
    });
    assert!(!no_quota.fields.contains_key("remaining"));

    let delayed = traced(&ControllerEvent::EligibilityDelayed {
        controller_id: id(),
        occurred_at: now,
        group: None,
        until: now + Duration::from_millis(400),
    });
    assert_eq!(
        (delayed.level, delayed.message.as_str()),
        (Level::DEBUG, "eligibility delayed")
    );
    assert_eq!(delayed.fields["eligible_in"], shown("400ms"));

    let adjusted = traced(&ControllerEvent::QuotaAdjusted {
        controller_id: id(),
        occurred_at: now,
        balance: 90,
    });
    assert_eq!(
        (adjusted.level, adjusted.message.as_str()),
        (Level::INFO, "quota adjusted")
    );
    assert_eq!(adjusted.fields["balance"], Value::U64(90));

    let updated = traced(&ControllerEvent::ConfigurationUpdated {
        controller_id: id(),
        occurred_at: now,
        from_generation: 1,
        to_generation: 2,
    });
    assert_eq!(
        (updated.level, updated.message.as_str()),
        (Level::INFO, "configuration updated")
    );
    assert_eq!(
        (
            &updated.fields["from_generation"],
            &updated.fields["to_generation"]
        ),
        (&Value::U64(1), &Value::U64(2))
    );
}

// OB-001: capacity, lifecycle and sample events
#[test]
fn capacity_lifecycle_and_sample_events() {
    let now = Instant::now();
    let moved = traced(&ControllerEvent::EffectiveConcurrencyChanged {
        controller_id: id(),
        occurred_at: now,
        from: 8,
        to: 6,
        reason: CapacityReason::Sampled,
    });
    assert_eq!(
        (moved.level, moved.message.as_str()),
        (Level::INFO, "effective concurrency changed")
    );
    assert_eq!(
        moved.fields,
        fields([
            ("controller_id", text("payments")),
            ("from", Value::U64(8)),
            ("to", Value::U64(6)),
            ("reason", shown("Sampled")),
        ])
    );

    let state = traced(&ControllerEvent::ControllerStateChanged {
        controller_id: id(),
        occurred_at: now,
        from: ControllerState::Running,
        to: ControllerState::Draining,
    });
    assert_eq!(
        (state.level, state.message.as_str()),
        (Level::INFO, "controller state changed")
    );
    assert_eq!(
        (&state.fields["from"], &state.fields["to"]),
        (&shown("Running"), &shown("Draining"))
    );

    let sample = traced(&ControllerEvent::Sample {
        controller_id: id(),
        occurred_at: now,
        queued: 12,
        in_flight: 8,
    });
    assert_eq!(
        (sample.level, sample.message.as_str()),
        (Level::TRACE, "sample")
    );
    assert_eq!(
        sample.fields,
        fields([
            ("controller_id", text("payments")),
            ("queued", Value::U64(12)),
            ("in_flight", Value::U64(8)),
        ])
    );
}

// OB-001: attached to a real controller, every event it emits is traced, in order
#[tokio::test(start_paused = true)]
async fn a_controller_s_events_are_traced_in_order() {
    let capture = Capture::default();
    let _default = tracing::subscriber::set_default(capture.clone());

    let limit = RateController::builder(1)
        .name("payments")
        .max_queued(0)
        .on_event(controller_listener())
        .build()
        .unwrap();
    let seen = Arc::new(Mutex::new(0_usize));
    let count = Arc::clone(&seen);
    limit
        .subscribe(move |_| *count.lock().unwrap() += 1)
        .detach();

    let (started, running) = tokio::sync::oneshot::channel::<()>();
    let (release, held) = tokio::sync::oneshot::channel::<()>();
    let busy = limit.spawn(async move {
        started.send(()).ok();
        held.await.ok();
        Ok::<_, Infallible>(())
    });
    running.await.unwrap();
    assert!(limit.run(async { Ok::<_, Infallible>(()) }).await.is_err());
    release.send(()).unwrap();
    busy.await.unwrap();
    limit.close(Shutdown::Drain);
    limit.closed().await;

    let traced = capture.all();
    assert_eq!(traced.len(), *seen.lock().unwrap());
    assert!(traced.iter().all(|each| each.target == "limitful"));
    assert!(
        traced
            .iter()
            .all(|each| each.fields["controller_id"] == text("payments"))
    );
    let messages: Vec<_> = traced
        .iter()
        .map(|each| each.message.as_str())
        .filter(|message| *message != "controller state changed")
        .collect();
    assert_eq!(messages, ["job started", "job rejected", "job finished"]);
}

// OB-002: with no subscriber installed the listener does nothing
#[test]
fn without_a_subscriber_nothing_happens() {
    controller_listener()(&ControllerEvent::Sample {
        controller_id: id(),
        occurred_at: Instant::now(),
        queued: 0,
        in_flight: 0,
    });
}

// The listener fits `on_event` and `subscribe`, and can be sent to another thread
#[test]
fn the_listener_is_send_sync_and_static() {
    fn assert_listener(_: impl Fn(&ControllerEvent) + Send + Sync + 'static) {}
    assert_listener(controller_listener());
}
