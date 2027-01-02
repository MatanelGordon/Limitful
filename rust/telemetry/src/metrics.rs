//! Controller events and snapshots through the [`metrics`] facade.
//! Needs the `metrics` feature.
//!
//! Counters and histograms come from events; gauges come from a snapshot that
//! you record on your own schedule. You install the recorder (the exporter).
//!
//! ```
//! use limitful::RateController;
//! use limitful_telemetry::metrics::{controller_listener, record_rate_snapshot};
//!
//! # fn main() -> Result<(), limitful::ConfigError> {
//! let limit = RateController::builder(16)
//!     .on_event(controller_listener("payments"))
//!     .build()?;
//!
//! // Whenever you want fresh gauges, for example every ten seconds:
//! record_rate_snapshot("payments", &limit.snapshot());
//! # Ok(())
//! # }
//! ```
//!
//! # Metrics
//!
//! Every metric has a `component` label: the name you pass in. Give each
//! controller its own: the gauges of one `component` hold the values of one
//! controller, the one recorded last.
//!
//! | Name | Kind | Unit | Recorded | Other labels |
//! | --- | --- | --- | --- | --- |
//! | `limitful_jobs_started_total` | counter | count | A job started | |
//! | `limitful_jobs_finished_total` | counter | count | A job reached its outcome | `outcome` |
//! | `limitful_jobs_rejected_total` | counter | count | Admission refused a job | `reason` |
//! | `limitful_queue_wait_seconds` | histogram | seconds | A job started: submission to start | |
//! | `limitful_job_seconds` | histogram | seconds | Work that started has ended: its running time | |
//! | `limitful_in_flight` | gauge | count | [`record_rate_snapshot`] | |
//! | `limitful_queued` | gauge | count | [`record_rate_snapshot`] | |
//! | `limitful_effective_concurrency` | gauge | count | [`record_rate_snapshot`] | |
//!
//! `outcome` is `succeeded`, `failed`, `panicked`, `cancelled` or `timed_out`.
//! `reason` is the rejection reason in `snake_case`, such as `queue_full` or
//! `closed`. A value newer than this crate is reported as `other`.
//!
//! A job that was cancelled or timed out before it started is counted in
//! `limitful_jobs_finished_total` and adds nothing to `limitful_job_seconds`.
//!
//! Job ids, task names and group keys never become labels: they are unbounded.

use std::sync::Arc;

use ::metrics::{
    SharedString, Unit, counter, describe_counter, describe_gauge, describe_histogram, gauge,
    histogram,
};
use limitful::{
    CancelStage, ControllerEvent, JobOutcome, RateSnapshot, RejectReason, TimeoutStage,
};

const JOBS_STARTED: &str = "limitful_jobs_started_total";
const JOBS_FINISHED: &str = "limitful_jobs_finished_total";
const JOBS_REJECTED: &str = "limitful_jobs_rejected_total";
const QUEUE_WAIT_SECONDS: &str = "limitful_queue_wait_seconds";
const JOB_SECONDS: &str = "limitful_job_seconds";
const IN_FLIGHT: &str = "limitful_in_flight";
const QUEUED: &str = "limitful_queued";
const EFFECTIVE_CONCURRENCY: &str = "limitful_effective_concurrency";

const COMPONENT: &str = "component";
const OUTCOME: &str = "outcome";
const REASON: &str = "reason";

/// A label value for anything newer than this crate.
const OTHER: &str = "other";

/// A listener that records counters and histograms for one controller, labelled
/// `component`.
///
/// Pass it to the controller's `on_event` or `subscribe`. The closure owns the
/// label. Metrics go to the recorder that is current when an event arrives, so
/// the listener may be created before the recorder is installed; only the
/// descriptions and units, which are registered here, would then be missing.
pub fn controller_listener(
    component: &str,
) -> impl Fn(&ControllerEvent) + Send + Sync + 'static + use<> {
    describe_counter!(JOBS_STARTED, Unit::Count, "Jobs admitted and started");
    describe_counter!(
        JOBS_FINISHED,
        Unit::Count,
        "Jobs that reached their outcome"
    );
    describe_counter!(JOBS_REJECTED, Unit::Count, "Jobs refused at admission");
    describe_histogram!(
        QUEUE_WAIT_SECONDS,
        Unit::Seconds,
        "Time from a job's submission to its start"
    );
    describe_histogram!(
        JOB_SECONDS,
        Unit::Seconds,
        "Running time of work that started"
    );

    let component = SharedString::from_shared(Arc::from(component));
    move |event| match event {
        ControllerEvent::JobStarted { queued_for, .. } => {
            counter!(JOBS_STARTED, COMPONENT => component.clone()).increment(1);
            histogram!(QUEUE_WAIT_SECONDS, COMPONENT => component.clone())
                .record(queued_for.as_secs_f64());
        }
        ControllerEvent::JobFinished {
            outcome, duration, ..
        } => {
            counter!(
                JOBS_FINISHED,
                COMPONENT => component.clone(),
                OUTCOME => outcome_label(*outcome)
            )
            .increment(1);
            if started(*outcome) {
                histogram!(JOB_SECONDS, COMPONENT => component.clone())
                    .record(duration.as_secs_f64());
            }
        }
        ControllerEvent::JobRejected { reason, .. } => {
            counter!(
                JOBS_REJECTED,
                COMPONENT => component.clone(),
                REASON => reason_label(*reason)
            )
            .increment(1);
        }
        _ => {}
    }
}

/// Sets the gauges `limitful_in_flight`, `limitful_queued` and
/// `limitful_effective_concurrency` for `component` from one snapshot.
///
/// Call it whenever you want fresh values: a gauge keeps what it was last set
/// to. So a loop that stops with the controller records once more after it, or
/// the gauges would go on showing the jobs that the last tick saw:
///
/// ```
/// use limitful::RateController;
/// use limitful_telemetry::metrics::record_rate_snapshot;
/// use std::time::Duration;
///
/// // Refreshes the gauges every ten seconds until the controller closes.
/// fn export(limit: RateController) -> tokio::task::JoinHandle<()> {
///     tokio::spawn(async move {
///         let mut every = tokio::time::interval(Duration::from_secs(10));
///         let closed = limit.closed();
///         tokio::pin!(closed);
///         loop {
///             tokio::select! {
///                 () = &mut closed => break,
///                 _ = every.tick() => record_rate_snapshot("payments", &limit.snapshot()),
///             }
///         }
///         // The last values: nothing is in flight or queued any more.
///         record_rate_snapshot("payments", &limit.snapshot());
///     })
/// }
/// # let _ = export;
/// ```
///
/// The snapshot is recorded as it is. For a closed controller that is no job in
/// flight and none queued, while `limitful_effective_concurrency` keeps the
/// capacity the controller had.
///
/// The loop owns a handle, and a handle keeps a controller alive. So the loop
/// ends when the controller has closed, not when you drop your own handles: a
/// controller that is dropped and never closed lives on in the loop, which
/// goes on recording it. Close the controller, or abort the returned
/// `JoinHandle`.
///
/// # One controller for each `component`
///
/// A gauge holds one value for each `component`, so the last snapshot recorded
/// under a `component` wins. Two controllers that share one overwrite each
/// other's gauges, while their counters and histograms, which come from
/// events, add up. Give each controller a `component` of its own.
pub fn record_rate_snapshot(component: &str, snapshot: &RateSnapshot) {
    describe_gauge!(IN_FLIGHT, Unit::Count, "Jobs running now");
    describe_gauge!(QUEUED, Unit::Count, "Jobs waiting in the queue now");
    describe_gauge!(
        EFFECTIVE_CONCURRENCY,
        Unit::Count,
        "Jobs allowed in flight now"
    );

    let component = SharedString::from_shared(Arc::from(component));
    gauge!(IN_FLIGHT, COMPONENT => component.clone()).set(as_f64(snapshot.in_flight));
    gauge!(QUEUED, COMPONENT => component.clone()).set(as_f64(snapshot.queued));
    gauge!(EFFECTIVE_CONCURRENCY, COMPONENT => component)
        .set(as_f64(snapshot.effective_concurrency));
}

#[expect(
    clippy::cast_precision_loss,
    reason = "a count above 2^53 cannot occur: every queue is bounded by memory"
)]
fn as_f64(count: usize) -> f64 {
    count as f64
}

fn outcome_label(outcome: JobOutcome) -> &'static str {
    match outcome {
        JobOutcome::Succeeded => "succeeded",
        JobOutcome::Failed => "failed",
        JobOutcome::Panicked => "panicked",
        JobOutcome::Cancelled { .. } => "cancelled",
        JobOutcome::TimedOut { .. } => "timed_out",
        _ => OTHER,
    }
}

/// Whether the work began, so that its duration is a running time.
fn started(outcome: JobOutcome) -> bool {
    match outcome {
        JobOutcome::Succeeded | JobOutcome::Failed | JobOutcome::Panicked => true,
        JobOutcome::Cancelled { stage, .. } => stage == CancelStage::Executing,
        JobOutcome::TimedOut { stage } => stage == TimeoutStage::Execution,
        // An outcome newer than this crate: nothing says that the work ran.
        _ => false,
    }
}

fn reason_label(reason: RejectReason) -> &'static str {
    match reason {
        RejectReason::QueueFull => "queue_full",
        RejectReason::WaitingRoomFull => "waiting_room_full",
        RejectReason::DeadlineUnreachable => "deadline_unreachable",
        RejectReason::AlreadyQueued => "already_queued",
        RejectReason::InvalidJobOptions => "invalid_job_options",
        RejectReason::Closed => "closed",
        RejectReason::UnmatchedGroup => "unmatched_group",
        RejectReason::GroupCapacityReached => "group_capacity_reached",
        RejectReason::InvalidGroupConfiguration => "invalid_group_configuration",
        _ => OTHER,
    }
}
