//! Controller events as [`tracing`] events. Needs the `tracing` feature.
//!
//! Every event is emitted under the target `limitful`, so one filter directive
//! such as `limitful=debug` selects them. You install the subscriber.
//!
//! ```
//! use limitful::RateController;
//!
//! # fn main() -> Result<(), limitful::ConfigError> {
//! let limit = RateController::builder(16)
//!     .name("payments")
//!     .on_event(limitful_telemetry::tracing::controller_listener())
//!     .build()?;
//! # let _ = limit;
//! # Ok(())
//! # }
//! ```
//!
//! # Events
//!
//! Every event in this table but the last carries `controller_id`. The job
//! events also carry `job_id`, and `task_name` and `group` when the job has
//! them. A variant newer than this crate is recorded whole, in the one field
//! `event`.
//!
//! | Controller event | Level | Message | Other fields |
//! | --- | --- | --- | --- |
//! | `JobQueued` | `DEBUG` | `job queued` | `queue_depth` |
//! | `JobStarted` | `DEBUG` | `job started` | `queued_for_seconds` |
//! | `JobFinished` | `DEBUG` | `job finished` | `outcome`, `duration_seconds` |
//! | `JobRejected` | `WARN` | `job rejected` | `reason` |
//! | `CallCoalesced` | `DEBUG` | `call coalesced` | `caller_id` |
//! | `CreditsSpent` | `TRACE` | `credits spent` | `group`, `cost`, `remaining` |
//! | `EligibilityDelayed` | `DEBUG` | `eligibility delayed` | `group`, `eligible_in_seconds` |
//! | `QuotaAdjusted` | `INFO` | `quota adjusted` | `balance` |
//! | `ConfigurationUpdated` | `INFO` | `configuration updated` | `from_generation`, `to_generation` |
//! | `EffectiveConcurrencyChanged` | `INFO` | `effective concurrency changed` | `from`, `to`, `reason` |
//! | `GroupCreated` | `DEBUG` | `group created` | `group`, `policy` |
//! | `GroupEvicted` | `DEBUG` | `group evicted` | `group`, `idle_for_seconds` |
//! | `GroupCapacityReached` | `WARN` | `group capacity reached` | `group`, `active_groups` |
//! | `ControllerStateChanged` | `INFO` | `controller state changed` | `from`, `to` |
//! | `Sample` | `TRACE` | `sample` | `queued`, `in_flight` |
//! | any later variant | `DEBUG` | `controller event` | `event`, the whole event |
//!
//! Names and counts are recorded as strings and integers. A duration is a
//! number of seconds, as an `f64` in a field whose name ends in `_seconds`, so
//! that a log backend can compare and average it: `queued_for_seconds = 1.5`.
//! Enums and the group policy (`outcome`, `reason`, `from`, `to`, `policy`) are
//! recorded in their `Debug` form, for example `TimedOut { stage: QueueWait }`.
//! An absent `task_name`, `group` or `remaining` is an absent field.
//!
//! A failed job is reported at `DEBUG` like any other: its error went to its
//! caller, who knows whether it matters. The group events are those of a
//! `DynamicGroupController`; a group key is recorded as it is, so keep secrets
//! out of keys.
//!
//! # Spans
//!
//! Every event is a root event: it is recorded outside any span, whichever span
//! is entered where the listener runs. A controller delivers an event on the
//! thread that caused it, and that is often not the job's own task. When one
//! request's job ends and the next is admitted, the ending request's task
//! delivers the other job's `job started`. Recorded in the current span, that
//! event would show up in the wrong request's trace.
//!
//! To find a job's events, filter by `job_id`; `task_name` and `group` are there
//! too when the job has them. To put something in your own span, do it in your
//! own code: the work given to `run` is polled inside the caller's span.
//!
//! A root event belongs to no span. A log layer shows it like any other event; a
//! layer that keeps events only as part of a span, as a trace exporter may, does
//! not show it.

use ::tracing::{Level, event};
use limitful::ControllerEvent;

/// The target of every event this module emits.
const TARGET: &str = "limitful";

/// Emits one root event under the target. `parent: None` keeps it out of the
/// span that is entered where the listener runs, which may be another job's.
macro_rules! emit {
    ($level:expr, $($fields:tt)+) => {
        event!(target: TARGET, parent: None, $level, $($fields)+)
    };
}

/// A listener that emits one `tracing` event per controller event, under the
/// `limitful` target.
///
/// Pass it to a controller's `on_event` or `subscribe`. It keeps no state, so
/// one call per controller is as good as one shared closure. With no subscriber
/// installed, or with the level filtered out, an event costs one check.
pub fn controller_listener() -> impl Fn(&ControllerEvent) + Send + Sync + 'static {
    emit
}

#[expect(
    clippy::too_many_lines,
    reason = "one arm per event variant; splitting it would hide the mapping"
)]
fn emit(controller_event: &ControllerEvent) {
    match controller_event {
        ControllerEvent::JobQueued {
            controller_id,
            task_name,
            group,
            job_id,
            queue_depth,
            ..
        } => emit!(
            Level::DEBUG,
            controller_id = &**controller_id,
            %job_id,
            task_name = task_name.as_deref(),
            group = group.as_deref(),
            queue_depth,
            "job queued"
        ),
        ControllerEvent::JobStarted {
            controller_id,
            task_name,
            group,
            job_id,
            queued_for,
            ..
        } => emit!(
            Level::DEBUG,
            controller_id = &**controller_id,
            %job_id,
            task_name = task_name.as_deref(),
            group = group.as_deref(),
            queued_for_seconds = queued_for.as_secs_f64(),
            "job started"
        ),
        ControllerEvent::JobFinished {
            controller_id,
            task_name,
            group,
            job_id,
            outcome,
            duration,
            ..
        } => emit!(
            Level::DEBUG,
            controller_id = &**controller_id,
            %job_id,
            task_name = task_name.as_deref(),
            group = group.as_deref(),
            ?outcome,
            duration_seconds = duration.as_secs_f64(),
            "job finished"
        ),
        ControllerEvent::JobRejected {
            controller_id,
            task_name,
            group,
            job_id,
            reason,
            ..
        } => emit!(
            Level::WARN,
            controller_id = &**controller_id,
            %job_id,
            task_name = task_name.as_deref(),
            group = group.as_deref(),
            ?reason,
            "job rejected"
        ),
        ControllerEvent::CallCoalesced {
            controller_id,
            task_name,
            group,
            job_id,
            caller_id,
            ..
        } => emit!(
            Level::DEBUG,
            controller_id = &**controller_id,
            %job_id,
            %caller_id,
            task_name = task_name.as_deref(),
            group = group.as_deref(),
            "call coalesced"
        ),
        ControllerEvent::CreditsSpent {
            controller_id,
            group,
            cost,
            remaining,
            ..
        } => emit!(
            Level::TRACE,
            controller_id = &**controller_id,
            group = group.as_deref(),
            cost,
            remaining,
            "credits spent"
        ),
        ControllerEvent::EligibilityDelayed {
            controller_id,
            occurred_at,
            until,
            group,
            ..
        } => emit!(
            Level::DEBUG,
            controller_id = &**controller_id,
            group = group.as_deref(),
            // An `Instant` means nothing outside the process; the wait does.
            eligible_in_seconds = until.saturating_duration_since(*occurred_at).as_secs_f64(),
            "eligibility delayed"
        ),
        ControllerEvent::QuotaAdjusted {
            controller_id,
            balance,
            ..
        } => emit!(
            Level::INFO,
            controller_id = &**controller_id,
            balance,
            "quota adjusted"
        ),
        ControllerEvent::ConfigurationUpdated {
            controller_id,
            from_generation,
            to_generation,
            ..
        } => emit!(
            Level::INFO,
            controller_id = &**controller_id,
            from_generation,
            to_generation,
            "configuration updated"
        ),
        ControllerEvent::EffectiveConcurrencyChanged {
            controller_id,
            from,
            to,
            reason,
            ..
        } => emit!(
            Level::INFO,
            controller_id = &**controller_id,
            from,
            to,
            ?reason,
            "effective concurrency changed"
        ),
        ControllerEvent::GroupCreated {
            controller_id,
            group,
            policy,
            ..
        } => emit!(
            Level::DEBUG,
            controller_id = &**controller_id,
            group = group.as_str(),
            ?policy,
            "group created"
        ),
        ControllerEvent::GroupEvicted {
            controller_id,
            group,
            idle_for,
            ..
        } => emit!(
            Level::DEBUG,
            controller_id = &**controller_id,
            group = group.as_str(),
            idle_for_seconds = idle_for.as_secs_f64(),
            "group evicted"
        ),
        ControllerEvent::GroupCapacityReached {
            controller_id,
            group,
            active_groups,
            ..
        } => emit!(
            Level::WARN,
            controller_id = &**controller_id,
            group = group.as_str(),
            active_groups,
            "group capacity reached"
        ),
        ControllerEvent::ControllerStateChanged {
            controller_id,
            from,
            to,
            ..
        } => emit!(
            Level::INFO,
            controller_id = &**controller_id,
            ?from,
            ?to,
            "controller state changed"
        ),
        ControllerEvent::Sample {
            controller_id,
            queued,
            in_flight,
            ..
        } => emit!(
            Level::TRACE,
            controller_id = &**controller_id,
            queued,
            in_flight,
            "sample"
        ),
        // `ControllerEvent` grows: a variant newer than this crate is still traced.
        other => emit!(Level::DEBUG, event = ?other, "controller event"),
    }
}
