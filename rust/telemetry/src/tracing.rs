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
//! Every event carries `controller_id`. The job events also carry `job_id`, and
//! `task_name` and `group` when the job has them.
//!
//! | Controller event | Level | Message | Other fields |
//! | --- | --- | --- | --- |
//! | `JobQueued` | `DEBUG` | `job queued` | `queue_depth` |
//! | `JobStarted` | `DEBUG` | `job started` | `queued_for` |
//! | `JobFinished` | `DEBUG` | `job finished` | `outcome`, `duration` |
//! | `JobRejected` | `WARN` | `job rejected` | `reason` |
//! | `CallCoalesced` | `DEBUG` | `call coalesced` | `caller_id` |
//! | `CreditsSpent` | `TRACE` | `credits spent` | `cost`, `remaining` |
//! | `EligibilityDelayed` | `DEBUG` | `eligibility delayed` | `eligible_in` |
//! | `QuotaAdjusted` | `INFO` | `quota adjusted` | `balance` |
//! | `ConfigurationUpdated` | `INFO` | `configuration updated` | `from_generation`, `to_generation` |
//! | `EffectiveConcurrencyChanged` | `INFO` | `effective concurrency changed` | `from`, `to`, `reason` |
//! | `ControllerStateChanged` | `INFO` | `controller state changed` | `from`, `to` |
//! | `Sample` | `TRACE` | `sample` | `queued`, `in_flight` |
//! | any later variant | `DEBUG` | `controller event` | `event`, the whole event |
//!
//! Names and numbers are recorded as strings and integers. Durations
//! (`queued_for`, `duration`, `eligible_in`) and enums (`outcome`, `reason`,
//! `from`, `to`) are recorded in their `Debug` form, for example `1.5s` and
//! `TimedOut { stage: QueueWait }`. An absent `task_name`, `group` or
//! `remaining` is an absent field.
//!
//! A failed job is reported at `DEBUG` like any other: its error went to its
//! caller, who knows whether it matters.

use ::tracing::{Level, event};
use limitful::ControllerEvent;

/// The target of every event this module emits.
const TARGET: &str = "limitful";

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
        } => event!(
            target: TARGET,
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
        } => event!(
            target: TARGET,
            Level::DEBUG,
            controller_id = &**controller_id,
            %job_id,
            task_name = task_name.as_deref(),
            group = group.as_deref(),
            ?queued_for,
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
        } => event!(
            target: TARGET,
            Level::DEBUG,
            controller_id = &**controller_id,
            %job_id,
            task_name = task_name.as_deref(),
            group = group.as_deref(),
            ?outcome,
            ?duration,
            "job finished"
        ),
        ControllerEvent::JobRejected {
            controller_id,
            task_name,
            group,
            job_id,
            reason,
            ..
        } => event!(
            target: TARGET,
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
        } => event!(
            target: TARGET,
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
            cost,
            remaining,
            ..
        } => event!(
            target: TARGET,
            Level::TRACE,
            controller_id = &**controller_id,
            cost,
            remaining,
            "credits spent"
        ),
        ControllerEvent::EligibilityDelayed {
            controller_id,
            occurred_at,
            until,
            ..
        } => event!(
            target: TARGET,
            Level::DEBUG,
            controller_id = &**controller_id,
            // An `Instant` means nothing outside the process; the wait does.
            eligible_in = ?until.saturating_duration_since(*occurred_at),
            "eligibility delayed"
        ),
        ControllerEvent::QuotaAdjusted {
            controller_id,
            balance,
            ..
        } => event!(
            target: TARGET,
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
        } => event!(
            target: TARGET,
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
        } => event!(
            target: TARGET,
            Level::INFO,
            controller_id = &**controller_id,
            from,
            to,
            ?reason,
            "effective concurrency changed"
        ),
        ControllerEvent::ControllerStateChanged {
            controller_id,
            from,
            to,
            ..
        } => event!(
            target: TARGET,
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
        } => event!(
            target: TARGET,
            Level::TRACE,
            controller_id = &**controller_id,
            queued,
            in_flight,
            "sample"
        ),
        // `ControllerEvent` grows: a variant newer than this crate is still traced.
        other => event!(target: TARGET, Level::DEBUG, event = ?other, "controller event"),
    }
}
