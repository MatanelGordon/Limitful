//! Decisions the engine hands back to the host. Serialised as JSON, tagged by `kind`.

use serde::Serialize;

use crate::outcome::{JobResult, Outcome};

/// Decisions of the [`Scheduler`](crate::Scheduler).
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Action {
    /// Start this attempt now.
    Start { job: u32, attempt: u32, group: i32 },
    /// Ask the synchronization provider for permission to start (permits mode).
    /// The job counts as running locally from now.
    RequestPermit { job: u32, attempt: u32, group: i32 },
    /// Call `tick` at or after this time (the host keeps one timer).
    WaitUntil { at_ms: f64 },
    /// A failed attempt will be retried after `delay_ms`.
    RetryScheduled {
        job: u32,
        failed_attempt: u32,
        next_attempt: u32,
        delay_ms: f64,
    },
    /// The job is finished. Exactly one per submitted job.
    JobDone {
        job: u32,
        result: JobResult,
        attempts: u32,
        last_outcome: Option<Outcome>,
    },
    /// The first failure without `keep_going`: nothing new will start.
    StoppedLaunching,
    /// Input is closed and nothing is queued, running or waiting.
    Idle,
}

/// Decisions of the [`Accumulator`](crate::Accumulator).
#[derive(Debug, Clone, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum BatchAction {
    /// Run this batch (these items, in first-seen order) now.
    RunBatch {
        batch: u32,
        attempt: u32,
        items: Vec<String>,
    },
    /// Ask for permission to run the batch; `permit_granted` then yields `run_batch`.
    RequestPermit { batch: u32, attempt: u32 },
    /// Call `tick` at or after this time.
    WaitUntil { at_ms: f64 },
    /// A failed batch attempt will be retried after `delay_ms`.
    RetryScheduled {
        batch: u32,
        failed_attempt: u32,
        next_attempt: u32,
        delay_ms: f64,
    },
    /// The batch is finished.
    BatchDone {
        batch: u32,
        result: JobResult,
        attempts: u32,
        last_outcome: Option<Outcome>,
    },
    /// Input is closed and nothing is pending, running or waiting.
    Idle,
}
