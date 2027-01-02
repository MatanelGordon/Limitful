//! How one attempt ended, and how a whole job or batch ended.

use serde::{Deserialize, Serialize};

/// What the host reports when an attempt finishes (D-140: the caller classifies
/// outcomes; the engine only maps them to "retry or not").
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Outcome {
    /// The process ended with this exit code.
    Exit { code: i32 },
    /// The per-attempt timeout killed it.
    Timeout,
    /// The process could not be started.
    SpawnError,
    /// The host cancelled it (Ctrl+C). Terminal: never retried (D-012).
    Cancelled,
}

impl Outcome {
    /// `true` for exit code zero.
    #[must_use]
    pub fn is_success(self) -> bool {
        matches!(self, Outcome::Exit { code: 0 })
    }
}

/// Final result of a job or batch. Each submitted job gets exactly one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum JobResult {
    /// The last attempt exited with code zero.
    Success,
    /// All attempts were used (or the failure is not retryable).
    Failed,
    /// The host reported the job as cancelled.
    Cancelled,
    /// Discarded before (re)starting: stopped launching or cancelled.
    NotStarted,
}
