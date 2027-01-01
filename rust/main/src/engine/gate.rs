//! What decides whether the next job may start.

use tokio::time::Instant;

/// Whether a job could start at the moment asked about.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Readiness {
    /// Now.
    Ready,
    /// Not before this moment, which lies in the future.
    #[expect(dead_code, reason = "used by throughput limits")]
    At(Instant),
    /// Only after something else happens: a job ends, or a balance is raised.
    Blocked,
}

/// The rule a controller enforces.
#[derive(Debug)]
pub(crate) enum Gate {
    /// At most `effective` jobs in flight, and `effective` never above `limit`.
    Slots { limit: usize, effective: usize },
}

impl Gate {
    pub(super) fn readiness(&self, _cost: u32, in_flight: usize, _now: Instant) -> Readiness {
        match self {
            Self::Slots { effective, .. } if in_flight < *effective => Readiness::Ready,
            Self::Slots { .. } => Readiness::Blocked,
        }
    }
}
