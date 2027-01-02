//! What decides whether the next job may start.

use tokio::time::Instant;

use super::{credits::Credits, window::Rule};
use crate::{Error, JobOptions, error::Refusal};

/// Whether a job could start at the moment asked about.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Readiness {
    /// Now.
    Ready,
    /// Not before this moment, which lies in the future.
    At(Instant),
    /// Only after something else happens: a job ends, or a balance is raised.
    Blocked,
}

/// The rule a controller enforces.
#[derive(Debug)]
pub(crate) enum Gate {
    /// At most `effective` jobs in flight, and `effective` never above `limit`.
    Slots { limit: usize, effective: usize },
    /// Starts spend credits that time brings back.
    Credits(Box<Credits>),
}

/// What a gate shows at one moment.
#[derive(Debug, Clone, Copy)]
pub(crate) enum GateReading {
    Slots {
        limit: usize,
        effective: usize,
    },
    Credits {
        /// The rule in force.
        rule: Rule,
        available: u32,
        quota_balance: Option<u32>,
        generation: u64,
    },
}

impl Gate {
    pub(super) fn read(&mut self, now: Instant) -> GateReading {
        match self {
            Self::Slots { limit, effective } => GateReading::Slots {
                limit: *limit,
                effective: *effective,
            },
            Self::Credits(credits) => GateReading::Credits {
                // First, because it applies a staged rule that is due.
                available: credits.available(now),
                rule: credits.rate.rule,
                quota_balance: credits.quota.as_ref().map(|quota| quota.credits),
                generation: credits.generation,
            },
        }
    }

    /// `now` must not go back between calls.
    pub(super) fn readiness(&mut self, cost: u32, in_flight: usize, now: Instant) -> Readiness {
        match self {
            Self::Slots { effective, .. } if in_flight < *effective => Readiness::Ready,
            Self::Slots { .. } => Readiness::Blocked,
            Self::Credits(credits) => credits.readiness(cost, now),
        }
    }

    /// The job's cost, or why it can never run here.
    pub(super) fn cost(&self, options: &JobOptions) -> Result<u32, Refusal> {
        let invalid = |reason| Err(Error::InvalidJobOptions { reason });
        match (self, options.cost) {
            (Self::Slots { .. }, None) => Ok(1),
            (Self::Slots { .. }, Some(_)) => {
                invalid("`cost` is not supported by a rate limit; remove it".into())
            }
            (Self::Credits(_), Some(0)) => invalid("`cost` must be at least 1".into()),
            (Self::Credits(credits), cost) => {
                let (cost, most) = (cost.unwrap_or(1), credits.max_cost());
                if cost > most {
                    return invalid(format!(
                        "`cost` is {cost}, but at most {most} credits are ever available at once"
                    ));
                }
                Ok(cost)
            }
        }
    }

    /// Whether only the passing of time admits jobs.
    pub(super) fn is_timed(&self) -> bool {
        matches!(self, Self::Credits(_))
    }
}
