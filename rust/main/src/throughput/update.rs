//! A new configuration for a running throughput controller.

use std::{fmt, time::Duration};

use super::{Pacing, Quota, ThroughputStrategy};
use crate::{ConfigError, engine::Rule};

/// A new configuration for a running [`ThroughputController`](super::ThroughputController).
///
/// The rate is always replaced. Every other setting keeps its current value
/// unless it is set here.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThroughputUpdate {
    pub(super) rule: Rule,
    pub(super) expected_generation: Option<u64>,
    pub(super) max_queued: Option<usize>,
    pub(super) pacing: Option<Pacing>,
    pub(super) minimum_start_spacing: Option<Setting<Duration>>,
    pub(super) quota: Option<QuotaChange>,
}

impl ThroughputUpdate {
    /// Replaces the limit, the period and the strategy.
    ///
    /// A token bucket that stays a token bucket keeps its credits, whatever
    /// [`Start`](super::Start) says here.
    #[must_use]
    pub fn new(limit: u32, per: Duration, strategy: ThroughputStrategy) -> Self {
        Self {
            rule: Rule {
                limit,
                per,
                strategy,
            },
            expected_generation: None,
            max_queued: None,
            pacing: None,
            minimum_start_spacing: None,
            quota: None,
        }
    }

    /// Fails with [`UpdateError::StaleGeneration`] unless the controller is still
    /// at this [generation](super::ThroughputSnapshot::generation).
    #[must_use]
    pub fn expected_generation(mut self, generation: u64) -> Self {
        self.expected_generation = Some(generation);
        self
    }

    /// Changes the queue bound at once. Jobs already queued stay.
    #[must_use]
    pub fn max_queued(mut self, max_queued: usize) -> Self {
        self.max_queued = Some(max_queued);
        self
    }

    /// Changes the pacing.
    #[must_use]
    pub fn pacing(mut self, pacing: Pacing) -> Self {
        self.pacing = Some(pacing);
        self
    }

    /// Changes the minimum start spacing. Zero is an error, as on the builder:
    /// [`without_minimum_start_spacing`](Self::without_minimum_start_spacing)
    /// removes it.
    #[must_use]
    pub fn minimum_start_spacing(mut self, spacing: Duration) -> Self {
        self.minimum_start_spacing = Some(Setting::To(spacing));
        self
    }

    /// Removes the minimum start spacing. The next start still keeps the old
    /// distance from the last one.
    #[must_use]
    pub fn without_minimum_start_spacing(mut self) -> Self {
        self.minimum_start_spacing = Some(Setting::Remove);
        self
    }

    /// Changes the quota's rules at its next interval and keeps its balance. A
    /// smaller capacity applies at once. Without a quota so far, this adds one at
    /// once, with its starting balance.
    #[must_use]
    pub fn quota(mut self, quota: Quota) -> Self {
        self.quota = Some(QuotaChange::To(quota));
        self
    }

    /// Removes the quota at its next interval, or at once if it is manual.
    #[must_use]
    pub fn without_quota(mut self) -> Self {
        self.quota = Some(QuotaChange::Remove);
        self
    }
}

/// What an update does to a setting that may be absent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Setting<T> {
    To(T),
    Remove,
}
pub(crate) type QuotaChange = Setting<Quota>;

/// Why [`update`](super::ThroughputController::update) changed nothing.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum UpdateError {
    /// Another update came first.
    StaleGeneration {
        /// The generation in force.
        current: u64,
    },
    /// The named setting has an invalid value.
    Invalid {
        /// The setting.
        option: &'static str,
        /// What is wrong and what is accepted.
        reason: String,
    },
    /// The controller is closed.
    Closed,
}

impl fmt::Display for UpdateError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::StaleGeneration { current } => {
                write!(f, "the configuration is already at generation {current}")
            }
            Self::Invalid { option, reason } => write!(f, "invalid `{option}`: {reason}"),
            Self::Closed => f.write_str("the controller is closed"),
        }
    }
}

impl std::error::Error for UpdateError {}

impl From<ConfigError> for UpdateError {
    fn from(error: ConfigError) -> Self {
        let ConfigError::Invalid { option, reason } = error;
        Self::Invalid { option, reason }
    }
}
