//! Configuration the host passes when it creates an engine (JSON).

use serde::Deserialize;

use crate::clock::MAX_TIME_MS;

use crate::error::{EngineError, EngineResult};
use crate::rate::RateSpec;
use crate::retry::RetryPolicy;

/// One group of the rate controller. The index in the list is the group id.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GroupConfig {
    /// Display name (the engine only uses the index).
    pub name: String,
    /// This group's maximum.
    pub concurrency: u32,
}

/// Configuration of the job [`Scheduler`](crate::Scheduler).
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SchedulerConfig {
    /// Overall ceiling on running jobs.
    pub concurrency: u32,
    /// Optional cap on starts per window.
    #[serde(default)]
    pub rate: Option<RateSpec>,
    /// Groups; the index is the group id. Empty means just the ceiling.
    #[serde(default)]
    pub groups: Vec<GroupConfig>,
    /// Keep launching after the first failure.
    #[serde(default)]
    pub keep_going: bool,
    /// Retry policies; the index is the policy id.
    #[serde(default)]
    pub retry_policies: Vec<RetryPolicy>,
    /// Seed for the jitter random source.
    #[serde(default)]
    pub seed: u64,
    /// Ask the host for a permit before every start.
    #[serde(default)]
    pub permits: bool,
}

impl SchedulerConfig {
    /// Parses and validates a JSON config.
    ///
    /// # Errors
    /// On malformed JSON, unknown keys, or invalid values.
    pub fn from_json(json: &str) -> EngineResult<Self> {
        let config: Self = serde_json::from_str(json)
            .map_err(|e| EngineError::new(format!("invalid scheduler config: {e}")))?;
        config.validate()?;
        Ok(config)
    }

    /// Checks every value is usable.
    ///
    /// # Errors
    /// With an actionable message naming the offending key.
    pub fn validate(&self) -> EngineResult<()> {
        if self.concurrency == 0 {
            return Err(EngineError::new("concurrency must be at least 1"));
        }
        if let Some(rate) = &self.rate {
            rate.validate()?;
        }
        for group in &self.groups {
            if group.concurrency == 0 {
                return Err(EngineError::new(format!(
                    "group \"{}\": concurrency must be at least 1",
                    group.name
                )));
            }
        }
        for (i, policy) in self.retry_policies.iter().enumerate() {
            policy.validate(&format!("retry policy {i}"))?;
        }
        Ok(())
    }
}

/// Configuration of the batch [`Accumulator`](crate::Accumulator).
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccumulatorConfig {
    /// Quiet time after the last input before a batch runs; `null` = off.
    /// The key is required so that leaving it out cannot silently turn it off.
    #[serde(deserialize_with = "Option::deserialize")]
    pub window_ms: Option<f64>,
    /// Run as soon as this many distinct items are waiting.
    pub max: u32,
    /// Retry policy for a failed batch.
    #[serde(default)]
    pub retry_policy: Option<RetryPolicy>,
    /// Seed for the jitter random source.
    #[serde(default)]
    pub seed: u64,
    /// Ask the host for a permit before every run.
    #[serde(default)]
    pub permits: bool,
}

impl AccumulatorConfig {
    /// Parses and validates a JSON config.
    ///
    /// # Errors
    /// On malformed JSON, unknown keys, or invalid values.
    pub fn from_json(json: &str) -> EngineResult<Self> {
        let config: Self = serde_json::from_str(json)
            .map_err(|e| EngineError::new(format!("invalid accumulator config: {e}")))?;
        config.validate()?;
        Ok(config)
    }

    /// Checks every value is usable.
    ///
    /// # Errors
    /// With an actionable message naming the offending key.
    pub fn validate(&self) -> EngineResult<()> {
        if self.max == 0 {
            return Err(EngineError::new("max must be at least 1"));
        }
        if let Some(window) = self.window_ms {
            if !(window.is_finite() && (0.0..=MAX_TIME_MS).contains(&window)) {
                return Err(EngineError::new(
                    "window_ms must be between 0 and 9e15 milliseconds, or null for off",
                ));
            }
        }
        if let Some(policy) = &self.retry_policy {
            policy.validate("retry policy")?;
        }
        Ok(())
    }
}

/// Effective limits the host may change while running (loose synchronization).
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    /// New overall ceiling, clamped to `1..=configured`.
    #[serde(default)]
    pub concurrency: Option<u32>,
    /// New group limits by index, each clamped to `1..=configured`.
    #[serde(default)]
    pub groups: Option<Vec<u32>>,
    /// New rate (count clamped to `1..=configured count`).
    #[serde(default)]
    pub rate: Option<RateSpec>,
}
