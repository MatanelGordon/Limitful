//! Retry policy: pure decisions (D-010, D-012, D-013, D-015, D-140).

use serde::Deserialize;

use crate::error::{EngineError, EngineResult};
use crate::outcome::Outcome;
use crate::rng::Rng;

/// Largest delay the engine will ever schedule (about 285 years). It only
/// guards against floating-point overflow from absurd exponents.
const MAX_DELAY_MS: f64 = 9.0e15;

/// Largest exponent used for `2^n` so the power stays finite.
const MAX_EXPONENT: u32 = 1000;

/// How the wait between attempts grows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Backoff {
    /// `delay_ms` every time.
    #[default]
    Fixed,
    /// `delay_ms * 2^(n-1)` plus jitter, capped by `max_delay_ms`.
    Exponential,
}

/// One `[[retry]]` entry as the engine sees it.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RetryPolicy {
    /// Total runs, first run included. At least 1.
    pub attempts: u32,
    /// Wait before the next attempt (0 when unset).
    #[serde(default)]
    pub delay_ms: Option<f64>,
    /// `fixed` (default) or `exponential`.
    #[serde(default)]
    pub backoff: Backoff,
    /// Upper bound for the exponential delay.
    #[serde(default)]
    pub max_delay_ms: Option<f64>,
    /// Exit codes worth retrying; `None` means any failure.
    #[serde(default)]
    pub retry_on: Option<Vec<i32>>,
}

impl RetryPolicy {
    /// A policy that never retries.
    #[must_use]
    pub fn once() -> Self {
        Self {
            attempts: 1,
            delay_ms: None,
            backoff: Backoff::Fixed,
            max_delay_ms: None,
            retry_on: None,
        }
    }

    /// Checks the policy is usable.
    ///
    /// # Errors
    /// When `attempts` is zero or a delay is negative or not finite.
    pub fn validate(&self, label: &str) -> EngineResult<()> {
        if self.attempts == 0 {
            return Err(EngineError::new(format!(
                "{label}: attempts must be at least 1 (it includes the first run)"
            )));
        }
        for (name, value) in [
            ("delay_ms", self.delay_ms),
            ("max_delay_ms", self.max_delay_ms),
        ] {
            if let Some(v) = value {
                if !(v.is_finite() && v >= 0.0) {
                    return Err(EngineError::new(format!(
                        "{label}: {name} must be a non-negative number of milliseconds"
                    )));
                }
            }
        }
        Ok(())
    }

    /// Whether a failed attempt number `attempt` (1-based) is followed by another.
    ///
    /// Cancellation never retries and never consults `retry_on` (D-012); a spawn
    /// error never retries; a timeout retries unless `retry_on` is set, because a
    /// timeout has no exit code to match.
    #[must_use]
    pub fn should_retry(&self, attempt: u32, outcome: Outcome) -> bool {
        if attempt >= self.attempts {
            return false;
        }
        match outcome {
            Outcome::Exit { code: 0 } | Outcome::SpawnError | Outcome::Cancelled => false,
            Outcome::Exit { code } => self
                .retry_on
                .as_ref()
                .is_none_or(|codes| codes.contains(&code)),
            Outcome::Timeout => self.retry_on.is_none(),
        }
    }

    /// Delay before the `retry_number`th retry (1 = the first retry), in ms.
    /// Exponential backoff draws its jitter from `rng`.
    pub fn delay_for(&self, retry_number: u32, rng: &mut Rng) -> f64 {
        let base = self.delay_ms.unwrap_or(0.0);
        match self.backoff {
            Backoff::Fixed => base,
            Backoff::Exponential => {
                let exponent = retry_number.saturating_sub(1).min(MAX_EXPONENT);
                let grown = base * 2f64.powi(i32::try_from(exponent).unwrap_or(0));
                let jittered = grown + rng.next_f64() * 0.25 * grown;
                let capped = self.max_delay_ms.map_or(jittered, |max| jittered.min(max));
                capped.min(MAX_DELAY_MS)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy(attempts: u32) -> RetryPolicy {
        RetryPolicy {
            attempts,
            ..RetryPolicy::once()
        }
    }

    #[test]
    fn retries_failures_until_attempts_are_used() {
        let p = policy(3);
        let fail = Outcome::Exit { code: 1 };
        assert!(p.should_retry(1, fail));
        assert!(p.should_retry(2, fail));
        assert!(!p.should_retry(3, fail));
    }

    #[test]
    fn success_cancel_and_spawn_error_never_retry() {
        let p = policy(5);
        assert!(!p.should_retry(1, Outcome::Exit { code: 0 }));
        assert!(!p.should_retry(1, Outcome::Cancelled));
        assert!(!p.should_retry(1, Outcome::SpawnError));
    }

    #[test]
    fn retry_on_limits_exit_codes_and_excludes_timeouts() {
        let mut p = policy(5);
        p.retry_on = Some(vec![75]);
        assert!(p.should_retry(1, Outcome::Exit { code: 75 }));
        assert!(!p.should_retry(1, Outcome::Exit { code: 1 }));
        assert!(!p.should_retry(1, Outcome::Timeout));
        assert!(!p.should_retry(1, Outcome::Cancelled));
        p.retry_on = None;
        assert!(p.should_retry(1, Outcome::Timeout));
    }

    #[test]
    fn fixed_delay_is_constant_and_defaults_to_zero() {
        let mut rng = Rng::new(1);
        let mut p = policy(5);
        assert!(p.delay_for(1, &mut rng).abs() < f64::EPSILON);
        p.delay_ms = Some(500.0);
        assert!((p.delay_for(1, &mut rng) - 500.0).abs() < f64::EPSILON);
        assert!((p.delay_for(4, &mut rng) - 500.0).abs() < f64::EPSILON);
    }

    #[test]
    fn exponential_doubles_with_bounded_jitter() {
        let mut p = policy(5);
        p.backoff = Backoff::Exponential;
        p.delay_ms = Some(1000.0);
        let mut rng = Rng::new(9);
        for (n, base) in [(1, 1000.0), (2, 2000.0), (3, 4000.0), (4, 8000.0)] {
            let d = p.delay_for(n, &mut rng);
            assert!(d >= base && d <= base * 1.25, "retry {n}: {d}");
        }
    }

    #[test]
    fn max_delay_caps_after_jitter() {
        let mut p = policy(9);
        p.backoff = Backoff::Exponential;
        p.delay_ms = Some(1000.0);
        p.max_delay_ms = Some(3000.0);
        let mut rng = Rng::new(3);
        assert!(p.delay_for(5, &mut rng) <= 3000.0);
    }

    #[test]
    fn absurd_exponents_stay_finite() {
        let mut p = policy(u32::MAX);
        p.backoff = Backoff::Exponential;
        p.delay_ms = Some(1000.0);
        let d = p.delay_for(u32::MAX, &mut Rng::new(1));
        assert!(d.is_finite());
    }

    #[test]
    fn validation_rejects_zero_attempts_and_negative_delay() {
        assert!(policy(0).validate("p").is_err());
        let mut p = policy(2);
        p.delay_ms = Some(-1.0);
        assert!(p.validate("p").is_err());
        p.delay_ms = Some(f64::NAN);
        assert!(p.validate("p").is_err());
        p.delay_ms = Some(10.0);
        assert!(p.validate("p").is_ok());
    }
}
