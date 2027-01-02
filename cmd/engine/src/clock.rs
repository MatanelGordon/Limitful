//! Bounds for every time value the host passes in.
//!
//! Times stay within `±MAX_TIME_MS` (2^53 is about 9.007e15), so adding any
//! accepted delay to any accepted clock is finite and exact enough to order.
//! Nothing the engine emits can therefore be NaN or infinite, which JSON would
//! render as `null`.

use crate::error::{EngineError, EngineResult};

/// Largest clock value or delay, in milliseconds (about 285,000 years).
pub const MAX_TIME_MS: f64 = 9.0e15;

/// Checks a clock value from the host.
///
/// # Errors
/// When `now` is not finite or beyond `±MAX_TIME_MS`.
pub fn check_now(now: f64) -> EngineResult<f64> {
    if now.is_finite() && now.abs() <= MAX_TIME_MS {
        Ok(now)
    } else {
        Err(EngineError::new(
            "now must be a finite number of milliseconds (at most 9e15 in size)",
        ))
    }
}

/// Checks a delay from the host.
///
/// # Errors
/// When `ms` is negative, not finite, or above `MAX_TIME_MS`.
pub fn check_delay(ms: f64, name: &str) -> EngineResult<f64> {
    if ms.is_finite() && (0.0..=MAX_TIME_MS).contains(&ms) {
        Ok(ms)
    } else {
        Err(EngineError::new(format!(
            "{name} must be between 0 and 9e15 milliseconds"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_ordinary_values_and_rejects_the_rest() {
        assert!(
            check_now(0.0).is_ok() && check_now(-5.0).is_ok() && check_now(MAX_TIME_MS).is_ok()
        );
        for bad in [f64::NAN, f64::INFINITY, f64::MAX, 1e16, -1e16] {
            assert!(check_now(bad).is_err(), "{bad}");
        }
        assert!(check_delay(0.0, "d").is_ok() && check_delay(MAX_TIME_MS, "d").is_ok());
        for bad in [-1.0, f64::NAN, f64::INFINITY, 1e16] {
            assert!(
                check_delay(bad, "d")
                    .unwrap_err()
                    .message()
                    .starts_with("d "),
                "{bad}"
            );
        }
    }

    #[test]
    fn the_sum_of_two_accepted_values_is_finite() {
        assert!((MAX_TIME_MS + MAX_TIME_MS).is_finite());
    }
}
