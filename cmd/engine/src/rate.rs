//! Sliding-window start limiter: at most `count` starts in any `per_ms` window.

use std::collections::VecDeque;

use serde::Deserialize;

use crate::clock::MAX_TIME_MS;
use crate::error::{EngineError, EngineResult};

/// `count` starts per `per_ms` milliseconds.
#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RateSpec {
    /// Starts allowed per window.
    pub count: u32,
    /// Window length in milliseconds.
    pub per_ms: f64,
}

impl RateSpec {
    /// Checks the spec is usable.
    ///
    /// # Errors
    /// When `count` is zero or `per_ms` is not a positive finite number.
    pub fn validate(&self) -> EngineResult<()> {
        if self.count == 0 {
            return Err(EngineError::new("rate.count must be at least 1"));
        }
        self.check_window()
    }

    fn check_window(&self) -> EngineResult<()> {
        if !(self.per_ms.is_finite() && self.per_ms > 0.0 && self.per_ms <= MAX_TIME_MS) {
            return Err(EngineError::new(
                "rate.per_ms must be a positive number of milliseconds (at most 9e15)",
            ));
        }
        Ok(())
    }

    /// The same limit clamped to `1..=max.count`, like every other live limit:
    /// a count of zero becomes one instead of being rejected.
    ///
    /// # Errors
    /// When the window is not a positive number of milliseconds.
    pub fn clamped_to(&self, max: &RateSpec) -> EngineResult<RateSpec> {
        self.check_window()?;
        Ok(RateSpec {
            count: self.count.clamp(1, max.count.max(1)),
            per_ms: self.per_ms,
        })
    }

    fn limit(&self) -> usize {
        usize::try_from(self.count).unwrap_or(usize::MAX)
    }
}

/// Start times inside the current window.
#[derive(Debug, Clone)]
pub struct RateWindow {
    spec: RateSpec,
    starts: VecDeque<(f64, u32)>,
}

impl RateWindow {
    /// An empty window.
    #[must_use]
    pub fn new(spec: RateSpec) -> Self {
        Self {
            spec,
            starts: VecDeque::new(),
        }
    }

    /// Replaces the limit; recorded starts are kept.
    pub fn set_spec(&mut self, spec: RateSpec) {
        self.spec = spec;
    }

    fn prune(&mut self, now: f64) {
        while let Some(&(t, _)) = self.starts.front() {
            if t + self.spec.per_ms <= now {
                self.starts.pop_front();
            } else {
                break;
            }
        }
    }

    /// `None` when a start is allowed now; otherwise the time it becomes allowed.
    pub fn blocked_until(&mut self, now: f64) -> Option<f64> {
        self.prune(now);
        let len = self.starts.len();
        let limit = self.spec.limit();
        if len < limit {
            return None;
        }
        self.starts
            .get(len - limit)
            .map(|&(t, _)| t + self.spec.per_ms)
    }

    /// Records a start (the caller checked [`blocked_until`](Self::blocked_until)).
    pub fn record(&mut self, now: f64, job: u32) {
        self.starts.push_back((now, job));
    }

    /// Takes back the most recent start of `job` (its permit was denied).
    pub fn refund(&mut self, job: u32) {
        if let Some(pos) = self.starts.iter().rposition(|&(_, j)| j == job) {
            self.starts.remove(pos);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn window(count: u32, per_ms: f64) -> RateWindow {
        RateWindow::new(RateSpec { count, per_ms })
    }

    #[test]
    fn allows_up_to_count_then_reports_when_the_oldest_expires() {
        let mut w = window(2, 1000.0);
        assert_eq!(w.blocked_until(0.0), None);
        w.record(0.0, 1);
        assert_eq!(w.blocked_until(100.0), None);
        w.record(100.0, 2);
        assert_eq!(w.blocked_until(200.0), Some(1000.0));
        assert_eq!(w.blocked_until(999.0), Some(1000.0));
        assert_eq!(w.blocked_until(1000.0), None);
    }

    #[test]
    fn refund_frees_the_slot() {
        let mut w = window(1, 1000.0);
        w.record(0.0, 7);
        assert_eq!(w.blocked_until(1.0), Some(1000.0));
        w.refund(7);
        assert_eq!(w.blocked_until(1.0), None);
    }

    #[test]
    fn validation_rejects_zero_and_nonsense() {
        assert!(RateSpec {
            count: 0,
            per_ms: 1.0
        }
        .validate()
        .is_err());
        assert!(RateSpec {
            count: 1,
            per_ms: 0.0
        }
        .validate()
        .is_err());
        assert!(RateSpec {
            count: 1,
            per_ms: f64::NAN
        }
        .validate()
        .is_err());
        assert!(RateSpec {
            count: 1,
            per_ms: 1.0
        }
        .validate()
        .is_ok());
    }
}
