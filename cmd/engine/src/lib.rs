//! Pure scheduling engine for `@limitful/cmd`.
//!
//! No I/O, no timers, no threads, no system clock, no OS randomness: the host
//! passes events and a clock value in and acts on the decisions that come back.
//! All logic is plain Rust, testable with `cargo test`; [`wasm_api`] is the thin
//! wasm-bindgen glue around it.

pub mod accumulator;
pub mod action;
pub mod clock;
pub mod config;
pub mod error;
pub mod outcome;
pub mod rate;
pub mod retry;
pub mod rng;
pub mod scheduler;
pub mod wasm_api;

pub use accumulator::{Accumulator, AccumulatorStats};
pub use action::{Action, BatchAction};
pub use config::{AccumulatorConfig, GroupConfig, Limits, SchedulerConfig};
pub use error::{EngineError, EngineResult};
pub use outcome::{JobResult, Outcome};
pub use rate::{RateSpec, RateWindow};
pub use retry::{Backoff, RetryPolicy};
pub use rng::Rng;
pub use scheduler::{Scheduler, SchedulerStats};

use wasm_bindgen::prelude::wasm_bindgen;

/// Version of the engine crate, so the host can prove the wasm module loaded.
#[wasm_bindgen]
#[must_use]
pub fn engine_version() -> String {
    env!("CARGO_PKG_VERSION").to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reports_its_version() {
        assert_eq!(engine_version(), "0.0.0");
    }
}
