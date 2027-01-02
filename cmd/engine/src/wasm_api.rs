//! wasm-bindgen glue: JSON strings in, JSON strings out.
//!
//! Every method returns either a JSON array of actions or, on failure, the
//! object `{"kind":"error","message":...}`. Nothing reachable from here panics.
//! Constructors throw a JS error with the same message instead.

// wasm-bindgen only exports methods that take and return primitives and
// strings, so the methods below cannot take the richer types clippy prefers.
#![allow(clippy::needless_pass_by_value, clippy::must_use_candidate)]

use serde::Serialize;
use wasm_bindgen::prelude::{wasm_bindgen, JsError};

use crate::accumulator::Accumulator;
use crate::config::{AccumulatorConfig, Limits, SchedulerConfig};
use crate::error::{EngineError, EngineResult};
use crate::outcome::Outcome;
use crate::scheduler::Scheduler;

fn respond<T: Serialize>(result: EngineResult<T>) -> String {
    match result {
        Ok(value) => serde_json::to_string(&value).unwrap_or_else(|e| {
            EngineError::new(format!("could not encode the engine result: {e}")).to_json()
        }),
        Err(e) => e.to_json(),
    }
}

fn parse<'a, T: serde::Deserialize<'a>>(json: &'a str, what: &str) -> EngineResult<T> {
    serde_json::from_str(json).map_err(|e| EngineError::new(format!("invalid {what}: {e}")))
}

fn build_scheduler(config_json: &str) -> EngineResult<Scheduler> {
    SchedulerConfig::from_json(config_json).and_then(|c| Scheduler::new(&c))
}

fn build_accumulator(config_json: &str) -> EngineResult<Accumulator> {
    AccumulatorConfig::from_json(config_json).and_then(|c| Accumulator::new(&c))
}

/// The job scheduler, as seen from JavaScript.
#[wasm_bindgen]
pub struct WasmScheduler {
    inner: Scheduler,
}

#[wasm_bindgen]
impl WasmScheduler {
    /// Creates a scheduler from a JSON config.
    ///
    /// # Errors
    /// Throws a JS error with the validation message on an invalid config.
    #[wasm_bindgen(constructor)]
    pub fn new(config_json: &str) -> Result<WasmScheduler, JsError> {
        match build_scheduler(config_json) {
            Ok(inner) => Ok(WasmScheduler { inner }),
            Err(e) => Err(JsError::new(e.message())),
        }
    }

    /// Submits a job (`group` and `retry_policy` are indexes, -1 for none).
    pub fn submit(&mut self, now: f64, job: u32, group: i32, retry_policy: i32) -> String {
        respond(self.inner.submit(now, job, group, retry_policy))
    }

    /// Reports how an attempt ended (`outcome_json` is an `Outcome`).
    pub fn job_finished(&mut self, now: f64, job: u32, outcome_json: &str) -> String {
        respond(
            parse::<Outcome>(outcome_json, "outcome")
                .and_then(|outcome| self.inner.job_finished(now, job, outcome)),
        )
    }

    /// The provider granted a permit.
    pub fn permit_granted(&mut self, now: f64, job: u32) -> String {
        respond(self.inner.permit_granted(now, job))
    }

    /// The provider refused a permit.
    pub fn permit_denied(&mut self, now: f64, job: u32, retry_after_ms: f64) -> String {
        respond(self.inner.permit_denied(now, job, retry_after_ms))
    }

    /// Changes the effective limits (`limits_json` is a `Limits`).
    pub fn set_limits(&mut self, now: f64, limits_json: &str) -> String {
        respond(parse::<Limits>(limits_json, "limits").and_then(|l| self.inner.set_limits(now, &l)))
    }

    /// Time passed.
    pub fn tick(&mut self, now: f64) -> String {
        respond(self.inner.tick(now))
    }

    /// No more jobs will be submitted.
    pub fn close_input(&mut self, now: f64) -> String {
        respond(self.inner.close_input(now))
    }

    /// Ctrl+C.
    pub fn cancel_all(&mut self, now: f64) -> String {
        respond(self.inner.cancel_all(now))
    }

    /// Counters as JSON.
    pub fn stats(&self) -> String {
        respond(Ok::<_, EngineError>(self.inner.stats()))
    }
}

/// The batch accumulator, as seen from JavaScript.
#[wasm_bindgen]
pub struct WasmAccumulator {
    inner: Accumulator,
}

#[wasm_bindgen]
impl WasmAccumulator {
    /// Creates an accumulator from a JSON config.
    ///
    /// # Errors
    /// Throws a JS error with the validation message on an invalid config.
    #[wasm_bindgen(constructor)]
    pub fn new(config_json: &str) -> Result<WasmAccumulator, JsError> {
        match build_accumulator(config_json) {
            Ok(inner) => Ok(WasmAccumulator { inner }),
            Err(e) => Err(JsError::new(e.message())),
        }
    }

    /// A new input item.
    pub fn add(&mut self, now: f64, item: &str) -> String {
        respond(self.inner.add(now, item))
    }

    /// Time passed.
    pub fn tick(&mut self, now: f64) -> String {
        respond(self.inner.tick(now))
    }

    /// No more input.
    pub fn close_input(&mut self, now: f64) -> String {
        respond(self.inner.close_input(now))
    }

    /// Reports how a batch attempt ended (`outcome_json` is an `Outcome`).
    pub fn batch_finished(&mut self, now: f64, batch: u32, outcome_json: &str) -> String {
        respond(
            parse::<Outcome>(outcome_json, "outcome")
                .and_then(|outcome| self.inner.batch_finished(now, batch, outcome)),
        )
    }

    /// The provider granted a permit.
    pub fn permit_granted(&mut self, now: f64, batch: u32) -> String {
        respond(self.inner.permit_granted(now, batch))
    }

    /// The provider refused a permit.
    pub fn permit_denied(&mut self, now: f64, batch: u32, retry_after_ms: f64) -> String {
        respond(self.inner.permit_denied(now, batch, retry_after_ms))
    }

    /// Ctrl+C.
    pub fn cancel(&mut self, now: f64) -> String {
        respond(self.inner.cancel(now))
    }

    /// Counters as JSON.
    pub fn stats(&self) -> String {
        respond(Ok::<_, EngineError>(self.inner.stats()))
    }
}

#[cfg(test)]
mod tests;
