//! [Limitful](limitful) events as telemetry: [`tracing`](mod@tracing) events,
//! and counters, histograms and gauges through the [`metrics`](mod@metrics)
//! facade.
//!
//! Limitful itself never logs and depends on no telemetry library. This crate
//! holds ready-made listeners for the two facades most services already use.
//! Each is a Cargo feature, and neither is on by default, so you compile only
//! the one you use:
//!
//! | Feature | Module | Gives you |
//! | --- | --- | --- |
//! | `tracing` | [`tracing`](mod@tracing) | One `tracing` event per controller event, under the `limitful` target |
//! | `metrics` | [`metrics`](mod@metrics) | `limitful_*` counters and histograms from events, gauges from a snapshot |
//!
//! ```toml
//! [dependencies]
//! limitful-telemetry = { version = "0.1", features = ["tracing", "metrics"] }
//! ```
//!
//! A listener is an ordinary closure: pass it to a controller's `on_event`
//! builder option, or to `subscribe` on a controller that is already running.
//! You install the `tracing` subscriber and the `metrics` recorder; this crate
//! only reports to them. Removing a listener changes telemetry and nothing else.
//!
//! Both modules cover the events of controllers. Events of other utilities have
//! no ready-made listener yet: write the closure yourself.

#![forbid(unsafe_code)]

#[cfg(feature = "metrics")]
pub mod metrics;
#[cfg(feature = "tracing")]
pub mod tracing;

// The examples of the README are compiled and run as tests.
#[cfg(all(doctest, feature = "tracing", feature = "metrics"))]
#[doc = include_str!("../README.md")]
struct ReadmeExamples;
