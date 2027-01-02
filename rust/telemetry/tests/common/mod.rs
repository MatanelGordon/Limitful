//! What the tests of both features read telemetry back with.
#![allow(dead_code, unreachable_pub, clippy::unwrap_used, clippy::expect_used)]

#[cfg(feature = "tracing")]
pub mod capture;
#[cfg(feature = "metrics")]
pub mod recorder;
