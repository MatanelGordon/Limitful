//! Markers for builders whose required options are checked by the compiler.

/// Marks a required option that has not been set yet.
#[derive(Debug, Clone, Copy)]
pub enum Unset {}

/// Marks a required option that has been set.
#[derive(Debug, Clone, Copy)]
pub enum Set {}
