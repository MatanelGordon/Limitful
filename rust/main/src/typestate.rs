//! Markers for builders that check their required options at compile time.

/// Marks a required builder option that has not been set.
///
/// A builder whose type still names `Unset` has no `build` method.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Unset;

/// Marks a required builder option that has been set.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Set;
