//! The one error type every engine operation returns.

use std::fmt;

/// A typed, recoverable engine error. The wasm boundary renders it as
/// `{"kind":"error","message":...}`; nothing in the engine panics instead.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EngineError {
    message: String,
}

impl EngineError {
    /// Builds an error from an actionable message.
    #[must_use]
    pub fn new(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }

    /// The human-readable message.
    #[must_use]
    pub fn message(&self) -> &str {
        &self.message
    }

    /// JSON form used across the wasm boundary.
    #[must_use]
    pub fn to_json(&self) -> String {
        serde_json::json!({ "kind": "error", "message": self.message }).to_string()
    }
}

impl fmt::Display for EngineError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for EngineError {}

/// Shorthand for engine results.
pub type EngineResult<T> = Result<T, EngineError>;
