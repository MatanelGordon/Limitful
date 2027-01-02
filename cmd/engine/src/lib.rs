//! Pure scheduling engine for `@limitful/cmd`.
//!
//! No I/O, no timers, no threads: the host passes events and a clock value in
//! and acts on the decisions that come back.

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
