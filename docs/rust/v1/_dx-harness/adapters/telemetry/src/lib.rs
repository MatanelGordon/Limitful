//! Limitful events as `tracing` events and `metrics` instruments (RS-022).
//! Each facade is a Cargo feature, so a service pulls in only the one it uses.

#[cfg(feature = "tracing")]
pub mod tracing {
    /// Emits one `tracing` event per controller event under the `limitful` target.
    pub fn controller_listener() -> impl Fn(&limitful::ControllerEvent) + Send + Sync + 'static {
        |_: &limitful::ControllerEvent| todo!()
    }
}

#[cfg(feature = "metrics")]
pub mod metrics {
    use limitful::{ControllerEvent, RateSnapshot};

    /// Captures `component` for the label, so it is a closure, never a bare `fn` pointer.
    pub fn controller_listener(
        _component: &str,
    ) -> impl Fn(&ControllerEvent) + Send + Sync + 'static {
        |_: &ControllerEvent| todo!()
    }
    pub fn record_rate_snapshot(_component: &str, _snapshot: &RateSnapshot) {
        todo!()
    }
}
