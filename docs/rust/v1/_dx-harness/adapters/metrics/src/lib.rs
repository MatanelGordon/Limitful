use limitful::{ControllerEvent, RateSnapshot};

/// Captures `component` for the label, so it is a closure, never a bare `fn` pointer.
pub fn controller_listener(_component: &str) -> impl Fn(&ControllerEvent) + Send + Sync + 'static {
    |_: &ControllerEvent| todo!()
}
pub fn record_rate_snapshot(_component: &str, _snapshot: &RateSnapshot) {
    todo!()
}
