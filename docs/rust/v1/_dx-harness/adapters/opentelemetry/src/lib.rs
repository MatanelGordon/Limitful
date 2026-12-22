use limitful::{ControllerEvent, RateController, Subscription};
use opentelemetry::{KeyValue, metrics::Meter};

pub struct ControllerMetrics(());
impl ControllerMetrics {
    pub fn new(_meter: &Meter) -> Self {
        todo!()
    }
    pub fn attributes(self, _attrs: impl IntoIterator<Item = KeyValue>) -> Self {
        todo!()
    }
    pub fn allow_task_names<'a>(self, _names: impl IntoIterator<Item = &'a str>) -> Self {
        todo!()
    }
    /// Captures the meter, attributes, and allow-list: a closure, never a bare `fn` pointer.
    pub fn listener(&self) -> impl Fn(&ControllerEvent) + Send + Sync + 'static {
        |_: &ControllerEvent| todo!()
    }
    pub fn observe_rate(&self, _limit: &RateController) -> Subscription {
        todo!()
    }
}
