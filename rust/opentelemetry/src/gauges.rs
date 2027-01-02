//! Observable gauges over a `RateController`'s snapshot.

use std::sync::{Arc, Mutex, PoisonError};

use limitful::{ControllerState, RateController, RateSnapshot, Subscription};
use opentelemetry::{KeyValue, metrics::Meter};

use crate::JOBS;

/// What the gauges read. It is emptied when they stop, so that a callback the
/// SDK still holds keeps nothing alive.
struct Source(Mutex<Option<RateController>>);

impl Source {
    /// The controller's state now, or `None` once the gauges have stopped.
    fn read(&self) -> Option<RateSnapshot> {
        // The handle is cloned out, so the controller is never called under the lock.
        let limit = self.lock().clone()?;
        let snapshot = limit.snapshot();
        if snapshot.state == ControllerState::Closed {
            self.stop();
            return None;
        }
        Some(snapshot)
    }

    fn stop(&self) {
        // The handle is dropped after the lock is released.
        let _released = self.lock().take();
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Option<RateController>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

type Reading = fn(&RateSnapshot) -> usize;

const GAUGES: [(&str, &str, Reading); 3] = [
    ("limitful.in_flight", "Jobs running now", |s| s.in_flight),
    ("limitful.queued", "Jobs waiting in the queue now", |s| {
        s.queued
    }),
    (
        "limitful.effective_concurrency",
        "Jobs allowed in flight now",
        |s| s.effective_concurrency,
    ),
];

pub(crate) fn observe(
    meter: &Meter,
    limit: RateController,
    attributes: &Arc<[KeyValue]>,
) -> Subscription {
    let source = Arc::new(Source(Mutex::new(Some(limit))));
    for (name, description, reading) in GAUGES {
        let (source, attributes) = (Arc::clone(&source), Arc::clone(attributes));
        // The SDK keeps the callback; the handle it returns is only a marker.
        let _gauge = meter
            .u64_observable_gauge(name)
            .with_unit(JOBS)
            .with_description(description)
            .with_callback(move |observer| {
                if let Some(snapshot) = source.read() {
                    let value = u64::try_from(reading(&snapshot)).unwrap_or(u64::MAX);
                    observer.observe(value, &attributes);
                }
            })
            .build();
    }
    Subscription::new(move || source.stop())
}
