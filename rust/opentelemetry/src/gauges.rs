//! Observable gauges over the `RateController`s that one set observes.

use std::{
    fmt,
    sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError},
};

use limitful::{ControllerState, RateController, RateSnapshot, Subscription};
use opentelemetry::{KeyValue, metrics::Meter};

use crate::JOBS;

/// What one gauge reads from a controller's snapshot.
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

/// The controllers one set observes, and the gauges that report their sums.
///
/// The gauges of one set share their attributes, and the SDK keeps one value
/// per gauge and attributes. So each gauge reports one sum over the controllers,
/// where one callback per controller would leave only the last one's value.
pub(crate) struct Observed {
    attributes: Arc<[KeyValue]>,
    /// Set once the gauges are registered with the meter: whether the meter kept
    /// their callbacks. The SDK cannot remove a callback, so they are registered
    /// once, however many controllers come and go.
    collected: OnceLock<bool>,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    next_id: u64,
    controllers: Vec<(u64, RateController)>,
}

impl Observed {
    pub(crate) fn new(attributes: Arc<[KeyValue]>) -> Self {
        Self {
            attributes,
            collected: OnceLock::new(),
            state: Mutex::default(),
        }
    }

    /// Adds `limit` to the sums, until the returned subscription is dropped or
    /// a gauge finds the controller closed.
    pub(crate) fn observe(self: &Arc<Self>, meter: &Meter, limit: RateController) -> Subscription {
        // The SDK is called with no lock of ours held: it calls the gauges under
        // a lock of its own.
        if !*self.collected.get_or_init(|| self.register(meter)) {
            // Nothing will ever read the controller, so nothing holds it.
            return Subscription::new(|| {});
        }
        let id = self.track(limit);
        let observed = Arc::clone(self);
        Subscription::new(move || observed.forget(&[id]))
    }

    fn track(&self, limit: RateController) -> u64 {
        let mut state = self.lock();
        let id = state.next_id;
        state.next_id += 1;
        state.controllers.push((id, limit));
        id
    }

    fn forget(&self, ids: &[u64]) {
        // The handles are dropped after the lock is released: one may be a
        // controller's last, and dropping that runs the caller's code.
        let _released: Vec<_> = {
            let mut state = self.lock();
            let (released, kept) = std::mem::take(&mut state.controllers)
                .into_iter()
                .partition(|(id, _)| ids.contains(id));
            state.controllers = kept;
            released
        };
    }

    /// Registers the gauges, and says whether the meter kept their callbacks.
    /// The no-op meter, which is what there is without an SDK, drops them.
    fn register(self: &Arc<Self>, meter: &Meter) -> bool {
        let kept = Arc::new(());
        for (name, description, reading) in GAUGES {
            let (observed, kept) = (Arc::clone(self), Arc::clone(&kept));
            // The SDK keeps the callback; what `build` returns is only a marker.
            let _gauge = meter
                .u64_observable_gauge(name)
                .with_unit(JOBS)
                .with_description(description)
                .with_callback(move |observer| {
                    // Held for `strong_count` below, which sees a dropped callback.
                    let _ = &kept;
                    if let Some(value) = observed.sum(reading) {
                        observer.observe(value, &observed.attributes);
                    }
                })
                .build();
        }
        Arc::strong_count(&kept) > 1
    }

    /// One gauge now: the sum of `reading` over the controllers, or `None` when
    /// none is observed. Controllers that have closed are let go of.
    ///
    /// Each gauge reads for itself. Nothing is kept for the next gauge: the SDK
    /// does not say where a collection begins, so a kept value could be
    /// reported by a later collection.
    fn sum(&self, reading: Reading) -> Option<u64> {
        // The handles are cloned out: no controller is called under the lock.
        let controllers = self.lock().controllers.clone();
        let mut sum = None;
        let mut closed = Vec::new();
        for (id, limit) in &controllers {
            let snapshot = limit.snapshot();
            if snapshot.state == ControllerState::Closed {
                closed.push(*id);
                continue;
            }
            let value = u64::try_from(reading(&snapshot)).unwrap_or(u64::MAX);
            sum = Some(sum.unwrap_or(0_u64).saturating_add(value));
        }
        if !closed.is_empty() {
            self.forget(&closed);
        }
        sum
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl fmt::Debug for Observed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Observed")
            .field("attributes", &self.attributes)
            .field("controllers", &self.lock().controllers.len())
            .finish_non_exhaustive()
    }
}
