//! Observable gauges over the `RateController`s that one set observes.

use std::{
    fmt,
    sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError},
};

use limitful::{ControllerState, RateController, RateSnapshot, Subscription};
use opentelemetry::{KeyValue, metrics::Meter};

use crate::JOBS;

/// The gauges, in the order of [`values`].
const GAUGES: [(&str, &str); 3] = [
    ("limitful.in_flight", "Jobs running now"),
    ("limitful.queued", "Jobs waiting in the queue now"),
    (
        "limitful.effective_concurrency",
        "Jobs allowed in flight now",
    ),
];

/// One value per gauge.
type Totals = [u64; GAUGES.len()];

/// What one controller adds to each gauge.
fn values(snapshot: &RateSnapshot) -> [usize; GAUGES.len()] {
    [
        snapshot.in_flight,
        snapshot.queued,
        snapshot.effective_concurrency,
    ]
}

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
    /// The sums at the last reading. `None` when no controller was left.
    totals: Option<Totals>,
    /// The gauges that have not reported the last reading yet.
    unreported: [bool; GAUGES.len()],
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
    /// a collection finds the controller closed.
    pub(crate) fn observe(self: &Arc<Self>, meter: &Meter, limit: RateController) -> Subscription {
        // The SDK is called with no lock of ours held: it calls the gauges under
        // a lock of its own.
        if !*self.collected.get_or_init(|| self.register(meter)) {
            // Nothing will ever read the controller, so nothing holds it.
            return Subscription::new(|| {});
        }
        let id = self.track(limit);
        let observed = Arc::clone(self);
        Subscription::new(move || observed.forget(id))
    }

    fn track(&self, limit: RateController) -> u64 {
        let mut state = self.lock();
        let id = state.next_id;
        state.next_id += 1;
        state.controllers.push((id, limit));
        state.unreported = [false; GAUGES.len()];
        id
    }

    fn forget(&self, id: u64) {
        // The handle is dropped after the lock is released: it may be the
        // controller's last, and dropping that runs the caller's code.
        let _released = {
            let mut state = self.lock();
            state.unreported = [false; GAUGES.len()];
            let at = state.controllers.iter().position(|(each, _)| *each == id);
            at.map(|at| state.controllers.swap_remove(at))
        };
    }

    /// Registers the gauges, and says whether the meter kept their callbacks.
    /// The no-op meter, which is what there is without an SDK, drops them.
    fn register(self: &Arc<Self>, meter: &Meter) -> bool {
        let kept = Arc::new(());
        for (gauge, (name, description)) in GAUGES.into_iter().enumerate() {
            let (observed, kept) = (Arc::clone(self), Arc::clone(&kept));
            // The SDK keeps the callback; what `build` returns is only a marker.
            let _gauge = meter
                .u64_observable_gauge(name)
                .with_unit(JOBS)
                .with_description(description)
                .with_callback(move |observer| {
                    // Held for `strong_count` below, which sees a dropped callback.
                    let _ = &kept;
                    if let Some(value) = observed.report(gauge) {
                        observer.observe(value, &observed.attributes);
                    }
                })
                .build();
        }
        Arc::strong_count(&kept) > 1
    }

    /// The value of one gauge, or `None` when no controller is observed.
    ///
    /// A collection asks each gauge once. The first one asked reads the
    /// controllers, and the others report that same reading, so one export never
    /// shows a state that did not exist. A gauge that is asked again has begun
    /// the next collection, and reads again.
    fn report(&self, gauge: usize) -> Option<u64> {
        {
            let mut state = self.lock();
            if std::mem::take(&mut state.unreported[gauge]) {
                return state.totals.map(|totals| totals[gauge]);
            }
        }
        self.read(gauge).map(|totals| totals[gauge])
    }

    /// Reads every controller, lets go of those that have closed, and keeps the
    /// sums for the gauges other than `asked`.
    fn read(&self, asked: usize) -> Option<Totals> {
        // The handles are cloned out: no controller is called under the lock.
        let controllers = self.lock().controllers.clone();
        let mut totals = None;
        let mut closed = Vec::new();
        for (id, limit) in &controllers {
            let snapshot = limit.snapshot();
            if snapshot.state == ControllerState::Closed {
                closed.push(*id);
                continue;
            }
            let sums: &mut Totals = totals.get_or_insert_default();
            for (total, value) in sums.iter_mut().zip(values(&snapshot)) {
                *total = total.saturating_add(u64::try_from(value).unwrap_or(u64::MAX));
            }
        }
        // As in `forget`, the handles are dropped after the lock is released.
        let _released: Vec<_> = {
            let mut state = self.lock();
            state.totals = totals;
            state.unreported = [true; GAUGES.len()];
            state.unreported[asked] = false;
            let (released, kept) = std::mem::take(&mut state.controllers)
                .into_iter()
                .partition(|(id, _)| closed.contains(id));
            state.controllers = kept;
            released
        };
        totals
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
