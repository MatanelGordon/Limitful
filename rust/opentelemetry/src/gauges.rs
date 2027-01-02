//! Observable gauges over the `RateController`s that one set observes.

use std::{
    fmt,
    panic::{AssertUnwindSafe, catch_unwind},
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
///
/// # Where a controller is dropped
///
/// The SDK calls the gauges while it holds a lock of its own, and a handle may
/// be its controller's last: dropping that one runs the caller's code, the
/// `Drop` of whatever the controller's listeners and sampler captured. So a
/// gauge never drops a handle. What it gives up goes to `State::released`,
/// which only a call from the caller's code empties: [`observe`](Self::observe),
/// [`release`](Self::release), or the drop of a subscription.
pub(crate) struct Observed {
    attributes: Arc<[KeyValue]>,
    /// Set once the gauges are registered with the meter: whether the meter kept
    /// their callbacks. The SDK cannot remove a callback, so they are registered
    /// once, however many controllers come and go.
    collected: OnceLock<bool>,
    state: Mutex<State>,
}

/// One observed controller. The set and every gauge that is reading it share
/// it, so that whoever gives up the last reference finds the handle in its
/// hands: see [`State::retire`].
struct Entry {
    id: u64,
    limit: RateController,
}

#[derive(Default)]
struct State {
    next_id: u64,
    controllers: Vec<Arc<Entry>>,
    /// Handles that a gauge gave up, kept for the caller's code to drop.
    released: Vec<RateController>,
}

impl State {
    /// Gives up one reference to an entry without dropping a controller. The
    /// last reference yields the handle, which is kept for the caller to drop.
    /// `Arc::into_inner` decides that in one step, so two threads that give up
    /// the last two references cannot both take theirs for not the last.
    fn retire(&mut self, entry: Arc<Entry>) {
        if let Some(entry) = Arc::into_inner(entry) {
            self.released.push(entry.limit);
        }
    }
}

/// The entries one gauge is reading. Dropping it gives them back to the set
/// without dropping a controller, also when the reading panicked.
struct Lease<'a> {
    observed: &'a Observed,
    entries: Vec<Arc<Entry>>,
    /// The entries whose controller this reading found closed.
    closed: Vec<u64>,
}

impl Drop for Lease<'_> {
    fn drop(&mut self) {
        let mut state = self.observed.lock();
        if !self.closed.is_empty() {
            let (closed, open): (Vec<_>, Vec<_>) = std::mem::take(&mut state.controllers)
                .into_iter()
                .partition(|entry| self.closed.contains(&entry.id));
            state.controllers = open;
            for entry in closed {
                state.retire(entry);
            }
        }
        for entry in self.entries.drain(..) {
            state.retire(entry);
        }
    }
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
        self.release();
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

    /// Drops the handles that the gauges gave up. For the caller's code only:
    /// never call it from a gauge.
    pub(crate) fn release(&self) {
        let released = std::mem::take(&mut self.lock().released);
        let_go(released);
    }

    fn track(&self, limit: RateController) -> u64 {
        let mut state = self.lock();
        let id = state.next_id;
        state.next_id += 1;
        state.controllers.push(Arc::new(Entry { id, limit }));
        id
    }

    /// Ends one observation, from the drop of its subscription.
    fn forget(&self, id: u64) {
        let (own, released) = {
            let mut state = self.lock();
            let at = state.controllers.iter().position(|entry| entry.id == id);
            (
                at.map(|at| state.controllers.swap_remove(at)),
                std::mem::take(&mut state.released),
            )
        };
        // Both are dropped with the lock released: each may run the caller's code.
        let_go(released);
        // The observation's own handle is the caller's to drop: a panic in its
        // drop reaches the caller. A gauge that is reading the entry now holds
        // another reference, and gives the handle up later.
        drop(own);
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
    /// none is observed. Controllers that have closed leave the set.
    ///
    /// Each gauge reads for itself. Nothing is kept for the next gauge: the SDK
    /// does not say where a collection begins, so a kept value could be
    /// reported by a later collection.
    fn sum(&self, reading: Reading) -> Option<u64> {
        // The entries are cloned out: no controller is read under the lock,
        // because a snapshot asks the controller's clock, which is the caller's.
        let mut lease = Lease {
            observed: self,
            entries: self.lock().controllers.clone(),
            closed: Vec::new(),
        };
        let mut sum = None;
        for entry in &lease.entries {
            let snapshot = entry.limit.snapshot();
            if snapshot.state == ControllerState::Closed {
                lease.closed.push(entry.id);
                continue;
            }
            let value = u64::try_from(reading(&snapshot)).unwrap_or(u64::MAX);
            sum = Some(sum.unwrap_or(0_u64).saturating_add(value));
        }
        sum
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Drops handles that a gauge gave up, in the caller's code.
///
/// A handle may be its controller's last, and the `Drop` it then runs is the
/// caller's and may panic. That is the panic of one controller that has closed,
/// and the call that happens to let go of it has nothing to do with it: the
/// panic hook has reported it, the other handles are still dropped, and the
/// call goes on.
fn let_go(released: Vec<RateController>) {
    for limit in released {
        let _ = catch_unwind(AssertUnwindSafe(move || drop(limit)));
    }
}

impl fmt::Debug for Observed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (controllers, released) = {
            let state = self.lock();
            (state.controllers.len(), state.released.len())
        };
        f.debug_struct("Observed")
            .field("attributes", &self.attributes)
            .field("controllers", &controllers)
            .field("released", &released)
            .finish_non_exhaustive()
    }
}
