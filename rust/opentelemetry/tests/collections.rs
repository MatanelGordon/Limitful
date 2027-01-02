//! What the gauges report when they are asked, seen by a meter that keeps their
//! callbacks and asks them one at a time.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::{
    convert::Infallible,
    sync::{Arc, Mutex},
};

use limitful::{JobHandle, RateController};
use limitful_opentelemetry::ControllerMetrics;
use opentelemetry::{
    KeyValue,
    metrics::{
        AsyncInstrument, AsyncInstrumentBuilder, Callback, InstrumentProvider, Meter,
        ObservableGauge,
    },
};
use tokio::sync::watch;

const IN_FLIGHT: &str = "limitful.in_flight";
const QUEUED: &str = "limitful.queued";
const EFFECTIVE_CONCURRENCY: &str = "limitful.effective_concurrency";

/// A meter that keeps the gauge callbacks it is given, as an SDK does.
#[derive(Default)]
struct Keeping(Mutex<Vec<(String, Callback<u64>)>>);

impl InstrumentProvider for Keeping {
    fn u64_observable_gauge(
        &self,
        builder: AsyncInstrumentBuilder<'_, ObservableGauge<u64>, u64>,
    ) -> ObservableGauge<u64> {
        let name = builder.name.to_string();
        let callbacks = builder.callbacks.into_iter();
        self.0
            .lock()
            .unwrap()
            .extend(callbacks.map(|callback| (name.clone(), callback)));
        ObservableGauge::new()
    }
}

/// What one gauge observed when it was asked.
#[derive(Default)]
struct Seen(Mutex<Vec<(u64, Vec<KeyValue>)>>);

impl AsyncInstrument<u64> for Seen {
    fn observe(&self, measurement: u64, attributes: &[KeyValue]) {
        self.0
            .lock()
            .unwrap()
            .push((measurement, attributes.to_vec()));
    }
}

impl Keeping {
    fn meter() -> (Arc<Self>, Meter) {
        let kept = Arc::new(Self::default());
        let meter = Meter::new(Arc::clone(&kept) as Arc<dyn InstrumentProvider + Send + Sync>);
        (kept, meter)
    }

    fn names(&self) -> Vec<String> {
        let callbacks = self.0.lock().unwrap();
        callbacks.iter().map(|(name, _)| name.clone()).collect()
    }

    /// Asks the gauge `name`, as a collection does, and returns what it
    /// observed: nothing, or one value.
    fn ask(&self, name: &str) -> Option<u64> {
        let seen = Seen::default();
        for (each, callback) in self.0.lock().unwrap().iter() {
            if each == name {
                callback(&seen);
            }
        }
        let mut seen = seen.0.into_inner().unwrap();
        assert!(seen.len() <= 1, "one value per gauge: {seen:?}");
        seen.pop().map(|(value, _)| value)
    }
}

/// Jobs that run, or wait, until the sender is dropped.
fn hold(
    limit: &RateController,
    jobs: usize,
) -> (watch::Sender<bool>, Vec<JobHandle<(), Infallible>>) {
    let (release, held) = watch::channel(false);
    let jobs = (0..jobs)
        .map(|_| {
            let mut held = held.clone();
            limit.spawn(async move {
                held.wait_for(|released| *released).await.ok();
                Ok(())
            })
        })
        .collect();
    (release, jobs)
}

// OB-004, review R09-7: every gauge reads the controllers when it is asked. The
// API has no callback over several instruments and does not say where a
// collection begins, so a value kept for the next gauge could be reported late
#[tokio::test]
async fn each_gauge_reads_the_controllers_when_it_is_asked() {
    let (kept, meter) = Keeping::meter();
    let limit = RateController::builder(3).max_queued(5).build().unwrap();
    let _observed = ControllerMetrics::new(&meter).observe_rate(&limit);
    let (_release, _running) = hold(&limit, 3);
    assert_eq!(kept.ask(IN_FLIGHT), Some(3));
    assert_eq!(kept.ask(QUEUED), Some(0));

    let (_release_waiting, _waiting) = hold(&limit, 2);
    assert_eq!(kept.ask(QUEUED), Some(2));
    assert_eq!(kept.ask(EFFECTIVE_CONCURRENCY), Some(3));
}

// OB-004: two readers that collect at the same moment ask the gauges in turns.
// Whatever the turns were, the next collection reports the state at its own time
#[tokio::test]
async fn interleaved_collections_leave_nothing_stale() {
    let (kept, meter) = Keeping::meter();
    let limit = RateController::builder(3).max_queued(5).build().unwrap();
    let _observed = ControllerMetrics::new(&meter).observe_rate(&limit);
    for gauge in [IN_FLIGHT, QUEUED, EFFECTIVE_CONCURRENCY] {
        // The same gauge for the first reader, then for the second.
        assert_eq!(kept.ask(gauge), kept.ask(gauge));
    }

    let (_release, _jobs) = hold(&limit, 5);
    assert_eq!(
        [IN_FLIGHT, QUEUED, EFFECTIVE_CONCURRENCY].map(|gauge| kept.ask(gauge)),
        [Some(3), Some(2), Some(3)]
    );
}

// A controller that joins or leaves a set is in the very next value reported
#[tokio::test]
async fn a_change_of_controllers_is_in_the_next_value() {
    let (kept, meter) = Keeping::meter();
    let metrics = ControllerMetrics::new(&meter);
    let first = RateController::builder(3).build().unwrap();
    let first_observed = metrics.observe_rate(&first);
    assert_eq!(kept.ask(EFFECTIVE_CONCURRENCY), Some(3));

    let second = RateController::builder(4).build().unwrap();
    let _second_observed = metrics.observe_rate(&second);
    assert_eq!(kept.ask(EFFECTIVE_CONCURRENCY), Some(7));

    drop(first_observed);
    assert_eq!(kept.ask(EFFECTIVE_CONCURRENCY), Some(4));
}

// Review R09-3: OpenTelemetry cannot remove a callback, so the gauges are
// registered once for a set. Controllers that come and go leave nothing behind,
// and a set that observes nothing reports nothing
#[tokio::test]
async fn controllers_that_come_and_go_share_one_registration() {
    let (kept, meter) = Keeping::meter();
    let metrics = ControllerMetrics::new(&meter);
    assert_eq!(
        kept.names(),
        [""; 0],
        "nothing before the first observation"
    );

    for concurrency in 1..=50_u64 {
        let limit = RateController::builder(usize::try_from(concurrency).unwrap())
            .build()
            .unwrap();
        let observed = metrics.clone().observe_rate(&limit);
        assert_eq!(kept.ask(EFFECTIVE_CONCURRENCY), Some(concurrency));
        drop(observed);
    }
    assert_eq!(kept.names(), [IN_FLIGHT, QUEUED, EFFECTIVE_CONCURRENCY]);
    assert_eq!(
        [IN_FLIGHT, QUEUED, EFFECTIVE_CONCURRENCY].map(|name| kept.ask(name)),
        [None; 3]
    );
}
