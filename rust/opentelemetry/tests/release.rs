//! Where an observed controller is let go of: in the caller's code, never in a
//! collection. The SDK collects under a lock of its own, and a controller's last
//! handle drops what the caller's listeners captured (review R09b-1).
//!
//! A collection that went wrong here would hang, so each one that could runs on
//! a thread of its own and is waited for with a time limit.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
        mpsc,
    },
    thread::ThreadId,
    time::Duration,
};

use common::{Points, Sdk, attrs, gauge, sdk};
use limitful::{BoxFuture, Clock, RateBuilder, RateController, Shutdown, TokioClock};
use limitful_opentelemetry::ControllerMetrics;
use tokio::time::Instant;

/// How long a step that must not block may take before its test fails.
const LIMIT: Duration = Duration::from_secs(10);

/// Runs its closure when it is dropped.
struct OnDrop<F: FnMut()>(F);

impl<F: FnMut()> Drop for OnDrop<F> {
    fn drop(&mut self) {
        (self.0)();
    }
}

/// A controller whose listener captured a value of the caller's: `on_drop` runs
/// where the controller's last handle is dropped.
fn owning(builder: RateBuilder, on_drop: impl FnMut() + Send + Sync + 'static) -> RateController {
    let guard = OnDrop(on_drop);
    builder
        .on_event(move |_| {
            let _ = &guard;
        })
        .build()
        .unwrap()
}

/// The thread that dropped a controller: `None` while the controller is alive.
type DroppedOn = Arc<Mutex<Option<ThreadId>>>;

fn tracked(builder: RateBuilder) -> (RateController, DroppedOn) {
    let dropped_on = DroppedOn::default();
    let record = Arc::clone(&dropped_on);
    let limit = owning(builder, move || {
        *record.lock().unwrap() = Some(std::thread::current().id());
    });
    (limit, dropped_on)
}

/// The thread that the test runs on: the caller's.
fn here() -> ThreadId {
    std::thread::current().id()
}

/// Runs `work` on a thread of its own. `None` when it has not ended in time.
fn bounded<T: Send + 'static>(work: impl FnOnce() -> T + Send + 'static) -> Option<T> {
    let (done, ended) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = done.send(work());
    });
    ended.recv_timeout(LIMIT).ok()
}

async fn close(limit: &RateController) {
    limit.close(Shutdown::Drain);
    limit.closed().await;
}

/// A detached observation through `metrics` whose controller has closed and is
/// held by nothing else, after the collection that found it closed.
async fn closed_and_collected(sdk: &Sdk, metrics: &ControllerMetrics) -> DroppedOn {
    let (limit, dropped_on) = tracked(RateController::builder(2));
    metrics.observe_rate(&limit).detach();
    close(&limit).await;
    drop(limit);
    // The SDK's reader collects on a thread of its own.
    sdk.collect();
    assert_eq!(
        *dropped_on.lock().unwrap(),
        None,
        "a collection drops no controller"
    );
    dropped_on
}

// Review R09b-1: the collection takes a closed controller out of the gauges, and
// the next observation through the set drops its handle, on the caller's thread
#[tokio::test]
async fn observing_another_controller_lets_go_of_a_closed_one() {
    let sdk = sdk();
    let metrics = ControllerMetrics::new(&sdk.meter);
    let dropped_on = closed_and_collected(&sdk, &metrics).await;
    assert!(
        !sdk.collect().contains_key("limitful.in_flight"),
        "out of the gauges"
    );

    let other = RateController::builder(5).build().unwrap();
    // A clone is the same set.
    let _observed = metrics.clone().observe_rate(&other);
    assert_eq!(*dropped_on.lock().unwrap(), Some(here()));
    assert_eq!(
        sdk.collect()["limitful.effective_concurrency"],
        gauge([(attrs([]), 5)])
    );
}

// Review R09b-1: so does the drop of another subscription of the set
#[tokio::test]
async fn dropping_a_subscription_lets_go_of_a_closed_controller() {
    let sdk = sdk();
    let metrics = ControllerMetrics::new(&sdk.meter);
    let other = RateController::builder(5).build().unwrap();
    let observed = metrics.observe_rate(&other);
    let dropped_on = closed_and_collected(&sdk, &metrics).await;

    drop(observed);
    assert_eq!(*dropped_on.lock().unwrap(), Some(here()));
}

// Review R09b-1: and so does the drop of the set, or of a clone of it
#[tokio::test]
async fn dropping_the_set_lets_go_of_a_closed_controller() {
    let sdk = sdk();
    let metrics = ControllerMetrics::new(&sdk.meter);
    let clone = metrics.clone();
    let dropped_on = closed_and_collected(&sdk, &metrics).await;

    drop(clone);
    assert_eq!(*dropped_on.lock().unwrap(), Some(here()));

    let dropped_on = closed_and_collected(&sdk, &metrics).await;
    drop(metrics);
    assert_eq!(*dropped_on.lock().unwrap(), Some(here()));
}

// Review R09b-1: with no later call of the caller's, the handle goes when the
// SDK drops the gauges' callbacks
#[tokio::test]
async fn without_a_later_call_a_closed_controller_goes_with_the_sdk() {
    let sdk = sdk();
    let (limit, dropped_on) = tracked(RateController::builder(2));
    // The set is gone before the controller closes: no call of the caller's is left.
    ControllerMetrics::new(&sdk.meter)
        .observe_rate(&limit)
        .detach();
    close(&limit).await;
    drop(limit);
    for _ in 0..2 {
        assert!(sdk.collect().is_empty());
        assert_eq!(*dropped_on.lock().unwrap(), None);
    }

    drop(sdk);
    assert!(dropped_on.lock().unwrap().is_some());
}

// Review R09b-1: a captured value whose `Drop` makes an instrument on the same
// meter provider needs the lock that the SDK holds while it collects. Dropped
// in the collection, it would never end
#[tokio::test]
async fn a_drop_that_uses_the_meter_provider_does_not_hang_the_collection() {
    let sdk = Arc::new(sdk());
    let metrics = ControllerMetrics::new(&sdk.meter);
    let meter = sdk.meter.clone();
    let limit = owning(RateController::builder(2), move || {
        meter
            .u64_counter("app.controllers.gone")
            .build()
            .add(1, &[]);
    });
    metrics.observe_rate(&limit).detach();
    close(&limit).await;
    drop(limit);

    let collecting = Arc::clone(&sdk);
    let Some(collected) = bounded(move || collecting.collect()) else {
        std::mem::forget(sdk); // its drop would wait for the same lock
        panic!("the collection hangs: the value was dropped under the SDK's lock");
    };
    assert!(collected.is_empty(), "{collected:?}");

    drop(metrics);
    let collecting = Arc::clone(&sdk);
    let collected = bounded(move || collecting.collect()).expect("the collection ends");
    let Points::Counter(gone) = &collected["app.controllers.gone"].points else {
        panic!("a counter: {collected:?}")
    };
    assert_eq!(gone[&attrs([])], 1);
}

// OB-003, review R09b-1: a captured value whose `Drop` panics ends neither the
// exports, nor the call that let go of it, nor the release of the others
#[tokio::test]
async fn a_panicking_drop_stops_neither_the_exports_nor_the_caller() {
    let sdk = Arc::new(sdk());
    let metrics = ControllerMetrics::new(&sdk.meter);
    let app = sdk.meter.u64_counter("app.requests").build();

    let panicked = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&panicked);
    let panicking = owning(RateController::builder(2), move || {
        flag.store(true, Ordering::SeqCst);
        panic!("a caller's Drop panics");
    });
    let (quiet, quiet_dropped_on) = tracked(RateController::builder(2));
    for limit in [panicking, quiet] {
        metrics.observe_rate(&limit).detach();
        close(&limit).await;
    }

    let collecting = Arc::clone(&sdk);
    bounded(move || collecting.collect()).expect("the collection ends");
    assert!(!panicked.load(Ordering::SeqCst), "not in the collection");

    // The next call of the caller's lets go of both, and returns.
    let other = RateController::builder(5).build().unwrap();
    let _observed = metrics.observe_rate(&other);
    assert!(panicked.load(Ordering::SeqCst));
    assert_eq!(*quiet_dropped_on.lock().unwrap(), Some(here()));

    app.add(1, &[]);
    let collecting = Arc::clone(&sdk);
    let collected = bounded(move || collecting.collect()).expect("the collection ends");
    assert!(collected.contains_key("app.requests"), "{collected:?}");
    assert_eq!(
        collected["limitful.effective_concurrency"],
        gauge([(attrs([]), 5)])
    );
}

/// A clock that can hold a gauge inside `snapshot()`, which asks it for the time.
struct Gated(Arc<Gate>);

struct Gate {
    armed: AtomicBool,
    entered: Mutex<mpsc::Sender<()>>,
    released: Mutex<mpsc::Receiver<()>>,
}

impl Clock for Gated {
    fn now(&self) -> Instant {
        if self.0.armed.swap(false, Ordering::SeqCst) {
            self.0.entered.lock().unwrap().send(()).unwrap();
            let released = self.0.released.lock().unwrap();
            released.recv_timeout(LIMIT).expect("the test lets go");
        }
        TokioClock.now()
    }

    fn sleep_until(&self, until: Instant) -> BoxFuture<'static, ()> {
        TokioClock.sleep_until(until)
    }
}

// Review R09b-1: a gauge that is reading a controller holds it. When the caller
// ends the observation and drops the last handle meanwhile, the caller does not
// wait for the collection, and the collection does not drop the controller
#[tokio::test]
async fn a_subscription_dropped_during_a_collection_leaves_the_drop_to_the_caller() {
    let sdk = Arc::new(sdk());
    let metrics = ControllerMetrics::new(&sdk.meter);
    let (entered, was_entered) = mpsc::channel();
    let (release, released) = mpsc::channel();
    let gate = Arc::new(Gate {
        armed: AtomicBool::new(false),
        entered: Mutex::new(entered),
        released: Mutex::new(released),
    });
    let (limit, dropped_on) = tracked(RateController::builder(2).clock(Gated(Arc::clone(&gate))));
    let observed = metrics.observe_rate(&limit);

    gate.armed.store(true, Ordering::SeqCst);
    let collecting = Arc::clone(&sdk);
    let (done, collected) = mpsc::channel();
    std::thread::spawn(move || {
        let _ = done.send(collecting.collect().len());
    });
    was_entered
        .recv_timeout(LIMIT)
        .expect("a gauge is reading the controller");

    bounded(move || {
        drop(observed);
        drop(limit);
    })
    .expect("ending an observation does not wait for the collection");
    release.send(()).unwrap();
    collected.recv_timeout(LIMIT).expect("the collection ends");
    assert_eq!(
        *dropped_on.lock().unwrap(),
        None,
        "the gauge held the last handle, and did not drop it"
    );

    drop(metrics);
    assert_eq!(*dropped_on.lock().unwrap(), Some(here()));
}
