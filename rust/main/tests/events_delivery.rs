//! OB: the delivery promises of the utilities that own their events: the
//! dynamic group controller and the accumulator. The controllers' own are in
//! `events.rs`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod accumulator_support;

use std::{
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Waker},
    time::Duration,
};

use accumulator_support::{Log, Probe};
use limitful::{
    AccumulatorEvent, ControllerEvent, ControllerState, DynamicGroupController, GroupPolicy,
    Shutdown,
};

const TTL: Duration = Duration::from_secs(60);

type Waiting = Pin<Box<dyn Future<Output = ()> + Send>>;

/// A `closed()` future that a listener may poll, and whether it had resolved
/// at each event.
#[derive(Clone, Default)]
struct ClosedWatch {
    closed: Arc<Mutex<Option<Waiting>>>,
    resolved_at_event: Log<bool>,
}

impl ClosedWatch {
    fn watch(&self, closed: impl Future<Output = ()> + Send + 'static) {
        *self.closed.lock().unwrap() = Some(Box::pin(closed));
    }

    fn is_resolved(&self) -> bool {
        let mut closed = self.closed.lock().unwrap();
        let closed = closed.as_mut().expect("a future to watch");
        let mut cx = Context::from_waker(Waker::noop());
        closed.as_mut().poll(&mut cx).is_ready()
    }

    /// Call it from a listener.
    fn note(&self) {
        self.resolved_at_event.push(self.is_resolved());
    }
}

fn ok() -> std::future::Ready<Result<(), std::convert::Infallible>> {
    std::future::ready(Ok(()))
}

// OB-001: every listener given to a dynamic group controller's builder stays
// attached, and each sees the events of every group
#[tokio::test]
async fn every_on_event_listener_of_a_dynamic_controller_stays_attached() {
    let (metrics, tracing) = (Log::default(), Log::default());
    let (a, b) = (metrics.clone(), tracing.clone());
    let tenants = DynamicGroupController::builder(|_: &u8| GroupPolicy::rate(1).max_queued(10))
        .idle_time_to_live(TTL)
        .max_active_groups(4)
        .on_event(move |event: &ControllerEvent| a.push(format!("{event:?}")))
        .on_event(move |event: &ControllerEvent| b.push(format!("{event:?}")))
        .build()
        .unwrap();
    tenants.run(1, ok()).await.unwrap();
    tenants.run(2, ok()).await.unwrap();
    assert!(metrics.all().len() >= 6, "{:?}", metrics.all());
    assert_eq!(metrics.all(), tracing.all());
}

// LC-005, OB-008: a dynamic group controller's `closed` resolves only once the
// listeners have seen its last event, with groups and without
#[tokio::test]
async fn a_dynamic_controller_closes_after_its_last_event() {
    for groups in [0_u8, 2] {
        let watch = ClosedWatch::default();
        let seen = watch.clone();
        let last = Log::default();
        let sink = last.clone();
        let tenants = DynamicGroupController::builder(|_: &u8| GroupPolicy::rate(1).max_queued(10))
            .idle_time_to_live(TTL)
            .max_active_groups(4)
            .build()
            .unwrap();
        for key in 0..groups {
            tenants.run(key, ok()).await.unwrap();
        }
        let handle = tenants.clone();
        watch.watch(async move { handle.closed().await });
        let subscription = tenants.subscribe(move |event| {
            seen.note();
            if let ControllerEvent::ControllerStateChanged { to, .. } = event {
                sink.push(*to);
            }
        });
        tenants.close(Shutdown::Drain);

        let at_events = watch.resolved_at_event.all();
        assert_ne!(at_events, []);
        assert!(
            at_events.iter().all(|resolved| !resolved),
            "closed before its listeners saw the end, with {groups} groups: {at_events:?}"
        );
        assert_eq!(last.all().last(), Some(&ControllerState::Closed));
        assert!(watch.is_resolved());
        // The listener holds a handle through the watched future.
        drop(subscription);
    }
}

// OB-001: every listener given to an accumulator's builder stays attached
#[tokio::test(start_paused = true)]
async fn every_on_event_listener_of_an_accumulator_stays_attached() {
    let (metrics, tracing) = (Log::default(), Log::default());
    let (a, b) = (metrics.clone(), tracing.clone());
    let acc = Probe::open()
        .builder()
        .max_batch_size(1)
        .accumulation_interval(TTL)
        .on_event(move |event: &AccumulatorEvent| a.push(format!("{event:?}")))
        .on_event(move |event: &AccumulatorEvent| b.push(format!("{event:?}")))
        .build()
        .unwrap();
    assert_eq!(acc.submit(4).await, Ok(8));
    assert!(metrics.all().len() >= 2, "{:?}", metrics.all());
    assert_eq!(metrics.all(), tracing.all());
}

// LC-005, OB-008: an accumulator's `closed` resolves only once the listeners
// have seen its last event
#[tokio::test(start_paused = true)]
async fn an_accumulator_closes_after_its_last_event() {
    let watch = ClosedWatch::default();
    let seen = watch.clone();
    let acc = Probe::open()
        .builder()
        .max_batch_size(2)
        .accumulation_interval(TTL)
        .build()
        .unwrap();
    let handle = acc.clone();
    watch.watch(async move { handle.closed().await });
    let subscription = acc.subscribe(move |_| seen.note());

    // One item waits for a second; the drain sends it off alone.
    let queued = tokio::spawn(acc.submit(4));
    tokio::task::yield_now().await;
    acc.close(Shutdown::Drain);
    assert_eq!(queued.await.unwrap(), Ok(8));
    acc.closed().await;

    let at_events = watch.resolved_at_event.all();
    assert_ne!(at_events, []);
    assert!(
        at_events.iter().all(|resolved| !resolved),
        "closed before its listeners saw the end: {at_events:?}"
    );
    assert!(watch.is_resolved());
    drop(subscription);
}
