//! Dropped response futures, cloned services, and the auto traits servers need.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::convert::Infallible;

use common::{Echo, echo, outcomes, record};
use futures::poll;
use limitful::{
    CancelCause, CancelStage, JobOutcome, Overflow, RateController, ThroughputController,
};
use limitful_tower::{ControllerLayer, ControllerService};
use tower::{Layer, Service, ServiceExt, util::BoxCloneService};

fn one_slot(max_queued: usize) -> RateController {
    RateController::builder(1)
        .max_queued(max_queued)
        .build()
        .unwrap()
}

fn by_caller(stage: CancelStage) -> JobOutcome {
    JobOutcome::Cancelled {
        stage,
        cause: CancelCause::Caller,
    }
}

// RS-007: a response future that was never polled submitted nothing
#[tokio::test]
async fn a_response_future_dropped_before_its_first_poll_leaves_no_trace() {
    let (inner, remote) = echo();
    let limit = one_slot(1);
    let events = record(&limit);
    let mut service = ControllerService::new(limit.clone(), inner);
    drop(service.call(1));
    assert!(events.lock().unwrap().is_empty());
    assert_eq!((remote.seen.ready_polls(), remote.seen.calls()), (0, 0));
    assert_eq!(limit.snapshot().in_flight, 0);
}

// QA-009, RS-007: a queued request whose future is dropped is removed and never runs
#[tokio::test]
async fn dropping_a_queued_response_future_removes_the_request() {
    let (inner, remote) = echo();
    let limit = one_slot(2);
    let events = record(&limit);
    let mut service = ControllerService::new(limit.clone(), inner);

    let mut running = Box::pin(service.call(1));
    assert!(poll!(running.as_mut()).is_pending());
    let mut queued = Box::pin(service.call(2));
    assert!(poll!(queued.as_mut()).is_pending());
    assert_eq!(limit.snapshot().queued, 1);

    drop(queued);
    assert_eq!(limit.snapshot().queued, 0);
    remote.release(2);
    assert_eq!(running.await, Ok(1));
    assert_eq!(remote.seen.calls(), 1);
    assert_eq!(
        outcomes(&events),
        [by_caller(CancelStage::Queued), JobOutcome::Succeeded]
    );
}

// RC-005, RS-007: a dropped running request frees its slot for the next one
#[tokio::test]
async fn dropping_a_running_response_future_frees_the_slot() {
    let (inner, remote) = echo();
    let limit = one_slot(2);
    let events = record(&limit);
    let mut service = ControllerService::new(limit.clone(), inner);

    let mut running = Box::pin(service.call(1));
    assert!(poll!(running.as_mut()).is_pending());
    let mut next = Box::pin(service.call(2));
    assert!(poll!(next.as_mut()).is_pending());
    assert_eq!(remote.seen.running(), 1);

    // As when a client disconnects and the server drops the response future.
    drop(running);
    assert_eq!(remote.seen.running(), 0);
    assert_eq!(remote.seen.dropped_while_running(), 1);
    let now = limit.snapshot();
    assert_eq!((now.in_flight, now.queued), (1, 0));

    remote.release(1);
    assert_eq!(next.await, Ok(2));
    assert_eq!(limit.snapshot().in_flight, 0);
    assert_eq!(
        outcomes(&events),
        [by_caller(CancelStage::Executing), JobOutcome::Succeeded]
    );
}

// RS-007: a request dropped while the inner service is not yet ready frees the slot too
#[tokio::test]
async fn dropping_while_the_inner_service_is_not_ready_frees_the_slot() {
    let limit = one_slot(1);
    let mut service = ControllerService::new(
        limit.clone(),
        tower::limit::ConcurrencyLimit::new(
            tower::service_fn(|()| std::future::pending::<Result<(), Infallible>>()),
            1,
        ),
    );
    // The inner limit is taken by a request that bypasses the controller.
    let mut inner_busy = std::pin::pin!(service.get_mut().clone().oneshot(()));
    assert!(poll!(inner_busy.as_mut()).is_pending());

    let mut admitted = Box::pin(service.call(()));
    assert!(poll!(admitted.as_mut()).is_pending());
    assert_eq!(limit.snapshot().in_flight, 1);
    drop(admitted);
    assert_eq!(limit.snapshot().in_flight, 0);
}

// QA-007, RS-007: a request dropped while it waits for queue room never enters the queue
#[tokio::test]
async fn dropping_a_waiting_response_future_leaves_the_waiting_room() {
    let (inner, remote) = echo();
    let limit = RateController::builder(1)
        .max_queued(0)
        .overflow(Overflow::Wait { max_waiting: 1 })
        .build()
        .unwrap();
    let events = record(&limit);
    let mut service = ControllerService::new(limit.clone(), inner);

    let mut running = Box::pin(service.call(1));
    assert!(poll!(running.as_mut()).is_pending());
    let mut waiting = Box::pin(service.call(2));
    assert!(poll!(waiting.as_mut()).is_pending());
    assert_eq!(limit.snapshot().waiting_for_queue, 1);

    drop(waiting);
    assert_eq!(limit.snapshot().waiting_for_queue, 0);
    remote.release(1);
    assert_eq!(running.await, Ok(1));
    assert_eq!(remote.seen.calls(), 1);
    assert_eq!(
        outcomes(&events),
        [by_caller(CancelStage::PreAdmission), JobOutcome::Succeeded]
    );
}

// RC-007: a panic in the inner service reaches its own caller and frees the slot
#[tokio::test]
async fn a_panicking_inner_service_frees_its_slot() {
    let limit = one_slot(1);
    let events = record(&limit);
    let service = ControllerService::new(
        limit.clone(),
        tower::service_fn(|fail: bool| async move {
            assert!(!fail, "the inner service panics");
            Ok::<_, Infallible>("fine")
        }),
    );

    let panicked = tokio::spawn(service.clone().oneshot(true)).await;
    assert!(panicked.unwrap_err().is_panic());
    assert_eq!(limit.snapshot().in_flight, 0);
    assert_eq!(service.oneshot(false).await, Ok("fine"));
    assert_eq!(
        outcomes(&events),
        [JobOutcome::Panicked, JobOutcome::Succeeded]
    );
}

// RS-014: clones are handles to one controller, so they share its slots and queue
#[tokio::test]
async fn cloned_services_share_one_budget() {
    let (inner, remote) = echo();
    let limit = one_slot(1);
    let mut first = ControllerService::new(limit.clone(), inner);
    let mut second = first.clone();
    let mut third = second.clone();

    let mut running = Box::pin(first.call(1));
    assert!(poll!(running.as_mut()).is_pending());
    let mut queued = Box::pin(second.call(2));
    assert!(poll!(queued.as_mut()).is_pending());
    let now = limit.snapshot();
    assert_eq!((now.in_flight, now.queued), (1, 1));
    assert_eq!(third.call(3).await, Err(limitful::Error::QueueFull));

    // A clone that is dropped takes nothing with it.
    drop((first, second, third));
    remote.release(2);
    assert_eq!(running.await, Ok(1));
    assert_eq!(queued.await, Ok(2));
    assert_eq!(remote.seen.peak(), 1);
}

// RS-014: every service a layer makes is behind the same controller
#[tokio::test]
async fn one_layer_puts_every_service_behind_the_same_controller() {
    let (inner_a, remote_a) = echo();
    let (inner_b, remote_b) = echo();
    let limit = one_slot(1);
    let layer = ControllerLayer::new(limit.clone());
    let (mut a, mut b) = (layer.clone().layer(inner_a), layer.layer(inner_b));

    let mut running = Box::pin(a.call(1));
    assert!(poll!(running.as_mut()).is_pending());
    let mut queued = Box::pin(b.call(2));
    assert!(poll!(queued.as_mut()).is_pending());
    assert_eq!(remote_b.seen.calls(), 0);
    let now = limit.snapshot();
    assert_eq!((now.in_flight, now.queued), (1, 1));

    remote_a.release(1);
    remote_b.release(1);
    assert_eq!(running.await, Ok(1));
    assert_eq!(queued.await, Ok(2));
}

fn assert_send_sync_clone<T: Send + Sync + Clone + 'static>() {}
fn assert_send<T: Send>() {}

// What axum, tonic and hyper require of a middleware: `Clone + Send + Sync` services
// and `Send` response futures
#[test]
fn the_layer_and_service_are_send_sync_and_clone() {
    type Service<C> = ControllerService<C, Echo>;
    assert_send_sync_clone::<ControllerLayer<RateController>>();
    assert_send_sync_clone::<ControllerLayer<ThroughputController>>();
    assert_send_sync_clone::<Service<RateController>>();
    assert_send_sync_clone::<Service<ThroughputController>>();
    assert_send::<<Service<RateController> as tower::Service<u32>>::Future>();
}

// The service fits `BoxCloneService`, which needs `Clone + Send + 'static` and a `Send` future
#[tokio::test]
async fn the_service_can_be_boxed() {
    let (inner, remote) = echo();
    remote.release(1);
    let boxed = BoxCloneService::new(ControllerService::new(one_slot(1), inner));
    assert_eq!(boxed.oneshot(4).await, Ok(4));
}
