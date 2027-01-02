//! `ControllerService` as a tower `Service`: readiness, admission, errors.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{convert::Infallible, time::Duration};

use common::{echo, outcomes, record};
use futures::{future::join_all, poll};
use limitful::{
    Controller, ControllerEvent, Error, JobOutcome, Overflow, RateController, Shutdown,
    ThroughputController, ThroughputStrategy, TimeoutStage,
};
use limitful_tower::{ControllerLayer, ControllerService};
use tokio::time::Instant;
use tower::{BoxError, Layer, Service, ServiceBuilder, ServiceExt, service_fn};

fn one_slot(max_queued: usize) -> RateController {
    RateController::builder(1)
        .max_queued(max_queued)
        .build()
        .unwrap()
}

// RC-012: the layer keeps the inner service's request and response
#[tokio::test]
async fn a_request_passes_through_to_the_inner_service() {
    let (inner, remote) = echo();
    remote.release(1);
    let service = ControllerLayer::new(one_slot(1)).layer(inner);
    assert_eq!(service.oneshot(7).await, Ok(7));
    assert_eq!(remote.seen.calls(), 1);
}

// ER-004: the inner service's error arrives unchanged in `Error::Task`
#[tokio::test]
async fn an_inner_error_arrives_as_a_task_error() {
    let (inner, remote) = echo();
    remote.release(1);
    let limit = one_slot(1);
    let events = record(&limit);
    let service = ControllerService::new(limit, inner);
    assert_eq!(
        service.oneshot(0).await,
        Err(Error::Task("zero is refused"))
    );
    assert_eq!(outcomes(&events), [JobOutcome::Failed]);
}

// RS-014: an inner readiness failure is the job's own failure, and frees the slot
#[tokio::test]
async fn an_inner_readiness_error_arrives_as_a_task_error() {
    let (inner, remote) = echo();
    let limit = one_slot(1);
    let service = ControllerService::new(limit.clone(), inner.failing_readiness("not ready"));
    assert_eq!(service.oneshot(7).await, Err(Error::Task("not ready")));
    assert_eq!(remote.seen.calls(), 0);
    assert_eq!(limit.snapshot().in_flight, 0);
}

// RS-014: admission happens in the response future, so `poll_ready` never waits
// and never reserves the inner service
#[tokio::test]
async fn poll_ready_is_ready_while_the_controller_is_full() {
    let (inner, remote) = echo();
    let limit = one_slot(0);
    let mut service = ControllerService::new(limit.clone(), inner);

    let mut first = Box::pin(service.ready().await.unwrap().call(1));
    assert!(poll!(first.as_mut()).is_pending());
    assert_eq!(limit.snapshot().in_flight, 1);
    let ready_polls = remote.seen.ready_polls();

    // The only slot is taken and nothing may queue, yet the service is ready.
    let ready = poll!(std::future::poll_fn(|cx| service.poll_ready(cx)));
    assert_eq!(ready, std::task::Poll::Ready(Ok(())));
    assert_eq!(remote.seen.ready_polls(), ready_polls);

    // QA-002: the refusal is the response, at once.
    assert_eq!(service.call(2).await, Err(Error::QueueFull));
    assert_eq!(remote.seen.calls(), 1);

    remote.release(1);
    assert_eq!(first.await, Ok(1));
}

// RS-014: a queued request holds no inner readiness and has not been called
#[tokio::test]
async fn the_inner_service_is_not_touched_before_admission() {
    let (inner, remote) = echo();
    let limit = one_slot(4);
    let mut service = ControllerService::new(limit.clone(), inner);

    let mut first = Box::pin(service.call(1));
    assert!(poll!(first.as_mut()).is_pending());
    let mut second = Box::pin(service.call(2));
    assert!(poll!(second.as_mut()).is_pending());
    assert!(poll!(second.as_mut()).is_pending());

    let now = limit.snapshot();
    assert_eq!((now.in_flight, now.queued), (1, 1));
    assert_eq!((remote.seen.ready_polls(), remote.seen.calls()), (1, 1));

    // RC-005: finishing the first admits the second, and only then is the inner
    // service asked for readiness and called.
    remote.release(2);
    assert_eq!(first.await, Ok(1));
    assert_eq!(second.await, Ok(2));
    assert_eq!((remote.seen.ready_polls(), remote.seen.calls()), (2, 2));
}

// RC-001: at most N requests are inside the inner service, whatever is submitted
#[tokio::test]
async fn the_inner_service_never_sees_more_than_the_limit() {
    let (inner, mut remote) = echo();
    let limit = RateController::builder(2).max_queued(8).build().unwrap();
    let service = ControllerService::new(limit.clone(), inner);

    let requests = tokio::spawn(join_all((1..=6).map(|n| service.clone().oneshot(n))));
    remote.started().await;
    remote.started().await;
    let now = limit.snapshot();
    assert_eq!((now.in_flight, now.queued), (2, 4));
    assert_eq!(remote.seen.running(), 2);

    remote.release(6);
    let results = requests.await.unwrap();
    assert_eq!(results, (1..=6).map(Ok).collect::<Vec<_>>());
    assert_eq!(remote.seen.peak(), 2);
}

// QA-004: with a waiting overflow the response future waits for room instead of failing
#[tokio::test]
async fn a_waiting_overflow_turns_a_full_queue_into_waiting() {
    let (inner, remote) = echo();
    let limit = RateController::builder(1)
        .max_queued(0)
        .overflow(Overflow::Wait { max_waiting: 1 })
        .build()
        .unwrap();
    let mut service = ControllerService::new(limit.clone(), inner);

    let mut first = Box::pin(service.call(1));
    assert!(poll!(first.as_mut()).is_pending());
    let mut waiting = Box::pin(service.call(2));
    assert!(poll!(waiting.as_mut()).is_pending());
    assert_eq!(limit.snapshot().waiting_for_queue, 1);
    // QA-005: one more than the waiting room holds is refused.
    assert_eq!(service.call(3).await, Err(Error::WaitingRoomFull));

    remote.release(2);
    assert_eq!(first.await, Ok(1));
    assert_eq!(waiting.await, Ok(2));
}

// RC-014: a closed controller refuses in the response, and the inner service is not called
#[tokio::test]
async fn a_closed_controller_refuses_every_request() {
    let (inner, remote) = echo();
    let limit = one_slot(1);
    let mut service = ControllerService::new(limit.clone(), inner);
    limit.close(Shutdown::Drain);
    limit.closed().await;

    assert!(service.ready().await.is_ok());
    assert_eq!(service.call(1).await, Err(Error::Closed));
    assert_eq!(remote.seen.calls(), 0);
}

// QA-008, QA-014: each stage timeout of the controller reaches the caller with its stage
#[tokio::test(start_paused = true)]
async fn the_controller_timeouts_name_their_stage() {
    let (inner, remote) = echo();
    let limit = RateController::builder(1)
        .max_queued(1)
        .queue_wait_timeout(Duration::from_secs(1))
        .execution_timeout(Duration::from_secs(5))
        .build()
        .unwrap();
    let service = ControllerService::new(limit.clone(), inner);
    let start = Instant::now();

    let (running, queued) = tokio::join!(service.clone().oneshot(1), service.oneshot(2));
    assert_eq!(
        queued,
        Err(Error::TimedOut {
            stage: TimeoutStage::QueueWait
        })
    );
    assert_eq!(
        running,
        Err(Error::TimedOut {
            stage: TimeoutStage::Execution
        })
    );
    assert_eq!(start.elapsed(), Duration::from_secs(5));
    // The queued request never reached the inner service; the running one was dropped.
    assert_eq!(remote.seen.calls(), 1);
    assert_eq!(remote.seen.dropped_while_running(), 1);
    assert_eq!(limit.snapshot().in_flight, 0);
}

// RS-014: the layer is generic over every controller; here a start-rate limit
#[tokio::test(start_paused = true)]
async fn a_throughput_controller_paces_the_inner_service() {
    let pace =
        ThroughputController::builder(2, Duration::from_secs(1), ThroughputStrategy::FixedWindow)
            .max_queued(8)
            .build()
            .unwrap();
    let service = ServiceBuilder::new()
        .layer(ControllerLayer::new(pace))
        .service_fn(|n: u32| async move { Ok::<_, Infallible>(n) });
    let start = Instant::now();
    let results = join_all((0..5).map(|n| service.clone().oneshot(n))).await;
    assert_eq!(results, (0..5).map(Ok).collect::<Vec<_>>());
    // Five starts at two per second: the fifth starts in the third window.
    assert_eq!(start.elapsed(), Duration::from_secs(2));
}

// The tower recipe of integrations.md: the controller outside, tower's timeout inside
#[tokio::test(start_paused = true)]
async fn an_inner_tower_timeout_counts_execution_only() {
    async fn lookup<C: Controller>(limit: C, wait: Duration) -> Result<u8, Error<BoxError>> {
        let service = ServiceBuilder::new()
            .layer(ControllerLayer::new(limit))
            .timeout(Duration::from_secs(2))
            .service_fn(move |address: String| async move {
                tokio::time::sleep(wait).await;
                u8::try_from(address.len()).map_err(BoxError::from)
            });
        service.oneshot("here".to_owned()).await
    }
    let limit = one_slot(1);
    assert_eq!(
        lookup(limit.clone(), Duration::from_secs(1)).await.unwrap(),
        4
    );

    let start = Instant::now();
    let Err(Error::Task(error)) = lookup(limit.clone(), Duration::from_secs(3)).await else {
        panic!("the inner timeout fails the job");
    };
    assert!(error.is::<tower::timeout::error::Elapsed>());
    assert_eq!(start.elapsed(), Duration::from_secs(2));
    assert_eq!(limit.snapshot().in_flight, 0);
}

// The axum recipe of integrations.md: an infallible inner service gives `Error<Infallible>`
#[tokio::test]
async fn an_infallible_inner_service_only_fails_with_limitful_errors() {
    fn handle(error: &Error<Infallible>) -> u16 {
        match error {
            Error::QueueFull | Error::WaitingRoomFull => 429,
            _ => 503,
        }
    }
    let limit = one_slot(0);
    let mut service = ControllerLayer::new(limit.clone()).layer(service_fn(|()| async {
        std::future::pending::<()>().await;
        Ok::<_, Infallible>("never")
    }));
    let mut busy = std::pin::pin!(service.call(()));
    assert!(poll!(busy.as_mut()).is_pending());
    let refused = service.call(()).await.unwrap_err();
    assert_eq!(handle(&refused), 429);
    limit.close(Shutdown::CancelPending);
    assert_eq!(handle(&service.call(()).await.unwrap_err()), 503);
}

// OB-001: one request is one job in the controller's events
#[tokio::test]
async fn a_request_is_one_job_in_the_events() {
    let (inner, remote) = echo();
    remote.release(1);
    let limit = one_slot(1);
    let events = record(&limit);
    ControllerService::new(limit, inner)
        .oneshot(3)
        .await
        .unwrap();
    let kinds: Vec<_> = events
        .lock()
        .unwrap()
        .iter()
        .filter_map(|event| match event {
            ControllerEvent::JobStarted { .. } => Some("started"),
            ControllerEvent::JobFinished { .. } => Some("finished"),
            ControllerEvent::JobQueued { .. } | ControllerEvent::JobRejected { .. } => {
                Some("unexpected")
            }
            _ => None,
        })
        .collect();
    assert_eq!(kinds, ["started", "finished"]);
}

#[test]
fn the_wrapped_service_can_be_reached() {
    let limit = one_slot(1);
    let mut service = ControllerService::new(limit, 5_u8);
    assert_eq!(*service.get_ref(), 5);
    *service.get_mut() = 6;
    assert_eq!(service.into_inner(), 6);
    assert!(format!("{:?}", ControllerLayer::new(one_slot(3))).contains("ControllerLayer"));
}
