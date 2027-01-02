//! The axum recipe of `integrations.md`, against the real `Router`: the layer on
//! a group of routes, with `HandleErrorLayer` turning refusals into responses.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::{convert::Infallible, sync::Arc};

use axum::{
    Router,
    body::Body,
    error_handling::HandleErrorLayer,
    http::{HeaderValue, Request, StatusCode, header::RETRY_AFTER},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use futures::poll;
use limitful::{Error, RateController, Shutdown};
use limitful_tower::ControllerLayer;
use tokio::sync::Semaphore;
use tower::{ServiceBuilder, ServiceExt};

async fn rejected(error: Error<Infallible>) -> Response {
    match error {
        Error::QueueFull | Error::WaitingRoomFull => {
            let mut response = (StatusCode::TOO_MANY_REQUESTS, "slow down").into_response();
            response
                .headers_mut()
                .insert(RETRY_AFTER, HeaderValue::from_static("1"));
            response
        }
        other => (StatusCode::SERVICE_UNAVAILABLE, other.to_string()).into_response(),
    }
}

/// `/exports` is limited and waits for a permit of `gate`; `/health` is not limited.
fn app(limit: RateController, gate: Arc<Semaphore>) -> Router {
    let export = move || {
        let gate = Arc::clone(&gate);
        async move {
            gate.acquire().await.expect("never closed").forget();
            "exported"
        }
    };
    Router::new()
        .route("/exports", post(export))
        .route_layer(
            ServiceBuilder::new()
                .layer(HandleErrorLayer::new(rejected)) // outermost: turns Limitful errors into responses
                .layer(ControllerLayer::new(limit)),
        )
        .route("/health", get(|| async { "ok" }))
}

fn export() -> Request<Body> {
    Request::post("/exports").body(Body::empty()).unwrap()
}

fn one_slot() -> RateController {
    RateController::builder(1).max_queued(0).build().unwrap()
}

// RC-012: an admitted request reaches the handler and is one job of the controller
#[tokio::test]
async fn an_admitted_request_reaches_the_handler() {
    let limit = one_slot();
    let gate = Arc::new(Semaphore::new(1));
    let response = app(limit.clone(), gate).oneshot(export()).await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(limit.snapshot().in_flight, 0);
}

// QA-002: a full queue becomes 429 with Retry-After, and routes outside the layer are not limited
#[tokio::test]
async fn a_full_queue_becomes_too_many_requests() {
    let limit = one_slot();
    let gate = Arc::new(Semaphore::new(0));
    let app = app(limit.clone(), Arc::clone(&gate));

    let mut busy = Box::pin(app.clone().oneshot(export()));
    assert!(poll!(busy.as_mut()).is_pending());
    assert_eq!(limit.snapshot().in_flight, 1);

    let refused = app.clone().oneshot(export()).await.unwrap();
    assert_eq!(refused.status(), StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(refused.headers()[RETRY_AFTER], "1");

    let health = Request::get("/health").body(Body::empty()).unwrap();
    assert_eq!(app.oneshot(health).await.unwrap().status(), StatusCode::OK);

    gate.add_permits(1);
    assert_eq!(busy.await.unwrap().status(), StatusCode::OK);
}

// RS-007: when the client disconnects, axum drops the request future and the slot is free again
#[tokio::test]
async fn a_dropped_request_frees_its_slot() {
    let limit = one_slot();
    let gate = Arc::new(Semaphore::new(0));
    let app = app(limit.clone(), Arc::clone(&gate));

    let mut abandoned = Box::pin(app.clone().oneshot(export()));
    assert!(poll!(abandoned.as_mut()).is_pending());
    assert_eq!(limit.snapshot().in_flight, 1);
    drop(abandoned);
    assert_eq!(limit.snapshot().in_flight, 0);

    gate.add_permits(1);
    assert_eq!(
        app.oneshot(export()).await.unwrap().status(),
        StatusCode::OK
    );
}

// RC-014: a closed controller becomes 503
#[tokio::test]
async fn a_closed_controller_becomes_service_unavailable() {
    let limit = one_slot();
    let app = app(limit.clone(), Arc::new(Semaphore::new(1)));
    limit.close(Shutdown::Drain);
    let response = app.oneshot(export()).await.unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
}
