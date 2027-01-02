//! The layer among tower's own layers, on either side of it.
//!
//! `timeout`, `buffer` and `load_shed` box the error of the service they wrap,
//! and need it to convert into a `BoxError`. Inside the layer they make the
//! inner error a `BoxError`; outside it they need `ControllerError`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::{
    convert::Infallible,
    future::{Future, Ready, pending, ready},
    task::{Context, Poll},
    time::Duration,
};

use limitful::{Error, RateController, Shutdown};
use limitful_tower::{ControllerError, ControllerLayer};
use tokio::time::Instant;
use tower::{
    BoxError, Service, ServiceBuilder, ServiceExt, load_shed::error::Overloaded,
    timeout::error::Elapsed,
};

const OUTER: Duration = Duration::from_secs(5);
const INNER: Duration = Duration::from_secs(2);

fn limit(concurrency: usize, max_queued: usize) -> RateController {
    RateController::builder(concurrency)
        .max_queued(max_queued)
        .build()
        .unwrap()
}

/// No test here may hang. Time is paused, so a stack that never answers fails
/// as soon as the runtime is idle.
async fn within<T>(work: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(3_600), work)
        .await
        .expect("the stack answers")
}

/// The controller's own outcome, found again behind the outer layers.
fn controller_error(error: BoxError) -> Error<BoxError> {
    error
        .downcast::<ControllerError>()
        .expect("the layer's error, not an outer layer's")
        .into_inner()
}

// RS-014: the tower recipe of integrations.md, under an outer tower timeout
#[tokio::test(start_paused = true)]
async fn the_recipe_sits_under_an_outer_timeout() {
    let service = ServiceBuilder::new()
        .timeout(OUTER)
        .map_err(ControllerError::from)
        .layer(ControllerLayer::new(limit(1, 0)))
        .timeout(INNER)
        .service_fn(|n: u32| async move { Ok::<_, Infallible>(n) });
    assert_eq!(within(service.oneshot(7)).await.unwrap(), 7);
}

// RS-014: over an inner error that is a `std::error::Error`, nothing is converted
#[tokio::test(start_paused = true)]
async fn an_outer_timeout_needs_no_conversion_over_a_std_error() {
    let service = ServiceBuilder::new()
        .timeout(OUTER)
        .layer(ControllerLayer::new(limit(1, 0)))
        .service_fn(|()| pending::<Result<(), Infallible>>());
    let error = within(service.oneshot(())).await.unwrap_err();
    assert!(error.is::<Elapsed>());
}

// RS-014, QA-009: an outer timeout also counts the time in the queue, and the
// request it gives up on leaves the queue
#[tokio::test(start_paused = true)]
async fn an_outer_timeout_counts_the_time_in_the_queue() {
    let limit = limit(1, 4);
    let _busy = limit.spawn(pending::<Result<(), Infallible>>());
    let service = ServiceBuilder::new()
        .timeout(OUTER)
        .map_err(ControllerError::from)
        .layer(ControllerLayer::new(limit.clone()))
        .timeout(INNER)
        .service_fn(|n: u32| async move { Ok::<_, Infallible>(n) });

    let start = Instant::now();
    let error = within(service.oneshot(7)).await.unwrap_err();
    assert!(error.is::<Elapsed>(), "the outer timeout's own error");
    assert_eq!(start.elapsed(), OUTER);
    assert_eq!(limit.snapshot().queued, 0);
}

// ER-004: behind the outer timeout, the inner timeout is still the task's error
#[tokio::test(start_paused = true)]
async fn an_inner_timeout_is_a_task_error_behind_the_outer_one() {
    let limit = limit(1, 0);
    let service = ServiceBuilder::new()
        .timeout(OUTER)
        .map_err(ControllerError::from)
        .layer(ControllerLayer::new(limit.clone()))
        .timeout(INNER)
        .service_fn(|()| pending::<Result<(), Infallible>>());

    let start = Instant::now();
    let error = within(service.oneshot(())).await.unwrap_err();
    assert_eq!(start.elapsed(), INNER);
    let Error::Task(inner) = controller_error(error) else {
        panic!("the inner timeout fails the job");
    };
    assert!(inner.is::<Elapsed>());
    assert_eq!(limit.snapshot().in_flight, 0);
}

// ER-003: a refusal keeps its variant behind the outer layers
#[tokio::test(start_paused = true)]
async fn a_refusal_keeps_its_variant_behind_an_outer_timeout() {
    let limit = limit(1, 0);
    let _busy = limit.spawn(pending::<Result<(), Infallible>>());
    let service = ServiceBuilder::new()
        .timeout(OUTER)
        .map_err(ControllerError::from)
        .layer(ControllerLayer::new(limit))
        .timeout(INNER)
        .service_fn(|n: u32| async move { Ok::<_, Infallible>(n) });

    let start = Instant::now();
    let error = within(service.oneshot(7)).await.unwrap_err();
    assert!(matches!(controller_error(error), Error::QueueFull));
    assert_eq!(start.elapsed(), Duration::ZERO);
}

/// A service without `Clone`, as a client that owns its connection is.
struct Connection {
    served: u32,
}

impl Service<u32> for Connection {
    type Response = u32;
    type Error = Infallible;
    type Future = Ready<Result<u32, Infallible>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: u32) -> Self::Future {
        self.served += 1;
        ready(Ok(request + self.served))
    }
}

// RS-014: a `Buffer` inside gives the layer the `Clone` it needs, and one outside
// takes the layer's error
#[tokio::test(start_paused = true)]
async fn the_layer_sits_between_two_buffers() {
    let limit = limit(2, 2);
    let service = ServiceBuilder::new()
        .buffer(4)
        .map_err(ControllerError::from)
        .layer(ControllerLayer::new(limit.clone()))
        .buffer(4)
        .service(Connection { served: 0 });

    assert_eq!(within(service.clone().oneshot(10)).await.unwrap(), 11);
    assert_eq!(within(service.clone().oneshot(10)).await.unwrap(), 12);

    limit.close(Shutdown::Drain);
    let error = within(service.oneshot(10)).await.unwrap_err();
    assert!(matches!(controller_error(error), Error::Closed));
}

// RS-014: `load_shed` inside sheds when the inner service is busy, as a task error;
// outside it has nothing to shed, because the layer is always ready
#[tokio::test(start_paused = true)]
async fn the_layer_sits_between_two_load_sheds() {
    let limit = limit(2, 0);
    let (release, held) = tokio::sync::watch::channel(false);
    let service = ServiceBuilder::new()
        .load_shed()
        .map_err(ControllerError::from)
        .layer(ControllerLayer::new(limit.clone()))
        .load_shed()
        .concurrency_limit(1)
        .service_fn(move |n: u32| {
            let mut held = held.clone();
            async move {
                held.wait_for(|released| *released).await.ok();
                Ok::<_, Infallible>(n)
            }
        });

    let first = tokio::spawn(service.clone().oneshot(1));
    tokio::task::yield_now().await;
    assert_eq!(limit.snapshot().in_flight, 1);

    // The controller admits the second request; the inner limit of one sheds it.
    let error = within(service.clone().oneshot(2)).await.unwrap_err();
    let Error::Task(inner) = controller_error(error) else {
        panic!("the inner load shed fails the job");
    };
    assert!(inner.is::<Overloaded>());
    assert_eq!(limit.snapshot().in_flight, 1);

    release.send(true).unwrap();
    assert_eq!(within(first).await.unwrap().unwrap(), 1);
    assert_eq!(within(service.oneshot(3)).await.unwrap(), 3);
}

// RS-014: all three on both sides at once
#[tokio::test(start_paused = true)]
async fn the_layer_sits_between_all_three_on_both_sides() {
    let limit = limit(1, 1);
    let service = ServiceBuilder::new()
        .buffer(4)
        .load_shed()
        .timeout(OUTER)
        .map_err(ControllerError::from)
        .layer(ControllerLayer::new(limit.clone()))
        .timeout(INNER)
        .load_shed()
        .buffer(4)
        .service(Connection { served: 0 });

    assert_eq!(within(service.clone().oneshot(1)).await.unwrap(), 2);

    limit.close(Shutdown::Drain);
    let error = within(service.oneshot(1)).await.unwrap_err();
    assert!(matches!(controller_error(error), Error::Closed));
}

// The recipe of integrations.md for layers on both sides, as the page has it
#[tokio::test(start_paused = true)]
async fn the_page_s_recipe_for_both_sides_runs() {
    async fn measure(limit: RateController, address: String) -> Result<usize, String> {
        let service = ServiceBuilder::new()
            .timeout(Duration::from_secs(5)) // outside: queueing and running together
            .map_err(ControllerError::from) // Error<BoxError> becomes a std error
            .layer(ControllerLayer::new(limit))
            .timeout(Duration::from_secs(2)) // inside: running only; its error is a BoxError
            .service_fn(|address: String| async move { Ok::<_, Infallible>(address.len()) });

        let outcome: Result<usize, BoxError> = service.oneshot(address).await;
        outcome.map_err(|error| match error.downcast::<ControllerError>() {
            // The controller's outcome is still there, with its variant.
            Ok(error) => match error.into_inner() {
                Error::QueueFull => "busy, try again later".to_owned(),
                Error::Task(inner) => format!("the lookup failed: {inner}"),
                other => format!("not done: {other}"),
            },
            // An outer layer's own error, such as the outer timeout's `Elapsed`.
            Err(other) => format!("gave up: {other}"),
        })
    }

    let open = limit(1, 0);
    assert_eq!(
        within(measure(open.clone(), "here".to_owned())).await,
        Ok(4)
    );

    let _busy = open.spawn(pending::<Result<(), Infallible>>());
    assert_eq!(
        within(measure(open, "here".to_owned())).await,
        Err("busy, try again later".to_owned())
    );

    let queued = limit(1, 1);
    let _busy = queued.spawn(pending::<Result<(), Infallible>>());
    assert_eq!(
        within(measure(queued, "here".to_owned())).await,
        Err("gave up: request timed out".to_owned())
    );
}
