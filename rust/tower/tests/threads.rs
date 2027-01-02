//! The layer on a multi-threaded runtime (review R09b-10).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::{convert::Infallible, time::Duration};

use limitful::RateController;
use limitful_tower::{ControllerError, ControllerLayer};
use tower::{ServiceBuilder, ServiceExt};

const REQUESTS: u32 = 4_000;
/// The time limit of each request: one that hangs fails the test.
const LIMIT: Duration = Duration::from_secs(30);

// Review R09b-10: on four worker threads, with a third of the requests aborted
// at arbitrary points, under `timeout` and over `buffer` and
// `concurrency_limit`: no request hangs, every answer is its own, and no slot
// and no place in the queue is lost
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn aborted_requests_on_many_threads_lose_no_slot() {
    // Room for every request: none is refused, so each one answers or was aborted.
    let limit = RateController::builder(3)
        .max_queued(10_000)
        .build()
        .unwrap();
    let service = ServiceBuilder::new()
        .timeout(Duration::from_secs(60))
        .map_err(ControllerError::from)
        .layer(ControllerLayer::new(limit.clone()))
        .buffer(4)
        .concurrency_limit(2)
        .service_fn(|n: u32| async move {
            for _ in 0..n % 4 {
                tokio::task::yield_now().await;
            }
            Ok::<_, Infallible>(n)
        });

    let mut requests = Vec::new();
    for n in 0..REQUESTS {
        let request = tokio::spawn(service.clone().oneshot(n));
        if n % 3 == 0 {
            if n % 2 == 0 {
                tokio::task::yield_now().await;
            }
            request.abort();
        }
        requests.push((n, request));
    }
    let mut answered = 0;
    for (n, request) in requests {
        let ended = tokio::time::timeout(LIMIT, request).await;
        match ended.expect("no request hangs") {
            Ok(answer) => {
                assert_eq!(answer.unwrap(), n);
                answered += 1;
            }
            Err(aborted) => assert!(aborted.is_cancelled() && n % 3 == 0, "{n}: {aborted}"),
        }
    }
    // Only the aborted third may be missing.
    assert!(answered >= REQUESTS - REQUESTS.div_ceil(3), "{answered}");

    let after = limit.snapshot();
    assert_eq!((after.in_flight, after.queued), (0, 0));
}
