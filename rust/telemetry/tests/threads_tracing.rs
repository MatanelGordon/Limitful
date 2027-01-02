//! The `tracing` listener on a multi-threaded runtime (review R09b-10).
//!
//! Events are delivered on the worker threads, so the capture is the global
//! subscriber of this test binary: the file holds one test.
#![cfg(feature = "tracing")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    convert::Infallible,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use common::capture::{Capture, text};
use limitful::{RateController, Shutdown};
use limitful_telemetry::tracing::controller_listener;
use tracing::Instrument;

const REQUESTS: usize = 200;
/// The time limit of each wait: a deadlock fails the test, it does not hang it.
const LIMIT: Duration = Duration::from_secs(60);

// OB-001, D-092, review R09b-10: on four worker threads, with every request in a
// span of its own, each event is traced once, as a root, and the listener never
// panics
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_multi_threaded_run_traces_every_event_once_as_a_root() {
    let capture = Capture::default();
    tracing::subscriber::set_global_default(capture.clone())
        .expect("the only global subscriber of this binary");
    let limit = RateController::builder(4)
        .name("threads")
        .on_event(controller_listener())
        .build()
        .unwrap();
    let delivered = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&delivered);
    limit
        .subscribe(move |_| {
            count.fetch_add(1, Ordering::SeqCst);
        })
        .detach();

    let requests: Vec<_> = (0..REQUESTS)
        .map(|_| {
            let limit = limit.clone();
            tokio::spawn(async move {
                let job = limit.run(async {
                    tokio::task::yield_now().await;
                    Ok::<_, Infallible>(())
                });
                job.instrument(tracing::info_span!("request")).await
            })
        })
        .collect();
    let all = async {
        for request in requests {
            request.await.unwrap().unwrap();
        }
    };
    tokio::time::timeout(LIMIT, all).await.expect("no deadlock");
    limit.close(Shutdown::Drain);
    tokio::time::timeout(LIMIT, limit.closed())
        .await
        .expect("the controller closes");

    let traced: Vec<_> = capture
        .all()
        .into_iter()
        .filter(|event| event.fields.get("controller_id") == Some(&text("threads")))
        .collect();
    // Queued or not, each request starts and finishes: at least two events.
    assert!(traced.len() >= 2 * REQUESTS, "{}", traced.len());
    assert_eq!(traced.len(), delivered.load(Ordering::SeqCst));
    assert!(traced.iter().all(|event| event.span.is_none()));
    assert_eq!(limit.snapshot().listener_panics, 0);
}
