//! The handle of one group of a `DynamicGroupController` as the layer's
//! controller (review R09b-8).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::{convert::Infallible, sync::Arc, time::Duration};

use limitful::{DynamicGroupController, Error, GroupPolicy};
use limitful_tower::ControllerLayer;
use tokio::sync::Semaphore;
use tower::{ServiceBuilder, ServiceExt};

// DGC, review R09b-8: a group handle is a `Controller`, so the layer takes it,
// and the requests behind it share that group's limit and no other group's
#[tokio::test]
async fn a_group_handle_puts_its_group_in_front_of_a_service() {
    let tenants =
        DynamicGroupController::builder(|_: &&'static str| GroupPolicy::rate(1).max_queued(0))
            .idle_time_to_live(Duration::from_secs(60))
            .max_active_groups(4)
            .build()
            .unwrap();
    let gate = Arc::new(Semaphore::new(0));
    let service = |tenant| {
        let held = Arc::clone(&gate);
        ServiceBuilder::new()
            .layer(ControllerLayer::new(tenants.group(tenant)))
            .service_fn(move |()| {
                let held = Arc::clone(&held);
                async move {
                    held.acquire().await.unwrap().forget();
                    Ok::<_, Infallible>(tenant)
                }
            })
    };

    let first = tokio::spawn(service("a").oneshot(()));
    tokio::task::yield_now().await;
    assert_eq!(tenants.group("a").snapshot().in_flight, 1);
    // Tenant a's one slot is taken and its queue holds nothing.
    assert_eq!(service("a").oneshot(()).await, Err(Error::QueueFull));

    // Tenant b has a budget of its own.
    gate.add_permits(2);
    assert_eq!(service("b").oneshot(()).await, Ok("b"));
    assert_eq!(first.await.unwrap(), Ok("a"));
}
