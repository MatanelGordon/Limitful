# limitful-tower

A [tower](https://crates.io/crates/tower) `Layer` that puts a
[Limitful](https://crates.io/crates/limitful) controller in front of a
`Service`, for axum, tonic, hyper and anything else built on tower.

Every request becomes one job of the controller: it waits in the controller's
bounded queue, runs once admitted, and holds its slot until the response is
ready.

```toml
[dependencies]
limitful = "0.1"
limitful-tower = "0.1"
tokio = { version = "1", features = ["macros", "rt"] }
tower = { version = "0.5", features = ["util"] }
```

```rust
use limitful::{Error, RateController};
use limitful_tower::ControllerLayer;
use tower::{BoxError, ServiceBuilder, ServiceExt};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // At most 8 lookups in flight; up to 100 more wait.
    let limit = RateController::builder(8).max_queued(100).build()?;
    let geocode = ServiceBuilder::new()
        .layer(ControllerLayer::new(limit))
        .service_fn(|address: String| async move { Ok::<_, BoxError>(address.len()) });

    match geocode.oneshot("1 Main Street".to_owned()).await {
        Ok(length) => assert_eq!(length, 13),
        Err(Error::QueueFull) => eprintln!("busy, try again later"),
        Err(error) => eprintln!("failed: {error}"),
    }
    Ok(())
}
```

## What to know

- **`poll_ready` is always ready.** Admission happens inside the response
  future. A full queue fails the request at once with `Error::QueueFull`, or
  makes it wait for room if the controller was built with `Overflow::Wait`.
- **The inner service is touched only after admission.** A request waiting in
  the queue reserves nothing in the inner service.
- **The error is `limitful::Error<S::Error>`.** The inner service's error
  arrives unchanged in `Error::Task`; every other variant is the controller's
  own outcome. In axum, turn it into a response with `HandleErrorLayer`. As a
  layer of a tonic server, add `.map_err(..)` to a `tonic::Status` directly
  outside the `ControllerLayer`: tonic resets the stream for any other error.
- **Under tower's `timeout`, `buffer` or `load_shed`.** These need an error that
  converts into a `BoxError`. That holds while the inner error is an error type
  of yours. When it is itself a `BoxError`, because one of those layers is also
  inside, add `.map_err(ControllerError::from)` directly outside the
  `ControllerLayer`; `ControllerError` gives the controller's error back with
  `into_inner`.
- **Dropping the response future cancels the request.** A queued request is
  removed and never runs; a running one is dropped and its slot is released.
- **Clones share one budget.** Every service made by one layer, and every clone
  of it, is behind the same controller.
- **Any `Controller` fits.** A `RateController`, a `ThroughputController`, or
  the handle of one group, `tenants.group(key)`. A `DynamicGroupController`
  itself does not: a layer has no key to name the group with. Choose the group
  from each request in a middleware of your own.

## Minimum Rust version

1.86, the same as `limitful`.
