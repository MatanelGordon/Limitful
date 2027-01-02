//! A [tower] [`Layer`] that puts a [Limitful](limitful) controller in front of a
//! [`Service`], for axum, tonic, hyper and anything else built on tower.
//!
//! Every request becomes one job of the controller: it waits in the controller's
//! bounded queue, runs once admitted, and holds its slot until the response is
//! ready.
//!
//! ```
//! use limitful::{Error, RateController};
//! use limitful_tower::ControllerLayer;
//! use tower::{BoxError, ServiceBuilder, ServiceExt};
//!
//! # #[tokio::main(flavor = "current_thread")]
//! # async fn main() -> Result<(), Box<dyn std::error::Error>> {
//! // At most 8 lookups in flight; up to 100 more wait.
//! let limit = RateController::builder(8).max_queued(100).build()?;
//! let geocode = ServiceBuilder::new()
//!     .layer(ControllerLayer::new(limit))
//!     .service_fn(|address: String| async move { Ok::<_, BoxError>(address.len()) });
//!
//! match geocode.oneshot("1 Main Street".to_owned()).await {
//!     Ok(length) => assert_eq!(length, 13),
//!     Err(Error::QueueFull) => eprintln!("busy, try again later"),
//!     Err(error) => eprintln!("failed: {error}"),
//! }
//! # Ok(())
//! # }
//! ```
//!
//! # Readiness and backpressure
//!
//! [`poll_ready`](Service::poll_ready) is always ready. Admission happens inside
//! the response future, so the controller's queue is the backpressure:
//!
//! - With the default [`Overflow::Reject`](limitful::Overflow::Reject), a request
//!   that finds the queue full fails at once with
//!   [`Error::QueueFull`]. Turn it into a response
//!   (`429`, `503`) where your framework handles service errors.
//! - With [`Overflow::Wait`](limitful::Overflow::Wait), the response future waits
//!   for room instead, up to the waiting room's bound.
//!
//! The inner service is not asked for readiness, and not called, before the
//! request is admitted. A request waiting in the queue therefore reserves nothing
//! in the inner service, such as a `Buffer` slot or a `ConcurrencyLimit` permit.
//! Once admitted, the request keeps its slot while the inner service becomes
//! ready and while it runs.
//!
//! The job is submitted when the response future is first polled, not when
//! [`call`](Service::call) returns it.
//!
//! # Errors
//!
//! The service's error is [`limitful::Error<S::Error>`](limitful::Error): the
//! inner service's error arrives unchanged in
//! [`Error::Task`], and every other variant is the
//! controller's own outcome, such as a full queue, a stage timeout or a shutdown.
//! An inner service that cannot fail gives `Error<Infallible>`. Where a tower
//! layer outside this one needs a boxed error, see
//! [Order of layers](#order-of-layers).
//!
//! A server answers a failed service in its own way. tonic turns the error of
//! a layer into a gRPC status only when the error is a `tonic::Status`, or has
//! one as a source; for any other error it resets the stream, and the client
//! sees no status and no message. So as a layer of a tonic server, put
//! `.map_err(..)` to a `Status` directly outside this layer.
//!
//! # Cancellation
//!
//! Dropping the response future cancels the request, as a server does when its
//! client disconnects. A queued request is removed and never reaches the inner
//! service. A running one is dropped at its current `.await`, and its slot is
//! released once it is gone.
//!
//! # Order of layers
//!
//! A tower `timeout` outside this layer also counts the time spent queued; inside
//! it counts execution only. The controller's own `queue_wait_timeout` and
//! `execution_timeout` report which stage expired.
//!
//! tower's `timeout`, `buffer` and `load_shed` box the error of the service they
//! wrap, and accept that service only if its error converts into a
//! [`BoxError`](tower::BoxError):
//!
//! - **Inside** this layer they need nothing. They make the inner error a
//!   `BoxError`, so the service's error is `limitful::Error<BoxError>`. A `Buffer`
//!   inside is also how a service that is not `Clone` gets behind the layer.
//! - **Outside** this layer they need nothing either while the inner error is an
//!   error type of yours, or `Infallible`: `limitful::Error<E>` is then a
//!   [`std::error::Error`].
//! - **On both sides**, the error in between is `limitful::Error<BoxError>`, which
//!   is not a `std::error::Error`. Add `.map_err(ControllerError::from)` directly
//!   outside this layer; [`ControllerError`] shows the stack and how to read the
//!   controller's outcome back.
//!
//! An outer `load_shed` has nothing to shed, because this layer is always ready:
//! the controller's bounded queue does that work and fails with
//! [`Error::QueueFull`].

#![forbid(unsafe_code)]

mod error;

use std::task::{Context, Poll};

pub use error::ControllerError;

use limitful::{Controller, Error, Run};
use tower::{Layer, Service, util::Oneshot};

// The example of the README is compiled and run as a test.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeExamples;

/// Puts every service it wraps behind one controller.
///
/// The layer holds a handle to the controller, so all services made by it, and
/// all their clones, share the controller's slots and queue. `C` is anything
/// that implements [`Controller`]: a
/// [`RateController`](limitful::RateController), a
/// [`ThroughputController`](limitful::ThroughputController), or the handle of
/// one group of a [`DynamicGroupController`](limitful::DynamicGroupController),
/// which its [`group`](limitful::DynamicGroupController::group) returns.
///
/// The limit is the controller's, so the layer takes a controller and not a
/// number:
///
/// ```compile_fail
/// let layer = limitful_tower::ControllerLayer::new(8_usize);
/// ```
///
/// # Dynamic groups
///
/// A `DynamicGroupController` itself is not a [`Controller`], because each of
/// its jobs names a group, and a layer has no key to name one with:
///
/// ```compile_fail
/// use limitful::{DynamicGroupController, GroupPolicy};
/// use limitful_tower::ControllerLayer;
/// use std::time::Duration;
///
/// let tenants = DynamicGroupController::builder(|_: &u64| GroupPolicy::rate(8).max_queued(100))
///     .idle_time_to_live(Duration::from_secs(600))
///     .max_active_groups(5_000)
///     .build()
///     .unwrap();
/// let layer = ControllerLayer::new(tenants); // which group?
/// ```
///
/// The handle of one group is a `Controller`, and puts that group in front of
/// a service:
///
/// ```
/// use limitful::{DynamicGroupController, GroupPolicy};
/// use limitful_tower::ControllerLayer;
/// use std::time::Duration;
///
/// let tenants = DynamicGroupController::builder(|_: &u64| GroupPolicy::rate(8).max_queued(100))
///     .idle_time_to_live(Duration::from_secs(600))
///     .max_active_groups(5_000)
///     .build()
///     .unwrap();
/// let layer = ControllerLayer::new(tenants.group(42)); // tenant 42's budget
/// # let _ = layer;
/// ```
///
/// To choose the group from each request, as a limit for each tenant does,
/// call the controller in a middleware of your own: the
/// [per-tenant recipe] shows it for axum.
///
/// [per-tenant recipe]: https://github.com/MatanelGordon/Limitful/blob/master/docs/rust/v1/dynamic-group-controller.md#per-tenant-concurrency-under-a-global-ceiling-in-axum
#[derive(Clone, Debug)]
pub struct ControllerLayer<C> {
    controller: C,
}

impl<C: Controller> ControllerLayer<C> {
    /// A layer that admits requests through `controller`.
    pub fn new(controller: C) -> Self {
        Self { controller }
    }
}

impl<C: Controller, S> Layer<S> for ControllerLayer<C> {
    type Service = ControllerService<C, S>;

    fn layer(&self, inner: S) -> Self::Service {
        ControllerService::new(self.controller.clone(), inner)
    }
}

/// Runs each request of the inner service as one job of a controller.
///
/// Made by [`ControllerLayer`], or directly with [`new`](Self::new). See the
/// [crate documentation](crate) for readiness, errors and cancellation.
#[derive(Clone, Debug)]
pub struct ControllerService<C, S> {
    controller: C,
    inner: S,
}

impl<C, S> ControllerService<C, S> {
    /// Puts `inner` behind `controller`.
    pub fn new(controller: C, inner: S) -> Self
    where
        C: Controller,
    {
        Self { controller, inner }
    }

    /// The inner service.
    pub fn get_ref(&self) -> &S {
        &self.inner
    }

    /// The inner service, mutably.
    pub fn get_mut(&mut self) -> &mut S {
        &mut self.inner
    }

    /// Takes the inner service back.
    pub fn into_inner(self) -> S {
        self.inner
    }
}

impl<C, S, R> Service<R> for ControllerService<C, S>
where
    C: Controller,
    S: Service<R> + Clone,
{
    type Response = S::Response;
    type Error = Error<S::Error>;
    type Future = Run<Oneshot<S, R>>;

    /// Always ready: the controller's queue, not readiness, is the backpressure.
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    /// Returns the job. Its first poll submits it, and the inner service is made
    /// ready and called once the controller admits it.
    fn call(&mut self, request: R) -> Self::Future {
        // The clone is made ready by the job itself, so the readiness of `self.inner`
        // is never taken and cannot be lost.
        self.controller
            .run(Oneshot::new(self.inner.clone(), request))
    }
}
