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
//! An inner service that cannot fail gives `Error<Infallible>`.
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

#![forbid(unsafe_code)]

use std::task::{Context, Poll};

use limitful::{Controller, Error, Run};
use tower::{Layer, Service, util::Oneshot};

// The example of the README is compiled and run as a test.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
struct ReadmeExamples;

/// Puts every service it wraps behind one controller.
///
/// The layer holds a handle to the controller, so all services made by it, and
/// all their clones, share the controller's slots and queue. `C` is any Limitful
/// controller, for example [`RateController`](limitful::RateController) or
/// [`ThroughputController`](limitful::ThroughputController).
///
/// The limit is the controller's, so the layer takes a controller and not a
/// number:
///
/// ```compile_fail
/// let layer = limitful_tower::ControllerLayer::new(8_usize);
/// ```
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
