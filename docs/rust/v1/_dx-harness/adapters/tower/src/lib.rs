use limitful::{Controller, Error, Run};
use std::task::{Context, Poll};
use tower::{BoxError, Layer, Service, util::Oneshot};

/// `Error<BoxError>` as a `std::error::Error`, for tower's boxing layers outside the layer.
#[derive(Debug)]
pub struct ControllerError(Error<BoxError>);
impl ControllerError {
    pub fn get_ref(&self) -> &Error<BoxError> {
        todo!()
    }
    pub fn into_inner(self) -> Error<BoxError> {
        todo!()
    }
}
impl From<Error<BoxError>> for ControllerError {
    fn from(_: Error<BoxError>) -> Self {
        todo!()
    }
}
impl From<ControllerError> for Error<BoxError> {
    fn from(_: ControllerError) -> Self {
        todo!()
    }
}
impl std::fmt::Display for ControllerError {
    fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        todo!()
    }
}
impl std::error::Error for ControllerError {}

#[derive(Clone)]
pub struct ControllerLayer<C>(C);
impl<C: Controller> ControllerLayer<C> {
    pub fn new(_controller: C) -> Self {
        todo!()
    }
}
impl<C: Controller, S> Layer<S> for ControllerLayer<C> {
    type Service = ControllerService<C, S>;
    fn layer(&self, _: S) -> Self::Service {
        todo!()
    }
}

#[derive(Clone)]
pub struct ControllerService<C, S>(C, S);
impl<C: Controller, S: Service<R> + Clone, R> Service<R> for ControllerService<C, S> {
    type Response = S::Response;
    type Error = Error<S::Error>;
    type Future = Run<Oneshot<S, R>>;
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        todo!()
    }
    fn call(&mut self, _: R) -> Self::Future {
        todo!()
    }
}
