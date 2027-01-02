use limitful::Controller;
use reqwest_middleware::{Middleware, Next};

/// The admission failure, so a caller can tell `QueueFull` from `TimedOut { stage }`.
#[derive(Debug)]
pub struct Rejected(pub limitful::Error<std::convert::Infallible>);
impl std::fmt::Display for Rejected {
    fn fmt(&self, _: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        todo!()
    }
}
impl std::error::Error for Rejected {}

pub struct ControllerMiddleware<C>(C);
impl<C: Controller> ControllerMiddleware<C> {
    pub fn new(_controller: C) -> Self {
        todo!()
    }
}
#[async_trait::async_trait]
impl<C: Controller> Middleware for ControllerMiddleware<C> {
    async fn handle(
        &self,
        _: reqwest::Request,
        _: &mut http::Extensions,
        _: Next<'_>,
    ) -> reqwest_middleware::Result<reqwest::Response> {
        todo!()
    }
}
