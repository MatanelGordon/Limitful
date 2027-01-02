//! The service's error in the form tower's boxing layers take.

use std::{error::Error as StdError, fmt};

use limitful::Error;
use tower::BoxError;

/// The error of a [`ControllerService`](crate::ControllerService) whose inner
/// error is a [`BoxError`], as a [`std::error::Error`].
///
/// tower's `timeout`, `buffer` and `load_shed` accept a service only if its
/// error converts into a [`BoxError`]. `limitful::Error<E>` does when `E` is an
/// error type of yours. It does not when `E` is itself a [`BoxError`], which is
/// what those same layers produce, because a `BoxError` is not a
/// [`std::error::Error`]. To put one of them **outside** a
/// [`ControllerLayer`](crate::ControllerLayer) that has a boxing layer inside,
/// convert the error in between:
///
/// ```
/// use limitful::{Error, RateController};
/// use limitful_tower::{ControllerError, ControllerLayer};
/// use std::{convert::Infallible, time::Duration};
/// use tower::{BoxError, ServiceBuilder, ServiceExt};
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let limit = RateController::builder(8).max_queued(100).build()?;
/// let service = ServiceBuilder::new()
///     .timeout(Duration::from_secs(5)) // outside: queueing and running together
///     .map_err(ControllerError::from) // Error<BoxError> becomes a std error
///     .layer(ControllerLayer::new(limit))
///     .timeout(Duration::from_secs(2)) // inside: running only; its error is a BoxError
///     .service_fn(|address: String| async move { Ok::<_, Infallible>(address.len()) });
///
/// let outcome: Result<usize, BoxError> = service.oneshot("1 Main Street".to_owned()).await;
/// match outcome {
///     Ok(length) => assert_eq!(length, 13),
///     // The controller's outcome is still there, with its variant.
///     Err(error) => match error.downcast::<ControllerError>() {
///         Ok(error) => match error.into_inner() {
///             Error::QueueFull => eprintln!("busy, try again later"),
///             Error::Task(inner) => eprintln!("the lookup failed: {inner}"),
///             other => eprintln!("not done: {other}"),
///         },
///         // An outer layer's own error, such as the outer timeout's `Elapsed`.
///         Err(other) => eprintln!("gave up: {other}"),
///     },
/// }
/// # Ok(())
/// # }
/// ```
///
/// It displays as the error it holds, and its
/// [`source`](std::error::Error::source) is the inner service's error.
#[derive(Debug)]
pub struct ControllerError(Error<BoxError>);

impl ControllerError {
    /// The controller's error.
    #[must_use]
    pub fn get_ref(&self) -> &Error<BoxError> {
        &self.0
    }

    /// Takes the controller's error back, unchanged.
    #[must_use]
    pub fn into_inner(self) -> Error<BoxError> {
        self.0
    }
}

impl From<Error<BoxError>> for ControllerError {
    fn from(error: Error<BoxError>) -> Self {
        Self(error)
    }
}

impl From<ControllerError> for Error<BoxError> {
    fn from(error: ControllerError) -> Self {
        error.0
    }
}

impl fmt::Display for ControllerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl StdError for ControllerError {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        source_of(&self.0)
    }
}

/// The cause that `limitful::Error` would name, were its `E` an error type.
fn source_of(error: &Error<BoxError>) -> Option<&(dyn StdError + 'static)> {
    match error {
        Error::Task(inner) => Some(&**inner),
        Error::BatchFailed { error, .. } => Some(&***error),
        // The last attempt's error is not a `std::error::Error` here, so its own
        // cause stands in for it.
        Error::RetryExhausted { errors, .. } => errors.last().and_then(source_of),
        _ => None,
    }
}
