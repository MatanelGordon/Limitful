//! `ControllerError`: the layer's error as a `std::error::Error`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::{error::Error as StdError, fmt, sync::Arc};

use limitful::{Error, TimeoutStage};
use limitful_tower::ControllerError;
use tower::BoxError;

#[derive(Debug, PartialEq)]
struct GeoError(&'static str);

impl fmt::Display for GeoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "geocoder: {}", self.0)
    }
}

impl StdError for GeoError {}

fn task(message: &'static str) -> Error<BoxError> {
    Error::Task(BoxError::from(GeoError(message)))
}

/// The `GeoError` that `error` names as its cause.
fn cause(error: &ControllerError) -> Option<&GeoError> {
    error.source()?.downcast_ref()
}

// RS-014: what tower's boxing layers require of the error of the service they wrap
#[test]
fn it_converts_into_a_box_error() {
    fn assert_boxable<T: Into<BoxError> + StdError + Send + Sync + 'static>() {}
    assert_boxable::<ControllerError>();

    let boxed: BoxError = ControllerError::from(Error::QueueFull).into();
    let back = boxed.downcast::<ControllerError>().unwrap();
    assert!(matches!(back.get_ref(), Error::QueueFull));
    assert!(matches!(back.into_inner(), Error::QueueFull));
}

// ER-003: nothing of the controller's outcome is lost on the way in or out
#[test]
fn it_gives_the_controller_s_error_back_unchanged() {
    let stage = TimeoutStage::QueueWait;
    let wrapped = ControllerError::from(Error::TimedOut { stage });
    assert!(matches!(wrapped.get_ref(), Error::TimedOut { stage: s } if *s == stage));
    let back: Error<BoxError> = wrapped.into();
    assert!(matches!(back, Error::TimedOut { stage: s } if s == stage));

    let Error::Task(inner) = ControllerError::from(task("down")).into_inner() else {
        panic!("a task error");
    };
    assert_eq!(inner.downcast_ref(), Some(&GeoError("down")));
}

// ER-006: it reads as the controller's error does
#[test]
fn it_displays_as_the_error_it_holds() {
    let errors: [fn() -> Error<BoxError>; 4] = [
        || Error::QueueFull,
        || Error::Closed,
        || Error::TimedOut {
            stage: TimeoutStage::Execution,
        },
        || task("down"),
    ];
    for error in errors {
        assert_eq!(
            ControllerError::from(error()).to_string(),
            error().to_string()
        );
    }
    // A task error shows its own message, as it does in `limitful::Error`.
    assert_eq!(
        ControllerError::from(task("down")).to_string(),
        "geocoder: down"
    );
}

// ER-005: the inner service's error is the cause; the controller's own outcomes have none
#[test]
fn its_source_is_the_inner_service_s_error() {
    assert_eq!(
        cause(&ControllerError::from(task("down"))),
        Some(&GeoError("down"))
    );
    assert!(ControllerError::from(Error::QueueFull).source().is_none());
    assert!(ControllerError::from(Error::Closed).source().is_none());

    let batch = Error::BatchFailed {
        batch_id: "batch-1".to_owned(),
        error: Arc::new(BoxError::from(GeoError("batch"))),
    };
    assert_eq!(
        cause(&ControllerError::from(batch)),
        Some(&GeoError("batch"))
    );

    // The last attempt is the cause, as it is for `limitful::Error` itself.
    let exhausted = Error::RetryExhausted {
        errors: vec![task("first"), task("last")],
        ended_by: None,
    };
    assert_eq!(
        cause(&ControllerError::from(exhausted)),
        Some(&GeoError("last"))
    );
    let nothing_tried = Error::RetryExhausted {
        errors: Vec::new(),
        ended_by: Some(Box::new(Error::Closed)),
    };
    assert!(ControllerError::from(nothing_tried).source().is_none());
}
