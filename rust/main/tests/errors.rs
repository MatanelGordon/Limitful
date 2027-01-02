//! ER: what an `Error` is, what it says, what it keeps and how it nests.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::{collections::HashSet, error::Error as StdError, fmt, sync::Arc};

use limitful::{CancelStage, Error, TimeoutStage};

/// What `anyhow` prints for `{:#}`: each message of the chain, joined by a colon.
fn chain(error: &dyn StdError) -> String {
    let mut text = error.to_string();
    let mut next = error.source();
    while let Some(cause) = next {
        text = format!("{text}: {cause}");
        next = cause.source();
    }
    text
}

/// An application error with a cause of its own.
#[derive(Debug)]
struct Upload(std::io::Error);

impl fmt::Display for Upload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("upload failed")
    }
}

impl StdError for Upload {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        Some(&self.0)
    }
}

fn upload() -> Upload {
    Upload(std::io::Error::other("disk"))
}

// ER-003: every category is a variant of its own with a message of its
// own, and `is_rejection` is true for exactly the nine admission refusals
#[test]
fn every_category_can_be_told_apart() {
    let text = |text: &str| text.to_owned();
    let timed_out = |stage| Error::TimedOut { stage };
    let cancelled = |stage| Error::Cancelled { stage };
    let all: Vec<(Error<&str>, bool)> = vec![
        (Error::QueueFull, true),
        (Error::WaitingRoomFull, true),
        (Error::DeadlineUnreachable, true),
        (Error::AlreadyQueued { key: text("k") }, true),
        (Error::InvalidJobOptions { reason: text("r") }, true),
        (Error::Closed, true),
        (Error::UnmatchedGroup { group: text("g") }, true),
        (
            Error::GroupCapacityReached {
                max_active_groups: 2,
            },
            true,
        ),
        (
            Error::InvalidGroupConfiguration {
                group: text("g"),
                reason: text("r"),
            },
            true,
        ),
        (timed_out(TimeoutStage::PreAdmission), false),
        (timed_out(TimeoutStage::QueueWait), false),
        (timed_out(TimeoutStage::Execution), false),
        (cancelled(CancelStage::PreAdmission), false),
        (cancelled(CancelStage::Queued), false),
        (cancelled(CancelStage::Executing), false),
        (Error::ContractViolation { reason: text("r") }, false),
        (
            Error::BatchFailed {
                batch_id: text("b"),
                error: Arc::new("down"),
            },
            false,
        ),
        (
            Error::RetryExhausted {
                errors: vec![Error::QueueFull],
                ended_by: None,
            },
            false,
        ),
        (Error::Task("down"), false),
    ];
    for (at, (error, rejection)) in all.iter().enumerate() {
        assert_eq!(error.is_rejection(), *rejection, "{error:?}");
        for (other_at, (other, _)) in all.iter().enumerate() {
            assert_eq!(error == other, at == other_at, "{error:?} and {other:?}");
        }
    }
    assert_eq!(all.iter().filter(|(_, rejection)| *rejection).count(), 9);
    let messages: HashSet<String> = all.iter().map(|(error, _)| error.to_string()).collect();
    assert_eq!(messages.len(), all.len(), "{messages:?}");
}

// ER-004, ER-005: a message never repeats what `source()` returns, so a report
// of the whole chain names each cause once
#[test]
fn an_error_chain_names_each_cause_once() {
    // Your own failure speaks for itself, and its cause follows.
    let task = Error::Task(upload());
    assert_eq!(task.to_string(), "upload failed");
    assert_eq!(task.source().unwrap().to_string(), "disk");
    assert_eq!(chain(&task), "upload failed: disk");
    assert_eq!(chain(&Error::Task(std::io::Error::other("disk"))), "disk");
    assert!(
        matches!(task, Error::Task(Upload(_))),
        "the cause stays typed"
    );

    // A variant that wraps a cause says only what it adds.
    let batch = Error::BatchFailed {
        batch_id: "b1".into(),
        error: Arc::new(upload()),
    };
    assert_eq!(batch.to_string(), "batch b1 failed");
    assert_eq!(chain(&batch), "batch b1 failed: upload failed: disk");

    // Nesting adds nothing of its own either. (`RetryExhausted` has its chain
    // tested with `Retry`.)
    let nested = Error::Task(Error::BatchFailed {
        batch_id: "b2".into(),
        error: Arc::new(Error::Task(upload())),
    });
    let report = chain(&nested);
    assert_eq!(report, "batch b2 failed: upload failed: disk");
    for cause in ["batch b2 failed", "upload failed", "disk"] {
        assert_eq!(report.matches(cause).count(), 1, "{report}");
    }
}

// ER-003: a batch function that called a controller hands its error to every
// caller of the batch; each of them flattens it to the same cause
#[test]
fn flatten_keeps_the_cause_of_a_shared_batch_error() {
    let share = |error: Error<&'static str>| {
        let shared = Arc::new(error);
        [(); 3].map(|()| Error::BatchFailed {
            batch_id: "b1".to_owned(),
            error: Arc::clone(&shared),
        })
    };
    let kept = [
        Error::QueueFull,
        Error::WaitingRoomFull,
        Error::DeadlineUnreachable,
        Error::Closed,
        Error::TimedOut {
            stage: TimeoutStage::Execution,
        },
        Error::Cancelled {
            stage: CancelStage::Queued,
        },
        Error::AlreadyQueued { key: "k".into() },
        Error::InvalidJobOptions { reason: "r".into() },
        Error::ContractViolation { reason: "r".into() },
        Error::UnmatchedGroup { group: "g".into() },
        Error::GroupCapacityReached {
            max_active_groups: 2,
        },
        Error::InvalidGroupConfiguration {
            group: "g".into(),
            reason: "r".into(),
        },
        Error::RetryExhausted {
            errors: vec![Error::QueueFull, Error::Closed],
            ended_by: None,
        },
        Error::RetryExhausted {
            errors: vec![Error::QueueFull],
            ended_by: Some(Box::new(Error::DeadlineUnreachable)),
        },
    ];
    for cause in kept {
        for caller in share(cause.clone()) {
            assert_eq!(caller.flatten(), cause);
        }
    }

    // An inner whole-batch failure keeps its batch and its own shared error.
    let cause = Arc::new("db down");
    let inner = Error::BatchFailed {
        batch_id: "inner".to_owned(),
        error: Arc::clone(&cause),
    };
    for caller in share(inner) {
        let Error::BatchFailed { batch_id, error } = caller.flatten() else {
            panic!("not a batch failure any more");
        };
        assert_eq!(batch_id, "inner");
        assert!(Arc::ptr_eq(&error, &cause));
    }

    // An error that nobody else holds is moved out as it is.
    let alone = Error::BatchFailed {
        batch_id: "b2".to_owned(),
        error: Arc::new(Error::Task("down")),
    };
    assert_eq!(alone.flatten(), Error::Task("down"));
}

// ER-003: the one cause that cannot be kept is a task error that other callers
// still share, because `E` need not be `Clone`. The last caller gets it.
#[test]
fn a_shared_task_error_is_moved_to_its_last_holder() {
    let shared = Arc::new(Error::Task(upload()));
    let [early, last] = [(); 2].map(|()| Error::BatchFailed {
        batch_id: "b1".to_owned(),
        error: Arc::clone(&shared),
    });
    drop(shared);
    let flattened = early.flatten();
    assert!(
        matches!(&flattened, Error::ContractViolation { reason } if reason.contains("b1")),
        "{flattened:?}"
    );
    assert!(matches!(last.flatten(), Error::Task(Upload(_))));
}

// ER-003: a message says nothing that may be false for the error that has it.
// `PreAdmission` also stands for a token that had fired before submission, and
// `flatten` makes a `ContractViolation` that the batch function did not cause
#[test]
fn a_message_claims_no_more_than_its_variant_knows() {
    let early: Error<&str> = Error::Cancelled {
        stage: CancelStage::PreAdmission,
    };
    assert_eq!(early.to_string(), "cancelled before entering the queue");

    let shared = Arc::new(Error::Task("down"));
    let [early, _held] = [(); 2].map(|()| Error::BatchFailed {
        batch_id: "b1".to_owned(),
        error: Arc::clone(&shared),
    });
    assert_eq!(
        early.flatten().to_string(),
        "contract violation: the error of batch b1 holds a task error that other callers still share, so it cannot be flattened"
    );
}
