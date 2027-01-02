//! RD, continued: what a retried operation reports when it ends without a value, and above all
//! that it never says "nothing started" once an attempt may have run.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;
mod retry_kit;

use std::{
    cell::Cell,
    sync::{Arc, Mutex},
};

use common::{Log, MS, ok};
use limitful::{
    CancelStage, CancellationToken, Error, JobOptions, OutcomeClass, RateController, Retry,
    Shutdown, StartDeadline, ThroughputController, ThroughputStrategy, TimeoutStage,
};
use retry_kit::{SECOND, ends, noting, replay};
use tokio::time::Instant;

const QUEUE_WAIT: TimeoutStage = TimeoutStage::QueueWait;
const EXECUTION: TimeoutStage = TimeoutStage::Execution;

/// A classifier that repeats `Task("down")` and declines every other failure.
fn only_down(error: &Error<&'static str>) -> OutcomeClass {
    match error {
        Error::Task("down") => OutcomeClass::TransientFailure,
        _ => OutcomeClass::CallerError,
    }
}

/// Every terminal failure that says its own job never started.
fn terminal_refusals() -> Vec<Error<&'static str>> {
    let reason = String::new;
    vec![
        Error::Closed,
        Error::DeadlineUnreachable,
        Error::InvalidJobOptions { reason: reason() },
        Error::InvalidGroupConfiguration {
            group: reason(),
            reason: reason(),
        },
    ]
}

// RD-009: a declined failure arrives alone, or last behind the earlier ones
#[tokio::test(start_paused = true)]
async fn a_declined_failure_is_alone_or_last() {
    let declined = Error::Task("bad request");
    let policy = Retry::new().classify(only_down);
    let alone = replay(&policy, vec![Err(declined.clone())]).await;
    assert_eq!(alone, (Err(declined), vec![0]));

    // With no classifier the default declines a refusal and a timeout of a controller.
    for declined in [Error::QueueFull, Error::TimedOut { stage: QUEUE_WAIT }] {
        let outcomes = vec![Err(Error::Task("down")), Err(declined.clone())];
        let (result, began) = replay(&Retry::new(), outcomes).await;
        let errors = vec![Error::Task("down"), declined];
        assert_eq!(result, Err(Error::RetryExhausted { errors }));
        assert_eq!(began, [0, 100]);
    }
}

// RD-008: while every attempt was refused or timed out waiting, a terminal failure ends the
// operation as itself
#[tokio::test(start_paused = true)]
async fn a_terminal_failure_after_refusals_only_is_returned_as_itself() {
    for terminal in terminal_refusals() {
        let events = Log::default();
        let policy = Retry::new()
            .classify(|_| OutcomeClass::Overloaded)
            .on_event(noting(&events));
        let waited = Error::TimedOut { stage: QUEUE_WAIT };
        let outcomes = vec![Err(Error::QueueFull), Err(waited), Err(terminal.clone())];
        let (result, began) = replay(&policy, outcomes).await;
        assert_eq!((result, began), (Err(terminal.clone()), vec![0, 100, 200]));
        assert_eq!(
            events.all(),
            [
                "1 Overloaded Some(100ms)".to_owned(),
                "2 Overloaded Some(100ms)".to_owned(),
                "3 Ignore None".to_owned(),
                format!("Stopped {{ error: {terminal:?} }}"),
            ]
        );
    }
}

// RD-008, D-017: once an attempt may have run, a terminal failure that says "nothing started" is
// the last of `RetryExhausted`, behind the errors of the attempts that ran
#[tokio::test(start_paused = true)]
async fn a_terminal_refusal_after_work_ran_keeps_the_errors() {
    for ran in [Error::Task("down"), Error::TimedOut { stage: EXECUTION }] {
        for terminal in terminal_refusals() {
            let events = Log::default();
            let policy = Retry::new()
                .classify(|_| OutcomeClass::Overloaded)
                .on_event(noting(&events));
            // A refusal in between does not undo that an attempt ran.
            let errors = vec![ran.clone(), Error::QueueFull, terminal.clone()];
            let outcomes = errors.iter().cloned().map(Err).collect();
            let (result, began) = replay(&policy, outcomes).await;
            assert_eq!(began, [0, 100, 200]);
            assert_eq!(result, Err(Error::RetryExhausted { errors }));
            assert!(!result.unwrap_err().is_rejection());
            assert_eq!(
                events.all().last().unwrap(),
                &format!("Stopped {{ error: {terminal:?} }}")
            );
        }
    }

    // A terminal failure of work that ran says so by itself, and is not wrapped.
    let reason = String::new();
    let broken = Error::ContractViolation { reason };
    let outcomes = vec![Err(Error::Task("down")), Err(broken.clone())];
    assert_eq!(replay(&Retry::new(), outcomes).await.0, Err(broken));
}

// D-250, D-017: the budget ends retrying after a request was sent. The result keeps its error
#[tokio::test(start_paused = true)]
async fn a_deadline_after_work_ran_keeps_the_errors() {
    let limit = RateController::builder(32).build().unwrap();
    let sent = Cell::new(0);
    let policy = Retry::with_delay(200 * MS).classify(|error| match error {
        Error::Task("unavailable") | Error::QueueFull => OutcomeClass::TransientFailure,
        _ => OutcomeClass::CallerError,
    });
    let options = JobOptions::new().deadline(StartDeadline::at(Instant::now() + 500 * MS));
    let result = policy
        .run_with(options, |attempt| {
            sent.set(sent.get() + 1);
            limit.run_with(attempt.job_options(), async {
                tokio::time::sleep(350 * MS).await;
                Err::<(), _>("unavailable")
            })
        })
        .await;
    // The second attempt would start at 550 ms.
    let errors = vec![Error::Task("unavailable"), Error::DeadlineUnreachable];
    assert_eq!(result, Err(Error::RetryExhausted { errors }));
    assert!(!result.unwrap_err().is_rejection());
    assert_eq!(sent.get(), 1);
}

// D-250, D-017: the same when a controller refuses the next attempt for its relative deadline
#[tokio::test(start_paused = true)]
async fn a_relative_deadline_after_work_ran_keeps_the_errors() {
    let pace = ThroughputController::builder(1, SECOND, ThroughputStrategy::FixedWindow)
        .build()
        .unwrap();
    let ran = Arc::new(Mutex::new(0));
    let options = JobOptions::new().deadline(StartDeadline::within(100 * MS));
    let result = Retry::with_delay(200 * MS)
        .run_with(options, |attempt| {
            let ran = Arc::clone(&ran);
            pace.run_with(attempt.job_options(), async move {
                *ran.lock().unwrap() += 1;
                Err::<(), _>("down")
            })
        })
        .await;
    // The window has room again only after a second, which is later than 100 ms.
    let errors = vec![Error::Task("down"), Error::DeadlineUnreachable];
    assert_eq!(result, Err(Error::RetryExhausted { errors }));
    assert_eq!(*ran.lock().unwrap(), 1);
}

// D-017: the same when the controller closes during a wait
#[tokio::test(start_paused = true)]
async fn closing_after_work_ran_keeps_the_errors() {
    let limit = RateController::builder(1).build().unwrap();
    let ran = Arc::new(Mutex::new(0));
    let policy = Retry::new();
    let retrying = policy.run(|| {
        let ran = Arc::clone(&ran);
        limit.run(async move {
            *ran.lock().unwrap() += 1;
            Err::<(), _>("unavailable")
        })
    });
    let close = async {
        tokio::time::sleep(50 * MS).await;
        limit.close(Shutdown::Drain);
    };
    let (result, ()) = tokio::join!(ends(retrying), close);
    let errors = vec![Error::Task("unavailable"), Error::Closed];
    assert_eq!(result, Err(Error::RetryExhausted { errors }));
    assert_eq!(*ran.lock().unwrap(), 1);

    // A controller that was closed all along refused the only attempt: nothing ran.
    let refused = Retry::new().run(|| limit.run(ok())).await;
    assert_eq!(refused, Err(Error::Closed));
}

#[derive(Debug, Clone, PartialEq)]
enum StoreError {
    Unavailable,
    Rejected,
}

/// The classifier of the recipe for writes in `docs/rust/v1/retry-decorator.md`.
fn write_policy() -> Retry<StoreError> {
    Retry::with_delay(SECOND)
        .attempts(5)
        .classify(|error| match error {
            Error::Task(StoreError::Unavailable) | Error::QueueFull => {
                OutcomeClass::TransientFailure
            }
            _ => OutcomeClass::CallerError,
        })
}

/// The check of the same recipe: did some attempt start without its result reaching us?
fn write_may_have_happened(error: &Error<StoreError>) -> bool {
    match error {
        Error::Cancelled {
            stage: CancelStage::Executing,
        }
        | Error::TimedOut {
            stage: TimeoutStage::Execution,
        } => true,
        Error::RetryExhausted { errors } => errors.iter().any(write_may_have_happened),
        _ => false,
    }
}

// RD-009, D-017: the page's recipe for writes finds an attempt whose reply was lost
#[tokio::test(start_paused = true)]
async fn the_write_recipe_reports_an_unknown_outcome() {
    let unavailable = Error::Task(StoreError::Unavailable);
    let rejected = Error::Task(StoreError::Rejected);
    let timed_out = Error::TimedOut { stage: EXECUTION };
    let dropped = Error::Cancelled {
        stage: CancelStage::Executing,
    };
    for (errors, unknown) in [
        (vec![timed_out.clone()], true),
        (vec![unavailable.clone(), timed_out], true),
        (vec![unavailable.clone(), dropped], true),
        (vec![rejected.clone()], false),
        (vec![unavailable.clone(), rejected], false),
        (vec![unavailable.clone(), Error::Closed], false),
        (vec![Error::QueueFull; 5], false),
    ] {
        let attempts = errors.len();
        let outcomes = errors.into_iter().map(Err).collect();
        let (result, began) = replay(&write_policy(), outcomes).await;
        let error = result.unwrap_err();
        assert_eq!(
            (write_may_have_happened(&error), began.len()),
            (unknown, attempts),
            "{error:?}"
        );
    }

    // A cancelled wait cannot know what the attempt before it did, so it answers "unknown" once an
    // attempt may have run, and "nothing started" only when every attempt was refused.
    for (failure, unknown) in [(unavailable, true), (Error::QueueFull, false)] {
        let token = CancellationToken::new();
        let options = JobOptions::new().cancellation(token.clone());
        let policy = write_policy();
        let retrying = policy.run_with(options, |_| async { Err::<(), _>(failure.clone()) });
        let cancel = async {
            tokio::time::sleep(SECOND / 2).await;
            token.cancel();
        };
        let (result, ()) = tokio::join!(ends(retrying), cancel);
        let error = result.unwrap_err();
        assert!(matches!(error, Error::Cancelled { .. }), "{error:?}");
        assert_eq!(write_may_have_happened(&error), unknown, "{error:?}");
    }
}
