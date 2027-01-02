//! RD, continued: cancellation of a retried operation. It is terminal, and its stage says
//! whether an attempt may have run.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;
mod retry_kit;

use std::{cell::Cell, pin::pin};

use common::{Log, hold, ok};
use futures::poll;
use limitful::{
    CancelStage, CancellationToken, Error, JobOptions, ManualClock, OutcomeClass, RateController,
    Retry, StartDeadline,
};
use retry_kit::{SECOND, ends, noting};
use tokio::time::Instant;

type Ended = Result<(), Error<&'static str>>;

fn cancelled(stage: CancelStage) -> Ended {
    Err(Error::Cancelled { stage })
}

// RD-007, D-012: cancelling ends a wait at once. An attempt ran before it, so the stage is
// `Executing`: the work may have had an effect
#[tokio::test(start_paused = true)]
async fn cancelling_ends_a_wait_at_once() {
    let zero = Instant::now();
    let token = CancellationToken::new();
    let options = JobOptions::new().cancellation(token.clone());
    let events = Log::default();
    let policy = Retry::with_delay(SECOND * 60).on_event(noting(&events));
    let retrying = policy.run_with(options, |_| async { Err::<(), _>(Error::Task("down")) });
    let cancel = async {
        tokio::time::sleep(SECOND).await;
        token.cancel();
    };
    let (result, ()) = tokio::join!(retrying, cancel);
    assert_eq!(result, cancelled(CancelStage::Executing));
    assert_eq!(zero.elapsed(), SECOND);
    assert_eq!(
        events.all(),
        [
            "1 TransientFailure Some(60s)",
            "Stopped { error: Cancelled { stage: Executing } }",
        ]
    );
}

// RD-007: the stage is `PreAdmission` only while every attempt was refused
#[tokio::test(start_paused = true)]
async fn cancelling_a_wait_after_refusals_only_is_pre_admission() {
    let limit = RateController::builder(1).max_queued(0).build().unwrap();
    let held = hold(&limit).await;
    let token = CancellationToken::new();
    let options = JobOptions::new().cancellation(token.clone());
    let policy = Retry::<&str>::with_delay(SECOND * 60).classify(|_| OutcomeClass::Overloaded);
    let attempts = Cell::new(0);
    let retrying = policy.run_with(options, |attempt| {
        attempts.set(attempts.get() + 1);
        limit.run_with(attempt.job_options(), async { Ok(()) })
    });
    let cancel = async {
        tokio::time::sleep(SECOND * 90).await;
        token.cancel();
    };
    let (result, ()) = tokio::join!(retrying, cancel);
    assert_eq!(result, cancelled(CancelStage::PreAdmission));
    assert_eq!(attempts.get(), 2, "both attempts met a full queue");
    held.finish(()).await;
}

// RD-006, RD-008: the token reaches a running attempt, first or later, and nothing repeats it
#[tokio::test]
async fn a_token_reaches_a_running_attempt() {
    for fails_first in [false, true] {
        let clock = ManualClock::new();
        let limit = RateController::builder(1).build().unwrap();
        let token = CancellationToken::new();
        let options = JobOptions::new().cancellation(token.clone());
        let asked = Log::default();
        let sink = asked.clone();
        let policy = Retry::<&str>::new()
            .clock(clock.clone())
            .classify(move |error| {
                sink.push(error.clone());
                OutcomeClass::Throttled
            });
        let attempts = Cell::new(0);
        let mut run = pin!(policy.run_with(options, |attempt| {
            attempts.set(attempts.get() + 1);
            let fails = fails_first && attempt.attempt == 1;
            limit.run_with(attempt.job_options(), async move {
                if fails {
                    return Err("down");
                }
                std::future::pending::<Result<(), &str>>().await
            })
        }));
        assert!(poll!(run.as_mut()).is_pending());
        if fails_first {
            clock.advance(SECOND).await;
            assert!(poll!(run.as_mut()).is_pending());
        }
        assert_eq!(limit.snapshot().in_flight, 1);
        token.cancel();
        assert_eq!(ends(run).await, cancelled(CancelStage::Executing));
        assert_eq!(limit.snapshot().in_flight, 0);
        assert_eq!(attempts.get(), 1 + usize::from(fails_first));
        let repeated = vec![Error::Task("down"); usize::from(fails_first)];
        assert_eq!(
            asked.all(),
            repeated,
            "`classify` never sees a cancellation"
        );
    }
}

// D-012: an attempt withdrawn from the queue never started. The operation says so only if no
// earlier attempt may have run
#[tokio::test]
async fn a_cancelled_queued_attempt_reports_whether_work_ran() {
    for (fails_first, stage) in [(false, CancelStage::Queued), (true, CancelStage::Executing)] {
        let clock = ManualClock::new();
        let limit = RateController::builder(1).build().unwrap();
        let token = CancellationToken::new();
        let options = JobOptions::new().cancellation(token.clone());
        let policy = Retry::<&str>::new().clock(clock.clone());
        let mut run = pin!(policy.run_with(options, |attempt| {
            let fails = fails_first && attempt.attempt == 1;
            limit.run_with(attempt.job_options(), async move {
                if fails { Err("down") } else { Ok(()) }
            })
        }));
        if fails_first {
            assert!(poll!(run.as_mut()).is_pending(), "it ran, failed and waits");
        }
        let held = hold(&limit).await;
        clock.advance(SECOND).await;
        assert!(poll!(run.as_mut()).is_pending());
        assert_eq!(limit.snapshot().queued, 1);
        token.cancel();
        assert_eq!(ends(run).await, cancelled(stage));
        assert_eq!(limit.snapshot().queued, 0);
        held.finish(()).await;
    }
}

/// One operation whose attempt ignores the token, which fires while the attempt fails with
/// `failure`. Returns the result, how often `classify` was asked, and the events.
async fn cancelled_while_failing(
    policy: Retry<&'static str>,
    options: JobOptions,
    failure: Error<&'static str>,
) -> (Ended, usize, Vec<String>) {
    let token = CancellationToken::new();
    let (events, asked) = (Log::default(), Log::default());
    let sink = asked.clone();
    let policy = policy
        .classify(move |_| {
            sink.push(());
            OutcomeClass::TransientFailure
        })
        .on_event(noting(&events));
    let result = policy
        .run_with(options.cancellation(token.clone()), |_| {
            let (token, failure) = (token.clone(), failure.clone());
            async move {
                tokio::time::sleep(SECOND).await;
                token.cancel();
                Err(failure)
            }
        })
        .await;
    (result, asked.all().len(), events.all())
}

// D-012: a token that fired while an attempt was failing ends the operation as cancelled.
// `classify` is not asked, no wait is announced, and nothing else can win over it
#[tokio::test(start_paused = true)]
async fn a_token_that_fired_during_a_failing_attempt_is_terminal() {
    let plain: fn() -> JobOptions = JobOptions::new;
    let spent: fn() -> JobOptions =
        || JobOptions::new().deadline(StartDeadline::at(Instant::now()));
    let down = Error::Task("down");
    let executing = CancelStage::Executing;
    let pre_admission = CancelStage::PreAdmission;
    for (policy, options, failure, stage) in [
        (Retry::new(), plain, down.clone(), executing),
        // Neither the last attempt nor a deadline that has passed by then wins over it.
        (Retry::new().attempts(1), plain, down.clone(), executing),
        (Retry::new(), spent, down.clone(), executing),
        // A refusal means that nothing ran.
        (Retry::new(), plain, Error::QueueFull, pre_admission),
        (Retry::new(), plain, Error::Closed, pre_admission),
    ] {
        let (result, asked, events) = cancelled_while_failing(policy, options(), failure).await;
        assert_eq!((result, asked), (cancelled(stage), 0));
        assert_eq!(
            events,
            [
                "1 Ignore None".to_owned(),
                format!("Stopped {{ error: Cancelled {{ stage: {stage:?} }} }}"),
            ]
        );
    }
}

// D-012: only a failure is replaced by the cancellation. A value that arrives is returned
#[tokio::test(start_paused = true)]
async fn a_success_after_the_token_fired_is_returned() {
    let token = CancellationToken::new();
    let options = JobOptions::new().cancellation(token.clone());
    let result = Retry::<&str>::new()
        .run_with(options, |_| {
            token.cancel();
            async { Ok(7) }
        })
        .await;
    assert_eq!(result, Ok(7));
}

// D-012: a hook may cancel. No attempt follows the one it was told about
#[tokio::test(start_paused = true)]
async fn a_hook_may_cancel_and_nothing_follows() {
    let token = CancellationToken::new();
    let cancel = token.clone();
    let attempts = Cell::new(0);
    let result = Retry::new()
        .on_event(move |_| cancel.cancel())
        .run_with(JobOptions::new().cancellation(token), |_| {
            attempts.set(attempts.get() + 1);
            async { Err(Error::Task("down")) }
        })
        .await;
    assert_eq!(result, cancelled(CancelStage::Executing));
    assert_eq!(attempts.get(), 1);
}

// D-012: a token that has fired wins over a deadline that has passed. Nothing runs
#[tokio::test(start_paused = true)]
async fn cancellation_wins_over_a_passed_deadline() {
    let past = Instant::now();
    tokio::time::advance(SECOND).await;
    let token = CancellationToken::new();
    token.cancel();
    let events = Log::default();
    let options = JobOptions::new()
        .deadline(StartDeadline::at(past))
        .cancellation(token);
    let limit = RateController::builder(1).build().unwrap();
    let attempts = Cell::new(0);
    let result = Retry::new()
        .on_event(noting(&events))
        .run_with(options, |attempt| {
            attempts.set(attempts.get() + 1);
            let job = limit.run_with(attempt.job_options(), ok());
            async { job.await.map_err(|_| Error::Task("unreachable")) }
        })
        .await;
    assert_eq!(
        (result, attempts.get()),
        (cancelled(CancelStage::PreAdmission), 0)
    );
    assert_eq!(
        events.all(),
        ["Stopped { error: Cancelled { stage: PreAdmission } }"]
    );
}
