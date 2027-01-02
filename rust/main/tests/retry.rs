//! RD: what `Retry` repeats, how long it waits and what it reports.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{pin::pin, sync::Arc, time::Duration};

use common::{Log, Meter, hold, ok};
use futures::poll;
use limitful::{
    CancelStage, CancellationToken, ConfigError, Error, JobOptions, ManualClock, OutcomeClass,
    RateController, Retry, RetryEvent, RetryPriority, StartDeadline, TimeoutStage,
};
use tokio::time::Instant;

const SECOND: Duration = Duration::from_secs(1);

type Outcome = Result<u32, Error<&'static str>>;

/// Runs `policy` over these outcomes in order; returns the result and when each attempt began.
async fn replay(policy: &Retry<&'static str>, outcomes: Vec<Outcome>) -> (Outcome, Vec<u128>) {
    let zero = Instant::now();
    let mut began = Vec::new();
    let mut outcomes = outcomes.into_iter();
    let result = policy
        .run(|| {
            began.push(zero.elapsed().as_millis());
            let next = outcomes.next().expect("no further attempt");
            async move { next }
        })
        .await;
    (result, began)
}

fn failed(n: usize) -> Vec<Outcome> {
    vec![Err(Error::Task("down")); n]
}

fn exhausted(n: usize) -> Outcome {
    let errors = vec![Error::Task("down"); n];
    Err(Error::RetryExhausted { errors })
}

// RD-001, RD-004, RD-010, RD-021: three attempts, 100 ms apart, all errors kept
#[tokio::test(start_paused = true)]
async fn the_default_is_three_attempts_a_tenth_of_a_second_apart() {
    for policy in [Retry::new(), Retry::default()] {
        assert_eq!(
            replay(&policy, failed(3)).await,
            (exhausted(3), vec![0, 100, 200])
        );
    }
}

// RD-002
#[tokio::test(start_paused = true)]
async fn one_attempt_never_waits() {
    let policy = Retry::new().attempts(1);
    assert_eq!(replay(&policy, failed(1)).await, (exhausted(1), vec![0]));
}

// RD-003
#[tokio::test(start_paused = true)]
async fn a_first_success_waits_for_nothing_and_reports_no_failure() {
    let events = Log::default();
    let sink = events.clone();
    let policy = Retry::new().on_event(move |event| sink.push(format!("{event:?}")));
    assert_eq!(replay(&policy, vec![Ok(1)]).await, (Ok(1), vec![0]));
    assert_eq!(events.all(), ["Succeeded { attempts: 1, elapsed: 0ns }"]);
}

// RD-012: every hook given to `on_event` is called for every event, in the
// order the hooks were added
#[tokio::test(start_paused = true)]
async fn every_on_event_hook_is_called() {
    let calls = Log::default();
    let (first, second) = (calls.clone(), calls.clone());
    let policy = Retry::new()
        .on_event(move |_| first.push("metrics"))
        .on_event(move |_| second.push("tracing"));
    let outcomes = vec![Err(Error::Task("down")), Ok(1)];
    assert_eq!(replay(&policy.clone(), outcomes).await.0, Ok(1));
    assert_eq!(calls.all(), ["metrics", "tracing", "metrics", "tracing"]);
}

// RD-005, RD-011: every way to wait
#[tokio::test(start_paused = true)]
async fn waits_are_fixed_computed_or_scheduled() {
    let fixed = Retry::with_delay(SECOND);
    assert_eq!(replay(&fixed, failed(3)).await.1, [0, 1000, 2000]);

    let computed = Retry::with_backoff(|context| {
        assert_eq!(context.error, &Error::Task("down"));
        assert_eq!(context.elapsed, SECOND * (context.attempt - 1).pow(2));
        SECOND * (context.attempt * 2 - 1)
    })
    .attempts(4);
    assert_eq!(replay(&computed, failed(4)).await.1, [0, 1000, 4000, 9000]);

    let scheduled = Retry::with_backoff_schedule(|| [SECOND, SECOND * 2].into_iter()).attempts(9);
    for _ in 0..2 {
        // The schedule starts over for every operation, and its end ends retrying.
        assert_eq!(
            replay(&scheduled, failed(3)).await,
            (exhausted(3), vec![0, 1000, 3000])
        );
    }
}

// RD-006, RD-008: terminal outcomes end it, and `classify` is never asked
#[tokio::test(start_paused = true)]
async fn terminal_outcomes_are_never_repeated() {
    let asked = Log::default();
    let sink = asked.clone();
    let policy = Retry::new().classify(move |_| {
        sink.push(());
        OutcomeClass::Throttled
    });
    let stage = CancelStage::Executing;
    let reason = String::new;
    for terminal in [
        Error::Cancelled { stage },
        Error::Closed,
        Error::DeadlineUnreachable,
        Error::InvalidJobOptions { reason: reason() },
        Error::UnmatchedGroup { group: reason() },
        Error::AlreadyQueued { key: reason() },
        Error::ContractViolation { reason: reason() },
        Error::InvalidGroupConfiguration {
            group: reason(),
            reason: reason(),
        },
    ] {
        let (result, began) = replay(&policy, vec![Err(terminal.clone())]).await;
        assert_eq!((result, began.len()), (Err(terminal), 1));
    }
    assert_eq!(asked.all().len(), 0);
}

// RD-022, RD-023 as D-250 decided them: pressure is not repeated unless asked for
#[tokio::test(start_paused = true)]
async fn refusals_are_repeated_only_when_opted_in() {
    let stage = TimeoutStage::Execution;
    for error in [
        Error::QueueFull,
        Error::WaitingRoomFull,
        Error::TimedOut { stage },
        Error::GroupCapacityReached {
            max_active_groups: 1,
        },
        Error::RetryExhausted { errors: vec![] },
        Error::BatchFailed {
            batch_id: "b".into(),
            error: Arc::new("down"),
        },
    ] {
        let once = replay(&Retry::new(), vec![Err(error.clone())]).await;
        assert_eq!(once.0, Err(error.clone()));
        let opted_in = Retry::new().classify(|_| OutcomeClass::Overloaded);
        let (result, began) = replay(&opted_in, vec![Err(error), Ok(5)]).await;
        assert_eq!((result, began.len()), (Ok(5), 2));
    }
}

// RD-009, RD-012: a declined failure is returned as it is, and every step is announced
#[tokio::test(start_paused = true)]
async fn a_declined_failure_stops_at_once() {
    let events = Log::default();
    let sink = events.clone();
    let policy = Retry::new()
        .classify(|error| match error {
            Error::Task("bad request") => OutcomeClass::CallerError,
            _ => OutcomeClass::TransientFailure,
        })
        .on_event(move |event| match event {
            RetryEvent::AttemptFailed {
                attempt,
                class,
                next_delay,
                ..
            } => {
                sink.push(format!("{attempt} {class:?} {next_delay:?}"));
            }
            other => sink.push(format!("{other:?}")),
        });
    let outcomes = vec![Err(Error::Task("down")), Err(Error::Task("bad request"))];
    let (result, began) = replay(&policy, outcomes).await;
    assert_eq!(result, Err(Error::Task("bad request")));
    assert_eq!(began, [0, 100]);
    assert_eq!(
        events.all(),
        [
            "1 TransientFailure Some(100ms)",
            "2 CallerError None",
            "Stopped { error: Task(\"bad request\") }",
        ]
    );
}

// RD-007
#[tokio::test(start_paused = true)]
async fn cancelling_ends_a_wait_at_once() {
    let zero = Instant::now();
    let token = CancellationToken::new();
    let options = JobOptions::new().cancellation(token.clone());
    let policy = Retry::with_delay(SECOND * 60);
    let retrying = policy.run_with(options, |_| async { Err::<(), _>(Error::Task("down")) });
    let cancel = async {
        tokio::time::sleep(SECOND).await;
        token.cancel();
    };
    let (result, ()) = tokio::join!(retrying, cancel);
    let stage = CancelStage::PreAdmission;
    assert_eq!(result, Err(Error::Cancelled { stage }));
    assert_eq!(zero.elapsed(), SECOND);
}

// RD-013, RD-014: no slot is held during a wait, and each attempt takes a new one
#[tokio::test]
async fn a_wait_holds_no_slot() {
    let clock = ManualClock::new();
    let limit = RateController::builder(1).build().unwrap();
    let policy = Retry::new().clock(clock.clone());
    let attempts = Meter::default();
    let mut retrying =
        pin!(policy.run(|| limit.run(attempts.measure(async { Err::<(), _>("down") }))));
    assert!(poll!(retrying.as_mut()).is_pending());
    assert_eq!(limit.snapshot().in_flight, 0);
    let held = hold(&limit).await;
    clock.advance(SECOND).await;
    assert!(poll!(retrying.as_mut()).is_pending());
    assert_eq!(
        limit.snapshot().queued,
        1,
        "the second attempt queues like anyone"
    );
    held.finish(()).await;
    assert!(poll!(retrying.as_mut()).is_pending());
    clock.advance(SECOND).await;
    assert!(matches!(retrying.await, Err(Error::RetryExhausted { errors }) if errors.len() == 3));
}

// D-261: the other order holds one slot for the whole operation
#[tokio::test]
async fn a_retry_inside_a_controller_holds_one_slot() {
    let clock = ManualClock::new();
    let limit = RateController::builder(1).build().unwrap();
    let policy = Retry::new().clock(clock.clone());
    let mut job = pin!(limit.run(policy.run(|| async { Err::<(), _>(Error::Task("down")) })));
    assert!(poll!(job.as_mut()).is_pending());
    assert_eq!(limit.snapshot().in_flight, 1);
    clock.advance(SECOND).await;
    assert!(poll!(job.as_mut()).is_pending());
    assert_eq!(limit.snapshot().in_flight, 1);
    clock.advance(SECOND).await;
    let error = job.await.map_err(Error::flatten).unwrap_err();
    assert!(matches!(error, Error::RetryExhausted { .. }));
}

// An absolute deadline is one budget; a relative one restarts for every attempt
#[tokio::test(start_paused = true)]
async fn an_absolute_deadline_ends_retrying() {
    let run = async |deadline| {
        let mut attempts = 0;
        let options = JobOptions::new().deadline(deadline);
        let policy = Retry::with_delay(SECOND).attempts(5);
        let zero = Instant::now();
        let result = policy
            .run_with(options, |_| {
                attempts += 1;
                async { Err::<(), _>(Error::Task("down")) }
            })
            .await;
        assert!(
            matches!(result, Err(Error::RetryExhausted { errors }) if errors.len() == attempts)
        );
        (attempts, zero.elapsed())
    };
    // The third start would be exactly on time; the fourth would be late.
    let at = StartDeadline::at(Instant::now() + SECOND * 2);
    assert_eq!(run(at).await, (3, SECOND * 2));
    assert_eq!(
        run(StartDeadline::within(SECOND / 2)).await,
        (5, SECOND * 4)
    );
}

// RD-017 to RD-019 are blocked; this is Rust's documented choice
#[tokio::test]
async fn a_repeated_attempt_may_move_in_the_queue() {
    for (priority, draw, expected) in [
        (RetryPriority::Full, 0.0, ["retry", "other"]),
        (RetryPriority::None, 0.0, ["other", "retry"]),
        (RetryPriority::Probabilistic(0.5), 0.25, ["retry", "other"]),
        (RetryPriority::Probabilistic(0.5), 0.75, ["other", "retry"]),
    ] {
        let clock = ManualClock::new();
        let limit = RateController::builder(1).build().unwrap();
        let policy = Retry::new()
            .clock(clock.clone())
            .retry_priority(priority)
            .random(move || draw);
        let order = Log::default();
        let note = |name: &'static str| {
            let order = order.clone();
            async move {
                order.push(name);
                Ok::<_, &str>(())
            }
        };
        let retrying = policy.run_with(JobOptions::new(), |attempt| {
            let note = note("retry");
            let first = attempt.attempt == 1;
            limit.run_with(attempt.job_options(), async move {
                if first { Err("down") } else { note.await }
            })
        });
        let mut retrying = pin!(retrying);
        assert!(poll!(retrying.as_mut()).is_pending());
        let held = hold(&limit).await;
        let before = (expected[0] == "retry").then(|| limit.spawn(note("other")));
        clock.advance(SECOND).await;
        assert!(poll!(retrying.as_mut()).is_pending());
        let after = before.unwrap_or_else(|| limit.spawn(note("other")));
        held.finish(()).await;
        let (retried, other) = tokio::join!(retrying, after);
        assert_eq!((retried, other), (Ok(()), Ok(())));
        assert_eq!(order.all(), expected);
    }
}

#[tokio::test(start_paused = true)]
async fn the_default_random_source_spreads_out() {
    let limit = RateController::builder(1).build().unwrap();
    let policy = Retry::<&str>::with_delay(Duration::ZERO)
        .attempts(2)
        .retry_priority(RetryPriority::Probabilistic(0.5));
    let mut ahead = 0;
    for _ in 0..400 {
        let result = policy
            .run_with(JobOptions::new(), |attempt| {
                let ahead_now = format!("{:?}", attempt.job_options()).contains("2147483647");
                ahead += usize::from(ahead_now);
                async { Err::<(), _>(Error::Task("down")) }
            })
            .await;
        assert!(result.is_err());
    }
    assert!((100..300).contains(&ahead), "{ahead} of 400");
    limit.run(ok()).await.unwrap();
}

#[test]
fn zero_attempts_are_refused() {
    let refused = Retry::<()>::new().try_attempts(0);
    assert!(matches!(
        refused,
        Err(ConfigError::Invalid {
            option: "attempts",
            ..
        })
    ));
    assert!(Retry::<()>::new().try_attempts(2).is_ok());
    assert!(std::panic::catch_unwind(|| Retry::<()>::new().attempts(0)).is_err());
}

#[test]
fn a_retried_operation_can_be_spawned() {
    fn send<T: Send>(_: &T) {}
    let (limit, policy) = (
        RateController::builder(1).build().unwrap(),
        Retry::<String>::new(),
    );
    send(&policy.run(|| limit.run(async { Ok::<_, String>(()) })));
    send(&Retry::<String>::with_backoff_schedule(|| [SECOND].into_iter()).run(|| async { Ok(()) }));
}
