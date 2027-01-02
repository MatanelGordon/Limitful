//! RD: what `Retry` repeats, how long it waits and what it reports.
//! The caller's deadline and what a retried operation needs are in `retry_safety.rs`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    cell::Cell,
    pin::pin,
    sync::{Arc, Mutex},
    time::Duration,
};

use common::{Log, MS, Meter, hold, ok};
use futures::poll;
use limitful::{
    CancelStage, CancellationToken, ConfigError, Error, JobOptions, ManualClock, OutcomeClass,
    RateController, Retry, RetryEvent, TimeoutStage,
};
use tokio::time::Instant;

const SECOND: Duration = Duration::from_secs(1);
const QUEUE_WAIT: TimeoutStage = TimeoutStage::QueueWait;

type Outcome<E = &'static str> = Result<u32, Error<E>>;

/// Runs `policy` over these outcomes in order; returns the result and when each attempt began.
async fn replay<E>(policy: &Retry<E>, outcomes: Vec<Outcome<E>>) -> (Outcome<E>, Vec<u128>) {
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

/// A hook that writes every event to `events`, a failed attempt as `attempt class next_delay`.
fn noting(events: &Log<String>) -> impl Fn(&RetryEvent<'_, &'static str>) + Send + Sync + 'static {
    let sink = events.clone();
    move |event| match event {
        RetryEvent::AttemptFailed {
            attempt,
            class,
            next_delay,
            ..
        } => sink.push(format!("{attempt} {class:?} {next_delay:?}")),
        other => sink.push(format!("{other:?}")),
    }
}

/// A classifier that repeats `Task("down")` and declines every other failure.
fn only_down(error: &Error<&'static str>) -> OutcomeClass {
    match error {
        Error::Task("down") => OutcomeClass::TransientFailure,
        _ => OutcomeClass::CallerError,
    }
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
    let policy = Retry::new().on_event(noting(&events));
    assert_eq!(replay(&policy, vec![Ok(1)]).await, (Ok(1), vec![0]));
    assert_eq!(events.all(), ["Succeeded { attempts: 1, elapsed: 0ns }"]);
}

// RD-005, RD-011: every way to wait. Rust's backoff sees the attempt, its error and the time so far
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

// RD-011, RS-015: jitter drawn from the context follows the injected source
#[tokio::test(start_paused = true)]
async fn an_injected_random_source_makes_jitter_exact() {
    let draws = Mutex::new([0.25, 0.5].into_iter());
    let policy = Retry::with_backoff(|context| SECOND.mul_f64(context.random()))
        .random(move || draws.lock().unwrap().next().expect("one draw per wait"));
    assert_eq!(
        replay(&policy, failed(3)).await,
        (exhausted(3), vec![0, 250, 750])
    );
}

// RS-015: without an injected source a draw is still from 0.0 up to, not including, 1.0
#[tokio::test(start_paused = true)]
async fn the_default_random_source_stays_in_range() {
    let policy = Retry::with_backoff(|context| {
        let draw = context.random();
        assert!((0.0..1.0).contains(&draw), "{draw}");
        Duration::ZERO
    })
    .attempts(50);
    assert_eq!(replay(&policy, failed(50)).await.0, exhausted(50));
}

// RD-008: terminal outcomes end it, and `classify` is never asked
#[tokio::test(start_paused = true)]
async fn terminal_outcomes_are_never_repeated() {
    let asked = Log::default();
    let sink = asked.clone();
    let policy = Retry::<&str>::new().classify(move |_| {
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

// RD-022, RD-023 as D-250 decided them: refusals and timeouts are repeated only when asked for
#[tokio::test(start_paused = true)]
async fn refusals_are_repeated_only_when_opted_in() {
    for error in [
        Error::QueueFull,
        Error::WaitingRoomFull,
        Error::TimedOut { stage: QUEUE_WAIT },
        Error::TimedOut {
            stage: TimeoutStage::Execution,
        },
        Error::AlreadyQueued { key: "k".into() },
        Error::UnmatchedGroup { group: "g".into() },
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
        assert_eq!(once, (Err(error.clone()), vec![0]));
        let opted_in = Retry::new().classify(|_| OutcomeClass::Overloaded);
        let (result, began) = replay(&opted_in, vec![Err(error), Ok(5)]).await;
        assert_eq!((result, began.len()), (Ok(5), 2));
    }
}

// D-250: a duplicate is an admission refusal, so a classifier may wait for its twin to start
#[tokio::test(start_paused = true)]
async fn admission_refusals_can_be_opted_in() {
    let limit = RateController::builder(1).build().unwrap();
    let held = hold(&limit).await;
    let send = limit
        .wrap(|n: u32| async move { Ok::<_, &str>(n) })
        .deduplicate_by(ToString::to_string);
    let twin = send.spawn(1);
    let duplicate = Error::AlreadyQueued { key: "1".into() };
    assert_eq!(Retry::new().run(|| send.call(1)).await, Err(duplicate));

    let mut attempts = 0;
    let policy = Retry::new().classify(|error| match error {
        Error::AlreadyQueued { .. } => OutcomeClass::TransientFailure,
        _ => OutcomeClass::CallerError,
    });
    let retried = policy.run(|| {
        attempts += 1;
        send.call(1)
    });
    let release = async {
        tokio::time::sleep(50 * MS).await;
        held.finish(()).await;
        twin.await.unwrap();
    };
    let (retried, ()) = tokio::join!(retried, release);
    assert_eq!((retried, attempts), (Ok(1), 2));
}

// RD-009, RD-012: a declined failure stops at once, with the errors gathered so far
#[tokio::test(start_paused = true)]
async fn a_declined_failure_keeps_the_errors_gathered_so_far() {
    let events = Log::default();
    let policy = Retry::new().classify(only_down).on_event(noting(&events));
    let outcomes = vec![Err(Error::Task("down")), Err(Error::Task("bad request"))];
    let (result, began) = replay(&policy, outcomes).await;
    let errors = vec![Error::Task("down"), Error::Task("bad request")];
    assert_eq!(result, Err(Error::RetryExhausted { errors }));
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

// RD-008, D-012: a terminal failure ends the operation as itself, also after earlier failures
#[tokio::test(start_paused = true)]
async fn a_terminal_failure_is_returned_as_itself() {
    let stage = CancelStage::Queued;
    let reason = String::new();
    for terminal in [
        Error::Cancelled { stage }, // from any source: this policy has no token
        Error::Closed,
        Error::DeadlineUnreachable,
        Error::InvalidJobOptions { reason },
    ] {
        let events = Log::default();
        let policy = Retry::new().on_event(noting(&events));
        let outcomes = vec![Err(Error::Task("down")), Err(terminal.clone())];
        let (result, began) = replay(&policy, outcomes).await;
        assert_eq!((result, began), (Err(terminal.clone()), vec![0, 100]));
        assert_eq!(
            events.all(),
            [
                "1 TransientFailure Some(100ms)".to_owned(),
                "2 Ignore None".to_owned(),
                format!("Stopped {{ error: {terminal:?} }}"),
            ]
        );
    }
}

// RD-007: also after an earlier failure, the caller's cancellation is a plain `Cancelled`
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
    let stage = CancelStage::PreAdmission;
    assert_eq!(result, Err(Error::Cancelled { stage }));
    assert_eq!(zero.elapsed(), SECOND);
    assert_eq!(
        events.all(),
        [
            "1 TransientFailure Some(60s)",
            "Stopped { error: Cancelled { stage: PreAdmission } }",
        ]
    );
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
        let stage = CancelStage::Executing;
        assert_eq!(run.await, Err(Error::Cancelled { stage }));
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
    assert_eq!(
        (limit.snapshot().in_flight, attempts.current()),
        (0, 0),
        "the first attempt is over and the wait holds nothing"
    );
    let held = hold(&limit).await;
    clock.advance(SECOND).await;
    assert!(poll!(retrying.as_mut()).is_pending());
    assert_eq!(
        (limit.snapshot().queued, attempts.current()),
        (1, 0),
        "the second attempt queues like anyone"
    );
    held.finish(()).await;
    assert!(poll!(retrying.as_mut()).is_pending());
    clock.advance(SECOND).await;
    assert!(matches!(retrying.await, Err(Error::RetryExhausted { errors }) if errors.len() == 3));
    assert_eq!(attempts.peak(), 1, "attempts run one after the other");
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
    limit.run(ok()).await.unwrap();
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
    let timed_out = Error::TimedOut {
        stage: TimeoutStage::Execution,
    };
    let dropped = Error::Cancelled {
        stage: CancelStage::Executing,
    };
    for (errors, unknown) in [
        (vec![timed_out.clone()], true),
        (vec![unavailable.clone(), timed_out], true),
        (vec![unavailable.clone(), dropped], true),
        (vec![rejected.clone()], false),
        (vec![unavailable.clone(), rejected], false),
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

    // A cancellation during a wait says nothing of earlier attempts. That is safe here, because
    // this policy repeats only failures after which nothing was written.
    let token = CancellationToken::new();
    let options = JobOptions::new().cancellation(token.clone());
    let policy = write_policy();
    let retrying = policy.run_with(options, |_| async { Err::<(), _>(unavailable.clone()) });
    let cancel = async {
        tokio::time::sleep(SECOND / 2).await;
        token.cancel();
    };
    let (result, ()) = tokio::join!(retrying, cancel);
    let stage = CancelStage::PreAdmission;
    assert_eq!(result, Err(Error::Cancelled { stage }));
    assert!(!write_may_have_happened(&result.unwrap_err()));
}

// D-010: `attempts` counts the first execution, so zero is not a number of attempts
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
