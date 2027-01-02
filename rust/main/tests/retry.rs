//! RD: what `Retry` repeats, how long it waits and what it announces.
//! What it reports is in `retry_results.rs`, cancellation in `retry_cancel.rs`, and the caller's
//! deadline with what a retried operation needs in `retry_safety.rs`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;
mod retry_kit;

use std::{
    cell::Cell,
    panic::AssertUnwindSafe,
    pin::pin,
    sync::{Arc, Mutex},
    time::Duration,
};

use common::{Log, MS, Meter, hold, ok};
use futures::{FutureExt, poll};
use limitful::{
    CancelStage, ConfigError, Error, JobOptions, ManualClock, OutcomeClass, RateController, Retry,
    Shutdown, TimeoutStage,
};
use retry_kit::{SECOND, all_failed, ends, exhausted, failed, noting, replay, verbatim};

const QUEUE_WAIT: TimeoutStage = TimeoutStage::QueueWait;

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
        all_failed(vec![]),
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
    let (retried, ()) = tokio::join!(ends(retried), release);
    assert_eq!((retried, attempts), (Ok(1), 2));
}

// RD-012: one event per failed attempt, with the operation's id, the attempt's number, error and
// time, then one for the end
#[tokio::test(start_paused = true)]
async fn events_are_one_per_attempt_and_one_end() {
    let events = Log::default();
    let policy = Retry::with_delay(SECOND).on_event(verbatim(&events));
    let result = policy
        .run_with(JobOptions::new().id("order-7"), |_| async {
            tokio::time::sleep(SECOND).await;
            Err::<(), _>(Error::Task("down"))
        })
        .await;
    assert_eq!(result, exhausted(3).map(drop));
    let failed = |attempt, next_delay, elapsed| {
        format!(
            "AttemptFailed {{ operation_id: JobId(order-7), attempt: {attempt}, \
             class: TransientFailure, next_delay: {next_delay}, error: Task(\"down\"), \
             elapsed: {elapsed} }}"
        )
    };
    assert_eq!(
        events.all(),
        [
            failed(1, "Some(1s)", "1s"),
            failed(2, "Some(1s)", "3s"),
            failed(3, "None", "5s"),
            "Exhausted { operation_id: JobId(order-7), attempts: 3, elapsed: 5s }".to_owned(),
        ]
    );
}

// RD-009, RD-012: a declined failure stops at once, with the errors gathered so far
#[tokio::test(start_paused = true)]
async fn a_declined_failure_keeps_the_errors_gathered_so_far() {
    let events = Log::default();
    let policy = Retry::new().classify(only_down).on_event(noting(&events));
    let outcomes = vec![Err(Error::Task("down")), Err(Error::Task("bad request"))];
    let (result, began) = replay(&policy, outcomes).await;
    let errors = vec![Error::Task("down"), Error::Task("bad request")];
    assert_eq!(result, Err(all_failed(errors)));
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
    let result = ends(retrying).await;
    assert_eq!(result, exhausted(3).map(drop));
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
    let error = ends(job).await.map_err(Error::flatten).unwrap_err();
    assert!(matches!(error, Error::RetryExhausted { .. }));
    limit.run(ok()).await.unwrap();
}

// RS-015: a source that leaves the range cannot break a backoff: its numbers are brought into it
#[tokio::test(start_paused = true)]
async fn a_random_source_out_of_range_is_clamped() {
    let below_one = 1.0 - f64::EPSILON / 2.0;
    for (drawn, given) in [
        (7.0, below_one),
        (1.0, below_one),
        (-3.0, 0.0),
        (f64::NAN, 0.0),
        (f64::INFINITY, 0.0),
        (f64::NEG_INFINITY, 0.0),
        (0.25, 0.25),
    ] {
        let seen = Log::default();
        let sink = seen.clone();
        let policy = Retry::with_backoff(move |context| {
            let draw = context.random();
            sink.push(draw);
            // The backoff of the rustdoc example, which panics on a number above 2.
            (100 * MS * context.attempt).mul_f64(1.0 - draw / 2.0)
        })
        .random(move || drawn);
        let run = AssertUnwindSafe(replay(&policy, failed(3))).catch_unwind();
        assert_eq!(run.await.unwrap().0, exhausted(3), "a draw of {drawn}");
        assert_eq!(seen.all(), [given, given], "a draw of {drawn}");
    }
}

// RS-006: a wait of zero still lets other tasks run, so a holder can leave between two refusals
#[tokio::test]
async fn a_zero_delay_lets_other_tasks_run() {
    let limit = RateController::builder(1).max_queued(0).build().unwrap();
    let mut held = hold(&limit).await;
    held.release(()); // the holder needs one more poll to finish
    let attempts = Cell::new(0);
    let result = Retry::<std::convert::Infallible>::with_delay(Duration::ZERO)
        .attempts(10_000)
        .classify(|_| OutcomeClass::Overloaded)
        .run(|| {
            attempts.set(attempts.get() + 1);
            limit.run(ok())
        })
        .await;
    assert_eq!((result, attempts.get()), (Ok(()), 2));
}

// RS-006: `Retry` cannot look into your error type, so a nested controller's outcome is flattened
// inside the attempt. Left nested, its `Closed` looks like your own failure and is repeated
#[tokio::test(start_paused = true)]
async fn nested_controllers_are_flattened_inside_the_attempt() {
    let outer = RateController::builder(1).build().unwrap();
    let inner = RateController::builder(1).build().unwrap();
    inner.close(Shutdown::Drain);
    let (outer, inner) = (&outer, &inner);

    let attempts = Cell::new(0);
    let nested = Retry::new()
        .run(|| {
            attempts.set(attempts.get() + 1);
            outer.run(inner.run(async { Ok::<(), &str>(()) }))
        })
        .await;
    let errors = vec![Error::Task(Error::Closed); 3];
    assert_eq!(nested, Err(all_failed(errors)));
    assert_eq!(attempts.get(), 3);

    attempts.set(0);
    let flat = Retry::new()
        .run(|| {
            attempts.set(attempts.get() + 1);
            async move {
                let job = outer.run(inner.run(async { Ok::<(), &str>(()) })).await;
                job.map_err(Error::flatten)
            }
        })
        .await;
    assert_eq!((flat, attempts.get()), (Err(Error::Closed), 1));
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
