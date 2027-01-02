//! RD, continued: how the result of a retried operation reads (its attempts, what ended it, its
//! message and its cause), what an outer `Retry` makes of it, and whose operation an event is.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;
mod retry_kit;

use std::{cell::Cell, error::Error as StdError, fmt};

use common::{Log, MS, hold, ok, record};
use limitful::{
    CancelStage, CancellationToken, Error, JobOptions, JobOutcome, OutcomeClass, Overflow,
    RateController, Retry, RetryEvent, Shutdown, StartDeadline, TimeoutStage,
};
use retry_kit::{SECOND, all_failed, cut_short, ends, replay};
use tokio::time::Instant;

#[derive(Debug, Clone, PartialEq)]
struct Failure(&'static str);

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl StdError for Failure {}

/// One attempt of three ran and failed; the wait before the next would end after the deadline.
async fn stopped_by_the_deadline() -> (Error<Failure>, u32) {
    let made = Cell::new(0);
    let options = JobOptions::new().deadline(StartDeadline::at(Instant::now() + 50 * MS));
    let result = Retry::new()
        .run_with(options, |_| {
            made.set(made.get() + 1);
            async { Err::<(), _>(Error::Task(Failure("gateway unavailable"))) }
        })
        .await;
    (result.unwrap_err(), made.get())
}

/// Every message of the error and its sources, as `anyhow` prints a chain.
fn report(error: &(dyn StdError + 'static)) -> String {
    let mut text = error.to_string();
    let mut next = error.source();
    while let Some(cause) = next {
        text = format!("{text}: {cause}");
        next = cause.source();
    }
    text
}

/// The error that `error` names as its cause.
fn cause_of(error: &Error<Failure>) -> Option<&Error<Failure>> {
    error.source()?.downcast_ref()
}

// RD-010, D-017: `errors` holds one error per attempt. A deadline that ends retrying between two
// attempts is not one of them: it is what the operation was `ended_by`
#[tokio::test(start_paused = true)]
async fn a_deadline_between_attempts_is_not_counted_as_an_attempt() {
    let (error, made) = stopped_by_the_deadline().await;
    let unavailable = Error::Task(Failure("gateway unavailable"));
    assert_eq!(
        error,
        cut_short(vec![unavailable], Error::DeadlineUnreachable)
    );
    let Error::RetryExhausted { errors, ended_by } = &error else {
        panic!("{error:?}");
    };
    assert_eq!((errors.len(), made), (1, 1), "one attempt, one error");
    assert_eq!(ended_by.as_deref(), Some(&Error::DeadlineUnreachable));
    assert_eq!(
        error.to_string(),
        "gave up after 1 attempt: the start deadline cannot be met"
    );
}

// RD-010, D-017: when the attempts run out, or a failure is declined after earlier ones, nothing
// else ended the operation, and the message counts the attempts that were made
#[tokio::test(start_paused = true)]
async fn the_message_counts_the_attempts_that_were_made() {
    let failing = || async { Err::<(), _>(Error::Task(Failure("down"))) };
    let all = Retry::new().run(failing).await.unwrap_err();
    assert_eq!(all, all_failed(vec![Error::Task(Failure("down")); 3]));
    assert_eq!(all.to_string(), "failed after 3 attempts");

    let once = Retry::new().attempts(1).run(failing).await.unwrap_err();
    assert_eq!(once.to_string(), "failed after 1 attempt");

    let declined = Retry::new()
        .attempts(5)
        .classify(|error| match error {
            Error::Task(Failure("down")) => OutcomeClass::TransientFailure,
            _ => OutcomeClass::CallerError,
        })
        .run_with(JobOptions::new(), |attempt| async move {
            let failure = if attempt.attempt == 1 { "down" } else { "bad" };
            Err::<(), _>(Error::Task(Failure(failure)))
        })
        .await
        .unwrap_err();
    assert_eq!(declined.to_string(), "failed after 2 attempts");
}

// D-017: the cause of the result is the error of the last attempt, also when a deadline ended the
// operation, so a report of the chain names the real failure. The message does not repeat it
#[tokio::test(start_paused = true)]
async fn the_cause_is_the_error_of_the_last_attempt() {
    let (late, _) = stopped_by_the_deadline().await;
    let unavailable = Error::Task(Failure("gateway unavailable"));
    assert_eq!(cause_of(&late), Some(&unavailable));
    assert!(report(&late).contains("gateway unavailable"));
    assert!(!late.to_string().contains("gateway unavailable"));

    let mut names = ["first", "second", "third"].into_iter();
    let all = Retry::new()
        .run(|| {
            let failure = Failure(names.next().unwrap());
            async { Err::<(), _>(Error::Task(failure)) }
        })
        .await
        .unwrap_err();
    assert_eq!(cause_of(&all), Some(&Error::Task(Failure("third"))));
    assert!(report(&all).ends_with("third"), "{}", report(&all));
    assert!(!all.to_string().contains("third"));

    // A result built by hand with no attempt has no cause, whatever ended it.
    let unattempted = cut_short(Vec::<Error<Failure>>::new(), Error::Closed);
    assert!(unattempted.source().is_none());
    assert_eq!(
        unattempted.to_string(),
        "gave up after 0 attempts: closed: no new work is accepted"
    );
}

/// `describe` of `docs/rust/v1/controller.md`, "Errors and outcomes".
fn describe<E: fmt::Display>(error: &Error<E>) -> String {
    match error {
        Error::RetryExhausted { errors, ended_by } => {
            let started = errors
                .iter()
                .filter(|e| matches!(e, Error::Task(_)))
                .count();
            let refused = errors.iter().filter(|e| e.is_rejection()).count();
            let ending = match ended_by {
                Some(ending) => format!("; then: {ending}"),
                None => String::new(),
            };
            format!(
                "{} attempts: {started} reached the gateway, {refused} were refused at admission{ending}",
                errors.len()
            )
        }
        other => other.to_string(),
    }
}

// RD-010: the example of the controller page counts attempts, whatever ended the operation
#[tokio::test(start_paused = true)]
async fn the_example_of_the_controller_page_counts_attempts() {
    let (late, _) = stopped_by_the_deadline().await;
    assert_eq!(
        describe(&late),
        "1 attempts: 1 reached the gateway, 0 were refused at admission; \
         then: the start deadline cannot be met"
    );
    let refused = all_failed(vec![Error::Task("down"), Error::QueueFull]);
    assert_eq!(
        describe(&refused),
        "2 attempts: 1 reached the gateway, 1 were refused at admission"
    );
}

/// An outer retry that repeats everything it may, around an inner retry around a controller that
/// closes once work ran. Returns the result, how often the outer one called the inner one, and
/// what the outer `classify` was shown.
async fn nested_around_a_closing_controller(
    work_runs_first: bool,
) -> (Error<&'static str>, u32, usize) {
    let limit = RateController::builder(1).build().unwrap();
    if !work_runs_first {
        limit.close(Shutdown::Drain);
    }
    let asked = Log::default();
    let sink = asked.clone();
    let outer = Retry::<&str>::new().classify(move |_| {
        sink.push(());
        OutcomeClass::TransientFailure
    });
    let inner = Retry::<&str>::new();
    let calls = Cell::new(0);
    let nested = outer.run(|| {
        calls.set(calls.get() + 1);
        inner.run(|| {
            let job = limit.run(async { Err::<(), _>("down") });
            let limit = &limit;
            async move {
                let ended = job.await;
                limit.close(Shutdown::Drain);
                ended
            }
        })
    });
    let error = ends(nested).await.unwrap_err();
    (error, calls.get(), asked.all().len())
}

// RD-008, D-250: a closed controller is always terminal. It stays so one level up, when it ended an
// inner retry after work ran: the outer `classify` is not asked and nothing is repeated
#[tokio::test(start_paused = true)]
async fn a_closed_controller_ends_an_outer_retry_too() {
    let after_work = nested_around_a_closing_controller(true).await;
    let ended = cut_short(vec![Error::Task("down")], Error::Closed);
    assert_eq!(after_work, (ended, 1, 0));
    // With no work before it the plain `Closed` ends both.
    let at_once = nested_around_a_closing_controller(false).await;
    assert_eq!(at_once, (Error::Closed, 1, 0));
}

// RD-008, D-250: the same for the caller's deadline of the inner retry. The work is not sent again
#[tokio::test(start_paused = true)]
async fn a_missed_deadline_ends_an_outer_retry_too() {
    let sent = Cell::new(0);
    let start_by = StartDeadline::at(Instant::now() + SECOND);
    let inner = Retry::<&str>::with_delay(SECOND * 2);
    let outer = Retry::<&str>::new().classify(|_| OutcomeClass::TransientFailure);
    let nested = outer.run(|| {
        inner.run_with(JobOptions::new().deadline(start_by), |_| {
            sent.set(sent.get() + 1);
            async { Err::<(), _>(Error::Task("down")) }
        })
    });
    let ended = cut_short(vec![Error::Task("down")], Error::DeadlineUnreachable);
    assert_eq!((ends(nested).await, sent.get()), (Err(ended), 1));
}

// RD-008, D-250: what decides is the error that ended the inner retry. One that is always terminal
// ends the outer retry unasked; an inner retry that only ran out of attempts may be opted in
#[tokio::test(start_paused = true)]
async fn an_inner_result_is_terminal_only_by_what_ended_it() {
    let ran = || vec![Error::Task("down")];
    let reason = String::new;
    let waiting = |stage| Error::TimedOut { stage };
    for ending in [
        Error::Closed,
        Error::DeadlineUnreachable,
        waiting(TimeoutStage::QueueWait),
        waiting(TimeoutStage::PreAdmission),
        Error::InvalidJobOptions { reason: reason() },
        Error::InvalidGroupConfiguration {
            group: reason(),
            reason: reason(),
        },
    ] {
        let asked = Log::default();
        let sink = asked.clone();
        let outer = Retry::new().classify(move |_| {
            sink.push(());
            OutcomeClass::Overloaded
        });
        let inner = cut_short(ran(), ending);
        let (result, began) = replay(&outer, vec![Err(inner.clone())]).await;
        assert_eq!((result, began.len()), (Err(inner), 1));
        assert!(asked.all().is_empty(), "`classify` is not asked about it");
    }

    let outer = Retry::new().classify(|_| OutcomeClass::Overloaded);
    for repeatable in [all_failed(ran()), cut_short(ran(), Error::QueueFull)] {
        let (result, began) = replay(&outer, vec![Err(repeatable), Ok(5)]).await;
        assert_eq!((result, began.len()), (Ok(5), 2));
    }
}

/// The kind of an event and the operation it belongs to.
fn owner<E>(event: &RetryEvent<'_, E>) -> (String, &'static str) {
    let (id, kind) = match event {
        RetryEvent::AttemptFailed { operation_id, .. } => (operation_id, "AttemptFailed"),
        RetryEvent::Succeeded { operation_id, .. } => (operation_id, "Succeeded"),
        RetryEvent::Exhausted { operation_id, .. } => (operation_id, "Exhausted"),
        RetryEvent::Stopped { operation_id, .. } => (operation_id, "Stopped"),
        _ => panic!("an event this test does not know"),
    };
    (id.to_string(), kind)
}

// RD-012: every event names its operation, by the id the caller gave it. Two operations of one
// shared policy that are cancelled have no errors in their results, and can still be told apart
#[tokio::test(start_paused = true)]
async fn events_of_a_shared_policy_name_their_operation() {
    let events = Log::default();
    let sink = events.clone();
    let policy = Retry::new().on_event(move |event| sink.push(owner(event)));
    let token = CancellationToken::new();
    let call = |id: &'static str| {
        let options = JobOptions::new().id(id).cancellation(token.clone());
        policy.run_with(options, |_| async { Err::<(), _>(Error::Task("down")) })
    };
    let cancel = async {
        tokio::time::sleep(MS).await;
        token.cancel();
    };
    let (first, second, ()) = tokio::join!(call("invoice-1"), call("invoice-2"), cancel);
    let stage = CancelStage::Executing;
    let cancelled = Err(Error::Cancelled { stage });
    assert_eq!((first, second), (cancelled.clone(), cancelled));
    for id in ["invoice-1", "invoice-2"] {
        let mine: Vec<_> = events
            .all()
            .into_iter()
            .filter(|(of, _)| of == id)
            .collect();
        let kinds: Vec<_> = mine.iter().map(|(_, kind)| *kind).collect();
        assert_eq!(kinds, ["AttemptFailed", "Stopped"], "{id}");
    }
    assert_eq!(events.all().len(), 4);
}

// RD-012: an operation without an id gets a generated one, the same in all its events and another
// for every operation, with `run` as with `run_with`
#[tokio::test(start_paused = true)]
async fn an_operation_without_an_id_gets_one_for_all_its_events() {
    let events = Log::default();
    let sink = events.clone();
    let policy = Retry::new().on_event(move |event| sink.push(owner(event)));

    let (failed, _) = replay(&policy, vec![Err(Error::Task("down")); 3]).await;
    assert!(failed.is_err());
    let of_the_first = events.all();
    let kinds: Vec<_> = of_the_first.iter().map(|(_, kind)| *kind).collect();
    let failed_thrice = [
        "AttemptFailed",
        "AttemptFailed",
        "AttemptFailed",
        "Exhausted",
    ];
    assert_eq!(kinds, failed_thrice);
    let first = of_the_first[0].0.clone();
    assert!(first.starts_with("job-"), "{first}");
    assert!(of_the_first.iter().all(|(id, _)| *id == first));

    let mut outcomes = vec![Err(Error::Task("down")), Ok(1)].into_iter();
    let succeeded = policy
        .run_with(JobOptions::new(), |_| {
            let next = outcomes.next().unwrap();
            async move { next }
        })
        .await;
    assert_eq!(succeeded, Ok(1));
    let of_the_second = events.all().split_off(of_the_first.len());
    let kinds: Vec<_> = of_the_second.iter().map(|(_, kind)| *kind).collect();
    assert_eq!(kinds, ["AttemptFailed", "Succeeded"]);
    let second = of_the_second[0].0.clone();
    assert!(of_the_second.iter().all(|(id, _)| *id == second));
    assert_ne!(first, second);

    // A first success through a controller is announced with an id of its own as well.
    let limit = RateController::builder(1).build().unwrap();
    let events = Log::default();
    let sink = events.clone();
    let policy = Retry::new().on_event(move |event| sink.push(owner(event)));
    policy.run(|| limit.run(ok())).await.unwrap();
    let of_the_third = events.all();
    assert_eq!(of_the_third.len(), 1, "{of_the_third:?}");
    let (third, kind) = &of_the_third[0];
    assert_eq!(*kind, "Succeeded");
    assert!(third.starts_with("job-") && *third != first && *third != second);
}

// RD-012: with an id of the caller's, a controller names the job of every attempt by the same id,
// so the two kinds of events can be joined
#[tokio::test(start_paused = true)]
async fn the_operation_id_is_the_job_id_of_its_attempts() {
    let limit = RateController::builder(1).build().unwrap();
    let jobs = record(&limit);
    let events = Log::default();
    let sink = events.clone();
    let policy = Retry::new()
        .attempts(2)
        .on_event(move |event| sink.push(owner(event)));
    let options = JobOptions::new().id("invoice-9");
    let sent = policy.run_with(options, |attempt| {
        limit.run_with(attempt.job_options(), async { Err::<(), _>("down") })
    });
    assert!(ends(sent).await.is_err());
    let failed = ("invoice-9".to_owned(), JobOutcome::Failed);
    assert_eq!(jobs.outcomes(), [failed.clone(), failed]);
    let kinds = ["AttemptFailed", "AttemptFailed", "Exhausted"];
    assert_eq!(
        events.all(),
        kinds.map(|kind| ("invoice-9".to_owned(), kind))
    );
}

// RS-006, R06b-1: a result that was flattened inside the attempt is no rejection either once an
// attempt may have run, and flattening a result keeps what ended it
#[tokio::test(start_paused = true)]
async fn a_flattened_result_is_no_rejection_once_an_attempt_ran() {
    let tenant = RateController::builder(1).build().unwrap();
    let global = RateController::builder(1).build().unwrap();
    let sent = Cell::new(0);
    let policy = Retry::<&str>::new();
    let nested = policy.run(|| {
        sent.set(sent.get() + 1);
        let job = tenant.run(global.run(async { Err::<(), _>("down") }));
        let global = &global;
        async move {
            let ended = job.await.map_err(Error::flatten);
            global.close(Shutdown::Drain);
            ended
        }
    });
    let error = ends(nested).await.unwrap_err();
    assert_eq!(error, cut_short(vec![Error::Task("down")], Error::Closed));
    assert!(!error.is_rejection());
    assert_eq!(
        sent.get(),
        2,
        "the second attempt met the closed controller"
    );

    // A retry inside a controller: one level is removed and the result stays what it was.
    let inside: Error<Error<&str>> = Error::Task(error.clone());
    assert_eq!(inside.flatten(), error);
    let layered: Error<Error<&str>> = cut_short(
        vec![Error::Task(Error::Task("down")), Error::QueueFull],
        Error::Task(Error::Closed),
    );
    let flat = layered.flatten();
    let errors = vec![Error::Task("down"), Error::QueueFull];
    assert_eq!(flat, cut_short(errors, Error::Closed));
    assert!(!flat.is_rejection());
}

// RD-008: a controller reports a missed start deadline as a queue-wait timeout wherever the job
// waited, also in the waiting room. Arriving at the deadline, it is the caller's deadline
#[tokio::test(start_paused = true)]
async fn a_deadline_missed_in_a_waiting_room_is_a_queue_wait_timeout() {
    let limit = RateController::builder(1)
        .max_queued(0)
        .overflow(Overflow::Wait { max_waiting: 1 })
        .build()
        .unwrap();
    let held = hold(&limit).await;
    let asked = Log::default();
    let sink = asked.clone();
    let policy = Retry::<&str>::new().classify(move |_| {
        sink.push(());
        OutcomeClass::Overloaded
    });
    let options = JobOptions::new().deadline(StartDeadline::within(SECOND));
    let waiting = policy.run_with(options, |attempt| {
        limit.run_with(attempt.job_options(), async { Ok(()) })
    });
    let stage = TimeoutStage::QueueWait;
    assert_eq!(ends(waiting).await, Err(Error::TimedOut { stage }));
    assert!(asked.all().is_empty(), "`classify` is not asked about it");
    held.finish(()).await;
}
