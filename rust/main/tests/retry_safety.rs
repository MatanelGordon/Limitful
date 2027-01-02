//! RD, continued: the caller's deadline, and what a retried operation needs and leaves behind.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;
mod retry_kit;

use std::{future::Future, panic::AssertUnwindSafe, pin::pin, time::Duration};

use common::{Log, MS, hold, ok};
use futures::{FutureExt, executor::block_on, poll};
use limitful::{
    Attempt, CancelStage, CancellationToken, Clock, Error, JobOptions, ManualClock, OutcomeClass,
    RateController, Retry, StartDeadline, TimeoutStage,
};
use retry_kit::{Late, SECOND, all_failed, cut_short, down, ends, exhausted, noting};
use tokio::time::Instant;

const QUEUE_WAIT: TimeoutStage = TimeoutStage::QueueWait;

/// `n` attempts that ran and failed, and then the deadline that refused the next wait.
fn out_of_time(n: usize) -> Result<u32, Error<&'static str>> {
    let errors = vec![Error::Task("down"); n];
    Err(cut_short(errors, Error::DeadlineUnreachable))
}

// D-250, D-017: an absolute deadline is one budget: a wait that would end after it is not begun.
// The attempts before it ran, so their errors come back. A relative deadline restarts every time
#[tokio::test(start_paused = true)]
async fn an_absolute_deadline_ends_retrying() {
    let run = async |deadline| {
        let events = Log::default();
        let mut attempts = 0;
        let options = JobOptions::new().deadline(deadline);
        let policy = Retry::with_delay(SECOND)
            .attempts(5)
            .on_event(noting(&events));
        let zero = Instant::now();
        let result = policy
            .run_with(options, |_| {
                attempts += 1;
                down()
            })
            .await;
        (result, attempts, zero.elapsed(), events.all().pop())
    };
    // The third start is exactly on time; a fourth would be late, so its wait is not begun.
    let at = StartDeadline::at(Instant::now() + SECOND * 2);
    let stopped = Some("Stopped { error: DeadlineUnreachable }".to_owned());
    assert_eq!(run(at).await, (out_of_time(3), 3, SECOND * 2, stopped));
    let each = StartDeadline::within(SECOND / 2);
    let ran_out = Some("Exhausted { attempts: 5, elapsed: 4s }".to_owned());
    assert_eq!(run(each).await, (exhausted(5), 5, SECOND * 4, ran_out));
}

// D-250: the budget refuses the next wait also when every attempt was refused. Then nothing ran,
// and the result is the plain `DeadlineUnreachable`
#[tokio::test(start_paused = true)]
async fn a_deadline_after_refusals_only_is_returned_as_itself() {
    let limit = RateController::builder(1).max_queued(0).build().unwrap();
    let held = hold(&limit).await;
    let events = Log::default();
    let policy = Retry::<&str>::with_delay(SECOND)
        .classify(|_| OutcomeClass::Overloaded)
        .on_event(noting(&events));
    let options = JobOptions::new().deadline(StartDeadline::at(Instant::now() + SECOND / 2));
    let result = policy
        .run_with(options, |attempt| {
            limit.run_with(attempt.job_options(), async { Ok(()) })
        })
        .await;
    assert_eq!(result, Err(Error::DeadlineUnreachable));
    assert_eq!(
        events.all(),
        [
            "1 Overloaded None",
            "Stopped { error: DeadlineUnreachable }"
        ]
    );
    held.finish(()).await;
}

// RD-010, D-017: the deadline is about the start. The last attempt began in time, so that it ends
// after the deadline changes nothing: every attempt's error comes back
#[tokio::test(start_paused = true)]
async fn the_last_attempt_ending_after_the_deadline_keeps_every_error() {
    let events = Log::default();
    let options = JobOptions::new().deadline(StartDeadline::at(Instant::now() + SECOND));
    let names = ["first", "second", "third"];
    let result = Retry::new()
        .on_event(noting(&events))
        .run_with(options, |attempt| async move {
            if attempt.attempt == 3 {
                tokio::time::sleep(SECOND).await; // begins at 200 ms, ends at 1.2 s
            }
            Err::<(), _>(Error::Task(names[attempt.attempt as usize - 1]))
        })
        .await;
    let errors = names.map(Error::Task).to_vec();
    assert_eq!(result, Err(all_failed(errors)));
    assert_eq!(
        events.all().pop().unwrap(),
        "Exhausted { attempts: 3, elapsed: 1.2s }"
    );
}

// D-250: a failure that arrives after the deadline is classified like any other. The deadline
// only refuses the wait that would follow
#[tokio::test(start_paused = true)]
async fn a_failure_after_the_deadline_is_classified() {
    let events = Log::default();
    let policy = Retry::new()
        .classify(|_| OutcomeClass::Overloaded)
        .on_event(noting(&events));
    let options = JobOptions::new().deadline(StartDeadline::at(Instant::now() + SECOND));
    let mut attempts = 0;
    let result = policy
        .run_with(options, |_| {
            attempts += 1;
            async {
                tokio::time::sleep(SECOND * 2).await;
                down().await
            }
        })
        .await;
    assert_eq!((result, attempts), (out_of_time(1), 1));
    assert_eq!(
        events.all(),
        [
            "1 Overloaded None",
            "Stopped { error: DeadlineUnreachable }"
        ]
    );
}

// D-250: exactly at the deadline is on time, for `Retry` as for a controller
#[tokio::test(start_paused = true)]
async fn exactly_at_the_deadline_is_on_time() {
    let now = Instant::now();
    let options = || JobOptions::new().deadline(StartDeadline::at(now));
    // With no wait every attempt starts at the deadline itself.
    let no_wait = Retry::with_delay(Duration::ZERO);
    assert_eq!(no_wait.run_with(options(), |_| down()).await, exhausted(3));
    // The smallest wait ends after it.
    let shortest = Retry::with_delay(Duration::from_nanos(1));
    assert_eq!(
        shortest.run_with(options(), |_| down()).await,
        out_of_time(1)
    );
    // A controller agrees: a free slot at the deadline is a start.
    let limit = RateController::builder(1).build().unwrap();
    let started = Retry::<&str>::new()
        .run_with(options(), |attempt| {
            limit.run_with(attempt.job_options(), async { Ok(1) })
        })
        .await;
    assert_eq!(started, Ok(1));
    // Without a free slot the attempt times out at once, and that is the missed deadline.
    let held = hold(&limit).await;
    let policy = Retry::<&str>::new().classify(|_| OutcomeClass::Overloaded);
    // The deadline is the only way out of the queue.
    let missed = ends(policy.run_with(options(), |attempt| {
        limit.run_with(attempt.job_options(), async { Ok(1) })
    }));
    assert_eq!(missed.await, Err(Error::TimedOut { stage: QUEUE_WAIT }));
    held.finish(()).await;
}

// RS-006: a wait or a deadline too long to represent neither panics nor overflows, and the token
// still ends such a wait
#[tokio::test]
async fn endless_waits_do_not_overflow() {
    let clock = ManualClock::new();
    let policy = || Retry::with_delay(Duration::MAX).clock(clock.clone());
    let at = JobOptions::new().deadline(StartDeadline::at(clock.now() + SECOND));
    let refused = policy();
    // Nobody moves this clock: were the wait begun, it would never end.
    assert_eq!(ends(refused.run_with(at, |_| down())).await, out_of_time(1));

    let token = CancellationToken::new();
    let options = JobOptions::new()
        .deadline(StartDeadline::within(Duration::MAX))
        .cancellation(token.clone());
    let endless = policy();
    let mut run = pin!(endless.run_with(options, |_| down()));
    assert!(poll!(run.as_mut()).is_pending());
    token.cancel();
    let stage = CancelStage::Executing;
    assert_eq!(ends(run).await, Err(Error::Cancelled { stage }));
}

// D-250: the caller's deadline is terminal, so nothing runs once it has passed
#[tokio::test(start_paused = true)]
async fn no_attempt_starts_after_the_deadline() {
    let run = async |deadline| {
        let events = Log::default();
        let mut attempts = 0;
        let result = Retry::new()
            .on_event(noting(&events))
            .run_with(JobOptions::new().deadline(deadline), |_| {
                attempts += 1;
                async { Ok(()) }
            })
            .await;
        (result, attempts, events.all())
    };
    let past = Instant::now();
    assert_eq!(
        run(StartDeadline::at(past)).await.0,
        Ok(()),
        "a start exactly at the deadline is on time"
    );
    tokio::time::advance(MS).await;
    let (result, attempts, events) = run(StartDeadline::at(past)).await;
    assert_eq!((result, attempts), (Err(Error::DeadlineUnreachable), 0));
    assert_eq!(events, ["Stopped { error: DeadlineUnreachable }"]);
}

// D-250, D-017: a timer that fires late, after the deadline, starts no attempt. The attempt
// before it ran, so its error comes back with the timeout
#[tokio::test]
async fn a_late_timer_after_work_ran_keeps_the_errors() {
    let clock = Late::new();
    let options = || JobOptions::new().deadline(StartDeadline::at(clock.now() + SECOND));
    let stage = TimeoutStage::PreAdmission;
    let errors = vec![Error::Task("down")];
    let too_late = Err(cut_short(errors, Error::TimedOut { stage }));

    let events = Log::default();
    let mut attempts = 0;
    let alone = Retry::with_delay(SECOND)
        .clock(clock.clone())
        .on_event(noting(&events))
        .run_with(options(), |_| {
            attempts += 1;
            async { Err::<(), _>(Error::Task("down")) }
        })
        .await;
    assert_eq!((&alone, attempts), (&too_late, 1));
    assert_eq!(
        events.all(),
        [
            "1 TransientFailure Some(1s)",
            "Stopped { error: TimedOut { stage: PreAdmission } }",
        ]
    );

    // Behind a controller the late attempt is not submitted either.
    let limit = RateController::builder(1)
        .clock(clock.clone())
        .build()
        .unwrap();
    let mut submitted = 0;
    let controlled = Retry::with_delay(SECOND)
        .clock(clock.clone())
        .run_with(options(), |attempt| {
            submitted += 1;
            limit.run_with(attempt.job_options(), async { Err::<(), _>("down") })
        })
        .await;
    assert_eq!((controlled, submitted), (too_late, 1));

    // When the only attempt was refused, nothing ran and the timeout comes alone.
    let mut refused = 0;
    let nothing_ran = Retry::with_delay(SECOND)
        .clock(clock.clone())
        .classify(|_| OutcomeClass::Overloaded)
        .run_with(options(), |_| {
            refused += 1;
            async { Err::<(), Error<&str>>(Error::QueueFull) }
        })
        .await;
    assert_eq!((nothing_ran, refused), (Err(Error::TimedOut { stage }), 1));
}

// D-250: a deadline of the caller that an attempt missed is terminal, whatever `classify` says
#[tokio::test(start_paused = true)]
async fn an_expired_deadline_is_never_repeated() {
    let within = || StartDeadline::within(SECOND);
    let at = || StartDeadline::at(Instant::now() + SECOND);
    for deadline in [within, at] {
        let limit = RateController::builder(1).build().unwrap();
        let held = hold(&limit).await;
        let asked = Log::default();
        let sink = asked.clone();
        let policy = Retry::<&str>::new().classify(move |_| {
            sink.push(());
            OutcomeClass::TransientFailure
        });
        let mut attempts = 0;
        // The deadline is the only way out of the queue.
        let queued = policy.run_with(JobOptions::new().deadline(deadline()), |attempt| {
            attempts += 1;
            limit.run_with(attempt.job_options(), async { Ok(()) })
        });
        let result = ends(queued).await;
        let missed = Error::TimedOut { stage: QUEUE_WAIT };
        assert_eq!((result, attempts), (Err(missed), 1));
        assert!(asked.all().is_empty(), "`classify` is not asked about it");
        held.finish(()).await;
    }
}

// D-250, D-017: the same missed deadline after an attempt that ran is what `RetryExhausted` was
// `ended_by`
#[tokio::test(start_paused = true)]
async fn a_missed_deadline_after_work_ran_keeps_the_errors() {
    let limit = RateController::builder(1).build().unwrap();
    let asked = Log::default();
    let sink = asked.clone();
    let policy = Retry::<&str>::new().classify(move |error| {
        sink.push(error.clone());
        OutcomeClass::TransientFailure
    });
    let options = JobOptions::new().deadline(StartDeadline::within(SECOND));
    let retrying = policy.run_with(options, |attempt| {
        let fails = attempt.attempt == 1;
        limit.run_with(attempt.job_options(), async move {
            if fails { Err("down") } else { Ok(()) }
        })
    });
    // The slot is taken during the wait, so the second attempt queues until its deadline.
    let take = async {
        tokio::time::sleep(50 * MS).await;
        hold(&limit).await
    };
    let (result, held) = tokio::join!(ends(retrying), take);
    let missed = Error::TimedOut { stage: QUEUE_WAIT };
    assert_eq!(result, Err(cut_short(vec![Error::Task("down")], missed)));
    assert_eq!(
        asked.all(),
        [Error::Task("down")],
        "only the failure that ran"
    );
    held.finish(()).await;
}

// D-250: a controller's own queue-wait timeout, which comes before the deadline, may be opted in
#[tokio::test(start_paused = true)]
async fn a_queue_wait_timeout_before_the_deadline_can_be_opted_in() {
    let limit = RateController::builder(1)
        .queue_wait_timeout(SECOND / 2)
        .build()
        .unwrap();
    let held = hold(&limit).await;
    let policy = Retry::<&str>::new().classify(|_| OutcomeClass::Overloaded);
    let options = JobOptions::new().deadline(StartDeadline::within(SECOND));
    let mut attempts = 0;
    let result = policy
        .run_with(options, |attempt| {
            attempts += 1;
            limit.run_with(attempt.job_options(), async { Ok(()) })
        })
        .await;
    let errors = vec![Error::TimedOut { stage: QUEUE_WAIT }; 3];
    assert_eq!((result, attempts), (Err(all_failed(errors)), 3));
    held.finish(()).await;
}

// D-250: the deadline is about the start. An attempt that began in time and failed later is an
// ordinary failure, and so is its execution timeout when `classify` opts it in
#[tokio::test(start_paused = true)]
async fn a_failure_after_a_start_in_time_is_still_repeated() {
    let timed_out = Error::TimedOut {
        stage: TimeoutStage::Execution,
    };
    for late in [Error::Task("down"), timed_out] {
        let policy = Retry::new().classify(|_| OutcomeClass::TransientFailure);
        let options = JobOptions::new().deadline(StartDeadline::within(SECOND));
        let mut attempts = 0;
        let result = policy
            .run_with(options, |_| {
                attempts += 1;
                let late = late.clone();
                async {
                    tokio::time::sleep(SECOND * 5).await;
                    Err::<(), _>(late)
                }
            })
            .await;
        assert_eq!((result, attempts), (Err(all_failed(vec![late; 3])), 3));
    }
}

/// One retried job, with `run` or with `run_with`.
async fn retried<F>(
    policy: &Retry<&'static str>,
    limit: &RateController,
    with_options: bool,
    work: fn() -> F,
) -> Result<(), Error<&'static str>>
where
    F: Future<Output = Result<(), &'static str>> + Send + 'static,
{
    if with_options {
        let submit = |attempt: Attempt| limit.run_with(attempt.job_options(), work());
        policy.run_with(JobOptions::new(), submit).await
    } else {
        policy.run(|| limit.run(work())).await
    }
}

// RS-007: dropping `run` or `run_with` at any await point leaves no slot, queue place or timer
#[tokio::test]
async fn dropping_at_every_await_point_leaves_nothing() {
    for with_options in [false, true] {
        let clock = ManualClock::new();
        let limit = RateController::builder(1).build().unwrap();
        let policy = Retry::new().clock(clock.clone());
        let occupied = || (limit.snapshot().in_flight, limit.snapshot().queued);
        let timers = || format!("{clock:?}");
        {
            let mut running = pin!(retried(&policy, &limit, with_options, || {
                std::future::pending::<Result<(), &str>>()
            }));
            assert!(poll!(running.as_mut()).is_pending());
            assert_eq!(occupied(), (1, 0));
        }
        assert_eq!(occupied(), (0, 0));
        {
            let mut waiting = pin!(retried(&policy, &limit, with_options, || async {
                Err("down")
            }));
            assert!(poll!(waiting.as_mut()).is_pending());
            assert_eq!(occupied(), (0, 0));
            assert!(timers().contains("sleepers: 1"), "{}", timers());
        }
        assert!(timers().contains("sleepers: 0"), "{}", timers());
        let held = hold(&limit).await;
        {
            let mut queued = pin!(retried(&policy, &limit, with_options, || async { Ok(()) }));
            assert!(poll!(queued.as_mut()).is_pending());
            assert_eq!(occupied(), (1, 1));
        }
        assert_eq!(occupied(), (1, 0));
        held.finish(()).await;
        let free_again = retried(&policy, &limit, with_options, || async { Ok(()) });
        assert_eq!(ends(free_again).await, Ok(()));
    }
}

// RS-006: a panic in `classify`, the backoff or the hook unwinds into the caller and leaks no slot
#[tokio::test(start_paused = true)]
async fn a_panic_in_a_user_function_leaks_nothing() {
    let limit = RateController::builder(1).build().unwrap();
    let policies = [
        Retry::new().classify(|_| panic!("classify")),
        Retry::with_backoff(|_| panic!("backoff")),
        Retry::new().on_event(|_| panic!("hook")),
    ];
    for policy in policies {
        let run = policy.run(|| limit.run(async { Err::<(), _>("down") }));
        assert!(AssertUnwindSafe(run).catch_unwind().await.is_err());
        assert_eq!(limit.snapshot().in_flight, 0);
        limit.run(ok()).await.unwrap();
    }
}

// RS-015: only the default clock needs tokio's timer
#[test]
fn an_injected_clock_needs_no_runtime() {
    let policy = Retry::new().clock(Late::new());
    assert_eq!(block_on(policy.run(down)), exhausted(3));
}

// RS-006: as documented, the default clock panics when it has to wait outside a tokio runtime
#[test]
fn the_default_clock_panics_when_it_waits_outside_a_runtime() {
    let policy = Retry::new();
    let waits = AssertUnwindSafe(policy.run(down)).catch_unwind();
    assert!(block_on(waits).is_err());
    // A policy that never waits needs no timer.
    assert_eq!(block_on(Retry::new().attempts(1).run(down)), exhausted(1));
    let no_delay = Retry::with_delay(Duration::ZERO);
    assert_eq!(block_on(no_delay.run(down)), exhausted(3));
}

// RS-006: a retried operation can be spawned when `E` is `Send + Sync`, as documented
#[test]
fn the_documented_send_bound_is_enough() {
    fn send<T: Send>(_: &T) {}
    fn holds_for<E: Send + Sync + 'static>(policy: &Retry<E>, limit: &RateController) {
        send(policy);
        send(&policy.run(|| limit.run(std::future::pending::<Result<(), E>>())));
        send(&policy.run_with(JobOptions::new(), |attempt| {
            limit.run_with(
                attempt.job_options(),
                std::future::pending::<Result<(), E>>(),
            )
        }));
    }
    let limit = RateController::builder(1).build().unwrap();
    holds_for(&Retry::<String>::new(), &limit);
    let boxed = Retry::<Box<dyn std::error::Error + Send + Sync>>::with_backoff(|context| {
        SECOND.mul_f64(context.random())
    });
    holds_for(&boxed, &limit);
    holds_for(
        &Retry::<String>::with_backoff_schedule(|| [SECOND].into_iter()),
        &limit,
    );
}
