//! RD, continued: the caller's deadline, and what a retried operation needs and leaves behind.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{
    future::Future,
    panic::AssertUnwindSafe,
    pin::pin,
    sync::{Arc, Mutex},
    time::Duration,
};

use common::{Log, MS, hold, ok};
use futures::{FutureExt, executor::block_on, future::BoxFuture, poll};
use limitful::{
    Attempt, Clock, Error, JobOptions, ManualClock, OutcomeClass, RateController, Retry,
    RetryEvent, StartDeadline, TimeoutStage,
};
use tokio::time::Instant;

const SECOND: Duration = Duration::from_secs(1);
const QUEUE_WAIT: TimeoutStage = TimeoutStage::QueueWait;

/// What `n` failed attempts of [`down`] end in.
fn exhausted(n: usize) -> Result<u32, Error<&'static str>> {
    let errors = vec![Error::Task("down"); n];
    Err(Error::RetryExhausted { errors })
}

/// An attempt that fails at once.
async fn down() -> Result<u32, Error<&'static str>> {
    Err(Error::Task("down"))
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

/// A clock whose every sleep ends 1 ms late, as a real timer may.
#[derive(Clone)]
struct Late(Arc<Mutex<Instant>>);

impl Late {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(Instant::now())))
    }
}

impl Clock for Late {
    fn now(&self) -> Instant {
        *self.0.lock().unwrap()
    }

    fn sleep_until(&self, until: Instant) -> BoxFuture<'static, ()> {
        let time = Arc::clone(&self.0);
        Box::pin(async move { *time.lock().unwrap() = until + MS })
    }
}

// D-250: an absolute deadline is one budget, and running out of it is terminal: a wait that would
// end after it is not begun. A relative deadline restarts for every attempt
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
    assert_eq!(
        run(at).await,
        (Err(Error::DeadlineUnreachable), 3, SECOND * 2, stopped)
    );
    let each = StartDeadline::within(SECOND / 2);
    let ran_out = Some("Exhausted { attempts: 5, elapsed: 4s }".to_owned());
    assert_eq!(run(each).await, (exhausted(5), 5, SECOND * 4, ran_out));
}

// D-250: a failure that arrives after an absolute deadline ends the operation as itself
#[tokio::test(start_paused = true)]
async fn a_failure_after_the_budget_is_terminal() {
    let asked = Log::default();
    let sink = asked.clone();
    let policy = Retry::new().classify(move |_| {
        sink.push(());
        OutcomeClass::TransientFailure
    });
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
    assert_eq!((result, attempts), (Err(Error::Task("down")), 1));
    assert!(asked.all().is_empty(), "`classify` is not asked about it");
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

// D-250: a timer that fires late starts no attempt. The passed deadline ends the operation
#[tokio::test]
async fn a_late_timer_starts_nothing() {
    let clock = Late::new();
    let options = || JobOptions::new().deadline(StartDeadline::at(clock.now() + SECOND));
    let stage = TimeoutStage::PreAdmission;
    let too_late = Err(Error::TimedOut { stage });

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
        let result = policy
            .run_with(JobOptions::new().deadline(deadline()), |attempt| {
                attempts += 1;
                limit.run_with(attempt.job_options(), async { Ok(()) })
            })
            .await;
        let missed = Error::TimedOut { stage: QUEUE_WAIT };
        assert_eq!((result, attempts), (Err(missed), 1));
        assert!(asked.all().is_empty(), "`classify` is not asked about it");
        held.finish(()).await;
    }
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
    assert_eq!(
        (result, attempts),
        (Err(Error::RetryExhausted { errors }), 3)
    );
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
        let errors = vec![late; 3];
        assert_eq!(
            (result, attempts),
            (Err(Error::RetryExhausted { errors }), 3)
        );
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
        assert_eq!(
            retried(&policy, &limit, with_options, || async { Ok(()) }).await,
            Ok(())
        );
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
