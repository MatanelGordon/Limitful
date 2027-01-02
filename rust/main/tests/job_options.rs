//! JO and ER: what a caller may ask for, and what comes back.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{collections::VecDeque, error::Error as _, pin::pin, sync::Arc, time::Duration};

use common::{Log, MS, hold, must_not_run, ok, record, settle};
use futures::{future::join_all, poll};
use limitful::{
    CancelStage, CancellationToken, ControllerEvent, Error, JobOptions, ManualClock, Overflow,
    RateController, Shutdown, StartDeadline, TimeoutStage,
};
use tokio::sync::Semaphore;

const SECOND: Duration = Duration::from_secs(1);

fn one_slot() -> RateController {
    RateController::builder(1).build().unwrap()
}

// JO-002, JO-003, JO-004: options are independent; an id is only a label, and a
// missing one is generated and consistent across a job's events
#[tokio::test]
async fn ids_correlate_and_do_not_deduplicate() {
    let limit = one_slot();
    let events = record(&limit);
    let held = hold(&limit).await;
    let twins = [(); 2].map(|()| limit.spawn_with(JobOptions::new().id("twin"), ok()));
    held.finish(()).await;
    assert!(join_all(twins).await.iter().all(Result::is_ok));
    limit
        .run_with(JobOptions::new().priority(3), ok())
        .await
        .unwrap();
    let ids: Vec<_> = events.outcomes().into_iter().map(|(id, _)| id).collect();
    assert_eq!(ids[1..3], ["twin", "twin"]);
    let started = events.all().into_iter().any(
        |event| matches!(event, ControllerEvent::JobStarted { job_id, .. } if job_id.to_string() == ids[3]),
    );
    assert!(
        started,
        "the generated id names the same job in every event"
    );
}

// JO-008: a rate limit refuses any explicit cost instead of ignoring it
#[tokio::test]
async fn a_cost_is_refused() {
    let limit = one_slot();
    for cost in [0, 1, 7] {
        let refused = limit.run_with(JobOptions::new().cost(cost), ok()).await;
        assert!(
            matches!(refused, Err(Error::InvalidJobOptions { .. })),
            "cost {cost}"
        );
    }
}

// JO-009, JO-010, JO-011, JO-012: priority orders the queue, never starves, and
// never outranks cancellation
#[tokio::test]
async fn priority_orders_queued_work_only() {
    let limit = one_slot();
    let held = hold(&limit).await;
    let order = Log::default();
    let submit = |name: usize, priority: i32| {
        let order = order.clone();
        limit.spawn_with(JobOptions::new().priority(priority), async move {
            order.push(name);
            ok().await
        })
    };
    let mut jobs = vec![submit(0, 0), submit(1, 0)];
    let urgent_but_cancelled = submit(99, 100);
    urgent_but_cancelled.cancel();
    jobs.extend((2..14).map(|name| submit(name, 1)));
    assert!(urgent_but_cancelled.await.is_err());
    held.finish(()).await;
    join_all(jobs).await;
    // Eight starts overtake the oldest job, then it runs; then eight more could.
    assert_eq!(order.all(), [2, 3, 4, 5, 6, 7, 8, 9, 0, 10, 11, 12, 13, 1]);
}

// JO-011: low priority work is not starved when its callers are impatient. A
// caller that gives up does not reset the count of starts that overtook the rest
#[tokio::test]
async fn impatient_low_priority_callers_are_not_starved() {
    let limit = one_slot();
    let (step, order) = (Arc::new(Semaphore::new(0)), Log::default());
    let submit = |name: &'static str, priority: i32, token: CancellationToken| {
        let (step, order) = (Arc::clone(&step), order.clone());
        let options = JobOptions::new().priority(priority).cancellation(token);
        limit.spawn_with(options, async move {
            order.push(name);
            step.acquire().await.unwrap().forget();
            ok().await
        })
    };
    let never = CancellationToken::new();
    let mut jobs = vec![submit("high", 1, never.clone())];
    let mut low = VecDeque::new();
    // One low and one high priority job arrive per start. Each low priority
    // caller leaves after 12 starts, all of which overtook its job.
    for _ in 0..200 {
        let token = CancellationToken::new();
        jobs.push(submit("low", 0, token.clone()));
        jobs.push(submit("high", 1, never.clone()));
        low.push_back(token);
        step.add_permits(1);
        settle().await;
        if low.len() == 12 {
            low.pop_front().unwrap().cancel();
            settle().await;
        }
    }
    let starts = order.all();
    let lows = starts.iter().filter(|name| **name == "low").count();
    // Every ninth start goes to the oldest job, which is of low priority.
    assert!(lows >= 20, "{lows} low priority starts in {}", starts.len());
    limit.close(Shutdown::CancelPending);
    join_all(jobs).await;
}

// JO-013, JO-014, JO-015, JO-017: queries are honest, free and not a reservation
#[tokio::test]
async fn queries_reserve_nothing() {
    let limit = one_slot();
    let options = JobOptions::new();
    assert!(limit.can_start_now(&options) && limit.can_start_now(&options));
    // Two callers were told yes. Both submit, and the ceiling still holds.
    let both = [limit.spawn(ok()), limit.spawn(ok())];
    let now = limit.snapshot();
    assert_eq!((now.in_flight, now.queued), (1, 1));
    assert!(join_all(both).await.iter().all(Result::is_ok));
    let limit = one_slot();
    let now = limit.estimated_start_at(&options).unwrap();
    assert_eq!(now.starts_in(), Duration::ZERO);
    assert_eq!(limit.snapshot().state, limitful::ControllerState::Created);
    let held = hold(&limit).await;
    assert!(!limit.can_start_now(&options));
    assert_eq!(
        limit.estimated_start_at(&options),
        None,
        "nobody knows when a slot frees"
    );
    held.finish(()).await;
    assert!(!limit.can_start_now(&JobOptions::new().cost(1)));
}

// JO-019, JO-020: a deadline is never rejected on a guess, and never starts late
#[tokio::test]
async fn an_expired_deadline_never_starts() {
    let clock = ManualClock::new();
    let limit = RateController::builder(1)
        .clock(clock.clone())
        .build()
        .unwrap();
    let held = hold(&limit).await;
    let options = JobOptions::new().deadline(StartDeadline::within(SECOND));
    let mut late = pin!(limit.run_with(options.clone(), must_not_run()));
    assert!(poll!(late.as_mut()).is_pending());
    clock.advance(SECOND.saturating_sub(MS)).await;
    assert!(poll!(late.as_mut()).is_pending());
    clock.advance(MS).await;
    assert_eq!(
        late.await,
        Err(Error::TimedOut {
            stage: TimeoutStage::QueueWait
        })
    );
    held.finish(()).await;
    limit.run_with(options, ok()).await.unwrap(); // `within` restarts per submission
    let passed =
        JobOptions::new().deadline(StartDeadline::at(limitful::Clock::now(&clock) - SECOND));
    assert_eq!(
        limit.run_with(passed, ok()).await,
        Err(Error::DeadlineUnreachable)
    );
}

// JO-020 outside the queue: the caller's deadline is a queue-wait limit wherever
// the job waits (D-115), and the controller's own limit keeps its stage
#[tokio::test]
async fn a_deadline_outside_the_queue_is_a_queue_wait_timeout() {
    let clock = ManualClock::new();
    let limit = RateController::builder(1)
        .max_queued(0)
        .overflow(Overflow::UnboundedWait)
        .pre_admission_timeout(SECOND * 5)
        .clock(clock.clone())
        .build()
        .unwrap();
    let held = hold(&limit).await;
    let deadline = JobOptions::new().deadline(StartDeadline::within(SECOND));
    let late = limit.spawn_with(deadline, must_not_run());
    let patient = limit.spawn(must_not_run());
    assert_eq!(limit.snapshot().waiting_for_queue, 2);
    clock.advance(SECOND).await;
    let timed_out = |stage| Err(Error::TimedOut { stage });
    assert_eq!(late.await, timed_out(TimeoutStage::QueueWait));
    clock.advance(SECOND * 4).await;
    assert_eq!(patient.await, timed_out(TimeoutStage::PreAdmission));
    held.finish(()).await;
}

// JO-013: a job whose deadline has passed or whose token has fired would be
// refused, so it cannot start now; the estimate is about the controller alone
#[tokio::test]
async fn a_job_that_would_be_refused_cannot_start_now() {
    let limit = one_slot();
    let now = tokio::time::Instant::now();
    let at = |instant| JobOptions::new().deadline(StartDeadline::at(instant));
    assert!(!limit.can_start_now(&at(now - SECOND)));
    assert!(limit.can_start_now(&at(now + SECOND * 3600)));
    let at_once = JobOptions::new().deadline(StartDeadline::within(Duration::ZERO));
    assert!(limit.can_start_now(&at_once));
    let token = CancellationToken::new();
    let cancellable = JobOptions::new().cancellation(token.clone());
    assert!(limit.can_start_now(&cancellable));
    token.cancel();
    assert!(!limit.can_start_now(&cancellable));
    let estimate = limit.estimated_start_at(&at(now - SECOND)).unwrap();
    assert_eq!(estimate.starts_in(), Duration::ZERO);
}

// JO-021: a token that fired before submission is an announced cancellation
#[tokio::test]
async fn an_already_cancelled_job_never_enters() {
    let limit = one_slot();
    let events = record(&limit);
    let token = CancellationToken::new();
    token.cancel();
    let refused = limit
        .run_with(JobOptions::new().cancellation(token), ok())
        .await;
    let stage = CancelStage::PreAdmission;
    assert_eq!(refused, Err(Error::Cancelled { stage }));
    assert_eq!(events.outcomes().len(), 1);
}

// JO-022: a detached job takes the same path as an awaited one
#[tokio::test]
async fn a_detached_job_still_runs() {
    let limit = one_slot();
    let held = hold(&limit).await;
    let done = Log::default();
    let sink = done.clone();
    limit
        .spawn(async move {
            sink.push(());
            ok().await
        })
        .detach();
    held.finish(()).await;
    limit.close(limitful::Shutdown::Drain);
    limit.closed().await;
    assert_eq!(done.all().len(), 1);
}

// JO-029, JO-030: a queued duplicate is refused by key and name, and never attached
#[tokio::test]
async fn queued_duplicates_are_refused() {
    let limit = one_slot();
    let wrap = |name: &'static str| {
        limit
            .wrap(|n: u32| async move { Ok::<_, ()>(n) })
            .name(name)
            .deduplicate_by(u32::to_string)
    };
    let (charge, same_name, refund) = (wrap("charge"), wrap("charge"), wrap("refund"));
    let held = hold(&limit).await;
    let first = charge.spawn(7);
    let twin = Err(Error::AlreadyQueued { key: "7".into() });
    assert_eq!(charge.call(7).await, twin);
    assert_eq!(same_name.call(7).await, twin);
    let others = [charge.spawn(8), refund.spawn(7)];
    held.finish(()).await;
    assert_eq!(first.await, Ok(7));
    assert!(join_all(others).await.iter().all(Result::is_ok));
    assert_eq!(
        charge.call(7).await,
        Ok(7),
        "the key is free once the job starts"
    );
}

// JO-029 with D-037: a cancelled twin will never run, so it does not block its
// key, even if its own task has not noticed the cancellation yet
#[tokio::test]
async fn a_cancelled_twin_does_not_block_its_key() {
    let limit = one_slot();
    let charge = limit
        .wrap(|n: u32| async move { Ok::<_, ()>(n) })
        .deduplicate_by(u32::to_string);
    let held = hold(&limit).await;
    let ahead = limit.spawn(ok()); // keeps the twin from the head of the queue
    let first = charge.spawn(7);
    first.cancel();
    let second = charge.spawn(7);
    assert_eq!(limit.snapshot().queued, 2);
    held.finish(()).await;
    let stage = CancelStage::Queued;
    assert_eq!(first.await, Err(Error::Cancelled { stage }));
    assert_eq!(second.await, Ok(7));
    ahead.await.unwrap();
}

// ER-001, ER-004, ER-005: a task failure is a value that keeps its cause
#[tokio::test]
async fn a_task_failure_exposes_its_cause() {
    let limit = one_slot();
    let outcome = limit
        .run(async { Err::<(), _>(std::io::Error::other("disk")) })
        .await;
    let error = outcome.unwrap_err();
    assert!(!error.is_rejection());
    assert_eq!(error.source().unwrap().to_string(), "disk");
    assert_eq!(error.to_string(), "the task failed: disk");
}

// ER-003: nesting two controllers adds one level, and `flatten` removes it
#[tokio::test]
async fn nested_errors_flatten() {
    let (outer, inner) = (one_slot(), one_slot());
    let held = hold(&inner).await;
    let full = RateController::builder(1).max_queued(0).build().unwrap();
    let busy = hold(&full).await;
    let refused = outer.run(full.run(async { Err::<(), _>("x") })).await;
    assert_eq!(refused, Err(Error::Task(Error::QueueFull)));
    assert_eq!(refused.map_err(Error::flatten), Err(Error::QueueFull));
    held.finish(()).await;
    let failed = outer.run(inner.run(async { Err::<(), _>("x") })).await;
    assert_eq!(failed.map_err(Error::flatten), Err(Error::Task("x")));
    busy.finish(()).await;
}
