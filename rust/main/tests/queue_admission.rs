//! QA: the bounded queue, its overflow modes and its timeouts.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;

use std::{pin::pin, task::Poll, time::Duration};

use common::{
    Held, LateClock, Log, MS, forever, hold, must_not_run, ok, record, runtime, settle, was_queued,
};
use futures::{future::join_all, poll};
use limitful::{
    CancelStage, CancellationToken, Clock, Error, JobOptions, ManualClock, Overflow, RateBuilder,
    RateController, Shutdown, StartDeadline, TimeoutStage,
};

const SECOND: Duration = Duration::from_secs(1);

fn one_slot() -> RateBuilder {
    RateController::builder(1)
}

fn timed_out<T, E>(stage: TimeoutStage) -> Result<T, Error<E>> {
    Err(Error::TimedOut { stage })
}

fn cancelled<T, E>(stage: CancelStage) -> Result<T, Error<E>> {
    Err(Error::Cancelled { stage })
}

// QA-001, QA-002, QA-003, QA-010, QA-011: a queue takes jobs up to its bound,
// and by default refuses the next one at once; the refusal evicts nobody
#[tokio::test]
async fn a_full_queue_refuses_by_default() {
    let limit = one_slot().max_queued(2).build().unwrap();
    let held = hold(&limit).await;
    let queued = [limit.spawn(ok()), limit.spawn(ok())];
    assert_eq!(limit.snapshot().queued, 2);
    assert_eq!(limit.run(ok()).await, Err(Error::QueueFull));
    assert_eq!(limit.snapshot().queued, 2);
    assert_eq!(limit.snapshot().totals.rejected, 1);
    held.finish(()).await;
    assert!(join_all(queued).await.iter().all(Result::is_ok));
}

// QA-022: with no bound configured, 1,024 jobs queue and the next is refused
#[tokio::test]
async fn the_default_bound_is_1024() {
    let limit = one_slot().build().unwrap();
    let held = hold(&limit).await;
    let queued: Vec<_> = (0..1024).map(|_| limit.spawn(ok())).collect();
    assert_eq!(limit.run(ok()).await, Err(Error::QueueFull));
    held.finish(()).await;
    assert!(join_all(queued).await.iter().all(Result::is_ok));
}

#[tokio::test]
async fn a_zero_length_queue_starts_or_refuses() {
    let limit = one_slot().max_queued(0).build().unwrap();
    limit.run(ok()).await.unwrap();
    let held = hold(&limit).await;
    assert_eq!(limit.run(ok()).await, Err(Error::QueueFull));
    held.finish(()).await;
}

// QA-004, QA-005, QA-006: callers wait outside a full queue up to a bound, and
// get in as room appears
#[tokio::test]
async fn waiting_callers_are_bounded_and_get_in() {
    for max_queued in [0, 1] {
        let limit = one_slot()
            .max_queued(max_queued)
            .overflow(Overflow::Wait { max_waiting: 2 })
            .build()
            .unwrap();
        let held = hold(&limit).await;
        let accepted: Vec<_> = (0..max_queued + 2).map(|_| limit.spawn(ok())).collect();
        let full = limit.snapshot();
        assert_eq!((full.queued, full.waiting_for_queue), (max_queued, 2));
        assert_eq!(limit.run(ok()).await, Err(Error::WaitingRoomFull));
        held.finish(()).await;
        assert!(join_all(accepted).await.iter().all(Result::is_ok));
        let empty = limit.snapshot();
        assert_eq!((empty.queued, empty.waiting_for_queue), (0, 0));
    }
}

// QA-004: room made when a refused submission removed its cancelled twin goes to
// the caller that waits for it
#[tokio::test]
async fn room_made_by_a_refused_submission_is_used() {
    let clock = LateClock::new();
    let limit = one_slot()
        .max_queued(2)
        .overflow(Overflow::UnboundedWait)
        .pre_admission_timeout(SECOND)
        .clock(clock.clone())
        .build()
        .unwrap();
    let held = hold(&limit).await;
    let charge = limit.wrap(|_: u32| ok()).deduplicate_by(u32::to_string);
    let mut ahead = pin!(limit.run(ok()));
    assert!(poll!(ahead.as_mut()).is_pending());
    let token = CancellationToken::new();
    let mut twin = pin!(charge.call_with(7, JobOptions::new().cancellation(token.clone())));
    assert!(poll!(twin.as_mut()).is_pending());
    let mut waiter = pin!(limit.run(ok()));
    assert!(poll!(waiter.as_mut()).is_pending());
    token.cancel();
    let past = StartDeadline::at(clock.now() - SECOND);
    let refused = charge.call_with(7, JobOptions::new().deadline(past)).await;
    assert_eq!(refused, Err(Error::DeadlineUnreachable));
    let now = limit.snapshot();
    assert_eq!((now.queued, now.waiting_for_queue), (2, 0));
    clock.jump(SECOND + MS); // longer than a caller may wait for room
    held.finish(()).await;
    ahead.await.unwrap();
    assert_eq!(poll!(waiter.as_mut()), Poll::Ready(Ok(())));
}

// QA-020: unbounded waiting takes any number of callers, and the snapshot shows them
#[tokio::test]
async fn unbounded_waiting_is_explicit_and_visible() {
    let limit = one_slot()
        .max_queued(1)
        .overflow(Overflow::UnboundedWait)
        .build()
        .unwrap();
    let held = hold(&limit).await;
    let accepted: Vec<_> = (0..500).map(|_| limit.spawn(ok())).collect();
    assert_eq!(limit.snapshot().waiting_for_queue, 499);
    held.finish(()).await;
    assert!(join_all(accepted).await.iter().all(Result::is_ok));
}

// QA-007: cancelling while waiting for room removes the caller for good
#[tokio::test]
async fn cancelling_outside_the_queue_is_final() {
    let limit = one_slot()
        .max_queued(0)
        .overflow(Overflow::Wait { max_waiting: 1 })
        .build()
        .unwrap();
    let held = hold(&limit).await;
    let token = CancellationToken::new();
    let ran = Log::default();
    let waiting = limit.spawn_with(JobOptions::new().cancellation(token.clone()), {
        let ran = ran.clone();
        async move {
            ran.push(());
            ok().await
        }
    });
    assert_eq!(limit.snapshot().waiting_for_queue, 1);
    token.cancel();
    assert_eq!(waiting.await, cancelled(CancelStage::PreAdmission));
    assert_eq!(limit.snapshot().waiting_for_queue, 0);
    held.finish(()).await;
    assert_eq!(ran.all().len(), 0);
}

// QA-007: a caller cancelled outside the queue does not enter it when room
// appears, even if its own task has not noticed the cancellation yet
#[tokio::test]
async fn a_cancelled_waiter_never_enters_the_queue() {
    let limit = one_slot()
        .max_queued(2)
        .overflow(Overflow::Wait { max_waiting: 1 })
        .build()
        .unwrap();
    let events = record(&limit);
    let held = hold(&limit).await;
    let queued = [limit.spawn(ok()), limit.spawn(ok())];
    let token = CancellationToken::new();
    let options = JobOptions::new().id("waiter").cancellation(token.clone());
    let mut waiter = pin!(limit.run_with(options, must_not_run()));
    assert!(poll!(waiter.as_mut()).is_pending());
    assert_eq!(limit.snapshot().waiting_for_queue, 1);
    token.cancel();
    held.finish(()).await; // one queued job starts, which makes room
    assert_eq!(waiter.await, cancelled(CancelStage::PreAdmission));
    assert!(!was_queued(&events, "waiter"));
    assert!(join_all(queued).await.iter().all(Result::is_ok));
}

// QA-013: a caller whose pre-admission timeout has passed does not enter the
// queue when room appears, even if the timer is late
#[tokio::test]
async fn an_expired_waiter_never_enters_the_queue() {
    let clock = LateClock::new();
    let limit = one_slot()
        .max_queued(2)
        .overflow(Overflow::UnboundedWait)
        .pre_admission_timeout(SECOND)
        .clock(clock.clone())
        .build()
        .unwrap();
    let events = record(&limit);
    let held = hold(&limit).await;
    let queued = [limit.spawn(ok()), limit.spawn(ok())];
    let mut waiter = pin!(limit.run_with(JobOptions::new().id("waiter"), must_not_run()));
    assert!(poll!(waiter.as_mut()).is_pending());
    settle().await; // the timer has looked, and sleeps
    clock.jump(SECOND * 10); // and nothing wakes it
    held.finish(()).await; // one queued job starts, which makes room
    assert_eq!(waiter.await, timed_out(TimeoutStage::PreAdmission));
    assert!(!was_queued(&events, "waiter"));
    assert!(join_all(queued).await.iter().all(Result::is_ok));
}

// QA-008, QA-012, QA-015: a queue wait expires exactly on time, and the job never runs
#[tokio::test]
async fn an_expired_queue_wait_removes_the_job() {
    let clock = ManualClock::new();
    let limit = one_slot()
        .queue_wait_timeout(SECOND)
        .clock(clock.clone())
        .build()
        .unwrap();
    let events = record(&limit);
    let held = hold(&limit).await;
    let ran = Log::default();
    let mut queued = pin!(limit.run(async {
        ran.push(());
        ok().await
    }));
    assert!(poll!(queued.as_mut()).is_pending());
    clock.advance(SECOND.saturating_sub(MS)).await;
    assert!(poll!(queued.as_mut()).is_pending());
    assert_eq!(limit.snapshot().queued, 1);
    clock.advance(MS).await;
    // The caller's own timer has fired: its next poll has the engine decide.
    let outcome = poll!(queued.as_mut());
    assert_eq!(outcome, Poll::Ready(timed_out(TimeoutStage::QueueWait)));
    assert_eq!(limit.snapshot().queued, 0, "removed, not only given up on");
    held.finish(()).await;
    limit.run(ok()).await.unwrap();
    assert_eq!(ran.all().len(), 0);
    // Three jobs, and each of them ended exactly once.
    let mut ended: Vec<String> = events.outcomes().into_iter().map(|job| job.0).collect();
    assert_eq!(ended.len(), 3);
    ended.sort();
    ended.dedup();
    assert_eq!(ended.len(), 3);
}

// QA-015: each stage has its own limit, timed from the moment the stage begins.
// A caller that gets into the queue is timed by the queue-wait limit from then
// on, also when that ends before its limit on waiting for room would have
#[tokio::test(start_paused = true)]
async fn a_caller_that_enters_the_queue_is_timed_from_then() {
    let limit = one_slot()
        .max_queued(1)
        .overflow(Overflow::Wait { max_waiting: 4 })
        .pre_admission_timeout(SECOND * 60)
        .queue_wait_timeout(SECOND * 2)
        .build()
        .unwrap();
    let begun = tokio::time::Instant::now();
    let held = hold(&limit).await;
    let queued = limit.spawn(must_not_run());
    let waiting = limit.spawn(must_not_run());
    tokio::time::sleep(SECOND).await;
    let sizes = limit.snapshot();
    assert_eq!((sizes.queued, sizes.waiting_for_queue), (1, 1));
    queued.cancel(); // and its place goes to the caller outside
    let sizes = limit.snapshot();
    assert_eq!((sizes.queued, sizes.waiting_for_queue), (1, 0));
    assert_eq!(waiting.await, timed_out(TimeoutStage::QueueWait));
    assert_eq!(begun.elapsed(), SECOND * 3, "two seconds in the queue");
    held.finish(()).await;
}

// QA-008, INV-7: a caller that is too busy to poll does not keep its expired job
// alive. The job never starts, and it is taken out and announced at the next
// change of the controller, whoever makes that change
#[tokio::test]
async fn an_expired_job_of_a_busy_caller_never_starts() {
    let clock = ManualClock::new();
    let limit = one_slot()
        .queue_wait_timeout(SECOND)
        .clock(clock.clone())
        .build()
        .unwrap();
    let events = record(&limit);
    let held = hold(&limit).await;
    let mut queued = pin!(limit.run_with(JobOptions::new().id("late"), must_not_run()));
    assert!(poll!(queued.as_mut()).is_pending());
    clock.advance(SECOND * 5).await; // and `queued` is not polled
    held.finish(()).await; // the slot is free: the expired job must not take it
    let now = limit.snapshot();
    assert_eq!((now.in_flight, now.queued), (0, 0));
    let stage = TimeoutStage::QueueWait;
    let outcome = ("late".to_owned(), limitful::JobOutcome::TimedOut { stage });
    assert!(events.outcomes().contains(&outcome));
    assert_eq!(queued.await, timed_out(stage));
}

// QA-009: a cancelled queued job never runs; older jobs are untouched
#[tokio::test]
async fn a_cancelled_queued_job_never_runs() {
    let limit = one_slot().max_queued(2).build().unwrap();
    let held = hold(&limit).await;
    let kept = limit.spawn(ok());
    let removed = limit.spawn(must_not_run());
    removed.cancel();
    assert_eq!(removed.await, cancelled(CancelStage::Queued));
    held.finish(()).await;
    kept.await.unwrap();
}

// QA-009: a handle that cancels a queued job takes it out of the queue before
// `cancel` returns, so its place is free for the next job
#[tokio::test]
async fn a_cancelled_handle_gives_its_place_back() {
    let limit = one_slot().max_queued(1).build().unwrap();
    let held = hold(&limit).await;
    let removed = limit.spawn(must_not_run());
    assert_eq!(limit.snapshot().queued, 1);
    removed.cancel();
    assert_eq!(limit.snapshot().queued, 0);
    let next = limit.spawn(ok());
    held.finish(()).await;
    assert_eq!(next.await, Ok(()));
    assert_eq!(removed.await, cancelled(CancelStage::Queued));
}

// QA-009, QA-007: a job whose token has fired holds no place against a newcomer,
// in the queue or outside it, even before its own task has noticed
#[tokio::test]
async fn a_cancelled_job_does_not_fill_the_queue() {
    for overflow in [Overflow::Reject, Overflow::Wait { max_waiting: 1 }] {
        let waits = overflow != Overflow::Reject;
        let limit = one_slot().max_queued(2).overflow(overflow).build().unwrap();
        let held = hold(&limit).await;
        let mut ahead = vec![limit.spawn(ok())];
        if waits {
            ahead.push(limit.spawn(ok()));
        }
        // Behind another job, so not at the head, and not polled after its token fires.
        let token = CancellationToken::new();
        let leaving = JobOptions::new().cancellation(token.clone());
        let mut stale = pin!(limit.run_with(leaving, must_not_run()));
        assert!(poll!(stale.as_mut()).is_pending());
        let full = limit.snapshot();
        assert_eq!(full.queued + full.waiting_for_queue, 2 + usize::from(waits));
        token.cancel();

        let next = limit.spawn(ok());
        let stage = if waits {
            CancelStage::PreAdmission
        } else {
            CancelStage::Queued
        };
        assert_eq!(stale.await, cancelled(stage));
        held.finish(()).await;
        assert!(join_all(ahead).await.iter().all(Result::is_ok));
        assert_eq!(next.await, Ok(()));
    }
}

// QA-008, JO-020: nor does a job whose deadline has passed, when the timer is late
#[tokio::test]
async fn an_expired_job_does_not_fill_the_queue() {
    let clock = LateClock::new();
    let limit = one_slot()
        .max_queued(2)
        .clock(clock.clone())
        .build()
        .unwrap();
    let held = hold(&limit).await;
    let ahead = limit.spawn(ok());
    let hurried = JobOptions::new().deadline(StartDeadline::within(SECOND));
    let mut stale = pin!(limit.run_with(hurried, must_not_run()));
    assert!(poll!(stale.as_mut()).is_pending());
    settle().await; // the timer has looked, and sleeps
    clock.jump(SECOND * 10); // and nothing wakes it

    let next = limit.spawn(ok());
    assert_eq!(stale.await, timed_out(TimeoutStage::QueueWait));
    held.finish(()).await;
    assert_eq!((ahead.await, next.await), (Ok(()), Ok(())));
}

// QA-013, QA-015: waiting for room has its own timeout
#[tokio::test]
async fn an_expired_pre_admission_wait_never_enters() {
    let clock = ManualClock::new();
    let limit = one_slot()
        .max_queued(1)
        .overflow(Overflow::Wait { max_waiting: 1 })
        .pre_admission_timeout(SECOND)
        .queue_wait_timeout(SECOND * 5)
        .execution_timeout(SECOND * 60)
        .clock(clock.clone())
        .build()
        .unwrap();
    let held = hold(&limit).await;
    let queued = limit.spawn(ok());
    let waiting = limit.spawn(ok());
    clock.advance(SECOND).await;
    assert_eq!(waiting.await, timed_out(TimeoutStage::PreAdmission));
    clock.advance(SECOND * 4).await;
    assert_eq!(queued.await, timed_out(TimeoutStage::QueueWait));
    held.finish(()).await;
}

// QA-014, QA-015: an execution timeout drops the work, then frees the slot
#[tokio::test]
async fn an_execution_timeout_drops_the_work() {
    struct Dropped(Log<&'static str>);
    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.push("dropped");
        }
    }
    let clock = ManualClock::new();
    let limit = one_slot()
        .execution_timeout(SECOND)
        .queue_wait_timeout(SECOND * 60)
        .clock(clock.clone())
        .build()
        .unwrap();
    let log = Log::default();
    let guard = Dropped(log.clone());
    let mut job = pin!(limit.run(async move {
        let _guard = guard;
        std::future::pending::<Result<(), ()>>().await
    }));
    assert!(poll!(job.as_mut()).is_pending());
    clock.advance(SECOND).await;
    // Nobody has polled the job since, so its work still exists and holds the slot.
    assert_eq!(limit.snapshot().in_flight, 1);
    assert_eq!(job.await, timed_out(TimeoutStage::Execution));
    assert_eq!(log.all(), ["dropped"]);
    assert_eq!(limit.snapshot().in_flight, 0);
}

// QA-015: the queue-wait clock stops once the job starts
#[tokio::test]
async fn a_queue_wait_timeout_does_not_apply_to_running_work() {
    let clock = ManualClock::new();
    let limit = one_slot()
        .queue_wait_timeout(SECOND)
        .clock(clock.clone())
        .build()
        .unwrap();
    let held = hold(&limit).await;
    clock.advance(SECOND * 100).await;
    held.finish(()).await;
}

// QA-016: nothing enters the queue after shutdown begins
#[tokio::test]
async fn nothing_queues_after_shutdown() {
    let limit = one_slot().build().unwrap();
    let held = hold(&limit).await;
    limit.close(Shutdown::Drain);
    assert_eq!(limit.run(ok()).await, Err(Error::Closed));
    assert_eq!(limit.snapshot().queued, 0);
    held.finish(()).await;
}

// QA-017: a slot and a cancellation that arrive together give one outcome
#[tokio::test]
async fn a_cancellation_racing_a_start_resolves_once() {
    let limit = one_slot().build().unwrap();
    let events = record(&limit);
    let held = hold(&limit).await;
    let token = CancellationToken::new();
    let options = JobOptions::new().id("racer").cancellation(token.clone());
    let mut racer = pin!(limit.run_with(options, must_not_run()));
    assert!(poll!(racer.as_mut()).is_pending());
    token.cancel();
    held.finish(()).await; // frees the slot while the cancelled job is still queued
    assert_eq!(racer.await, cancelled(CancelStage::Queued));
    let times = events
        .outcomes()
        .iter()
        .filter(|(id, _)| id == "racer")
        .count();
    assert_eq!(times, 1);
}

// QA-021 as D-248 changed it: a caller's cancellation drops running work at once
#[tokio::test]
async fn cancelling_running_work_drops_it() {
    let limit = one_slot().build().unwrap();
    let Held { job, .. } = hold(&limit).await;
    job.cancel();
    assert_eq!(job.await, cancelled(CancelStage::Executing));
    assert_eq!(limit.snapshot().in_flight, 0);
}

// QA-023: with no execution timeout, running work is never timed out
#[tokio::test(start_paused = true)]
async fn work_is_not_timed_out_by_default() {
    let limit = one_slot().build().unwrap();
    let year = SECOND * 60 * 60 * 24 * 365;
    let slept = limit.run(async {
        tokio::time::sleep(year).await;
        ok().await
    });
    assert_eq!(slept.await, Ok(()));
}

// QA-014 across runtimes: the timer is a task of one runtime, and a timeout
// still fires once that runtime is gone
#[test]
fn a_timeout_fires_after_the_timers_runtime_is_dropped() {
    let limit = RateController::builder(64)
        .execution_timeout(SECOND)
        .build()
        .unwrap();
    let first = runtime(false);
    first.block_on(async {
        for _ in 0..16 {
            limit.spawn(forever()).detach();
        }
        tokio::task::yield_now().await;
    });
    drop(first);
    assert_eq!(limit.snapshot().in_flight, 0);
    let second = runtime(true);
    let outcome =
        second.block_on(async { tokio::time::timeout(SECOND * 3600, limit.run(forever())).await });
    assert_eq!(outcome, Ok(timed_out(TimeoutStage::Execution)));
}

// QA-014 across runtimes: a job running on another runtime gets a timer there
// when the runtime that had the timer goes away, whichever kind that was
#[test]
fn a_timeout_moves_to_a_runtime_that_is_alive() {
    for multi_thread in [false, true] {
        let limit = RateController::builder(64)
            .execution_timeout(SECOND)
            .build()
            .unwrap();
        let first = if multi_thread {
            let mut builder = tokio::runtime::Builder::new_multi_thread();
            builder.worker_threads(2).enable_all().build().unwrap()
        } else {
            runtime(false)
        };
        first.block_on(async {
            let mut job = pin!(limit.run(forever()));
            // The timer now belongs to `first`, which may never poll it.
            assert!(poll!(job.as_mut()).is_pending());
        });
        let second = runtime(true);
        let mut job = Box::pin(limit.run(forever()));
        second.block_on(async { assert!(poll!(job.as_mut()).is_pending()) });
        drop(first);
        assert_eq!(limit.snapshot().in_flight, 1);
        let outcome = second.block_on(async { tokio::time::timeout(SECOND * 3600, job).await });
        assert_eq!(outcome, Ok(timed_out(TimeoutStage::Execution)));
    }
}

// QA-014 across runtimes: the runtime seen last may be the one that goes away;
// the timer then moves to the runtime of a job that is left
#[test]
fn a_timeout_moves_to_the_runtime_of_a_job_that_is_left() {
    let limit = RateController::builder(64)
        .execution_timeout(SECOND)
        .build()
        .unwrap();
    let (first, second) = (runtime(false), runtime(true));
    let submit_and_leave = || async {
        let mut job = pin!(limit.run(forever()));
        assert!(poll!(job.as_mut()).is_pending());
    };
    first.block_on(submit_and_leave()); // the timer belongs to `first`
    let mut job = Box::pin(limit.run(forever()));
    second.block_on(async { assert!(poll!(job.as_mut()).is_pending()) });
    first.block_on(submit_and_leave()); // and `first` is the runtime seen last
    drop(first);
    assert_eq!(limit.snapshot().in_flight, 1);
    let outcome = second.block_on(async { tokio::time::timeout(SECOND * 3600, job).await });
    assert_eq!(outcome, Ok(timed_out(TimeoutStage::Execution)));
}

#[test]
fn a_timeout_without_a_runtime_is_refused_not_ignored() {
    let limit = one_slot().queue_wait_timeout(SECOND).build().unwrap();
    let outcome = futures::executor::block_on(limit.run(ok()));
    assert!(matches!(outcome, Err(Error::InvalidJobOptions { .. })));
    let untimed = one_slot().build().unwrap();
    futures::executor::block_on(untimed.run(ok())).unwrap();
}
