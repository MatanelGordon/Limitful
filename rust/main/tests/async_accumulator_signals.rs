//! `AsyncAccumulator`: timeouts, cancellation, shutdown and cancel safety.
//! Controllers are in `async_accumulator_controller.rs`, compensation in
//! `async_accumulator_compensation.rs`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod accumulator_support;

use std::time::Duration;

use accumulator_support::{
    Acc, Boom, Bound, Events, LateClock, MS, Probe, all, doubled, hand_over, record,
    signals::{self, Comps, by, compensating},
};
use futures::poll;
use limitful::{
    AccumulatorEvent, BatchReason, CancelCause, CancelStage, CancellationToken, Error, JobOptions,
    JobOutcome, ManualClock, Overflow, Shutdown, StartDeadline, TimeoutStage,
    accumulator::CompensationReason,
};
use tokio::time::Instant;

const LONG: Duration = Duration::from_secs(60);

fn timed_out(stage: TimeoutStage) -> Result<u32, Error<Boom>> {
    Err(Error::TimedOut { stage })
}

fn cancelled(stage: CancelStage) -> Result<u32, Error<Boom>> {
    Err(Error::Cancelled { stage })
}

// AA-012: an expired queue-wait timeout removes the item, and no later batch holds it
#[tokio::test(start_paused = true)]
async fn an_expired_queue_wait_removes_the_item() {
    let probe = Probe::gated();
    let acc = probe
        .builder()
        .max_batch_size(1)
        .accumulation_interval(LONG)
        .queue_wait_timeout(30 * MS)
        .build()
        .unwrap();
    let first = hand_over(&acc, [1]).await;
    probe.entered().await;
    let start = Instant::now();
    let mut second = hand_over(&acc, [2]).await;
    assert_eq!(second.remove(0).await, timed_out(TimeoutStage::QueueWait));
    assert_eq!(start.elapsed(), 30 * MS);
    assert_eq!(acc.snapshot().queued, 0);

    probe.release(5);
    assert_eq!(all(first).await, doubled([1]));
    assert_eq!(all(hand_over(&acc, [3]).await).await, doubled([3]));
    assert_eq!(probe.seen.all(), [vec![1], vec![3]]);
}

// AA-013: a cancelled item joins no batch, even when its future was not polled since and it still sits in the queue
#[tokio::test(start_paused = true)]
async fn a_cancelled_item_joins_no_batch_even_while_still_queued() {
    let probe = Probe::gated();
    let acc = probe
        .builder()
        .max_batch_size(2)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let first = hand_over(&acc, [1, 2]).await;
    probe.entered().await;
    let token = CancellationToken::new();
    let mut gone = acc.submit_with(3, JobOptions::new().cancellation(token.clone()));
    assert!(poll!(&mut gone).is_pending());
    let sibling = hand_over(&acc, [4]).await;
    token.cancel();
    assert_eq!(acc.snapshot().queued, 2, "still physically queued");

    probe.release(2);
    assert_eq!(all(first).await, doubled([1, 2]));
    acc.flush().await;
    assert_eq!(all(sibling).await, doubled([4]));
    assert_eq!(gone.await, cancelled(CancelStage::Queued));
    assert_eq!(probe.seen.all(), [vec![1, 2], vec![4]]);
}

// AA-014: a batch timeout answers the callers, does not stop the function, and keeps the slot
#[tokio::test(start_paused = true)]
async fn a_batch_timeout_answers_callers_and_keeps_the_slot() {
    signals::a_batch_timeout_answers_callers_and_keeps_the_slot(Bound::Size).await;
}

fn crowded(probe: &Probe, pre_admission: Option<Duration>) -> Acc {
    let builder = probe
        .builder()
        .max_batch_size(1)
        .accumulation_interval(LONG)
        .max_queued(1)
        .overflow(Overflow::Wait { max_waiting: 1 });
    match pre_admission {
        Some(timeout) => builder.pre_admission_timeout(timeout),
        None => builder,
    }
    .build()
    .unwrap()
}

// AA-015: an expired pre-admission timeout fails the submission before it enters the queue
#[tokio::test(start_paused = true)]
async fn an_expired_pre_admission_timeout_keeps_the_item_out() {
    let probe = Probe::gated();
    let acc = crowded(&probe, Some(40 * MS));
    let running = hand_over(&acc, [1]).await;
    probe.entered().await;
    let queued = hand_over(&acc, [2]).await;
    let start = Instant::now();
    let mut waiting = hand_over(&acc, [3]).await;
    assert_eq!(acc.submit(4).await, Err(Error::WaitingRoomFull));
    assert_eq!(
        waiting.remove(0).await,
        timed_out(TimeoutStage::PreAdmission)
    );
    assert_eq!(start.elapsed(), 40 * MS);
    probe.release(2);
    assert_eq!(all(running).await, doubled([1]));
    assert_eq!(all(queued).await, doubled([2]));
    assert_eq!(probe.seen.all(), [vec![1], vec![2]]);
}

// D-179: a waiting caller enters the queue when there is room, in arrival order
#[tokio::test(start_paused = true)]
async fn a_waiting_caller_enters_when_there_is_room() {
    let probe = Probe::gated();
    let acc = crowded(&probe, None);
    let events = record(&acc);
    let running = hand_over(&acc, [1]).await;
    probe.entered().await;
    let queued = hand_over(&acc, [2]).await;
    let mut waiting = hand_over(&acc, [3]).await;
    // A caller that stops waiting leaves the room, so the next one fits.
    drop(waiting.remove(0));
    let waiting = hand_over(&acc, [4]).await;
    probe.release(3);
    assert_eq!(all(running).await, doubled([1]));
    assert_eq!(all(queued).await, doubled([2]));
    assert_eq!(all(waiting).await, doubled([4]));
    assert_eq!(probe.seen.all(), [vec![1], vec![2], vec![4]]);
    let left = by(CancelStage::PreAdmission, CancelCause::Caller);
    assert!(events.finished().iter().any(|each| each.1 == left));
}

// R08-8, JO-012, D-115: a start deadline that passes while the caller waits for queue room is a queue-wait timeout, as the controllers report it
#[tokio::test(start_paused = true)]
async fn a_deadline_in_the_waiting_room_is_a_queue_wait_timeout() {
    let probe = Probe::gated();
    let acc = crowded(&probe, Some(LONG));
    let events = record(&acc);
    let running = hand_over(&acc, [1]).await;
    probe.entered().await;
    let queued = hand_over(&acc, [2]).await;
    let start = Instant::now();
    let deadline = JobOptions::new().deadline(StartDeadline::within(25 * MS));
    let waiting = acc.submit_with(3, deadline);
    assert_eq!(waiting.await, timed_out(TimeoutStage::QueueWait));
    assert_eq!(start.elapsed(), 25 * MS);
    let expired = JobOutcome::TimedOut {
        stage: TimeoutStage::QueueWait,
    };
    assert_eq!(events.finished().last().map(|each| each.1), Some(expired));
    probe.release(2);
    assert_eq!(all(running).await, doubled([1]));
    assert_eq!(all(queued).await, doubled([2]));
}

// R08-13, QA-007: a caller whose token fired while it waited for queue room never enters the queue, even if it was not polled since
#[tokio::test(start_paused = true)]
async fn a_cancelled_waiter_never_enters_the_queue() {
    let probe = Probe::gated();
    let acc = crowded(&probe, None);
    let events = record(&acc);
    let _running = hand_over(&acc, [1]).await;
    probe.entered().await;
    let queued = hand_over(&acc, [2]).await;
    let token = CancellationToken::new();
    let options = JobOptions::new().id("waiter").cancellation(token.clone());
    let mut waiter = acc.submit_with(3, options);
    assert!(poll!(&mut waiter).is_pending());
    token.cancel();
    drop(queued); // room in the queue, and the waiter has not been polled
    assert_eq!(acc.snapshot().queued, 0, "a cancelled waiter took the room");
    assert_eq!(waiter.await, cancelled(CancelStage::PreAdmission));
    let outcome = by(CancelStage::PreAdmission, CancelCause::Caller);
    assert!(events.finished().contains(&("waiter".to_owned(), outcome)));
}

// R08-13, QA-013: a caller whose pre-admission timeout has passed never enters the queue, even when the timer is late
#[tokio::test]
async fn a_waiter_that_is_out_of_time_never_enters_the_queue() {
    let probe = Probe::gated();
    let clock = LateClock::new();
    let acc = probe
        .builder()
        .max_batch_size(1)
        .accumulation_interval(LONG)
        .max_queued(1)
        .overflow(Overflow::Wait { max_waiting: 2 })
        .pre_admission_timeout(10 * MS)
        .clock(clock.clone())
        .build()
        .unwrap();
    let _running = hand_over(&acc, [1]).await;
    probe.entered().await;
    let queued = hand_over(&acc, [2]).await;
    let mut waiter = acc.submit(3);
    assert!(poll!(&mut waiter).is_pending());
    clock.jump(11 * MS); // nobody is woken: the timer is late
    drop(queued);
    assert_eq!(
        acc.snapshot().queued,
        0,
        "a caller out of time took the room"
    );
    // Real time here, so the wait has a limit of its own.
    let outcome = tokio::time::timeout(Duration::from_secs(5), waiter).await;
    assert_eq!(outcome.unwrap(), timed_out(TimeoutStage::PreAdmission));
}

// R08-15, JO-012: an item whose deadline is the moment its batch starts runs in that batch
#[tokio::test(start_paused = true)]
async fn an_item_may_start_exactly_at_its_deadline() {
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(10)
        .accumulation_interval(20 * MS)
        .build()
        .unwrap();
    let start = Instant::now();
    let deadline = JobOptions::new().deadline(StartDeadline::within(20 * MS));
    assert_eq!(acc.submit_with(1, deadline).await, Ok(2));
    assert_eq!(start.elapsed(), 20 * MS);
    // One millisecond earlier, the deadline wins.
    let deadline = JobOptions::new().deadline(StartDeadline::within(19 * MS));
    let late = acc.submit_with(2, deadline).await;
    assert_eq!(late, timed_out(TimeoutStage::QueueWait));
    assert_eq!(probe.seen.all(), [vec![1]]);
}

// R08-16, AA-028: `flush` during a drain still waits for the batches of what was queued
#[tokio::test(start_paused = true)]
async fn flush_during_a_drain_still_waits_for_the_batches() {
    let probe = Probe::gated();
    let acc = probe
        .builder()
        .max_batch_size(10)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let pending = hand_over(&acc, [1, 2]).await;
    acc.close(Shutdown::Drain);
    let mut flushed = Box::pin(acc.flush());
    assert!(
        poll!(flushed.as_mut()).is_pending(),
        "flush returned while the drained batch had not run"
    );
    probe.release(1);
    flushed.await;
    assert_eq!(probe.returned.all(), [vec![1, 2]]);
    assert_eq!(all(pending).await, doubled([1, 2]));
    acc.closed().await;
    acc.flush().await; // closed: nothing to wait for
}

// AA-034, AA-035, QA-007: a `Submit` dropped at any point of its wait (for room, in the queue while its window runs, in a running batch) leaves the accumulator consistent, and each item ends once
#[tokio::test(start_paused = true)]
async fn a_submit_dropped_at_any_point_leaves_the_accumulator_consistent() {
    let probe = Probe::gated();
    let acc = probe
        .builder()
        .max_batch_size(2)
        .accumulation_interval(20 * MS)
        .max_queued(2)
        .overflow(Overflow::Wait { max_waiting: 2 })
        .build()
        .unwrap();
    let events = record(&acc);
    let counts = |acc: &Acc| {
        let now = acc.snapshot();
        (now.waiting, now.queued, now.in_flight_batches)
    };
    let mut running = hand_over(&acc, [1, 2]).await;
    probe.entered().await;
    let mut queued = hand_over(&acc, [3, 4]).await;
    let waiting = hand_over(&acc, [5]).await;
    assert_eq!(counts(&acc), (1, 2, 1));

    drop(waiting);
    assert_eq!(counts(&acc), (0, 2, 1));
    drop(queued.remove(0));
    assert_eq!(counts(&acc), (0, 1, 1));
    drop(running.remove(0));
    assert_eq!(counts(&acc), (0, 1, 1), "the batch runs on for item 2");
    assert_eq!(probe.meter.current(), 1);

    probe.release(2);
    assert_eq!(all(running).await, doubled([2]));
    assert_eq!(all(queued).await, doubled([4]));
    assert_eq!(probe.seen.all(), [vec![1, 2], vec![4]]);
    assert_eq!(counts(&acc), (0, 0, 0));
    assert_eq!(events.terminal(), 5, "{:?}", events.all());
    acc.close(Shutdown::Drain);
    acc.closed().await;
}

// D-179: explicit unbounded waiting takes every caller, and each enters the queue in turn
#[tokio::test(start_paused = true)]
async fn unbounded_waiting_takes_every_caller() {
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(2)
        .accumulation_interval(LONG)
        .max_queued(2)
        .overflow(Overflow::UnboundedWait)
        .build()
        .unwrap();
    // The first two fill a batch, which leaves the queue at once; the next
    // two fill the queue while that batch has the only slot.
    let pending = hand_over(&acc, 1..=9).await;
    let now = acc.snapshot();
    assert_eq!(now.queued, 2, "the queue bound still holds");
    assert_eq!(now.waiting, 5);
    acc.close(Shutdown::Drain);
    let outcomes = all(pending).await;
    assert_eq!(outcomes[..4], doubled(1..=4));
    // A shutdown refuses whoever still waits for room.
    assert!(outcomes[4..].iter().all(|each| *each == Err(Error::Closed)));
    assert_eq!(probe.seen.all(), [vec![1, 2], vec![3, 4]]);
}

// D-179: waiting callers enter the queue in arrival order as batches make room
#[tokio::test(start_paused = true)]
async fn waiting_callers_keep_their_order() {
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(2)
        .accumulation_interval(10 * MS)
        .max_queued(2)
        .overflow(Overflow::UnboundedWait)
        .build()
        .unwrap();
    assert_eq!(all(hand_over(&acc, 1..=7).await).await, doubled(1..=7));
    let seen = probe.seen.all();
    assert_eq!(seen, [vec![1, 2], vec![3, 4], vec![5, 6], vec![7]]);
}

// The injected clock decides when a window ends; tokio's clock is not consulted
#[tokio::test]
async fn an_injected_clock_ends_the_window() {
    let clock = ManualClock::new();
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(10)
        .accumulation_interval(50 * MS)
        .queue_wait_timeout(80 * MS)
        .clock(clock.clone())
        .build()
        .unwrap();
    let events = record(&acc);
    let pending = hand_over(&acc, [1, 2]).await;
    clock.advance(49 * MS).await;
    assert_eq!(probe.seen.all().len(), 0);
    clock.advance(MS).await;
    assert_eq!(probe.seen.all(), [vec![1, 2]]);
    assert_eq!(all(pending).await, doubled([1, 2]));
    assert_eq!(events.started(), [(2, BatchReason::Interval)]);

    // The same clock times the queue wait: with the slot taken, the next item expires.
    let gated = Probe::gated();
    let acc = gated
        .builder()
        .max_batch_size(1)
        .accumulation_interval(50 * MS)
        .queue_wait_timeout(80 * MS)
        .clock(clock.clone())
        .build()
        .unwrap();
    let running = hand_over(&acc, [1]).await;
    gated.entered().await;
    let mut late = hand_over(&acc, [2]).await;
    clock.advance(80 * MS).await;
    assert_eq!(late.remove(0).await, timed_out(TimeoutStage::QueueWait));
    gated.release(1);
    assert_eq!(all(running).await, doubled([1]));
}

// AA-016: once its batch runs, an item's queue-wait timeout no longer applies
#[tokio::test(start_paused = true)]
async fn a_running_item_has_no_queue_wait_timeout() {
    let probe = Probe::gated();
    let acc = probe
        .builder()
        .max_batch_size(1)
        .accumulation_interval(LONG)
        .queue_wait_timeout(10 * MS)
        .build()
        .unwrap();
    let pending = hand_over(&acc, [1]).await;
    probe.entered().await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    probe.release(1);
    assert_eq!(all(pending).await, doubled([1]));
}

// AA-018: a drain flushes the partial batch
#[tokio::test(start_paused = true)]
async fn drain_flushes_the_partial_batch() {
    accumulator_support::drain_flushes_the_partial_batch(Bound::Size).await;
}

// AA-018: a drain waits for running batches and refuses whoever waits for queue room
#[tokio::test(start_paused = true)]
async fn drain_finishes_accepted_items_and_refuses_waiting_callers() {
    let probe = Probe::gated();
    let acc = crowded(&probe, None);
    let running = hand_over(&acc, [1]).await;
    probe.entered().await;
    let queued = hand_over(&acc, [2]).await;
    let waiting = hand_over(&acc, [3]).await;
    acc.close(Shutdown::Drain);
    assert_eq!(all(waiting).await, [Err(Error::Closed)]);
    let mut closed = Box::pin(acc.closed());
    assert!(poll!(closed.as_mut()).is_pending());
    probe.release(2);
    closed.await;
    assert_eq!(all(running).await, doubled([1]));
    assert_eq!(all(queued).await, doubled([2]));
}

// AA-019, AA-036: cancel-pending is the one instance cancellation
#[tokio::test(start_paused = true)]
async fn cancel_pending_signals_the_batch_and_answers_everyone() {
    signals::cancel_pending_signals_the_batch_and_answers_everyone(Bound::Size).await;
}

// AA-019, D-241: a drain may escalate to cancel-pending
#[tokio::test(start_paused = true)]
async fn a_drain_escalates_to_cancel_pending() {
    let probe = Probe::gated();
    let acc = probe
        .builder()
        .max_batch_size(1)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let running = hand_over(&acc, [1]).await;
    probe.entered().await;
    let queued = hand_over(&acc, [2]).await;
    acc.close(Shutdown::Drain);
    acc.close(Shutdown::CancelPending);
    assert_eq!(all(queued).await, [cancelled(CancelStage::Queued)]);
    assert_eq!(all(running).await, [cancelled(CancelStage::Executing)]);
    assert!(probe.tokens.all()[0].is_cancelled());
    probe.release(1);
    acc.closed().await;
    assert_eq!(probe.seen.all(), [vec![1]]);
}

// AA-020: every submitted item reaches exactly one terminal outcome
#[tokio::test(start_paused = true)]
async fn every_item_has_exactly_one_outcome() {
    let probe = Probe::gated();
    let acc = probe
        .builder()
        .max_batch_size(2)
        .accumulation_interval(LONG)
        .max_queued(2)
        .overflow(Overflow::Wait { max_waiting: 1 })
        .queue_wait_timeout(30 * MS)
        .build()
        .unwrap();
    let events = record(&acc);
    let token = CancellationToken::new();
    let submit = |n: u32| {
        let options = JobOptions::new().id(n.to_string());
        acc.submit_with(n, options.cancellation(token.child_token()))
    };
    let mut one = submit(1);
    let mut two = submit(2);
    assert!(poll!(&mut one).is_pending() && poll!(&mut two).is_pending());
    probe.entered().await;
    let cancelling = JobOptions::new().id("3").cancellation(token.clone());
    let mut three = acc.submit_with(3, cancelling);
    let mut four = acc.submit_with(4, JobOptions::new().id("4"));
    let mut five = acc.submit_with(5, JobOptions::new().id("5"));
    assert!(poll!(&mut three).is_pending() && poll!(&mut four).is_pending());
    assert!(poll!(&mut five).is_pending(), "five waits for room");
    let six = acc.submit_with(6, JobOptions::new().id("6")).await;
    assert_eq!(six, Err(Error::WaitingRoomFull));

    token.cancel();
    assert_eq!(one.await, cancelled(CancelStage::Executing));
    assert_eq!(two.await, cancelled(CancelStage::Executing));
    assert_eq!(three.await, cancelled(CancelStage::Queued));
    assert_eq!(four.await, timed_out(TimeoutStage::QueueWait));
    assert_eq!(five.await, timed_out(TimeoutStage::QueueWait));
    probe.release(2);
    let seven = acc.submit_with(7, JobOptions::new().id("7"));
    let (seven, ()) = tokio::join!(seven, async { acc.close(Shutdown::Drain) });
    assert_eq!(seven, Ok(14));
    let eight = acc.submit_with(8, JobOptions::new().id("8")).await;
    assert_eq!(eight, Err(Error::Closed));
    acc.closed().await;

    let mut ids: Vec<String> = events
        .all()
        .into_iter()
        .filter_map(|event| match event {
            AccumulatorEvent::ItemFinished { job_id, .. }
            | AccumulatorEvent::ItemRejected { job_id, .. } => Some(job_id.to_string()),
            _ => None,
        })
        .collect();
    ids.sort();
    assert_eq!(ids, ["1", "2", "3", "4", "5", "6", "7", "8"]);
}

// AA-013: a token that fired before the submission cancels the item at once, and nothing stays queued
#[tokio::test(start_paused = true)]
async fn a_token_that_already_fired_cancels_at_submission() {
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(2)
        .accumulation_interval(10 * MS)
        .build()
        .unwrap();
    let events = record(&acc);
    let token = CancellationToken::new();
    token.cancel();
    let gone = acc.submit_with(1, JobOptions::new().cancellation(token));
    assert_eq!(gone.await, cancelled(CancelStage::PreAdmission));
    assert_eq!(acc.snapshot().queued, 0);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(probe.seen.all().len(), 0);
    let stopped = by(CancelStage::PreAdmission, CancelCause::Caller);
    assert_eq!(events.finished().len(), 1);
    assert_eq!(events.finished()[0].1, stopped);
}

// R11-4, AA-013: a token that had fired is what the caller hears, also on a full queue, where the item takes no room
#[tokio::test(start_paused = true)]
async fn a_token_that_already_fired_is_not_reported_as_a_full_queue() {
    let probe = Probe::gated();
    let acc = probe
        .builder()
        .max_batch_size(1)
        .accumulation_interval(MS)
        .max_queued(1)
        .build()
        .unwrap();
    let pending = hand_over(&acc, [1, 2]).await;
    assert_eq!(acc.snapshot().queued, 1, "the queue is full");
    let token = CancellationToken::new();
    token.cancel();
    let gone = acc.submit_with(3, JobOptions::new().cancellation(token));
    assert_eq!(gone.await, cancelled(CancelStage::PreAdmission));
    probe.release(2);
    assert_eq!(all(pending).await, doubled([1, 2]));
}

// AA-024: an item execution timeout answers the caller; the batch runs on and its value is discarded. (It counts from the batch's start for every caller, so it cannot show a sibling that is left alone: AA-035 is shown by cancellation and by a dropped `Submit`.)
#[tokio::test(start_paused = true)]
async fn an_item_timeout_answers_the_caller_and_leaves_the_batch() {
    let probe = Probe::gated();
    let comps = Comps::default();
    let acc = compensating(probe.builder().max_batch_size(2), &comps)
        .accumulation_interval(LONG)
        .item_execution_timeout(50 * MS)
        .build()
        .unwrap();
    let events = record(&acc);
    let start = Instant::now();
    let outcomes = all(hand_over(&acc, [1, 2]).await).await;
    assert_eq!(
        outcomes,
        [
            timed_out(TimeoutStage::Execution),
            timed_out(TimeoutStage::Execution)
        ]
    );
    assert_eq!(start.elapsed(), 50 * MS);
    assert!(!probe.tokens.all()[0].is_cancelled());
    assert_eq!(probe.meter.current(), 1, "the batch is still running");

    probe.release(1);
    acc.close(Shutdown::Drain);
    acc.closed().await;
    assert_eq!(probe.returned.all(), [vec![1, 2]]);
    let comps = comps.all();
    assert_eq!(comps[0].0, CompensationReason::CallersGaveUp);
    let discarded: Vec<_> = comps[0].1.iter().map(|each| each.2.as_str()).collect();
    assert_eq!(discarded, ["completed Ok(2)", "completed Ok(4)"]);
    let finished = events
        .all()
        .into_iter()
        .any(|event| matches!(event, AccumulatorEvent::BatchFinished { ok, .. } if ok));
    assert!(finished, "the batch itself succeeded");
}

// AA-025, AA-035: a caller that cancels or leaves after the start does not stop the batch
#[tokio::test(start_paused = true)]
async fn a_caller_that_leaves_does_not_stop_the_batch() {
    signals::a_caller_that_leaves_does_not_stop_the_batch(Bound::Size).await;
}

// AA-034: a deadline, a token or a dropped future removes a queued item before any batch
#[tokio::test(start_paused = true)]
async fn item_signals_remove_a_queued_item() {
    let probe = Probe::gated();
    let acc = probe
        .builder()
        .max_batch_size(1)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let events = record(&acc);
    let first = hand_over(&acc, [1]).await;
    probe.entered().await;
    let start = Instant::now();
    let deadline = StartDeadline::within(20 * MS);
    let mut late = acc.submit_with(2, JobOptions::new().deadline(deadline));
    let token = CancellationToken::new();
    let mut stopped = acc.submit_with(3, JobOptions::new().cancellation(token.clone()));
    let mut dropped = acc.submit(4);
    assert!(poll!(&mut late).is_pending() && poll!(&mut stopped).is_pending());
    assert!(poll!(&mut dropped).is_pending());
    assert_eq!(acc.snapshot().queued, 3);

    drop(dropped);
    token.cancel();
    assert_eq!(stopped.await, cancelled(CancelStage::Queued));
    assert_eq!(acc.snapshot().queued, 1);
    assert_eq!(late.await, timed_out(TimeoutStage::QueueWait));
    assert_eq!(start.elapsed(), 20 * MS);
    probe.release(4);
    assert_eq!(all(first).await, doubled([1]));
    acc.close(Shutdown::Drain);
    acc.closed().await;
    assert_eq!(probe.seen.all(), [vec![1]]);
    let by_caller = by(CancelStage::Queued, CancelCause::Caller);
    let outcomes: Vec<_> = events.finished().into_iter().map(|each| each.1).collect();
    assert_eq!(
        outcomes,
        [
            by_caller,
            by_caller,
            JobOutcome::TimedOut {
                stage: TimeoutStage::QueueWait
            },
            JobOutcome::Succeeded
        ]
    );
}

// JO-012: a start deadline that has already passed refuses the item at submission
#[tokio::test(start_paused = true)]
async fn a_passed_deadline_is_refused_at_submission() {
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(1)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    tokio::time::sleep(10 * MS).await;
    let past = StartDeadline::at(Instant::now() - MS);
    let outcome = acc.submit_with(1, JobOptions::new().deadline(past)).await;
    assert_eq!(outcome, Err(Error::DeadlineUnreachable));
    assert_eq!(probe.seen.all().len(), 0);
}

// Cancel safety: dropping `flush` or `closed` stops the wait and nothing else
#[tokio::test(start_paused = true)]
async fn dropping_flush_or_closed_only_stops_the_wait() {
    let probe = Probe::gated();
    let acc = probe
        .builder()
        .max_batch_size(10)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let pending = hand_over(&acc, [1, 2]).await;
    let mut flushed = Box::pin(acc.flush());
    assert!(poll!(flushed.as_mut()).is_pending());
    drop(flushed);
    probe.entered().await;
    acc.close(Shutdown::Drain);
    let mut closed = Box::pin(acc.closed());
    assert!(poll!(closed.as_mut()).is_pending());
    drop(closed);
    probe.release(1);
    assert_eq!(all(pending).await, doubled([1, 2]));
    acc.closed().await;
    assert_eq!(probe.seen.all(), [vec![1, 2]]);
}

// Cancel safety: a result nobody reads is dropped and leaves nothing behind
#[tokio::test(start_paused = true)]
async fn a_submit_dropped_after_its_result_arrived_leaves_nothing_behind() {
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(1)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let events = record(&acc);
    let pending = hand_over(&acc, [1]).await;
    acc.flush().await;
    drop(pending);
    assert_eq!(events.finished().len(), 1);
    let now = acc.snapshot();
    assert_eq!((now.queued, now.in_flight_batches), (0, 0));
}
