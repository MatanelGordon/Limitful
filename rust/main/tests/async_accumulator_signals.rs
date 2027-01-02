//! `AsyncAccumulator`: timeouts, cancellation, shutdown and cancel safety.
//! Controllers are in `async_accumulator_controller.rs`, compensation in
//! `async_accumulator_compensation.rs`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod accumulator_support;

use std::time::Duration;

use accumulator_support::{
    Acc, Boom, Bound, Events, MS, Probe, all, doubled, hand_over, record,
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

// JO-012, D-179: a start deadline that passes while the caller waits for queue room ends the wait
#[tokio::test(start_paused = true)]
async fn a_deadline_ends_the_wait_for_queue_room() {
    let probe = Probe::gated();
    let acc = crowded(&probe, None);
    let events = record(&acc);
    let running = hand_over(&acc, [1]).await;
    probe.entered().await;
    let queued = hand_over(&acc, [2]).await;
    let start = Instant::now();
    let deadline = JobOptions::new().deadline(StartDeadline::within(25 * MS));
    let waiting = acc.submit_with(3, deadline);
    assert_eq!(waiting.await, timed_out(TimeoutStage::PreAdmission));
    assert_eq!(start.elapsed(), 25 * MS);
    let expired = JobOutcome::TimedOut {
        stage: TimeoutStage::PreAdmission,
    };
    assert_eq!(events.finished().last().map(|each| each.1), Some(expired));
    probe.release(2);
    assert_eq!(all(running).await, doubled([1]));
    assert_eq!(all(queued).await, doubled([2]));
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
    let pending = hand_over(&acc, 1..=9).await;
    assert_eq!(acc.snapshot().queued, 2, "the queue bound still holds");
    acc.close(Shutdown::Drain);
    let outcomes = all(pending).await;
    assert_eq!(outcomes[..2], doubled([1, 2]));
    // A shutdown refuses whoever still waits for room.
    assert!(outcomes[2..].iter().all(|each| *each == Err(Error::Closed)));
    assert_eq!(probe.seen.all(), [vec![1, 2]]);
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
    assert_eq!(gone.await, cancelled(CancelStage::Queued));
    assert_eq!(acc.snapshot().queued, 0);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(probe.seen.all().len(), 0);
    assert_eq!(events.terminal(), 1);
}

// AA-024, AA-035: an item execution timeout answers the caller; the batch runs on and its value is discarded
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

fn paused_runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
}

// RS-009: a runtime that goes away cancels the batch it was running and everything queued, and the next submission moves the work to its own runtime
#[test]
fn a_dropped_runtime_cancels_its_work_and_the_next_one_takes_over() {
    let probe = Probe::gated();
    let acc = probe
        .builder()
        .max_batch_size(2)
        .accumulation_interval(20 * MS)
        .build()
        .unwrap();
    let first = paused_runtime();
    let mut pending = first.block_on(async {
        let pending = hand_over(&acc, [1, 2, 7, 8, 9]).await;
        probe.entered().await;
        pending
    });
    drop(first);

    paused_runtime().block_on(async {
        assert_eq!(pending.remove(0).await, cancelled(CancelStage::Executing));
        assert_eq!(pending.remove(0).await, cancelled(CancelStage::Executing));
        // A full batch and a partial one were queued: nothing could run them.
        for queued in pending.drain(..) {
            assert_eq!(queued.await, cancelled(CancelStage::Queued));
        }
        let now = acc.snapshot();
        assert_eq!((now.queued, now.in_flight_batches), (0, 0));
        probe.release(1);
        let start = Instant::now();
        assert_eq!(all(hand_over(&acc, [3]).await).await, doubled([3]));
        assert_eq!(
            start.elapsed(),
            20 * MS,
            "the window timer runs on the live runtime"
        );
    });
}
