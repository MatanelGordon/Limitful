//! `AsyncAccumulator`'s waiting room: whatever makes room in the queue lets
//! the waiting callers in, in the same step. Every wait here has a limit in
//! paused time, so that a caller that is left behind fails its test.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod accumulator_support;

use std::time::Duration;

use accumulator_support::{
    Acc, Builder, Events, LateClock, MS, Probe, all, doubled, hand_over, hold, record, within,
};
use futures::poll;
use limitful::{
    BatchReason, CancelStage, CancellationToken, Error, JobOptions, OverMaxPolicy, Overflow,
    RateController, Set, StartDeadline,
};
use tokio::time::Instant;

const LONG: Duration = Duration::from_secs(3600);
/// A window shorter than the time limit of `within`.
const WINDOW: Duration = Duration::from_secs(10);

/// Two items to a batch and two to the queue; the others wait for room.
fn sized(probe: &Probe, max_waiting: usize) -> Builder<Set, Set> {
    probe
        .builder()
        .max_batch_size(2)
        .accumulation_interval(LONG)
        .max_queued(2)
        .overflow(Overflow::Wait { max_waiting })
}

/// Two items fill the queue and no batch: only the window, or a flush, closes
/// one.
fn under_weight(probe: &Probe) -> Builder<Set, Set> {
    probe
        .builder()
        .weigh_by(|_| 1, 10, OverMaxPolicy::Reject)
        .accumulation_interval(WINDOW)
        .max_queued(2)
        .overflow(Overflow::Wait { max_waiting: 4 })
}

fn counts(acc: &Acc) -> (usize, usize, usize) {
    let now = acc.snapshot();
    (now.queued, now.waiting, now.in_flight_batches)
}

/// Lets the batch tasks run as far as they can, with the clock standing still.
async fn settle() {
    for _ in 0..32 {
        tokio::task::yield_now().await;
    }
}

// R2S-3, D-046, QA-007: the next batch turns out to be all cancelled when the running one ends; the caller waiting for room gets in and starts at once
#[tokio::test(start_paused = true)]
async fn a_waiter_gets_in_when_the_next_batch_is_all_cancelled() {
    let probe = Probe::gated();
    let acc = sized(&probe, 10).build().unwrap();
    let running = hand_over(&acc, [1, 2]).await;
    probe.entered().await;
    let token = CancellationToken::new();
    let mut queued = Vec::new();
    for n in [3, 4] {
        let mut submit = acc.submit_with(n, JobOptions::new().cancellation(token.clone()));
        assert!(poll!(&mut submit).is_pending());
        queued.push(submit);
    }
    let waiter = tokio::spawn(acc.submit(5));
    settle().await;
    assert_eq!(counts(&acc), (2, 1, 1));

    let start = Instant::now();
    token.cancel();
    probe.release(2); // nobody has polled items 3 and 4 since
    let got = within(waiter, "the caller that waited for room").await;

    assert_eq!(got.unwrap(), Ok(10));
    assert_eq!(start.elapsed(), Duration::ZERO, "it waited for a slot");
    assert_eq!(probe.seen.all(), [vec![1, 2], vec![5]]);
    let cancelled = || {
        Err(Error::Cancelled {
            stage: CancelStage::Queued,
        })
    };
    assert_eq!(all(queued).await, [cancelled(), cancelled()]);
    assert_eq!(all(running).await, doubled([1, 2]));
}

// R2S-2, D-179, D-046: a batch formed from a full queue lets the waiting callers in, and they start back to back as a backlog
#[tokio::test(start_paused = true)]
async fn a_formed_batch_lets_the_waiting_callers_in() {
    let probe = Probe::gated();
    let acc = sized(&probe, 10).build().unwrap();
    let events = record(&acc);
    let pending = hand_over(&acc, 1..=5).await;
    probe.entered().await;
    assert_eq!(counts(&acc), (2, 1, 1));

    let start = Instant::now();
    probe.release(1);
    within(probe.entered(), "the second batch").await;
    assert_eq!(counts(&acc), (1, 0, 1), "(queued, waiting, running)");

    probe.release(2);
    assert_eq!(within(all(pending), "the callers").await, doubled(1..=5));
    assert_eq!(start.elapsed(), Duration::ZERO);
    assert_eq!(probe.seen.all(), [vec![1, 2], vec![3, 4], vec![5]]);
    assert_eq!(events.started()[2], (1, BatchReason::Backlog));
}

// R2S-2, D-179: with the waiting room at its limit, the room that a formed batch leaves is given out before the next caller is judged
#[tokio::test(start_paused = true)]
async fn a_formed_batch_leaves_room_for_the_next_caller() {
    let probe = Probe::gated();
    let acc = sized(&probe, 1).build().unwrap();
    let _pending = hand_over(&acc, 1..=5).await;
    probe.entered().await;
    probe.release(1);
    within(probe.entered(), "the second batch").await;
    let _sixth = hand_over(&acc, [6]).await;
    assert_eq!(counts(&acc), (2, 0, 1));
}

// R2S-2, D-047: the window of a full queue ends: the batch leaves and the waiting caller takes its room in that step
#[tokio::test(start_paused = true)]
async fn the_end_of_a_window_lets_the_waiting_callers_in() {
    let probe = Probe::gated();
    let acc = under_weight(&probe).build().unwrap();
    let pending = hand_over(&acc, 1..=3).await;
    assert_eq!(counts(&acc), (2, 1, 0));
    within(probe.entered(), "the window").await;
    assert_eq!(counts(&acc), (1, 0, 1));
    probe.release(2);
    assert_eq!(within(all(pending), "the callers").await, doubled(1..=3));
}

// R2S-2, AA-028: a flush with a free slot takes the callers that wait for room in the same step
#[tokio::test(start_paused = true)]
async fn a_flush_lets_the_waiting_callers_in_at_once() {
    let probe = Probe::gated();
    let acc = under_weight(&probe)
        .max_concurrent_batches(2)
        .build()
        .unwrap();
    let pending = hand_over(&acc, 1..=3).await;
    let mut flushed = Box::pin(acc.flush());
    assert!(poll!(flushed.as_mut()).is_pending());
    assert_eq!(counts(&acc), (0, 0, 2));
    probe.release(2);
    within(flushed, "the flush").await;
    assert_eq!(all(pending).await, doubled(1..=3));
}

// R2S-3: a caller waiting for room keeps the window of the full queue itself, and does not depend on the queued callers being polled
#[tokio::test(start_paused = true)]
async fn a_waiter_keeps_the_window_of_a_queue_whose_callers_are_not_polled() {
    let probe = Probe::open();
    let acc = under_weight(&probe).build().unwrap();
    let mut left_alone = [acc.submit(1), acc.submit(2)];
    for submit in &mut left_alone {
        assert!(poll!(submit).is_pending());
    }
    let start = Instant::now();
    let third = within(acc.submit(3), "the caller that waits for room").await;
    assert_eq!(third, Ok(6));
    // The window of batch [1, 2], after which item 3 is a backlog.
    assert_eq!(start.elapsed(), WINDOW);
    assert_eq!(all(left_alone.into()).await, doubled([1, 2]));
}

// R2S-3, JO-012: the same for a start deadline of the queued item at the head
#[tokio::test(start_paused = true)]
async fn a_waiter_keeps_the_deadline_of_a_queued_caller_that_is_not_polled() {
    let probe = Probe::open();
    let deadline = JobOptions::new().deadline(StartDeadline::within(5 * MS));
    let weighted = under_weight(&probe).build().unwrap();
    let mut left_alone = [
        weighted.submit_with(1, deadline.clone()),
        weighted.submit_with(2, deadline),
    ];
    for submit in &mut left_alone {
        assert!(poll!(submit).is_pending());
    }
    let start = Instant::now();
    let third = within(weighted.submit(3), "the caller that waits for room").await;
    assert_eq!(third, Ok(6));
    assert_eq!(start.elapsed(), 5 * MS + WINDOW);
}

// R2S-2, D-179: queued items that have timed out take neither queue room nor a place in the waiting room from what arrives next
#[tokio::test]
async fn an_expired_queue_makes_room_before_the_next_caller_is_judged() {
    let probe = Probe::gated();
    let clock = LateClock::new();
    let acc = sized(&probe, 1)
        .queue_wait_timeout(10 * MS)
        .clock(clock.clone())
        .build()
        .unwrap();
    let _pending = hand_over(&acc, 1..=5).await;
    assert_eq!(counts(&acc), (2, 1, 1));
    clock.jump(11 * MS); // nobody is woken: the timer is late
    let mut sixth = acc.submit(6);
    assert!(poll!(&mut sixth).is_pending(), "item 6 is accepted");
    assert_eq!(counts(&acc), (2, 0, 1));
}

// R2S-3, D-180: the controller admits a batch that turns out to be all cancelled; the caller waiting for room gets in
#[tokio::test(start_paused = true)]
async fn a_waiter_gets_in_when_an_admitted_batch_is_all_cancelled() {
    let limit = RateController::builder(1).build().unwrap();
    let held = hold(&limit).await;
    let probe = Probe::open();
    let acc = sized(&probe, 4)
        .accumulation_interval(WINDOW)
        .controller(limit.clone())
        .build()
        .unwrap();
    let token = CancellationToken::new();
    let mut queued = Vec::new();
    for n in [1, 2] {
        let mut submit = acc.submit_with(n, JobOptions::new().cancellation(token.clone()));
        assert!(poll!(&mut submit).is_pending());
        queued.push(submit);
    }
    let waiter = tokio::spawn(acc.submit(3));
    settle().await;
    assert_eq!(counts(&acc), (2, 1, 0));
    token.cancel();
    held.finish(()).await;
    let got = within(waiter, "the caller that waited for room").await;
    assert_eq!(got.unwrap(), Ok(6));
    assert_eq!(probe.seen.all(), [vec![3]]);
}

// R2S-2, AA-021: a refused batch leaves room, and the callers waiting for it are answered too
#[tokio::test(start_paused = true)]
async fn a_refused_batch_lets_the_waiting_callers_in() {
    let limit = RateController::builder(1).max_queued(0).build().unwrap();
    let _held = hold(&limit).await;
    let probe = Probe::open();
    let acc = sized(&probe, 4)
        .accumulation_interval(WINDOW)
        .controller(limit.clone())
        .build()
        .unwrap();
    let start = Instant::now();
    let pending = hand_over(&acc, 1..=5).await;
    let outcomes = within(all(pending), "the refused batches and item 5").await;
    assert!(outcomes.iter().all(|each| *each == Err(Error::QueueFull)));
    // Items 1 to 4 make full batches. Item 5 gets its window before it asks.
    assert_eq!(start.elapsed(), WINDOW);
    assert_eq!(counts(&acc), (0, 0, 0));
}
