//! `AsyncAccumulator`'s waiting room: whatever makes room in the queue lets
//! the waiting callers in, in the same step. Every wait here has a limit in
//! paused time, so that a caller that is left behind fails its test.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod accumulator_support;

use std::{
    future::Future,
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use accumulator_support::{
    Acc, Builder, Events, LateClock, MS, Probe, all, doubled, hand_over, hold, limited, record,
    within,
};
use futures::poll;
use limitful::{
    AccumulatorEvent, BatchReason, BoxFuture, CancelStage, CancellationToken, Clock, Error,
    JobOptions, OverMaxPolicy, Overflow, RateController, Set, Shutdown, StartDeadline, TokioClock,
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

// R2S-3: a caller waiting for room keeps a window itself, and does not depend on the queued callers being polled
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
    // It entered at 5 ms, and its window counts from when it was handed over.
    assert_eq!(start.elapsed(), WINDOW);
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

// R2S-3, D-180: a guard, which also held before the fix. The controller admits a batch that turns out to be all cancelled; the caller waiting for room gets in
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

// R2S-2, AA-021: a guard, which also held before the fix. A refused batch leaves room, and the callers waiting for it are answered too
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

// ACK-1: a caller behind others that wait for room is answered although none of the callers ahead of it is polled
#[tokio::test(start_paused = true)]
async fn a_caller_behind_unpolled_waiters_is_answered() {
    let probe = Probe::open();
    let acc = under_weight(&probe).build().unwrap();
    let mut left_alone = [acc.submit(1), acc.submit(2), acc.submit(3)];
    for submit in &mut left_alone {
        assert!(poll!(submit).is_pending());
    }
    assert_eq!(counts(&acc), (2, 1, 0));
    let start = Instant::now();
    let fourth = within(acc.submit(4), "the caller behind the head waiter").await;
    assert_eq!(fourth, Ok(8));
    assert_eq!(start.elapsed(), WINDOW);
    assert_eq!(all(left_alone.into()).await, doubled(1..=3));
}

// ACK-1, D-047: one that arrives later is served when its own window ends, not at some later one
#[tokio::test(start_paused = true)]
async fn a_later_caller_behind_unpolled_waiters_waits_one_window() {
    let probe = Probe::open();
    let acc = under_weight(&probe).build().unwrap();
    let mut left_alone = [acc.submit(1), acc.submit(2), acc.submit(3)];
    for submit in &mut left_alone {
        assert!(poll!(submit).is_pending());
    }
    tokio::time::sleep(WINDOW * 2 / 5).await;
    let start = Instant::now();
    let fourth = within(acc.submit(4), "the later caller").await;
    assert_eq!(fourth, Ok(8));
    assert_eq!(start.elapsed(), WINDOW);
}

// ACK-1: a caller whose window has ended while it waits for room behind a busy slot sleeps until it is woken
#[test]
fn a_waiter_past_its_window_behind_a_busy_slot_does_not_spin() {
    limited(30, || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .unwrap();
        runtime.block_on(async {
            let probe = Probe::gated();
            let acc = under_weight(&probe).build().unwrap();
            let running = hand_over(&acc, [1, 2]).await;
            probe.entered().await;
            let queued = hand_over(&acc, [3, 4]).await;
            let polls = Arc::new(AtomicUsize::new(0));
            let count = Arc::clone(&polls);
            let submit = acc.submit(5);
            let waiter = tokio::spawn(async move {
                let mut submit = pin!(submit);
                std::future::poll_fn(|cx| {
                    count.fetch_add(1, Ordering::SeqCst);
                    submit.as_mut().poll(cx)
                })
                .await
            });
            tokio::time::sleep(LONG).await;
            let polled = polls.load(Ordering::SeqCst);
            assert!(polled <= 3, "polled {polled} times while nothing changed");
            probe.release(3);
            assert_eq!(within(waiter, "the waiter").await.unwrap(), Ok(10));
            assert_eq!(all(running).await, doubled([1, 2]));
            assert_eq!(all(queued).await, doubled([3, 4]));
        });
    });
}

/// Tokio's clock, counting the waits it is asked for.
#[derive(Clone, Default)]
struct Counting(Arc<AtomicUsize>);

impl Clock for Counting {
    fn now(&self) -> Instant {
        TokioClock.now()
    }

    fn sleep_until(&self, until: Instant) -> BoxFuture<'static, ()> {
        self.0.fetch_add(1, Ordering::SeqCst);
        TokioClock.sleep_until(until)
    }
}

const CROWD: u32 = 4000;

/// Submits a crowd to a queue of two and returns the outcomes, how long they
/// took and how many waits they asked for.
async fn crowd(builder: Builder<Set, Set>) -> (Vec<accumulator_support::Outcome>, Duration, usize) {
    let waits = Counting::default();
    let acc: Acc = builder
        .overflow(Overflow::UnboundedWait)
        .clock(waits.clone())
        .build()
        .unwrap();
    let start = Instant::now();
    let callers: Vec<_> = (0..CROWD).map(|n| tokio::spawn(acc.submit(n))).collect();
    let all = futures::future::join_all(callers);
    let ended = tokio::time::timeout(Duration::from_secs(1_000_000), all).await;
    let outcomes = ended.expect("HUNG: the crowd").into_iter();
    let outcomes = outcomes.map(Result::unwrap).collect();
    (outcomes, start.elapsed(), waits.0.load(Ordering::SeqCst))
}

// ACK-1: thousands of callers waiting for room, with a slot to spare, cost one wait each and one window in all
#[tokio::test(start_paused = true)]
async fn a_crowd_of_waiters_costs_one_wait_each() {
    let probe = Probe::open();
    let (outcomes, elapsed, waits) = crowd(under_weight(&probe).max_concurrent_batches(2)).await;
    assert_eq!(outcomes, doubled(0..CROWD));
    assert_eq!(elapsed, WINDOW);
    assert!(waits <= 2 * CROWD as usize, "{waits} waits");
}

// ACK-1, RAA-2, AA-021: the same when the controller refuses every batch: one fresh window for all after the first refusal, then the rest fail
#[tokio::test(start_paused = true)]
async fn a_crowd_of_waiters_before_a_refusing_controller_costs_one_wait_each() {
    let limit = RateController::builder(1).build().unwrap();
    limit.close(Shutdown::Drain);
    let probe = Probe::open();
    let (outcomes, elapsed, waits) = crowd(under_weight(&probe).controller(limit)).await;
    assert!(outcomes.iter().all(|each| *each == Err(Error::Closed)));
    assert_eq!(elapsed, 2 * WINDOW);
    assert!(waits <= 3 * CROWD as usize, "{waits} waits");
}

// ACK-2, JO-012: a queued item behind the head that is past its deadline gives its place to the waiting caller at that moment
#[tokio::test(start_paused = true)]
async fn a_waiter_takes_the_place_of_an_item_behind_the_head_that_times_out() {
    let probe = Probe::open();
    let acc = under_weight(&probe).build().unwrap();
    let mut first = acc.submit(1);
    let deadline = JobOptions::new().deadline(StartDeadline::within(5 * MS));
    let mut second = acc.submit_with(2, deadline);
    assert!(poll!(&mut first).is_pending());
    assert!(poll!(&mut second).is_pending());
    let third = tokio::spawn(acc.submit(3));
    tokio::time::sleep(100 * MS).await;
    assert_eq!(counts(&acc), (2, 0, 0));
    assert_eq!(within(third, "the caller of item 3").await.unwrap(), Ok(6));
}

/// Tokio's clock with timers that fire one millisecond late, as real ones may.
struct Tardy;

impl Clock for Tardy {
    fn now(&self) -> Instant {
        Instant::now()
    }

    fn sleep_until(&self, until: Instant) -> BoxFuture<'static, ()> {
        TokioClock.sleep_until(until + MS)
    }
}

// ACK-2, QA-013: with a late timer, a waiter does not time out although a place has been free since before its timeout
#[tokio::test(start_paused = true)]
async fn a_late_timer_does_not_time_out_a_waiter_beside_room() {
    let probe = Probe::open();
    let acc = under_weight(&probe)
        .pre_admission_timeout(8 * MS)
        .clock(Tardy)
        .build()
        .unwrap();
    let mut first = acc.submit(1);
    let deadline = JobOptions::new().deadline(StartDeadline::within(5 * MS));
    let mut second = acc.submit_with(2, deadline);
    assert!(poll!(&mut first).is_pending());
    assert!(poll!(&mut second).is_pending());
    let third = tokio::spawn(acc.submit(3));
    let got = within(third, "the caller of item 3").await;
    assert_eq!(got.unwrap(), Ok(6));
}

// RAA-2, AA-021: one busy moment of the controller fails the batch it refused, not the callers that then enter the queue with their window already over
#[tokio::test(start_paused = true)]
async fn one_refusal_does_not_cascade_through_the_waiting_room() {
    let limit = RateController::builder(1).max_queued(0).build().unwrap();
    let held = hold(&limit).await;
    let probe = Probe::open();
    let acc = under_weight(&probe)
        .max_queued(10)
        .overflow(Overflow::UnboundedWait)
        .controller(limit.clone())
        .weigh_by(|_| 1, 1000, OverMaxPolicy::Reject)
        .build()
        .unwrap();
    let start = Instant::now();
    let callers: Vec<_> = (0..100).map(|n| tokio::spawn(acc.submit(n))).collect();
    tokio::time::sleep(WINDOW + MS).await;
    held.finish(()).await; // the controller is free again
    let ended = within(futures::future::join_all(callers), "every caller").await;
    let outcomes: Vec<_> = ended.into_iter().map(Result::unwrap).collect();
    assert!(
        outcomes[..10]
            .iter()
            .all(|each| *each == Err(Error::QueueFull))
    );
    assert_eq!(outcomes[10..], doubled(10..100));
    assert_eq!(start.elapsed(), 2 * WINDOW);
}

// RAA-2, ACK-1: after a refusal, a caller far back in the waiting room still keeps the fresh window itself
#[tokio::test(start_paused = true)]
async fn a_caller_behind_unpolled_waiters_is_served_after_a_refusal() {
    let limit = RateController::builder(1).max_queued(0).build().unwrap();
    let held = hold(&limit).await;
    let probe = Probe::open();
    let acc = under_weight(&probe)
        .controller(limit.clone())
        .build()
        .unwrap();
    let mut left_alone: Vec<_> = (1..=5).map(|n| acc.submit(n)).collect();
    for submit in &mut left_alone {
        assert!(poll!(submit).is_pending());
    }
    let start = Instant::now();
    let sixth = tokio::spawn(acc.submit(6));
    tokio::time::sleep(WINDOW + MS).await;
    assert_eq!(counts(&acc), (2, 2, 0), "[1, 2] were refused");
    held.finish(()).await;
    let got = within(sixth, "the caller behind the head waiter").await;
    assert_eq!(got.unwrap(), Ok(12));
    assert_eq!(start.elapsed(), 2 * WINDOW);
}

/// A hundred callers before a controller that is busy when the first batch asks,
/// free for the second, and then taken by `then` before the third.
async fn busy_again(
    then: impl Fn(&RateController) + Send + Sync + 'static,
) -> (Vec<accumulator_support::Outcome>, Duration) {
    let limit = RateController::builder(1).max_queued(0).build().unwrap();
    let held = hold(&limit).await;
    let probe = Probe::open();
    let acc = under_weight(&probe)
        .weigh_by(|_| 1, 1000, OverMaxPolicy::Reject)
        .max_queued(10)
        .overflow(Overflow::UnboundedWait)
        .controller(limit.clone())
        .build()
        .unwrap();
    let ran = AtomicUsize::new(0);
    acc.subscribe(move |event| {
        let ended = matches!(event, AccumulatorEvent::BatchFinished { .. });
        if ended && ran.fetch_add(1, Ordering::SeqCst) == 0 {
            then(&limit);
        }
    })
    .detach();
    let start = Instant::now();
    let callers: Vec<_> = (0..100).map(|n| tokio::spawn(acc.submit(n))).collect();
    tokio::time::sleep(WINDOW + MS).await;
    held.finish(()).await;
    let ended = within(futures::future::join_all(callers), "every caller").await;
    let outcomes = ended.into_iter().map(Result::unwrap).collect();
    (outcomes, start.elapsed())
}

// LC-1, AA-021: a controller that has served a batch since its last refusal earns the room a fresh window again
#[tokio::test(start_paused = true)]
async fn a_second_busy_moment_does_not_cascade_either() {
    let (outcomes, elapsed) = busy_again(|limit| {
        drop(limit.spawn(async {
            tokio::time::sleep(5 * MS).await;
            Ok::<_, std::convert::Infallible>(())
        }));
    })
    .await;
    let full = || Err(Error::QueueFull);
    assert!(outcomes[..10].iter().all(|each| *each == full()));
    assert_eq!(outcomes[10..20], doubled(10..20));
    assert!(outcomes[20..30].iter().all(|each| *each == full()));
    assert_eq!(outcomes[30..], doubled(30..100));
    assert_eq!(elapsed, 3 * WINDOW);
}

// LC-1: a guard. A controller that refuses for good after it served a batch still ends the waiting room, one window later
#[tokio::test(start_paused = true)]
async fn a_controller_that_closes_after_a_batch_still_ends_the_waiting_room() {
    let (outcomes, elapsed) = busy_again(|limit| limit.close(Shutdown::Drain)).await;
    assert_eq!(outcomes[10..20], doubled(10..20));
    let closed = |each: &accumulator_support::Outcome| *each == Err(Error::Closed);
    assert!(outcomes[20..].iter().all(closed));
    assert_eq!(elapsed, 3 * WINDOW);
}
