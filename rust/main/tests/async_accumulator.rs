//! `AsyncAccumulator`: batching, the window, correlation and flush. The builder,
//! the handle, events and panics are in `async_accumulator_api.rs`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod accumulator_support;

use std::{sync::Arc, time::Duration};

use accumulator_support::{
    Acc, Boom, Bound, Events, Log, MS, Probe, all, doubled, hand_over, record, within,
};
use futures::poll;
use limitful::{
    AccumulatorEvent, AsyncAccumulator, Batch, BatchReason, Correlation, Error, Overflow, Shutdown,
};
use tokio::time::Instant;

const LONG: Duration = Duration::from_secs(60);

// AA-001, AA-002: one call gets every input, and each caller gets the result at its position
#[tokio::test(start_paused = true)]
async fn one_call_serves_the_batch_and_each_caller_gets_its_own_result() {
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(5)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let pending = hand_over(&acc, [5, 1, 4, 2, 3]).await;
    assert_eq!(all(pending).await, doubled([5, 1, 4, 2, 3]));
    assert_eq!(probe.seen.all(), [vec![5, 1, 4, 2, 3]]);
}

// AA-003, AA-017: a full batch goes at once and never holds more than the bound
#[tokio::test(start_paused = true)]
async fn a_batch_closes_when_full_and_never_exceeds_the_bound() {
    accumulator_support::closes_when_full_and_never_exceeds(Bound::Size).await;
}

// AA-004: a partial batch goes when the window ends
#[tokio::test(start_paused = true)]
async fn a_partial_batch_goes_when_the_window_ends() {
    accumulator_support::a_partial_batch_goes_when_the_window_ends(Bound::Size).await;
}

// AA-005: no countdown while idle; the first item starts a full window, and later items do not restart it
#[tokio::test(start_paused = true)]
async fn the_first_item_after_idle_starts_a_full_window() {
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(10)
        .accumulation_interval(20 * MS)
        .build()
        .unwrap();
    tokio::time::sleep(Duration::from_secs(5)).await;
    assert_eq!(probe.seen.all().len(), 0);

    let start = Instant::now();
    let first = hand_over(&acc, [1]).await;
    tokio::time::sleep(15 * MS).await;
    let second = hand_over(&acc, [2]).await;
    assert_eq!(all(first).await, doubled([1]));
    assert_eq!(start.elapsed(), 20 * MS);
    assert_eq!(all(second).await, doubled([2]));
    assert_eq!(probe.seen.all(), [vec![1, 2]]);

    tokio::time::sleep(Duration::from_secs(5)).await;
    let start = Instant::now();
    let third = hand_over(&acc, [3]).await;
    assert_eq!(all(third).await, doubled([3]));
    assert_eq!(start.elapsed(), 20 * MS);
}

// AA-006: with a backlog, batches follow each other at once
#[tokio::test(start_paused = true)]
async fn a_backlog_runs_as_consecutive_batches_without_a_cadence() {
    let probe = Probe::gated();
    let acc = probe
        .builder()
        .max_batch_size(2)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let first = hand_over(&acc, [1, 2]).await;
    probe.entered().await;
    let backlog = hand_over(&acc, [3, 4, 5, 6]).await;
    let start = Instant::now();
    probe.release(3);
    assert_eq!(all(first).await, doubled([1, 2]));
    assert_eq!(all(backlog).await, doubled([3, 4, 5, 6]));
    assert_eq!(probe.seen.all(), [vec![1, 2], vec![3, 4], vec![5, 6]]);
    assert_eq!(start.elapsed(), Duration::ZERO);
    assert_eq!(probe.meter.peak(), 1);
}

// R08-3, AA-006, D-046: a partial batch that is left from a backlog follows the batch before it at once, with its window not over
#[tokio::test(start_paused = true)]
async fn a_partial_backlog_follows_the_batch_before_it_at_once() {
    let probe = Probe::gated();
    let acc = probe
        .builder()
        .max_batch_size(2)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let events = record(&acc);
    let start = Instant::now();
    let pending = hand_over(&acc, [1, 2, 3]).await;
    probe.entered().await;
    probe.release(2);
    assert_eq!(all(pending).await, doubled([1, 2, 3]));
    assert_eq!(start.elapsed(), Duration::ZERO, "the partial batch waited");
    assert_eq!(probe.seen.all(), [vec![1, 2], vec![3]]);
    assert_eq!(events.started().len(), 2);
}

// R08-3, AA-006, D-047: what arrives while every batching slot is busy starts when a slot is free; the first item after that gets a full window again
#[tokio::test(start_paused = true)]
async fn items_that_waited_for_a_slot_start_when_it_is_free() {
    let probe = Probe::gated();
    let acc = probe
        .builder()
        .max_batch_size(10)
        .accumulation_interval(20 * MS)
        .build()
        .unwrap();
    let start = Instant::now();
    let first = hand_over(&acc, [1]).await;
    probe.entered().await;
    assert_eq!(start.elapsed(), 20 * MS, "the first item had its window");
    let waited = hand_over(&acc, [2, 3]).await;
    tokio::time::sleep(5 * MS).await;
    probe.release(1);
    assert_eq!(all(first).await, doubled([1]));
    probe.entered().await;
    assert_eq!(
        start.elapsed(),
        25 * MS,
        "no window for what waited for a slot"
    );
    probe.release(1);
    assert_eq!(all(waited).await, doubled([2, 3]));
    // The queue was empty and a slot is free: a new window starts.
    let again = Instant::now();
    probe.release(1);
    assert_eq!(acc.submit(4).await, Ok(8));
    assert_eq!(again.elapsed(), 20 * MS);
    assert_eq!(probe.seen.all(), [vec![1], vec![2, 3], vec![4]]);
}

// QA-022, D-240: without `max_queued`, 1,024 items wait and the next one is refused
#[tokio::test(start_paused = true)]
async fn the_default_queue_holds_1024_items() {
    let gated = Probe::gated();
    let acc = gated
        .builder()
        .max_batch_size(1)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let _running = hand_over(&acc, [0]).await;
    gated.entered().await;
    let _queued = hand_over(&acc, 1..=1024).await;
    assert_eq!(acc.snapshot().queued, 1024);
    assert_eq!(acc.submit(1025).await, Err(Error::QueueFull));
}

// AA-007: with a free batching slot, a batch starts on its own window while the previous one still runs
#[tokio::test(start_paused = true)]
async fn a_window_does_not_wait_for_the_previous_batch() {
    let probe = Probe::gated();
    let acc = probe
        .builder()
        .max_batch_size(2)
        .accumulation_interval(20 * MS)
        .max_concurrent_batches(2)
        .build()
        .unwrap();
    let start = Instant::now();
    let first = hand_over(&acc, [1, 2]).await;
    probe.entered().await;
    tokio::time::sleep(5 * MS).await;
    let second = hand_over(&acc, [3]).await;
    probe.entered().await;
    assert_eq!(start.elapsed(), 25 * MS);
    assert_eq!(probe.meter.current(), 2);
    probe.release(2);
    assert_eq!(all(first).await, doubled([1, 2]));
    assert_eq!(all(second).await, doubled([3]));
}

// AA-007: with one slot, a batch whose window has ended starts when the previous one returns, with no new wait
#[tokio::test(start_paused = true)]
async fn a_due_batch_starts_when_the_only_slot_is_free() {
    let starts = Log::default();
    let origin = Instant::now();
    let sink = starts.clone();
    let acc: Acc = AsyncAccumulator::builder(move |batch: Batch<u32>| {
        sink.push(origin.elapsed());
        async move {
            tokio::time::sleep(50 * MS).await;
            Ok(batch.iter().map(|n| Ok(n * 2)).collect())
        }
    })
    .max_batch_size(2)
    .accumulation_interval(20 * MS)
    .build()
    .unwrap();
    let first = hand_over(&acc, [1, 2]).await;
    tokio::time::sleep(5 * MS).await;
    let second = hand_over(&acc, [3]).await;
    assert_eq!(all(first).await, doubled([1, 2]));
    assert_eq!(all(second).await, doubled([3]));
    assert_eq!(starts.all(), [Duration::ZERO, 50 * MS]);
}

fn miscounting(extra: bool) -> Acc {
    AsyncAccumulator::builder(move |batch: Batch<u32>| async move {
        let mut results: Vec<_> = batch.iter().map(|n| Ok(n * 2)).collect();
        if extra {
            results.push(Ok(0));
        } else {
            results.pop();
        }
        Ok(results)
    })
    .max_batch_size(3)
    .accumulation_interval(LONG)
    .build()
    .unwrap()
}

// AA-008, AA-009: a wrong number of results fails the whole batch
#[tokio::test(start_paused = true)]
async fn a_wrong_result_count_fails_every_caller() {
    for extra in [false, true] {
        let acc = miscounting(extra);
        let events = record(&acc);
        let outcomes = all(hand_over(&acc, [1, 2, 3]).await).await;
        for outcome in outcomes {
            assert!(
                matches!(&outcome, Err(Error::ContractViolation { reason }) if reason.contains("3 inputs")),
                "{outcome:?}"
            );
        }
        let failed = events
            .all()
            .into_iter()
            .any(|event| matches!(event, AccumulatorEvent::BatchFinished { ok, .. } if !ok));
        assert!(failed, "the batch is reported as failed");
    }
}

// AA-010: a failing batch function fails every caller with the one shared error
#[tokio::test(start_paused = true)]
async fn a_failed_batch_shares_one_error() {
    let acc: Acc = AsyncAccumulator::builder(|_: Batch<u32>| async { Err(Boom("down")) })
        .max_batch_size(2)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let events = record(&acc);
    let mut outcomes = all(hand_over(&acc, [1, 2]).await).await;
    let (Some(Err(second)), Some(Err(first))) = (outcomes.pop(), outcomes.pop()) else {
        panic!("both callers fail");
    };
    let (
        Error::BatchFailed { batch_id, error },
        Error::BatchFailed {
            batch_id: other_id,
            error: other,
        },
    ) = (first, second)
    else {
        panic!("both callers see the batch failure");
    };
    assert!(Arc::ptr_eq(&error, &other));
    assert_eq!(*error, Boom("down"));
    assert_eq!(batch_id, other_id);
    let finished = events.all().into_iter().find_map(|event| match event {
        AccumulatorEvent::BatchFinished { batch_id, ok, .. } => Some((batch_id, ok)),
        _ => None,
    });
    assert_eq!(finished, Some((batch_id, false)));
}

// AA-002: an item's own failure reaches only its caller, as `Task`
#[tokio::test(start_paused = true)]
async fn an_item_failure_is_a_task_error_for_that_caller_only() {
    let acc: Acc = AsyncAccumulator::builder(|batch: Batch<u32>| async move {
        let one = |n: &u32| if n % 2 == 0 { Ok(*n) } else { Err(Boom("odd")) };
        Ok(batch.iter().map(one).collect())
    })
    .max_batch_size(3)
    .accumulation_interval(LONG)
    .build()
    .unwrap();
    let outcomes = all(hand_over(&acc, [2, 3, 4]).await).await;
    assert_eq!(outcomes, [Ok(2), Err(Error::Task(Boom("odd"))), Ok(4)]);
}

fn keyed(returned: impl Fn(Vec<u32>) -> Vec<u32> + Send + Sync + 'static) -> Acc {
    let returned = Arc::new(returned);
    AsyncAccumulator::builder(move |batch: Batch<u32>| {
        let returned = Arc::clone(&returned);
        async move { Ok(returned(batch.into_vec()).into_iter().map(Ok).collect()) }
    })
    .max_batch_size(3)
    .accumulation_interval(LONG)
    .correlation(Correlation::keyed(
        |input: &u32| input.to_string(),
        |result: &Result<u32, Boom>| {
            result
                .as_ref()
                .map_or_else(|_| String::new(), u32::to_string)
        },
    ))
    .build()
    .unwrap()
}

// AA-011: keyed correlation finds each caller's result in any order
#[tokio::test(start_paused = true)]
async fn keyed_results_reach_their_callers_in_any_order() {
    let acc = keyed(|mut inputs| {
        inputs.reverse();
        inputs
    });
    let outcomes = all(hand_over(&acc, [7, 8, 9]).await).await;
    assert_eq!(outcomes, [Ok(7), Ok(8), Ok(9)]);
}

// AA-011: two callers with the same key each take one of the results with that key
#[tokio::test(start_paused = true)]
async fn equal_keys_are_matched_one_to_one() {
    let acc = keyed(|inputs| inputs);
    let outcomes = all(hand_over(&acc, [7, 7, 9]).await).await;
    assert_eq!(outcomes, [Ok(7), Ok(7), Ok(9)]);
}

// AA-022: a missing keyed result fails the whole batch
#[tokio::test(start_paused = true)]
async fn a_missing_key_fails_the_whole_batch() {
    let acc = keyed(|mut inputs| {
        inputs.pop();
        inputs
    });
    for outcome in all(hand_over(&acc, [7, 8, 9]).await).await {
        assert!(
            matches!(&outcome, Err(Error::ContractViolation { reason }) if reason.contains("\"9\"")),
            "{outcome:?}"
        );
    }
}

// AA-022: a result that no caller asked for fails the whole batch too
#[tokio::test(start_paused = true)]
async fn an_unmatched_keyed_result_fails_the_whole_batch() {
    let acc = keyed(|mut inputs| {
        inputs.push(1);
        inputs
    });
    for outcome in all(hand_over(&acc, [7, 8, 9]).await).await {
        assert!(matches!(outcome, Err(Error::ContractViolation { .. })));
    }
}

fn lenient(keep: usize) -> Acc {
    AsyncAccumulator::builder(move |batch: Batch<u32>| async move {
        let doubled = batch.iter().map(|n| Ok(n * 2));
        Ok(doubled.chain([Ok(0), Ok(0)]).take(keep).collect())
    })
    .max_batch_size(4)
    .accumulation_interval(LONG)
    .correlation(Correlation::positional_lenient())
    .build()
    .unwrap()
}

// AA-023: lenient positional mode delivers the returned prefix and fails the rest
#[tokio::test(start_paused = true)]
async fn lenient_mode_delivers_the_prefix_and_fails_the_rest() {
    let outcomes = all(hand_over(&lenient(2), [1, 2, 3, 4]).await).await;
    assert_eq!(outcomes[..2], [Ok(2), Ok(4)]);
    for outcome in &outcomes[2..] {
        assert!(matches!(outcome, Err(Error::ContractViolation { .. })));
    }
}

// AA-009, AA-023: lenient mode forgives only a short result; a surplus still fails the batch
#[tokio::test(start_paused = true)]
async fn lenient_mode_still_refuses_a_surplus() {
    for outcome in all(hand_over(&lenient(5), [1, 2, 3, 4]).await).await {
        assert!(matches!(outcome, Err(Error::ContractViolation { .. })));
    }
}

// AA-027: a flush closes the current batch now
#[tokio::test(start_paused = true)]
async fn flush_closes_the_batch_without_waiting_for_the_window() {
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(10)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let events = record(&acc);
    let start = Instant::now();
    let pending = hand_over(&acc, [1, 2, 3]).await;
    acc.flush().await;
    assert_eq!(all(pending).await, doubled([1, 2, 3]));
    assert_eq!(start.elapsed(), Duration::ZERO);
    assert_eq!(events.started(), [(3, BatchReason::Flush)]);
}

// AA-028: a flush resolves only once its batch has finished, so it is a barrier
#[tokio::test(start_paused = true)]
async fn flush_waits_for_the_batch_outcomes() {
    let probe = Probe::gated();
    let acc = probe
        .builder()
        .max_batch_size(10)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let mut pending = hand_over(&acc, [1, 2]).await;
    let mut flushed = Box::pin(acc.flush());
    assert!(poll!(flushed.as_mut()).is_pending());
    probe.entered().await;
    assert!(poll!(flushed.as_mut()).is_pending());
    // A flush that finds the flushed batch still running waits for it too.
    let mut late = Box::pin(acc.flush());
    assert!(poll!(late.as_mut()).is_pending());
    probe.release(1);
    flushed.await;
    late.await;
    for submit in &mut pending {
        assert!(
            poll!(submit).is_ready(),
            "settled before the flush returned"
        );
    }
    assert_eq!(probe.seen.all(), [vec![1, 2]]);
}

// AA-029: a flush over a backlog makes full batches and one partial batch
#[tokio::test(start_paused = true)]
async fn flush_splits_a_backlog_on_the_bound() {
    accumulator_support::flush_splits_a_backlog_on_the_bound(Bound::Size).await;
}

// AA-030: flushing an empty or a closed accumulator returns at once and calls nothing
#[tokio::test(start_paused = true)]
async fn flushing_nothing_does_nothing() {
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(10)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let start = Instant::now();
    acc.flush().await;
    acc.close(Shutdown::Drain);
    acc.flush().await;
    assert_eq!(probe.seen.all().len(), 0);
    assert_eq!(start.elapsed(), Duration::ZERO);
}

// AA-031: two overlapping flushes share one batch boundary
#[tokio::test(start_paused = true)]
async fn concurrent_flushes_make_one_batch() {
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(10)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let pending = hand_over(&acc, [1, 2, 3]).await;
    tokio::join!(acc.flush(), acc.flush());
    assert_eq!(all(pending).await, doubled([1, 2, 3]));
    assert_eq!(probe.seen.all(), [vec![1, 2, 3]]);
}

// AA-033: after a flush nothing counts down until the next item arrives
#[tokio::test(start_paused = true)]
async fn after_a_flush_the_next_item_starts_a_new_window() {
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(10)
        .accumulation_interval(20 * MS)
        .build()
        .unwrap();
    let events = record(&acc);
    let first = hand_over(&acc, [1]).await;
    acc.flush().await;
    assert_eq!(all(first).await, doubled([1]));
    tokio::time::sleep(Duration::from_secs(3600)).await;
    assert_eq!(probe.seen.all().len(), 1);
    let start = Instant::now();
    let second = hand_over(&acc, [2]).await;
    assert_eq!(all(second).await, doubled([2]));
    assert_eq!(start.elapsed(), 20 * MS);
    assert_eq!(
        events.started(),
        [(1, BatchReason::Flush), (1, BatchReason::Interval)]
    );
}

// R11-3, AA-028, AA-029: a flush covers the callers that wait for room, and fills batches with them as with queued items
#[tokio::test(start_paused = true)]
async fn flush_covers_the_callers_that_wait_for_room() {
    let seen = Log::<Vec<u32>>::default();
    let sink = seen.clone();
    let acc: Acc = AsyncAccumulator::builder(move |batch: Batch<u32>| {
        sink.push(batch.to_vec());
        async move {
            tokio::time::sleep(Duration::from_secs(1)).await;
            Ok(batch.iter().map(|n| Ok(n * 2)).collect())
        }
    })
    .max_batch_size(3)
    .max_queued(4)
    .overflow(Overflow::UnboundedWait)
    .accumulation_interval(Duration::from_secs(3600))
    .build()
    .unwrap();
    let pending = hand_over(&acc, 1..=8).await;
    assert_eq!(acc.snapshot().waiting, 1, "item 8 waits for room");
    let origin = Instant::now();
    within(acc.flush(), "the flush").await;
    assert_eq!(origin.elapsed(), Duration::from_secs(3), "it waits for all");
    assert_eq!(seen.all(), [vec![1, 2, 3], vec![4, 5, 6], vec![7, 8]]);
    assert_eq!(all(pending).await, doubled(1..=8));
}
