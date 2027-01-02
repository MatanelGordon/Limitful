//! `AsyncAccumulator::weigh_by`: batches bounded by a weight budget.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod accumulator_support;

use std::{
    collections::HashSet,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use accumulator_support::{
    Acc, Boom, Bound, Builder, Events, Log, MS, Meter, Probe, all, doubled, hand_over, limited,
    record, signals,
};
use futures::poll;
use limitful::{
    AccumulatorEvent, AsyncAccumulator, Batch, BatchReason, CancelStage, CancellationToken, Error,
    JobOptions, OverMaxPolicy, RejectReason, Set, Shutdown, TimeoutStage,
};
use tokio::time::Instant;

const LONG: Duration = Duration::from_secs(60);

/// Each item weighs its own value.
fn by_value(probe: &Probe, max: u32, over_max: OverMaxPolicy) -> Builder<Set> {
    probe.builder().weigh_by(|n: &u32| *n, max, over_max)
}

/// The inputs of each batch, next to the total weight it reported.
type Weighed = Log<(Vec<u32>, Option<u32>)>;

/// A batch function that records what each batch held and weighed.
fn weighing_batches() -> (Builder, Weighed) {
    let batches = Log::default();
    let sink = batches.clone();
    let builder = AsyncAccumulator::builder(move |batch: Batch<u32>| {
        sink.push((batch.to_vec(), batch.total_weight()));
        async move { Ok(batch.iter().map(|n| Ok(n * 2)).collect()) }
    });
    (builder, batches)
}

// WAA-001, WAA-002: the weight function runs once per item, at its submission, and never while batches form
#[tokio::test(start_paused = true)]
async fn each_item_is_weighed_once_at_submission() {
    let probe = Probe::gated();
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&calls);
    let weight = move |n: &u32| {
        counter.fetch_add(1, Ordering::SeqCst);
        *n
    };
    let acc = probe
        .builder()
        .weigh_by(weight, 10, OverMaxPolicy::Reject)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let mut first = acc.submit(4);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "not before it is handed over"
    );
    assert!(poll!(&mut first).is_pending());
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let rest = hand_over(&acc, [4, 4, 6, 2]).await;
    assert_eq!(calls.load(Ordering::SeqCst), 5);

    probe.release(3);
    acc.flush().await;
    assert_eq!(first.await, Ok(8));
    assert_eq!(all(rest).await, doubled([4, 4, 6, 2]));
    assert_eq!(probe.seen.all(), [vec![4, 4], vec![4, 6], vec![2]]);
    assert_eq!(
        calls.load(Ordering::SeqCst),
        5,
        "carried-over items are not weighed again"
    );
}

// WAA-003, WAA-004: a batch stays within the budget, and an item that does not fit leads the next batch whole
#[tokio::test(start_paused = true)]
async fn a_batch_fills_up_to_the_budget_and_carries_the_rest_over() {
    let (builder, batches) = weighing_batches();
    let acc: Acc = builder
        .weigh_by(|n: &u32| *n, 10, OverMaxPolicy::Reject)
        .accumulation_interval(5 * MS)
        .build()
        .unwrap();
    let events = record(&acc);
    let start = Instant::now();
    let mut pending = Vec::new();
    for (input, id) in [(4, "a"), (4, "b"), (4, "c"), (6, "d"), (2, "e")] {
        let mut submit = acc.submit_with(input, JobOptions::new().id(id));
        assert!(poll!(&mut submit).is_pending());
        pending.push(submit);
    }
    assert_eq!(all(pending).await, doubled([4, 4, 4, 6, 2]));
    assert_eq!(
        start.elapsed(),
        Duration::ZERO,
        "D-046: what is left of a backlog does not wait for a window"
    );
    assert_eq!(
        batches.all(),
        [
            (vec![4, 4], Some(8)),
            (vec![4, 6], Some(10)),
            (vec![2], Some(2))
        ]
    );
    let started: Vec<_> = events
        .started()
        .into_iter()
        .map(|each| format!("{each:?}"))
        .collect();
    assert_eq!(started, ["(2, Weight)", "(2, Weight)", "(1, Backlog)"]);
    let bounds: Vec<String> = events
        .all()
        .into_iter()
        .filter_map(|event| match event {
            AccumulatorEvent::MaxBatch { weight, size } => Some(format!("max {weight:?} {size}")),
            AccumulatorEvent::BatchExceeded {
                weight,
                carried_over,
            } => Some(format!("exceeded {weight:?} {carried_over}")),
            _ => None,
        })
        .collect();
    assert_eq!(
        bounds,
        [
            "max Some(8) 2",
            "exceeded Some(8) c",
            "max Some(10) 2",
            "exceeded Some(10) e"
        ]
    );
}

// WAA-005: with `Reject`, an item heavier than the budget is refused at submission
#[tokio::test(start_paused = true)]
async fn reject_refuses_an_over_max_item_at_submission() {
    let probe = Probe::open();
    let acc = by_value(&probe, 10, OverMaxPolicy::Reject)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let events = record(&acc);
    let outcome = acc.submit(11).await;
    assert!(matches!(&outcome, Err(Error::InvalidJobOptions { reason }) if reason.contains("11")));
    assert!(outcome.unwrap_err().is_rejection());
    assert_eq!(acc.snapshot().queued, 0);
    let refused = events.all().into_iter().any(|event| {
        matches!(
            event,
            AccumulatorEvent::ItemRejected {
                reason: RejectReason::InvalidJobOptions,
                ..
            }
        )
    });
    assert!(refused);
    // An item that weighs exactly the budget fits.
    assert_eq!(acc.submit(10).await, Ok(20));
}

// WAA-006, WAA-007: with `RunAlone`, an over-max item is a batch of its own, never mixed with others
#[tokio::test(start_paused = true)]
async fn run_alone_gives_an_over_max_item_its_own_batch() {
    let (builder, batches) = weighing_batches();
    let acc: Acc = builder
        .weigh_by(|n: &u32| *n, 10, OverMaxPolicy::RunAlone)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let events = record(&acc);
    let pending = hand_over(&acc, [3, 12, 3, u32::MAX / 2, 4]).await;
    acc.flush().await;
    assert!(all(pending).await.iter().all(Result::is_ok));
    assert_eq!(
        batches.all(),
        [
            (vec![3], Some(3)),
            (vec![12], Some(12)),
            (vec![3], Some(3)),
            (vec![u32::MAX / 2], Some(u32::MAX / 2)),
            (vec![4], Some(4))
        ]
    );
    let reasons: Vec<_> = events.started().into_iter().map(|each| each.1).collect();
    assert_eq!(
        reasons,
        [
            BatchReason::Weight,
            BatchReason::Weight,
            BatchReason::Weight,
            BatchReason::Weight,
            BatchReason::Flush
        ]
    );
}

// WAA-008: a constant weight of 1 with the size as the budget closes a full batch at once and never exceeds it
#[tokio::test(start_paused = true)]
async fn unit_weights_close_a_full_batch() {
    accumulator_support::closes_when_full_and_never_exceeds(Bound::UnitWeight).await;
}

// WAA-008: ... flushes a partial batch when the window ends
#[tokio::test(start_paused = true)]
async fn unit_weights_flush_a_partial_batch_on_the_window() {
    accumulator_support::a_partial_batch_goes_when_the_window_ends(Bound::UnitWeight).await;
}

// WAA-008: ... splits a flushed backlog into full batches and one partial batch
#[tokio::test(start_paused = true)]
async fn unit_weights_split_a_flushed_backlog() {
    accumulator_support::flush_splits_a_backlog_on_the_bound(Bound::UnitWeight).await;
}

// WAA-008: ... and drains a partial batch
#[tokio::test(start_paused = true)]
async fn unit_weights_drain_a_partial_batch() {
    accumulator_support::drain_flushes_the_partial_batch(Bound::UnitWeight).await;
}

// WAA-009: on four threads, batches formed at the same time never share an item, each one's weight is the weight of what it holds, and no more than four run at once
#[test]
fn contending_batches_never_share_an_item() {
    const PRODUCERS: u32 = 8;
    const EACH: u32 = 250;
    let weight = |n: &u32| n % 7 + 1;
    let contend = async move {
        let batches: Log<(Vec<u32>, Option<u32>)> = Log::default();
        let meter = Meter::default();
        let (sink, inside) = (batches.clone(), meter.clone());
        let acc: AsyncAccumulator<u32, u32, Boom> =
            AsyncAccumulator::builder(move |batch: Batch<u32>| {
                sink.push((batch.to_vec(), batch.total_weight()));
                let inside = inside.clone();
                async move {
                    inside.measure(tokio::task::yield_now()).await;
                    Ok(batch.iter().map(|n| Ok(*n)).collect())
                }
            })
            .weigh_by(weight, 20, OverMaxPolicy::Reject)
            .accumulation_interval(Duration::from_secs(3600))
            .max_queued(4096)
            .max_concurrent_batches(4)
            .build()
            .unwrap();

        let producers: Vec<_> = (0..PRODUCERS)
            .map(|producer| {
                let acc = acc.clone();
                tokio::spawn(async move {
                    let items = (0..EACH).map(|item| producer * 1000 + item);
                    let submitted = futures::future::join_all(items.clone().map(|n| acc.submit(n)));
                    // `join` polls `submitted` first, so this producer's items are in before its flush.
                    let (results, ()) = futures::future::join(submitted, acc.flush()).await;
                    assert!(
                        results.into_iter().eq(items.map(Ok)),
                        "each caller gets its own item"
                    );
                })
            })
            .collect();
        for producer in producers {
            producer.await.unwrap();
        }

        let mut seen = HashSet::new();
        for (items, total) in batches.all() {
            let held: u32 = items.iter().map(weight).sum();
            assert_eq!(
                total,
                Some(held),
                "the committed weight is what was removed"
            );
            assert!(held <= 20, "no batch is over the budget");
            for item in items {
                assert!(seen.insert(item), "item {item} was claimed twice");
            }
        }
        assert_eq!(seen.len(), (PRODUCERS * EACH) as usize);
        assert_eq!(acc.snapshot().queued, 0);
        assert!(meter.peak() <= 4, "{} batches ran at once", meter.peak());
    };
    limited(60, move || {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(4)
            .enable_time()
            .build()
            .unwrap()
            .block_on(contend);
    });
}

// WAA-010: a carried-over item is still queued: its queue-wait timeout and its cancellation still remove it
#[tokio::test(start_paused = true)]
async fn a_carried_over_item_keeps_its_timeout_and_cancellation() {
    let probe = Probe::gated();
    let acc = by_value(&probe, 10, OverMaxPolicy::Reject)
        .accumulation_interval(LONG)
        .queue_wait_timeout(50 * MS)
        .build()
        .unwrap();
    let start = Instant::now();
    let first = hand_over(&acc, [6]).await;
    tokio::time::sleep(10 * MS).await;
    let mut carried = hand_over(&acc, [7]).await;
    probe.entered().await;
    let token = CancellationToken::new();
    let mut stopped = acc.submit_with(8, JobOptions::new().cancellation(token.clone()));
    assert!(poll!(&mut stopped).is_pending());
    assert_eq!(acc.snapshot().queued, 2);

    token.cancel();
    let cancelled = Error::Cancelled {
        stage: CancelStage::Queued,
    };
    assert_eq!(stopped.await, Err(cancelled));
    let timed_out = Error::TimedOut {
        stage: TimeoutStage::QueueWait,
    };
    assert_eq!(carried.remove(0).await, Err(timed_out));
    assert_eq!(start.elapsed(), 60 * MS, "counted from its own arrival");
    probe.release(3);
    assert_eq!(all(first).await, doubled([6]));
    acc.close(Shutdown::Drain);
    acc.closed().await;
    assert_eq!(probe.seen.all(), [vec![6]]);
}

// WAA-011: a snapshot reports the queued weight next to the queued count
#[tokio::test(start_paused = true)]
async fn a_snapshot_reports_queued_weight() {
    let probe = Probe::gated();
    let acc = by_value(&probe, 10, OverMaxPolicy::Reject)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let empty = acc.snapshot();
    assert_eq!((empty.queued, empty.queued_weight), (0, Some(0)));
    assert_eq!(
        (empty.current_batch_size, empty.current_batch_weight),
        (0, Some(0))
    );

    let running = hand_over(&acc, [6, 6]).await;
    probe.entered().await;
    let queued = hand_over(&acc, [3, 4]).await;
    let now = acc.snapshot();
    assert_eq!((now.queued, now.queued_weight), (3, Some(13)));
    assert_eq!(
        (now.current_batch_size, now.current_batch_weight),
        (2, Some(9))
    );
    assert_eq!(now.in_flight_batches, 1);
    probe.release(3);
    acc.flush().await;
    assert_eq!(all(running).await, doubled([6, 6]));
    assert_eq!(all(queued).await, doubled([3, 4]));

    let unweighted = Probe::open()
        .builder()
        .max_batch_size(2)
        .accumulation_interval(LONG)
        .build()
        .unwrap()
        .snapshot();
    assert_eq!(unweighted.queued_weight, None);
}

// WAA-012: a drain runs carried-over items as further batches
#[tokio::test(start_paused = true)]
async fn drain_runs_carried_over_items_as_further_batches() {
    let probe = Probe::open();
    let acc = by_value(&probe, 10, OverMaxPolicy::Reject)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let events = record(&acc);
    let pending = hand_over(&acc, [6, 6, 6]).await;
    acc.close(Shutdown::Drain);
    acc.closed().await;
    assert_eq!(all(pending).await, doubled([6, 6, 6]));
    assert_eq!(probe.seen.all(), [vec![6], vec![6], vec![6]]);
    let reasons: Vec<_> = events.started().into_iter().map(|each| each.1).collect();
    assert_eq!(
        reasons,
        [
            BatchReason::Weight,
            BatchReason::Weight,
            BatchReason::Shutdown
        ]
    );
}

// WAA-014 is Blocked in the matrix. This is the Rust page's proposal: with both bounds, whichever is reached first closes the batch
#[tokio::test(start_paused = true)]
async fn size_and_weight_bounds_both_hold() {
    let probe = Probe::open();
    let acc = by_value(&probe, 10, OverMaxPolicy::Reject)
        .max_batch_size(2)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let events = record(&acc);
    let pending = hand_over(&acc, [1, 1, 1, 9, 9]).await;
    acc.flush().await;
    assert_eq!(all(pending).await, doubled([1, 1, 1, 9, 9]));
    assert_eq!(probe.seen.all(), [vec![1, 1], vec![1, 9], vec![9]]);
    let reasons: Vec<_> = events.started().into_iter().map(|each| each.1).collect();
    assert_eq!(
        reasons,
        [BatchReason::Size, BatchReason::Size, BatchReason::Flush]
    );
}

// WAA-015 is Blocked in the matrix. This is the Rust page's proposal: a weight of zero is refused at submission
#[tokio::test(start_paused = true)]
async fn a_zero_weight_is_refused() {
    let probe = Probe::open();
    let acc = by_value(&probe, 10, OverMaxPolicy::RunAlone)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let outcome = acc.submit(0).await;
    assert!(matches!(outcome, Err(Error::InvalidJobOptions { reason }) if reason.contains("zero")));
    assert_eq!(acc.snapshot().queued, 0);
}

// WAA-015: a weight function that panics does so in the submitter's own task, and nothing is queued
#[tokio::test(start_paused = true)]
async fn a_panicking_weight_function_stays_with_its_submitter() {
    let probe = Probe::open();
    let acc = probe
        .builder()
        .weigh_by(
            |n: &u32| {
                assert!(*n != 13, "cannot weigh 13");
                *n
            },
            20,
            OverMaxPolicy::Reject,
        )
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let unlucky = tokio::spawn(acc.submit(13));
    assert!(unlucky.await.unwrap_err().is_panic());
    assert_eq!(acc.snapshot().queued, 0);
    assert_eq!(acc.submit(20).await, Ok(40));
}

// `Batch::total_weight` is `None` without `weigh_by`
#[tokio::test(start_paused = true)]
async fn an_unweighted_batch_has_no_total_weight() {
    let (builder, batches) = weighing_batches();
    let acc: Acc = builder
        .max_batch_size(2)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    assert_eq!(all(hand_over(&acc, [1, 2]).await).await, doubled([1, 2]));
    assert_eq!(batches.all(), [(vec![1, 2], None)]);
}

// WAA-016: a caller that leaves after the start does not stop a weighted batch
#[tokio::test(start_paused = true)]
async fn weighted_a_caller_that_leaves_does_not_stop_the_batch() {
    signals::a_caller_that_leaves_does_not_stop_the_batch(Bound::UnitWeight).await;
}

// WAA-016: the batch timeout of a weighted batch
#[tokio::test(start_paused = true)]
async fn weighted_a_batch_timeout_answers_callers_and_keeps_the_slot() {
    signals::a_batch_timeout_answers_callers_and_keeps_the_slot(Bound::UnitWeight).await;
}

// WAA-016: instance cancellation of a weighted accumulator
#[tokio::test(start_paused = true)]
async fn weighted_cancel_pending_signals_the_batch() {
    signals::cancel_pending_signals_the_batch_and_answers_everyone(Bound::UnitWeight).await;
}

// WAA-016: an injected controller gates weighted batches
#[tokio::test(start_paused = true)]
async fn weighted_a_controller_gates_each_batch() {
    signals::a_controller_gates_each_batch(Bound::UnitWeight).await;
}

// WAA-016: compensation for a weighted batch
#[tokio::test(start_paused = true)]
async fn weighted_compensation_gets_the_result_of_a_caller_that_left() {
    signals::compensation_gets_the_result_of_a_caller_that_left(Bound::UnitWeight).await;
}
