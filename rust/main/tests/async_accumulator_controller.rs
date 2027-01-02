//! `AsyncAccumulator` with other utilities: an injected controller that gates
//! each batch, and `Retry` around `submit`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod accumulator_support;

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
    time::Duration,
};

use accumulator_support::{
    Acc, Boom, Bound, Events, Log, MS, Probe, all, doubled, hand_over, hold, record,
    signals::{self, Comps, compensating},
    within,
};
use futures::poll;
use limitful::{
    AccumulatorEvent, AsyncAccumulator, Batch, BatchReason, BoxFuture, CancelStage, Clock,
    ControllerEvent, DynamicGroupController, Error, GroupPolicy, JobOutcome, OverMaxPolicy,
    Overflow, RateController, RejectReason, Retry, Shutdown, ThroughputController,
    ThroughputStrategy, TimeoutStage, TokioClock, accumulator::CompensationReason,
};
use tokio::time::Instant;

const LONG: Duration = Duration::from_secs(60);
/// A window shorter than the time limit of `within`.
const WINDOW: Duration = Duration::from_secs(10);

fn timed_out(stage: TimeoutStage) -> Result<u32, Error<Boom>> {
    Err(Error::TimedOut { stage })
}

fn cancelled(stage: CancelStage) -> Result<u32, Error<Boom>> {
    Err(Error::Cancelled { stage })
}

// AA-021: an injected rate controller gates each batch
#[tokio::test(start_paused = true)]
async fn a_rate_controller_gates_each_batch() {
    signals::a_controller_gates_each_batch(Bound::Size).await;
}

// AA-021: an injected throughput controller spaces the batches, one credit each
#[tokio::test(start_paused = true)]
async fn a_throughput_controller_spaces_the_batches() {
    let pace =
        ThroughputController::builder(1, Duration::from_secs(1), ThroughputStrategy::FixedWindow)
            .build()
            .unwrap();
    let starts = Log::default();
    let origin = Instant::now();
    let sink = starts.clone();
    let acc: Acc = AsyncAccumulator::builder(move |batch: Batch<u32>| {
        sink.push(origin.elapsed());
        async move { Ok(batch.iter().map(|n| Ok(n * 2)).collect()) }
    })
    .max_batch_size(1)
    .accumulation_interval(LONG)
    .max_concurrent_batches(2)
    .controller(pace)
    .build()
    .unwrap();
    assert_eq!(all(hand_over(&acc, [1, 2]).await).await, doubled([1, 2]));
    assert_eq!(starts.all(), [Duration::ZERO, Duration::from_secs(1)]);
}

// AA-032: a flush closes the batch, and the controller still decides when it runs
#[tokio::test(start_paused = true)]
async fn flush_does_not_bypass_the_controller() {
    let limit = RateController::builder(1).build().unwrap();
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(10)
        .accumulation_interval(LONG)
        .controller(limit.clone())
        .build()
        .unwrap();
    let events = record(&acc);
    let held = hold(&limit).await;
    let pending = hand_over(&acc, [1, 2]).await;
    let mut flushed = Box::pin(acc.flush());
    assert!(poll!(flushed.as_mut()).is_pending());
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(poll!(flushed.as_mut()).is_pending());
    assert_eq!(probe.seen.all().len(), 0);
    held.finish(()).await;
    flushed.await;
    assert_eq!(all(pending).await, doubled([1, 2]));
    assert_eq!(events.started(), [(2, BatchReason::Flush)]);
}

// AA-019, D-180: cancel-pending does not wait for a controller that still holds a batch back
#[tokio::test(start_paused = true)]
async fn cancel_pending_does_not_wait_for_the_controller() {
    let limit = RateController::builder(1).build().unwrap();
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(2)
        .accumulation_interval(LONG)
        .controller(limit.clone())
        .build()
        .unwrap();
    let held = hold(&limit).await;
    let pending = hand_over(&acc, [1, 2, 3]).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(
        limit.snapshot().queued,
        1,
        "the batch waits for the controller"
    );

    acc.close(Shutdown::CancelPending);
    let outcomes = all(pending).await;
    assert!(
        outcomes
            .iter()
            .all(|each| *each == cancelled(CancelStage::Queued))
    );
    acc.closed().await;
    assert_eq!(
        limit.snapshot().queued,
        0,
        "the accumulator took its job back"
    );
    assert_eq!(probe.seen.all().len(), 0);
    held.finish(()).await;
}

// R08-10, D-180: a controller that refuses the batch fails that batch's items with its refusal, also when it is only busy (`QueueFull`); the page says so, and the owner has to confirm it
#[tokio::test(start_paused = true)]
async fn a_refusing_controller_fails_the_batch_items() {
    let closed = RateController::builder(1).build().unwrap();
    closed.close(Shutdown::Drain);
    let full = RateController::builder(1).max_queued(0).build().unwrap();
    let held = hold(&full).await;
    for (limit, refusal, reason) in [
        (closed, Error::Closed, RejectReason::Closed),
        (full, Error::QueueFull, RejectReason::QueueFull),
    ] {
        let probe = Probe::open();
        let acc = probe
            .builder()
            .max_batch_size(2)
            .accumulation_interval(LONG)
            .controller(limit)
            .build()
            .unwrap();
        let events = record(&acc);
        let outcomes = all(hand_over(&acc, [1, 2]).await).await;
        assert_eq!(outcomes.len(), 2);
        assert!(outcomes.iter().all(|each| each.as_ref() == Err(&refusal)));
        assert!(probe.seen.all().is_empty(), "the batch function never ran");
        let rejected = |event: &AccumulatorEvent| matches!(event, AccumulatorEvent::ItemRejected { reason: why, .. } if *why == reason);
        assert_eq!(events.all().iter().filter(|each| rejected(each)).count(), 2);
        assert_eq!(acc.snapshot().in_flight_batches, 0);
        acc.close(Shutdown::Drain);
        acc.closed().await;
    }
    held.finish(()).await;
}

// R08-10, AA-021: one batch asks the controller at a time, so the batches of one accumulator that are due together do not fill the controller's queue and refuse each other
#[tokio::test(start_paused = true)]
async fn batches_that_are_due_together_do_not_refuse_each_other() {
    let limit = RateController::builder(1).max_queued(1).build().unwrap();
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(1)
        .accumulation_interval(LONG)
        .max_concurrent_batches(3)
        .controller(limit.clone())
        .build()
        .unwrap();
    let held = hold(&limit).await;
    let pending = hand_over(&acc, [1, 2, 3]).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let waiting = limit.snapshot();
    assert_eq!((waiting.in_flight, waiting.queued), (1, 1));
    assert_eq!(acc.snapshot().queued, 3, "no item has left the queue");
    held.finish(()).await;
    assert_eq!(all(pending).await, doubled([1, 2, 3]));
    assert_eq!(probe.seen.all(), [vec![1], vec![2], vec![3]]);
}

// D-187, D-248: a controller that stops a running batch answers every caller of that batch
#[tokio::test(start_paused = true)]
async fn a_controller_that_stops_a_running_batch_answers_every_caller() {
    let stopped = |limit: RateController, stop: fn(&RateController)| async move {
        let probe = Probe::gated();
        let comps = Comps::default();
        let acc = compensating(probe.builder().max_batch_size(2), &comps)
            .accumulation_interval(LONG)
            .controller(limit.clone())
            .build()
            .unwrap();
        let events = record(&acc);
        let pending = hand_over(&acc, [1, 2]).await;
        probe.entered().await;
        stop(&limit);
        let outcomes = all(pending).await;
        assert!(
            probe.returned.all().is_empty(),
            "the function did not return"
        );
        assert_eq!(probe.meter.current(), 0, "its future is gone");
        let failed = events
            .all()
            .into_iter()
            .any(|event| matches!(event, AccumulatorEvent::BatchFinished { ok, .. } if !ok));
        assert!(failed);
        assert_eq!(events.terminal(), 2);
        acc.close(Shutdown::Drain);
        acc.closed().await;
        assert_eq!(acc.snapshot().in_flight_batches, 0);
        (outcomes, comps.all())
    };
    let limit = RateController::builder(1).build().unwrap();
    let (outcomes, comps) = stopped(limit, |limit| limit.close(Shutdown::CancelPending)).await;
    assert_eq!(
        outcomes,
        [
            cancelled(CancelStage::Executing),
            cancelled(CancelStage::Executing)
        ]
    );
    assert_eq!(comps.len(), 1);
    assert_eq!(comps[0].0, CompensationReason::InstanceCancelled);
    let inputs: Vec<_> = comps[0]
        .1
        .iter()
        .map(|each| (each.1, each.2.as_str()))
        .collect();
    assert_eq!(inputs, [(1, "no result"), (2, "no result")]);

    let limit = RateController::builder(1)
        .execution_timeout(50 * MS)
        .build()
        .unwrap();
    let (outcomes, comps) = stopped(limit, |_| {}).await;
    assert_eq!(
        outcomes,
        [
            timed_out(TimeoutStage::Execution),
            timed_out(TimeoutStage::Execution)
        ]
    );
    assert_eq!(comps[0].0, CompensationReason::BatchTimedOut);
}

// D-250: retrying `submit` hands the item over again, so each attempt joins a new batch
#[tokio::test(start_paused = true)]
async fn a_retried_submit_joins_a_new_batch() {
    let calls = Log::default();
    let sink = calls.clone();
    let acc: Acc = AsyncAccumulator::builder(move |batch: Batch<u32>| {
        sink.push(batch.to_vec());
        let flaky = sink.all().len() == 1;
        let answer = move |n: &u32| if flaky { Err(Boom("flaky")) } else { Ok(n * 2) };
        async move { Ok(batch.iter().map(answer).collect()) }
    })
    .max_batch_size(1)
    .accumulation_interval(MS)
    .build()
    .unwrap();
    let retry = Retry::with_delay(10 * MS);
    assert_eq!(retry.run(|| acc.submit(5)).await, Ok(10));
    assert_eq!(calls.all(), [vec![5], vec![5]]);
}

// R11-1, INV-14: a panic while the controller admits a batch ends that batch's callers with a panic; the batch task is not started again, and the next batch asks once
#[tokio::test(start_paused = true)]
async fn a_panic_during_an_admission_ends_that_batch_once() {
    let asked = Arc::new(AtomicU32::new(0));
    let count = Arc::clone(&asked);
    let groups = DynamicGroupController::builder(move |_: &u32| -> GroupPolicy {
        // The limit only keeps a failing test from looping for ever.
        assert!(count.fetch_add(1, Ordering::SeqCst) >= 1000, "no policy");
        GroupPolicy::rate(1).max_queued(1).into()
    })
    .idle_time_to_live(LONG)
    .max_active_groups(4)
    .build()
    .unwrap();
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(2)
        .accumulation_interval(MS)
        .controller(groups.group(7))
        .build()
        .unwrap();
    let events = record(&acc);
    let callers: Vec<_> = (1..=4).map(|n| tokio::spawn(acc.submit(n))).collect();
    for caller in callers {
        let ended = within(caller, "a caller of a batch that was never admitted").await;
        assert!(ended.unwrap_err().is_panic());
    }
    assert_eq!(asked.load(Ordering::SeqCst), 2, "once for each batch");
    assert!(probe.seen.all().is_empty(), "the batch function never ran");
    let panicked = events.finished();
    assert_eq!(panicked.len(), 4);
    assert!(panicked.iter().all(|each| each.1 == JobOutcome::Panicked));
    assert_eq!(acc.snapshot().in_flight_batches, 0);
    acc.close(Shutdown::Drain);
    within(acc.closed(), "the drain").await;
}

// R11-6, AA-021: a refusal fails the batch that was refused, not the items behind it whose window has not ended
#[tokio::test(start_paused = true)]
async fn a_refusal_leaves_the_items_of_no_batch_queued() {
    let limit = RateController::builder(1).max_queued(0).build().unwrap();
    let held = hold(&limit).await;
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(10)
        .accumulation_interval(WINDOW)
        .controller(limit.clone())
        .build()
        .unwrap();
    let mut pending = hand_over(&acc, 1..=15).await;
    let behind = pending.split_off(10);
    let refused = within(all(pending), "the refused batch").await;
    assert!(refused.iter().all(|each| *each == Err(Error::QueueFull)));
    assert_eq!(acc.snapshot().queued, 5, "items 11 to 15 wait for a batch");
    held.finish(()).await;
    let ran = within(all(behind), "the window").await;
    assert_eq!(ran, doubled(11..=15));
    assert_eq!(probe.seen.all(), [vec![11, 12, 13, 14, 15]]);
}

// R2S-5, AA-021, D-047: a refusal fails the due full batch of a backlog; the items of no full batch are no backlog any more and wait for their window
#[tokio::test(start_paused = true)]
async fn a_refusal_ends_a_backlog_for_the_items_of_no_full_batch() {
    let limit = RateController::builder(1).build().unwrap();
    let probe = Probe::gated();
    let acc = probe
        .builder()
        .max_batch_size(2)
        .accumulation_interval(WINDOW)
        .controller(limit.clone())
        .build()
        .unwrap();
    let origin = Instant::now();
    let running = hand_over(&acc, [1, 2]).await;
    probe.entered().await;
    let mut full = hand_over(&acc, [3, 4, 5]).await;
    let partial = full.split_off(2);
    limit.close(Shutdown::Drain); // the running batch ends; the next is refused
    probe.release(1);
    assert_eq!(within(all(running), "batch 1").await, doubled([1, 2]));
    let refused = within(all(full), "the full batch of the backlog").await;
    assert_eq!(refused, [Err(Error::Closed), Err(Error::Closed)]);
    assert_eq!(origin.elapsed(), Duration::ZERO);
    assert_eq!(acc.snapshot().queued, 1, "item 5 waits for its window");
    let last = within(all(partial), "the window of item 5").await;
    assert_eq!(last, [Err(Error::Closed)]);
    assert_eq!(origin.elapsed(), WINDOW);
}

/// A clock that panics for as long as it is armed.
#[derive(Clone, Default)]
struct Fused(Arc<AtomicBool>);

impl Clock for Fused {
    fn now(&self) -> Instant {
        assert!(!self.0.load(Ordering::SeqCst), "the clock panics");
        TokioClock.now()
    }

    fn sleep_until(&self, until: Instant) -> BoxFuture<'static, ()> {
        TokioClock.sleep_until(until)
    }
}

// R2S-5, AA-021, D-047: a panic during an admission ends a backlog as a refusal does
#[tokio::test(start_paused = true)]
async fn a_panic_during_an_admission_ends_a_backlog() {
    let fuse = Fused::default();
    let limit = RateController::builder(1)
        .clock(fuse.clone())
        .build()
        .unwrap();
    let probe = Probe::gated();
    let acc = probe
        .builder()
        .max_batch_size(2)
        .accumulation_interval(WINDOW)
        .controller(limit)
        .build()
        .unwrap();
    // The controller's clock starts to panic once the first batch has ended.
    let armed = fuse.clone();
    let first = AtomicBool::new(true);
    acc.subscribe(move |event| {
        let ended = matches!(event, AccumulatorEvent::BatchFinished { .. });
        if ended && first.swap(false, Ordering::SeqCst) {
            armed.0.store(true, Ordering::SeqCst);
        }
    })
    .detach();
    let origin = Instant::now();
    let running = hand_over(&acc, [1, 2]).await;
    probe.entered().await;
    let full = [3, 4].map(|n| tokio::spawn(acc.submit(n)));
    let partial = tokio::spawn(acc.submit(5));
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert_eq!(acc.snapshot().queued, 3);
    probe.release(2);
    assert_eq!(within(all(running), "batch 1").await, doubled([1, 2]));
    for caller in full {
        let ended = within(caller, "the full batch of the backlog").await;
        assert!(ended.unwrap_err().is_panic());
    }
    fuse.0.store(false, Ordering::SeqCst);
    let last = within(partial, "the window of item 5").await;
    assert_eq!(last.unwrap(), Ok(10));
    assert_eq!(origin.elapsed(), WINDOW);
}

// R11-6, D-047: a task that is admitted and finds nothing due gives its slot back without starting what is queued before its window ends
#[tokio::test(start_paused = true)]
async fn an_admission_that_finds_nothing_due_leaves_the_window_running() {
    let limit = RateController::builder(1).build().unwrap();
    let held = hold(&limit).await;
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(2)
        .accumulation_interval(WINDOW)
        .controller(limit.clone())
        .build()
        .unwrap();
    let origin = Instant::now();
    let mut pending = hand_over(&acc, [1, 2]).await;
    drop(pending.pop());
    held.finish(()).await;
    let first = within(all(pending), "the window").await;
    assert_eq!(first, doubled([1]));
    assert_eq!(origin.elapsed(), WINDOW);
}

// R11-7, AA-021: the injected controller sees how the batch call ended: a batch that returned `Err` is a failed job, one that panicked a panicked job
#[tokio::test(start_paused = true)]
async fn the_controller_sees_the_outcome_of_the_batch() {
    let limit = RateController::builder(1).build().unwrap();
    let outcomes = Log::<JobOutcome>::default();
    let sink = outcomes.clone();
    limit
        .subscribe(move |event| {
            if let ControllerEvent::JobFinished { outcome, .. } = event {
                sink.push(*outcome);
            }
        })
        .detach();
    let acc: Acc = AsyncAccumulator::builder(|batch: Batch<u32>| async move {
        match batch.first() {
            Some(1) => Err(Boom("the database is down")),
            Some(2) => panic!("a bug in the batch function"),
            _ => Ok(batch.iter().map(|_| Err(Boom("one item"))).collect()),
        }
    })
    .max_batch_size(1)
    .accumulation_interval(MS)
    .controller(limit.clone())
    .build()
    .unwrap();

    let failed = within(acc.submit(1), "the failed batch").await;
    assert!(
        matches!(failed, Err(Error::BatchFailed { .. })),
        "{failed:?}"
    );
    let panicked = within(tokio::spawn(acc.submit(2)), "the panicked batch").await;
    let panic = panicked.unwrap_err().into_panic();
    let text = panic.downcast_ref::<String>().cloned().unwrap_or_default();
    assert!(text.contains("a bug in the batch function"), "{text}");
    let item = within(acc.submit(3), "the item's own failure").await;
    assert_eq!(item, Err(Error::Task(Boom("one item"))));

    assert_eq!(
        outcomes.all(),
        [
            JobOutcome::Failed,
            JobOutcome::Panicked,
            JobOutcome::Succeeded
        ]
    );
    assert_eq!(limit.snapshot().in_flight, 0);
}

// RAA-1, AA-019, D-180: when every queued item leaves, the wait at the controller is withdrawn, and a drain does not wait for the controller
#[tokio::test(start_paused = true)]
async fn an_emptied_queue_withdraws_the_wait_at_the_controller() {
    let limit = RateController::builder(1).build().unwrap();
    let _held = hold(&limit).await;
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(1)
        .accumulation_interval(LONG)
        .controller(limit.clone())
        .build()
        .unwrap();
    let pending = hand_over(&acc, [1]).await;
    tokio::time::sleep(MS).await;
    assert_eq!(limit.snapshot().queued, 1, "the batch waits");
    drop(pending);
    tokio::time::sleep(MS).await;
    assert_eq!(limit.snapshot().queued, 0, "nothing is left to admit");
    acc.close(Shutdown::Drain);
    within(acc.closed(), "the drain of an empty accumulator").await;
    assert!(probe.seen.all().is_empty(), "no batch was called");
}

// RAA-1, D-180: a withdrawn wait spends no credit of a throughput controller
#[tokio::test(start_paused = true)]
async fn a_batch_that_emptied_while_it_waited_spends_no_credit() {
    let second = Duration::from_secs(1);
    let pace = ThroughputController::builder(1, second, ThroughputStrategy::FixedWindow)
        .build()
        .unwrap();
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(1)
        .accumulation_interval(LONG)
        .controller(pace)
        .build()
        .unwrap();
    let origin = Instant::now();
    assert_eq!(acc.submit(1).await, Ok(2)); // the credit of the first second
    let pending = hand_over(&acc, [2]).await;
    tokio::time::sleep(100 * MS).await;
    drop(pending);
    tokio::time::sleep_until(origin + 1100 * MS).await;
    assert_eq!(acc.submit(3).await, Ok(6));
    assert_eq!(origin.elapsed(), 1100 * MS, "the credit was still there");
}

// RAA-1: a guard. The wait that was withdrawn ends without failing the batch that asked after it
#[tokio::test(start_paused = true)]
async fn a_withdrawn_wait_does_not_fail_the_batch_after_it() {
    let limit = RateController::builder(1).build().unwrap();
    let held = hold(&limit).await;
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(1)
        .accumulation_interval(LONG)
        .controller(limit.clone())
        .build()
        .unwrap();
    let first = hand_over(&acc, [1]).await;
    tokio::time::sleep(MS).await;
    drop(first);
    let next = hand_over(&acc, [2]).await; // before the first wait has ended
    tokio::time::sleep(MS).await;
    held.finish(()).await;
    assert_eq!(within(all(next), "batch 2").await, doubled([2]));
    assert_eq!(probe.seen.all(), [vec![2]]);
}

// LC-5, RAA-2: after a panic during an admission, the callers that then enter the queue get a fresh window, as after a refusal
#[tokio::test(start_paused = true)]
async fn a_panic_during_an_admission_gives_the_room_a_fresh_window() {
    let fuse = Fused::default();
    let limit = RateController::builder(1)
        .clock(fuse.clone())
        .build()
        .unwrap();
    let probe = Probe::open();
    let acc = probe
        .builder()
        .weigh_by(|_| 1, 10, OverMaxPolicy::Reject)
        .accumulation_interval(WINDOW)
        .max_queued(2)
        .overflow(Overflow::UnboundedWait)
        .controller(limit)
        .build()
        .unwrap();
    fuse.0.store(true, Ordering::SeqCst);
    let origin = Instant::now();
    let callers: Vec<_> = (1..=4).map(|n| tokio::spawn(acc.submit(n))).collect();
    tokio::time::sleep(WINDOW + MS).await;
    fuse.0.store(false, Ordering::SeqCst);
    let mut ended = Vec::new();
    for caller in callers {
        ended.push(within(caller, "a caller").await);
    }
    assert!(
        ended[..2]
            .iter()
            .all(|each| each.as_ref().is_err_and(tokio::task::JoinError::is_panic))
    );
    let served: Vec<_> = ended.split_off(2).into_iter().map(Result::unwrap).collect();
    assert_eq!(served, doubled([3, 4]));
    assert_eq!(origin.elapsed(), 2 * WINDOW);
}
