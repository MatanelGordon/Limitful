//! `AsyncAccumulator` on several threads: callers that leave, cancel and flush
//! while batches form, and the ceiling on concurrent batches. Time is a
//! `ManualClock` that a task keeps moving; nothing waits on the wall clock.
//! Every test runs on threads of its own, under a limit against a hang.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod accumulator_support;

use std::{
    collections::HashSet,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use accumulator_support::{Acc, Boom, Log, MS, Meter, limited, record};
use futures::poll;
use limitful::{
    AccumulatorEvent, AsyncAccumulator, Batch, CancellationToken, JobOptions, ManualClock,
    OverMaxPolicy, Overflow, RateController, Shutdown,
};
use tokio::{sync::Barrier, task::JoinSet};

fn threads(workers: usize) -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_time()
        .build()
        .unwrap()
}

/// Keeps `clock` moving, one millisecond at a time, until `stop` is set.
async fn keep_moving(clock: ManualClock, stop: Arc<AtomicBool>) {
    while !stop.load(Ordering::SeqCst) {
        clock.advance(MS).await;
        tokio::task::yield_now().await;
    }
}

// The signature `weigh_by` asks for.
#[allow(clippy::trivially_copy_pass_by_ref)]
fn weight(n: &u32) -> u32 {
    n % 7 + 1
}

/// What one caller does with its item, by its number.
async fn caller(acc: Acc, n: u32, round: u32) {
    let token = CancellationToken::new();
    let options = JobOptions::new()
        .id(n.to_string())
        .cancellation(token.clone());
    let mut submit = acc.submit_with(n, options);
    match (n + round) % 5 {
        0 => {
            let _ = poll!(&mut submit);
            let _ = poll!(Box::pin(acc.flush()));
            let _ = poll!(Box::pin(acc.closed()));
            tokio::task::yield_now().await;
            drop(submit);
        }
        1 => {
            if poll!(&mut submit).is_pending() {
                token.cancel();
                assert!(
                    poll!(&mut submit).is_ready(),
                    "a fired token answers at once"
                );
            }
        }
        flushes => {
            if flushes == 2 {
                acc.flush().await;
            }
            if let Ok(value) = submit.await {
                assert_eq!(value, n * 2);
            }
        }
    }
}

/// One round: eight producers of sixty callers each, then a close.
async fn round(mode: Shutdown, with_controller: bool, round: u32) {
    let meter = Meter::default();
    let seen: Log<(Vec<u32>, Option<u32>)> = Log::default();
    let (sink, inside) = (seen.clone(), meter.clone());
    let builder = AsyncAccumulator::builder(move |batch: Batch<u32>| {
        let (sink, inside) = (sink.clone(), inside.clone());
        async move {
            sink.push((batch.to_vec(), batch.total_weight()));
            inside.measure(tokio::task::yield_now()).await;
            Ok(batch.iter().map(|n| Ok(n * 2)).collect())
        }
    });
    let clock = ManualClock::new();
    let undone = Arc::new(AtomicUsize::new(0));
    let count = Arc::clone(&undone);
    let mut builder = builder
        .weigh_by(weight, 20, OverMaxPolicy::Reject)
        .max_batch_size(6)
        .accumulation_interval(MS)
        .max_queued(64)
        .max_concurrent_batches(3)
        .overflow(Overflow::Wait { max_waiting: 32 })
        .queue_wait_timeout(20 * MS)
        .clock(clock.clone())
        .compensate(move |comp| {
            count.fetch_add(comp.affected.len(), Ordering::SeqCst);
            async { Ok(()) }
        });
    let limit = RateController::builder(2).build().unwrap();
    if with_controller {
        builder = builder.controller(limit.clone());
    }
    let acc: Acc = builder.build().unwrap();
    let events = record(&acc);
    let stop = Arc::new(AtomicBool::new(false));
    let time = tokio::spawn(keep_moving(clock, Arc::clone(&stop)));

    let mut producers = JoinSet::new();
    for producer in 0..8_u32 {
        let acc = acc.clone();
        producers.spawn(async move {
            let mut callers = JoinSet::new();
            for item in 0..60_u32 {
                callers.spawn(caller(acc.clone(), producer * 1000 + item, round));
            }
            while let Some(done) = callers.join_next().await {
                if let Err(error) = done {
                    std::panic::resume_unwind(error.into_panic());
                }
            }
        });
    }
    if round % 2 == 0 {
        tokio::task::yield_now().await;
        acc.close(mode);
    }
    while let Some(done) = producers.join_next().await {
        done.unwrap();
    }
    acc.close(mode);
    acc.closed().await;
    stop.store(true, Ordering::SeqCst);
    time.await.unwrap();

    assert!(meter.peak() <= if with_controller { 2 } else { 3 });
    let mut once = HashSet::new();
    for (items, total) in seen.all() {
        assert!(items.len() <= 6, "no batch is over the size bound");
        let held: u32 = items.iter().map(weight).sum();
        assert!(held <= 20, "no batch is over the budget");
        assert_eq!(total, Some(held));
        assert!(items.iter().all(|n| once.insert(*n)), "an item ran twice");
    }
    let snapshot = acc.snapshot();
    assert_eq!((snapshot.queued, snapshot.in_flight_batches), (0, 0));
    assert_eq!(snapshot.queued_weight, Some(0));
    let mut ended = HashSet::new();
    for event in events.all() {
        if let AccumulatorEvent::ItemFinished { job_id, .. }
        | AccumulatorEvent::ItemRejected { job_id, .. } = event
        {
            assert!(ended.insert(job_id.to_string()), "{job_id} ended twice");
        }
    }
    if with_controller {
        let now = limit.snapshot();
        assert_eq!(
            (now.queued, now.in_flight),
            (0, 0),
            "the controller is free"
        );
    }
}

fn stress(mode: Shutdown, with_controller: bool) {
    limited(120, move || {
        for number in 0..30 {
            threads(4).block_on(round(mode, with_controller, number));
        }
    });
}

// R08-12, AA-020, AA-033: on four threads, with callers that leave, cancel and flush and a drain in between, every item ends once, no batch is over a bound and at most three batches run at once
#[test]
fn every_item_ends_once_under_contention_and_a_drain() {
    stress(Shutdown::Drain, false);
}

// R08-12, AA-019, AA-020: the same under `CancelPending`
#[test]
fn every_item_ends_once_under_contention_and_cancel_pending() {
    stress(Shutdown::CancelPending, false);
}

// R08-12, AA-021, AA-032: the same behind a controller of two, which is free again afterwards
#[test]
fn every_item_ends_once_behind_a_controller_and_a_drain() {
    stress(Shutdown::Drain, true);
}

// R08-12, AA-021: the same behind a controller under `CancelPending`
#[test]
fn every_item_ends_once_behind_a_controller_and_cancel_pending() {
    stress(Shutdown::CancelPending, true);
}

// R08-12, AA-008, AA-009: on several threads, `max_concurrent_batches` batches are inside the batch function together, and never one more
#[test]
fn the_ceiling_on_concurrent_batches_is_reached_and_never_passed() {
    limited(30, || {
        threads(4).block_on(async {
            let meter = Meter::default();
            let together = Arc::new(Barrier::new(3));
            let (inside, latch) = (meter.clone(), Arc::clone(&together));
            let acc: AsyncAccumulator<u32, u32, Boom> =
                AsyncAccumulator::builder(move |batch: Batch<u32>| {
                    let (inside, latch) = (inside.clone(), Arc::clone(&latch));
                    async move {
                        // Three batches have to be here at once to get past this.
                        inside.measure(latch.wait()).await;
                        Ok(batch.iter().map(|n| Ok(n * 2)).collect())
                    }
                })
                .max_batch_size(1)
                .accumulation_interval(Duration::from_secs(3600))
                .max_concurrent_batches(3)
                .build()
                .unwrap();
            let callers: Vec<_> = (0..12_u32).map(|n| tokio::spawn(acc.submit(n))).collect();
            for (n, caller) in (0..).zip(callers) {
                assert_eq!(caller.await.unwrap(), Ok(n * 2));
            }
            assert_eq!(meter.peak(), 3);
        });
    });
}
