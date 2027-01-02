//! `AsyncAccumulator` across tokio runtimes: what happens to the windows, the
//! batches and the queued items when a runtime goes away or stands still
//! while another lives.
//! Every test leaves paused time between runtimes, so each has a time limit.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod accumulator_support;

use std::{sync::Arc, time::Duration};

use accumulator_support::{
    Acc, Boom, Events, MS, Probe, all, doubled, hand_over, limited, record, runtime, within,
};
use futures::poll;
use limitful::{
    AccumulatorEvent, CancelStage, Error, RateController, Shutdown, TimeoutStage,
    accumulator::CompensationError,
};
use tokio::{sync::Semaphore, time::Instant};

fn cancelled(stage: CancelStage) -> Result<u32, Error<Boom>> {
    Err(Error::Cancelled { stage })
}

fn windowed(probe: &Probe, max_batch_size: usize) -> Acc {
    probe
        .builder()
        .max_batch_size(max_batch_size)
        .accumulation_interval(20 * MS)
        .build()
        .unwrap()
}

// RS-009: a runtime that goes away cancels the batch it was running and what was queued from it, and the next submission continues on its own runtime
#[test]
fn a_dropped_runtime_cancels_its_work_and_the_next_one_takes_over() {
    limited(10, || {
        let probe = Probe::gated();
        let acc = windowed(&probe, 2);
        let first = runtime(true);
        let mut pending = first.block_on(async {
            let pending = hand_over(&acc, [1, 2, 7, 8, 9]).await;
            probe.entered().await;
            pending
        });
        drop(first);

        runtime(true).block_on(async {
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
            let waited = start.elapsed();
            assert_eq!(waited, 20 * MS, "the window timer runs on the live runtime");
        });
    });
}

// R08-1: a timer task that its runtime dropped before the first poll does not stop later windows
#[test]
fn a_timer_dropped_before_its_first_poll_does_not_stop_later_windows() {
    limited(10, || {
        let probe = Probe::open();
        let acc = windowed(&probe, 10);
        let first = runtime(true);
        let abandoned = first.block_on(async {
            let mut submit = acc.submit(1);
            assert!(poll!(&mut submit).is_pending());
            // Handed out unfinished, to be polled on another runtime.
            Some(submit)
        });
        drop(first);
        drop(abandoned);

        runtime(true).block_on(async {
            let outcome = within(acc.submit(2), "the 20 ms window on a live runtime").await;
            assert_eq!(outcome, Ok(4));
        });
    });
}

// R08-1, RS-009: a caller whose runtime went away is served on the runtime that polls it next: its item was only queued, and nothing queued is lost with a runtime
#[test]
fn a_caller_whose_runtime_died_is_served_where_it_is_polled_next() {
    limited(10, || {
        let probe = Probe::open();
        let acc = windowed(&probe, 10);
        let first = runtime(true);
        let orphan = first.block_on(async {
            let mut submit = acc.submit(1);
            assert!(poll!(&mut submit).is_pending());
            // Handed out unfinished, to be polled on another runtime.
            Some(submit)
        });
        drop(first);
        runtime(true).block_on(async {
            let start = Instant::now();
            let outcome = within(orphan.unwrap(), "the caller of the dead runtime").await;
            assert_eq!(outcome, Ok(2));
            assert!(start.elapsed() <= 20 * MS, "it kept its window");
        });
        assert_eq!(probe.seen.all(), [vec![1]]);
    });
}

// R08-2: a runtime that goes away does not cancel an item handed over from a live one
#[test]
fn an_old_runtime_does_not_cancel_items_of_a_live_one() {
    limited(10, || {
        let probe = Probe::gated();
        let acc = windowed(&probe, 1);
        let (old, live) = (runtime(true), runtime(true));
        let mut running = old.block_on(async {
            let pending = hand_over(&acc, [1]).await;
            probe.entered().await;
            pending
        });
        let mut queued = live.block_on(hand_over(&acc, [2]));
        drop(old);
        probe.release(5);
        live.block_on(async {
            let lost = within(running.remove(0), "the batch of the old runtime").await;
            assert_eq!(lost, cancelled(CancelStage::Executing));
            let outcome = within(queued.remove(0), "the live runtime's item").await;
            assert_eq!(outcome, Ok(4));
        });
    });
}

// R08-2: a batch on a live runtime keeps its timeout when the runtime that held the timer goes away
#[test]
fn a_live_batch_keeps_its_timeout_when_an_old_runtime_goes() {
    limited(10, || {
        let probe = Probe::gated();
        let acc = probe
            .builder()
            .max_batch_size(1)
            .max_concurrent_batches(2)
            .accumulation_interval(20 * MS)
            .batch_execution_timeout(100 * MS)
            .build()
            .unwrap();
        let (old, live) = (runtime(true), runtime(true));
        let first = old.block_on(async {
            let pending = hand_over(&acc, [1]).await;
            probe.entered().await;
            pending
        });
        let mut second = live.block_on(async {
            let pending = hand_over(&acc, [2]).await;
            probe.entered().await;
            pending
        });
        drop(old);
        live.block_on(async {
            let outcome = within(second.remove(0), "the batch timeout").await;
            assert_eq!(
                outcome,
                Err(Error::TimedOut {
                    stage: TimeoutStage::Execution
                })
            );
        });
        drop(first);
    });
}

// R08-2, RS-009: an item at the head of the queue whose runtime is gone does not hold up the batch: it runs on the runtime of a caller that is alive, with that item in it
#[test]
fn a_dead_runtime_at_the_head_does_not_take_the_batch_with_it() {
    limited(10, || {
        let probe = Probe::open();
        let acc = windowed(&probe, 10);
        let (gone, live) = (runtime(true), runtime(true));
        let first = live.block_on(hand_over(&acc, [1]));
        let mut orphan = gone.block_on(hand_over(&acc, [2]));
        drop(first);
        let mut behind = live.block_on(hand_over(&acc, [3]));
        drop(gone);
        live.block_on(async {
            let outcome = within(behind.remove(0), "the item behind the dead one").await;
            assert_eq!(outcome, Ok(6));
            let kept = within(orphan.remove(0), "the item of the dead runtime").await;
            assert_eq!(kept, Ok(4));
        });
        assert_eq!(probe.seen.all(), [vec![2, 3]]);
    });
}

// R08-2, RS-009: a batch task that has not called the batch function does not end with its runtime: it starts again on the runtime of another caller of the batch, with and without a controller
#[test]
fn a_batch_that_has_not_started_moves_to_a_live_runtime() {
    for gated in [false, true] {
        limited(10, move || {
            let probe = Probe::open();
            let builder = probe
                .builder()
                .max_batch_size(2)
                .accumulation_interval(20 * MS);
            let builder = if gated {
                builder.controller(RateController::builder(1).build().unwrap())
            } else {
                builder
            };
            let acc = builder.build().unwrap();
            let (gone, live) = (runtime(true), runtime(true));
            let mut kept = live.block_on(hand_over(&acc, [1]));
            // Item 2 fills the batch. Its task starts on this runtime, which
            // goes away before it has run anything.
            let mut lost = gone.block_on(hand_over(&acc, [2]));
            drop(gone);
            live.block_on(async {
                let outcome = within(kept.remove(0), "the caller on the live runtime").await;
                assert_eq!(outcome, Ok(2), "gated: {gated}");
                let outcome = within(lost.remove(0), "the caller of the lost runtime").await;
                assert_eq!(outcome, Ok(4), "gated: {gated}");
            });
            assert_eq!(probe.seen.all(), [vec![1, 2]]);
        });
    }
}

// R08-2, RS-009: a batch that becomes due outside any caller's poll, and whose first item was handed over on a runtime that is gone, starts on the runtime of the next caller in it
#[test]
fn a_batch_starts_on_the_runtime_of_a_caller_that_is_left() {
    limited(10, || {
        let probe = Probe::open();
        let acc = probe
            .builder()
            .max_batch_size(3)
            .accumulation_interval(Duration::from_secs(600))
            .build()
            .unwrap();
        let (gone, live) = (runtime(true), runtime(true));
        let mut orphan = gone.block_on(hand_over(&acc, [1]));
        let mut kept = live.block_on(hand_over(&acc, [2]));
        drop(gone);
        live.block_on(async {
            within(acc.flush(), "the flush").await;
            assert_eq!(kept.remove(0).await, Ok(4));
            assert_eq!(orphan.remove(0).await, Ok(2));
        });
        assert_eq!(probe.seen.all(), [vec![1, 2]]);
    });
}

// R08-11: a runtime that is alive but not driven holds up nobody else: the window that began with its item ends on time for a caller on another runtime
#[test]
fn an_idle_runtime_does_not_hold_the_window_of_another() {
    limited(10, || {
        let probe = Probe::open();
        let acc = windowed(&probe, 10);
        let (idle, live) = (runtime(true), runtime(true));
        // Handed over on a runtime that is then left alone: alive, not driven.
        let mut parked = idle.block_on(hand_over(&acc, [1]));
        live.block_on(async {
            let start = Instant::now();
            let outcome = within(acc.submit(2), "the window on the live runtime").await;
            assert_eq!(outcome, Ok(4));
            assert!(start.elapsed() <= 20 * MS, "the window counts from item 1");
        });
        assert_eq!(probe.seen.all(), [vec![1, 2]]);
        // The other caller finds its result when its runtime runs again.
        assert_eq!(idle.block_on(parked.remove(0)), Ok(2));
    });
}

// R08-11, D-187: a batch whose task is on a runtime that stands still keeps its batching slot, and a caller on another runtime still gets its own timeout on time
#[test]
fn a_batch_on_a_runtime_that_stands_still_delays_no_timeout_elsewhere() {
    limited(10, || {
        let probe = Probe::open();
        let acc = probe
            .builder()
            .max_batch_size(1)
            .accumulation_interval(20 * MS)
            .queue_wait_timeout(50 * MS)
            .build()
            .unwrap();
        let (idle, live) = (runtime(true), runtime(true));
        // The batch of item 1 is started on its runtime, which never runs it.
        let mut parked = idle.block_on(hand_over(&acc, [1]));
        live.block_on(async {
            let start = Instant::now();
            let outcome = within(acc.submit(2), "the queue-wait timeout").await;
            let queue_wait = TimeoutStage::QueueWait;
            assert_eq!(outcome, Err(Error::TimedOut { stage: queue_wait }));
            assert_eq!(start.elapsed(), 50 * MS);
        });
        assert_eq!(acc.snapshot().in_flight_batches, 1, "it keeps its slot");
        assert_eq!(idle.block_on(parked.remove(0)), Ok(2));
        live.block_on(async {
            let outcome = within(acc.submit(3), "the slot is free again").await;
            assert_eq!(outcome, Ok(6));
        });
    });
}

// RS-009: a `Submit` keeps its item's time only while it is polled; one that is left alone is caught up by the next poll of any caller, and by its own
#[test]
fn a_submit_that_is_not_polled_keeps_no_time_and_loses_nothing() {
    limited(10, || {
        runtime(true).block_on(async {
            let probe = Probe::open();
            let acc = windowed(&probe, 10);
            let mut alone = acc.submit(1);
            assert!(poll!(&mut alone).is_pending());
            tokio::time::sleep(60 * MS).await;
            assert!(probe.seen.all().is_empty(), "nobody was waiting");
            // Its window is long over: it runs as soon as it is polled again.
            let start = Instant::now();
            assert_eq!(within(alone, "the item that was left alone").await, Ok(2));
            assert_eq!(start.elapsed(), Duration::ZERO);

            // A caller that does wait ends the window for the one that does not.
            let mut alone = acc.submit(3);
            assert!(poll!(&mut alone).is_pending());
            assert_eq!(within(acc.submit(4), "the waiting caller").await, Ok(8));
            assert_eq!(probe.seen.all(), [vec![1], vec![3, 4]]);
            assert_eq!(alone.await, Ok(6));
        });
    });
}

fn compensation_failures(events: &accumulator_support::Log<AccumulatorEvent>) -> Vec<String> {
    let failed = |event| match event {
        AccumulatorEvent::CompensationFailed { error, .. } => Some(error),
        _ => None,
    };
    events.all().into_iter().filter_map(failed).collect()
}

// R08-7, AA-040: a compensation call that is lost with its runtime is announced, and `closed` does not pass for it in silence
#[test]
fn a_compensation_lost_with_its_runtime_is_announced() {
    limited(10, || {
        let probe = Probe::gated();
        let inside = Arc::new(Semaphore::new(0));
        let signal = Arc::clone(&inside);
        let acc = probe
            .builder()
            .max_batch_size(1)
            .accumulation_interval(20 * MS)
            .compensate(move |_| {
                signal.add_permits(1);
                std::future::pending::<Result<(), CompensationError>>()
            })
            .build()
            .unwrap();
        let events = record(&acc);
        let home = runtime(true);
        home.block_on(async {
            let pending = hand_over(&acc, [1]).await;
            probe.entered().await;
            drop(pending);
            probe.release(1);
            inside.acquire().await.unwrap().forget();
        });
        drop(home);
        acc.close(Shutdown::Drain);
        futures::executor::block_on(acc.closed());
        let failures = compensation_failures(&events);
        assert_eq!(failures.len(), 1, "{:?}", events.all());
        assert!(failures[0].contains("runtime"), "{failures:?}");
    });
}

// R08-7: a batch that is lost with its runtime while it runs announces that its compensation was never called
#[test]
fn a_batch_lost_with_its_runtime_announces_the_missing_compensation() {
    limited(10, || {
        let probe = Probe::gated();
        let acc = probe
            .builder()
            .max_batch_size(2)
            .accumulation_interval(20 * MS)
            .compensate(|_| async { Ok(()) })
            .build()
            .unwrap();
        let events = record(&acc);
        let home = runtime(true);
        let pending = home.block_on(async {
            let pending = hand_over(&acc, [1, 2]).await;
            probe.entered().await;
            pending
        });
        drop(home);
        let failed: Vec<_> = events
            .all()
            .into_iter()
            .filter_map(|event| match event {
                AccumulatorEvent::CompensationFailed { job_ids, .. } => Some(job_ids.len()),
                _ => None,
            })
            .collect();
        assert_eq!(failed, [2], "{:?}", events.all());
        assert_eq!(events.terminal(), 2);
        drop(pending);
    });
}
