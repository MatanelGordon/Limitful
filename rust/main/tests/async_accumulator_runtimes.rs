//! `AsyncAccumulator` across tokio runtimes: what happens to the timer, the
//! batches and the queued items when a runtime goes away while another lives.
//! Every test leaves paused time between runtimes, so each has a time limit.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod accumulator_support;

use std::sync::Arc;

use accumulator_support::{
    Acc, Boom, Events, MS, Probe, all, doubled, hand_over, limited, record, runtime, within,
};
use futures::poll;
use limitful::{
    AccumulatorEvent, CancelStage, Error, Shutdown, TimeoutStage, accumulator::CompensationError,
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
            submit
        });
        drop(first);
        drop(abandoned);

        runtime(true).block_on(async {
            let outcome = within(acc.submit(2), "the 20 ms window on a live runtime").await;
            assert_eq!(outcome, Ok(4));
        });
    });
}

// R08-1: a caller whose runtime went away before the timer task ran is answered
#[test]
fn a_caller_whose_runtime_died_before_the_timer_ran_is_answered() {
    limited(10, || {
        let probe = Probe::open();
        let acc = windowed(&probe, 10);
        let first = runtime(true);
        let orphan = first.block_on(async {
            let mut submit = acc.submit(1);
            assert!(poll!(&mut submit).is_pending());
            submit
        });
        drop(first);
        runtime(true).block_on(async {
            let outcome = within(orphan, "the caller of the dead runtime").await;
            assert_eq!(outcome, cancelled(CancelStage::Queued));
        });
        assert_eq!(probe.seen.all().len(), 0, "its item joined no batch");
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

// R08-2: an item at the head of the queue whose runtime is gone is cancelled when its batch cannot start there, and the items behind it run on their own runtime
#[test]
fn a_dead_runtime_at_the_head_does_not_take_the_batch_with_it() {
    limited(10, || {
        let probe = Probe::open();
        let acc = windowed(&probe, 10);
        let (gone, live) = (runtime(true), runtime(true));
        // The timer starts on the live runtime, so nothing of the accumulator
        // is on the other one when it goes away.
        let first = live.block_on(hand_over(&acc, [1]));
        let mut orphan = gone.block_on(hand_over(&acc, [2]));
        drop(first);
        let mut behind = live.block_on(hand_over(&acc, [3]));
        drop(gone);
        live.block_on(async {
            let outcome = within(behind.remove(0), "the item behind the dead one").await;
            assert_eq!(outcome, Ok(6));
            let lost = within(orphan.remove(0), "the item of the dead runtime").await;
            assert_eq!(lost, cancelled(CancelStage::Queued));
        });
        assert_eq!(probe.seen.all(), [vec![3]]);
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
