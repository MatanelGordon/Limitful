//! `AsyncAccumulator`: compensation for callers that did not receive their
//! batch's result.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod accumulator_support;

use std::{sync::Arc, time::Duration};

use accumulator_support::{
    Acc, Boom, Bound, Log, MS, Probe, all, doubled, hand_over, record,
    signals::{self, Comps, compensating, note},
};
use futures::poll;
use limitful::{
    AccumulatorEvent, AsyncAccumulator, Batch, Error, JobOptions, Shutdown,
    accumulator::CompensationReason,
};
use tokio::sync::Semaphore;

const LONG: Duration = Duration::from_secs(60);

// AA-037: compensation after a successful batch gets the result of the caller that left
#[tokio::test(start_paused = true)]
async fn compensation_gets_the_result_of_a_caller_that_left() {
    signals::compensation_gets_the_result_of_a_caller_that_left(Bound::Size).await;
}

// AA-037: a batch whose callers all received their results is not compensated
#[tokio::test(start_paused = true)]
async fn nothing_is_compensated_when_every_caller_was_answered() {
    let probe = Probe::open();
    let comps = Comps::default();
    let acc = compensating(probe.builder().max_batch_size(2), &comps)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    assert_eq!(all(hand_over(&acc, [1, 2]).await).await, doubled([1, 2]));
    acc.close(Shutdown::Drain);
    acc.closed().await;
    assert_eq!(comps.all().len(), 0);
}

// AA-038: compensation after a failed batch gets the error its callers received
#[tokio::test(start_paused = true)]
async fn compensation_gets_the_batch_error() {
    let (gate, entered) = (Arc::new(Semaphore::new(0)), Arc::new(Semaphore::new(0)));
    let comps = Comps::default();
    let (hold, inside) = (Arc::clone(&gate), Arc::clone(&entered));
    let builder = AsyncAccumulator::builder(move |_: Batch<u32>| {
        let (hold, inside) = (Arc::clone(&hold), Arc::clone(&inside));
        async move {
            inside.add_permits(1);
            hold.acquire().await.unwrap().forget();
            Err(Boom("down"))
        }
    });
    let acc: Acc = compensating(builder.max_batch_size(2), &comps)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let mut pending = hand_over(&acc, [1, 2]).await;
    entered.acquire().await.unwrap().forget();
    drop(pending.remove(0));
    gate.add_permits(1);
    let outcome = pending.remove(0).await;
    assert!(matches!(outcome, Err(Error::BatchFailed { error, .. }) if *error == Boom("down")));
    acc.close(Shutdown::Drain);
    acc.closed().await;
    let comps = comps.all();
    assert_eq!(comps.len(), 1);
    assert_eq!(comps[0].0, CompensationReason::CallersGaveUp);
    assert_eq!(comps[0].1.len(), 1);
    assert_eq!(
        (comps[0].1[0].1, comps[0].1[0].2.as_str()),
        (1, "batch failed: boom: down")
    );
}

// AA-039: after a batch timeout, compensation gets every item of the batch
#[tokio::test(start_paused = true)]
async fn compensation_after_a_batch_timeout_gets_every_item() {
    let probe = Probe::gated();
    let comps = Comps::default();
    let acc = compensating(probe.builder().max_batch_size(2), &comps)
        .accumulation_interval(LONG)
        .batch_execution_timeout(100 * MS)
        .build()
        .unwrap();
    let outcomes = all(hand_over(&acc, [1, 2]).await).await;
    assert!(outcomes.iter().all(Result::is_err));
    assert!(comps.all().is_empty(), "the function has not returned yet");
    probe.release(1);
    acc.close(Shutdown::Drain);
    acc.closed().await;
    let comps = comps.all();
    assert_eq!(comps.len(), 1);
    assert_eq!(comps[0].0, CompensationReason::BatchTimedOut);
    let items: Vec<_> = comps[0]
        .1
        .iter()
        .map(|each| (each.1, each.2.as_str()))
        .collect();
    assert_eq!(items, [(1, "completed Ok(2)"), (2, "completed Ok(4)")]);
}

// AA-039: after an instance cancellation, compensation gets every item of each running batch
#[tokio::test(start_paused = true)]
async fn compensation_after_cancel_pending_gets_every_item() {
    let probe = Probe::gated();
    let comps = Comps::default();
    let acc = compensating(probe.builder().max_batch_size(2), &comps)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let running = hand_over(&acc, [1, 2]).await;
    probe.entered().await;
    let queued = hand_over(&acc, [3]).await;
    acc.close(Shutdown::CancelPending);
    assert!(all(running).await.iter().all(Result::is_err));
    assert!(all(queued).await.iter().all(Result::is_err));
    probe.release(1);
    acc.closed().await;
    let comps = comps.all();
    assert_eq!(
        comps.len(),
        1,
        "queued items never ran, so nothing is undone for them"
    );
    assert_eq!(comps[0].0, CompensationReason::InstanceCancelled);
    let inputs: Vec<_> = comps[0].1.iter().map(|each| each.1).collect();
    assert_eq!(inputs, [1, 2]);
}

// AA-040, OB-011: a failing compensation is reported with the affected items, not retried, and changes no caller's outcome
#[tokio::test(start_paused = true)]
async fn a_failing_compensation_is_an_event_only() {
    for panics in [false, true] {
        let probe = Probe::gated();
        let comps = Comps::default();
        let sink = comps.clone();
        let acc = probe
            .builder()
            .max_batch_size(2)
            .accumulation_interval(LONG)
            .compensate(move |comp| {
                note(&sink, &comp);
                async move {
                    assert!(!panics, "compensation panicked");
                    Err(Box::new(Boom("undo failed")) as limitful::accumulator::CompensationError)
                }
            })
            .build()
            .unwrap();
        let events = record(&acc);
        let mut left = acc.submit_with(1, JobOptions::new().id("left"));
        assert!(poll!(&mut left).is_pending());
        let mut pending = hand_over(&acc, [2]).await;
        probe.entered().await;
        drop(left);
        probe.release(1);
        assert_eq!(pending.remove(0).await, Ok(4));
        acc.close(Shutdown::Drain);
        acc.closed().await;
        assert_eq!(comps.all().len(), 1, "called once, never again");
        let failures: Vec<(String, Vec<String>, String)> = events
            .all()
            .into_iter()
            .filter_map(|event| match event {
                AccumulatorEvent::CompensationFailed {
                    batch_id,
                    job_ids,
                    error,
                } => Some((
                    batch_id,
                    job_ids.iter().map(ToString::to_string).collect(),
                    error,
                )),
                _ => None,
            })
            .collect();
        assert_eq!(failures.len(), 1);
        let (batch_id, job_ids, error) = &failures[0];
        assert!(batch_id.ends_with("-1"), "{batch_id}");
        assert_eq!(job_ids, &["left"]);
        let expected = if panics { "panicked" } else { "undo failed" };
        assert!(error.contains(expected), "{error}");
    }
}

// AA-041: closing waits for a compensation that is still running
#[tokio::test(start_paused = true)]
async fn closing_waits_for_pending_compensation() {
    let probe = Probe::gated();
    let undo = Arc::new(Semaphore::new(0));
    let (gate, done) = (Arc::clone(&undo), Log::default());
    let finished = done.clone();
    let acc = probe
        .builder()
        .max_batch_size(2)
        .accumulation_interval(LONG)
        .compensate(move |_| {
            let (gate, finished) = (Arc::clone(&gate), finished.clone());
            async move {
                gate.acquire().await?.forget();
                finished.push(());
                Ok(())
            }
        })
        .build()
        .unwrap();
    let mut pending = hand_over(&acc, [1, 2]).await;
    probe.entered().await;
    drop(pending.remove(0));
    probe.release(1);
    assert_eq!(pending.remove(0).await, Ok(4));
    acc.close(Shutdown::Drain);
    let mut closed = Box::pin(acc.closed());
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(poll!(closed.as_mut()).is_pending());
    assert_eq!(
        acc.snapshot().in_flight_batches,
        0,
        "the batch itself is done"
    );
    undo.add_permits(1);
    closed.await;
    assert_eq!(done.all().len(), 1);
}
