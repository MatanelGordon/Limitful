//! Scenarios about signals, shutdown, controllers and compensation. They run
//! under a size bound for the `AA` rows and under a unit weight for WAA-016.

use std::time::Duration;

use futures::poll;
use limitful::{
    CancelCause, CancelStage, CancellationToken, Error, JobOptions, JobOutcome, RateController,
    Shutdown, TimeoutStage,
    accumulator::{Compensation, CompensationReason, ItemOutcome},
};
use tokio::time::Instant;

use super::{Boom, Bound, Builder, Events, Log, MS, Probe, all, doubled, hand_over, record};

const LONG: Duration = Duration::from_secs(60);

/// What each compensation call received: the reason, then id, input and outcome per item.
pub type Comps = Log<(CompensationReason, Vec<(String, u32, String)>)>;

pub fn describe(outcome: &ItemOutcome<u32, Boom>) -> String {
    match outcome {
        ItemOutcome::Completed(result) => format!("completed {result:?}"),
        ItemOutcome::BatchFailed(error) => format!("batch failed: {error}"),
        ItemOutcome::NoResult => "no result".to_owned(),
        _ => "unknown".to_owned(),
    }
}

pub fn note(comps: &Comps, comp: &Compensation<u32, u32, Boom>) {
    let items = comp
        .affected
        .iter()
        .map(|each| (each.job_id.to_string(), each.input, describe(&each.outcome)))
        .collect();
    comps.push((comp.reason, items));
}

/// Adds a compensation function that records its calls and succeeds.
pub fn compensating<B, W>(builder: Builder<B, W>, comps: &Comps) -> Builder<B, W> {
    let comps = comps.clone();
    builder.compensate(move |comp| {
        note(&comps, &comp);
        async { Ok(()) }
    })
}

pub fn by(stage: CancelStage, cause: CancelCause) -> JobOutcome {
    JobOutcome::Cancelled { stage, cause }
}

/// AA-025, AA-035: a caller that cancels or leaves after its batch started is
/// answered at once; the batch and its other callers are not touched.
pub async fn a_caller_that_leaves_does_not_stop_the_batch(bound: Bound) {
    let probe = Probe::gated();
    let acc = bound
        .apply(probe.builder(), 3)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let events = record(&acc);
    let token = CancellationToken::new();
    let cancelling = JobOptions::new().id("a").cancellation(token.clone());
    let mut a = acc.submit_with(1, cancelling);
    let mut b = acc.submit_with(2, JobOptions::new().id("b"));
    let mut c = acc.submit_with(3, JobOptions::new().id("c"));
    assert!(poll!(&mut a).is_pending() && poll!(&mut b).is_pending() && poll!(&mut c).is_pending());
    probe.entered().await;

    token.cancel();
    let executing = Error::Cancelled {
        stage: CancelStage::Executing,
    };
    assert_eq!(a.await, Err(executing));
    drop(c);
    assert!(!probe.tokens.all()[0].is_cancelled());
    assert_eq!(probe.meter.current(), 1, "the batch is still running");
    assert!(poll!(&mut b).is_pending());

    probe.release(1);
    assert_eq!(b.await, Ok(4));
    assert_eq!(probe.returned.all(), [vec![1, 2, 3]]);
    let left = by(CancelStage::Executing, CancelCause::Caller);
    assert_eq!(
        events.finished(),
        [
            ("a".to_owned(), left),
            ("c".to_owned(), left),
            ("b".to_owned(), JobOutcome::Succeeded)
        ]
    );
}

/// AA-014: a batch timeout answers every caller still waiting, does not stop
/// the batch function, and keeps the batching slot until the function returns.
pub async fn a_batch_timeout_answers_callers_and_keeps_the_slot(bound: Bound) {
    let probe = Probe::gated();
    let acc = bound
        .apply(probe.builder(), 2)
        .accumulation_interval(LONG)
        .batch_execution_timeout(100 * MS)
        .build()
        .unwrap();
    let start = Instant::now();
    let timed_out = || {
        Err(Error::TimedOut {
            stage: TimeoutStage::Execution,
        })
    };
    let outcomes = all(hand_over(&acc, [1, 2]).await).await;
    assert_eq!(outcomes, [timed_out(), timed_out()]);
    assert_eq!(start.elapsed(), 100 * MS);
    assert!(probe.returned.all().is_empty(), "the function still runs");
    assert!(!probe.tokens.all()[0].is_cancelled());
    assert_eq!(acc.snapshot().in_flight_batches, 1);

    let mut next = hand_over(&acc, [3, 4]).await;
    tokio::time::sleep(50 * MS).await;
    assert_eq!(probe.seen.all().len(), 1, "the slot is still held");
    probe.release(2);
    assert_eq!(next.remove(0).await, Ok(6));
    assert_eq!(next.remove(0).await, Ok(8));
    assert_eq!(probe.returned.all(), [vec![1, 2], vec![3, 4]]);
}

/// AA-019, AA-036: `close(CancelPending)` is the one instance-wide cancellation.
/// Queued items are cancelled, the running batch is signalled and not dropped,
/// and its callers are answered at once.
pub async fn cancel_pending_signals_the_batch_and_answers_everyone(bound: Bound) {
    let probe = Probe::gated();
    let acc = bound
        .apply(probe.builder(), 2)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let events = record(&acc);
    let running = hand_over(&acc, [1, 2]).await;
    probe.entered().await;
    let queued = hand_over(&acc, [3]).await;

    acc.close(Shutdown::CancelPending);
    assert_eq!(acc.submit(9).await, Err(Error::Closed));
    let cancelled = |stage| Err(Error::Cancelled { stage });
    assert_eq!(all(queued).await, [cancelled(CancelStage::Queued)]);
    assert_eq!(
        all(running).await,
        [
            cancelled(CancelStage::Executing),
            cancelled(CancelStage::Executing)
        ]
    );
    assert!(
        probe.tokens.all()[0].is_cancelled(),
        "the batch was signalled"
    );
    assert!(probe.returned.all().is_empty(), "and it was not dropped");

    let mut closed = Box::pin(acc.closed());
    assert!(
        poll!(closed.as_mut()).is_pending(),
        "closing waits for the batch"
    );
    // Repeating the call, in either mode, changes nothing.
    acc.close(Shutdown::CancelPending);
    acc.close(Shutdown::Drain);
    probe.release(1);
    closed.await;
    assert_eq!(probe.returned.all(), [vec![1, 2]]);
    let outcomes: Vec<_> = events.finished().into_iter().map(|each| each.1).collect();
    assert_eq!(
        outcomes,
        [
            by(CancelStage::Queued, CancelCause::Shutdown),
            by(CancelStage::Executing, CancelCause::Shutdown),
            by(CancelStage::Executing, CancelCause::Shutdown)
        ]
    );
}

/// AA-021: an injected controller decides when each batch function may run,
/// and the batches themselves are formed exactly as without it.
pub async fn a_controller_gates_each_batch(bound: Bound) {
    let limit = RateController::builder(1).build().unwrap();
    let probe = Probe::gated();
    let acc = bound
        .apply(probe.builder(), 2)
        .accumulation_interval(LONG)
        .max_concurrent_batches(3)
        .controller(limit.clone())
        .build()
        .unwrap();
    let held = super::common::hold(&limit).await;
    let pending = hand_over(&acc, 1..=6).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(
        probe.seen.all().is_empty(),
        "the controller's slot is taken"
    );
    assert_eq!(
        acc.snapshot().queued,
        6,
        "items wait in the accumulator's queue"
    );
    assert_eq!(
        limit.snapshot().queued,
        1,
        "one batch asks the controller at a time"
    );

    held.finish(()).await;
    for _ in 0..3 {
        probe.entered().await;
        assert_eq!(probe.meter.current(), 1);
        probe.release(1);
    }
    assert_eq!(all(pending).await, doubled(1..=6));
    assert_eq!(probe.seen.all(), [vec![1, 2], vec![3, 4], vec![5, 6]]);
    assert_eq!(
        probe.meter.peak(),
        1,
        "never more batches than the controller allows"
    );
}

/// AA-037: after the batch succeeds, compensation runs once with the items
/// whose callers left, and the results the batch returned for them.
pub async fn compensation_gets_the_result_of_a_caller_that_left(bound: Bound) {
    let probe = Probe::gated();
    let comps = Comps::default();
    let acc = compensating(bound.apply(probe.builder(), 3), &comps)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let token = CancellationToken::new();
    let mut a = acc.submit_with(1, JobOptions::new().id("a").cancellation(token.clone()));
    assert!(poll!(&mut a).is_pending());
    let others = hand_over(&acc, [2, 3]).await;
    probe.entered().await;
    token.cancel();
    assert!(a.await.is_err());
    assert!(comps.all().is_empty(), "not before the batch has returned");

    probe.release(1);
    assert_eq!(all(others).await, doubled([2, 3]));
    acc.close(Shutdown::Drain);
    acc.closed().await;
    let gave_up = vec![("a".to_owned(), 1, "completed Ok(2)".to_owned())];
    assert_eq!(comps.all(), [(CompensationReason::CallersGaveUp, gave_up)]);
}
