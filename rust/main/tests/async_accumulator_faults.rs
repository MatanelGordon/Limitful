//! `AsyncAccumulator`: code of the caller that panics where nobody expects it,
//! and results that nobody reads.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod accumulator_support;

use std::{
    fmt,
    future::Future,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use accumulator_support::{
    Acc, Boom, Events, MS, Probe, hand_over, record,
    signals::{Comps, compensating},
    within,
};
use futures::poll;
use limitful::{
    AccumulatorEvent, AsyncAccumulator, Batch, Correlation, JobOptions, JobOutcome, OverMaxPolicy,
    Overflow, Shutdown, accumulator::CompensationReason,
};

const LONG: Duration = Duration::from_secs(60);

/// The text of the panic that ended `task`.
async fn panic_of<T: fmt::Debug>(task: tokio::task::JoinHandle<T>) -> String {
    let panic = task.await.unwrap_err().into_panic();
    let text = panic.downcast_ref::<String>().cloned();
    text.or_else(|| panic.downcast_ref::<&str>().map(|text| (*text).to_owned()))
        .unwrap_or_default()
}

/// An input whose destructor panics for the number 13.
#[derive(Debug)]
struct Grenade(u32);

impl Drop for Grenade {
    fn drop(&mut self) {
        assert!(self.0 != 13 || std::thread::panicking(), "input destructor");
    }
}

// R08-4: an input whose destructor panics is dropped by its own caller, and the batch that starts in the same step is not lost
#[tokio::test(start_paused = true)]
async fn a_panicking_input_destructor_stays_with_its_caller() {
    let acc: AsyncAccumulator<Grenade, u32, Boom> =
        AsyncAccumulator::builder(|batch: Batch<Grenade>| async move {
            Ok(batch.iter().map(|n| Ok(n.0 * 2)).collect())
        })
        .weigh_by(|_| 4, 10, OverMaxPolicy::Reject)
        .accumulation_interval(LONG)
        .max_queued(2)
        .overflow(Overflow::Wait { max_waiting: 1 })
        .build()
        .unwrap();
    let mut neighbours = [acc.submit(Grenade(1)), acc.submit(Grenade(2))];
    for neighbour in &mut neighbours {
        assert!(poll!(neighbour).is_pending());
    }
    let mut unlucky = acc.submit(Grenade(13));
    assert!(poll!(&mut unlucky).is_pending(), "it waits for queue room");
    // One step refuses the waiting caller and starts the batch of the other two.
    acc.close(Shutdown::Drain);
    let [first, second] = neighbours;
    assert_eq!(within(first, "the first neighbour").await, Ok(2));
    assert_eq!(within(second, "the second neighbour").await, Ok(4));
    within(acc.closed(), "the drain").await;
    let text = panic_of(tokio::spawn(unlucky)).await;
    assert!(text.contains("input destructor"), "{text}");
}

/// A batch future that returns at once and whose destructor panics afterwards.
struct Explosive(Option<Vec<Result<u32, Boom>>>, bool);

impl Future for Explosive {
    type Output = Result<Vec<Result<u32, Boom>>, Boom>;

    fn poll(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
        Poll::Ready(Ok(self.0.take().unwrap()))
    }
}

impl Drop for Explosive {
    fn drop(&mut self) {
        assert!(!self.1 || std::thread::panicking(), "destructor panic");
    }
}

// R08-5: a batch future whose destructor panics is a panic of that batch alone; what is queued behind it still runs
#[tokio::test(start_paused = true)]
async fn a_failing_batch_task_is_not_taken_for_a_dead_runtime() {
    let acc: Acc = AsyncAccumulator::builder(|batch: Batch<u32>| {
        Explosive(
            Some(batch.iter().map(|n| Ok(n * 2)).collect()),
            batch.contains(&13),
        )
    })
    .max_batch_size(1)
    .accumulation_interval(20 * MS)
    .build()
    .unwrap();
    let events = record(&acc);
    let mut pending = hand_over(&acc, [13, 2]).await;
    let sibling = pending.pop().unwrap();
    let unlucky = tokio::spawn(pending.pop().unwrap());
    let outcome = within(sibling, "an item of the next batch").await;
    assert_eq!(outcome, Ok(4), "a batch that failed is isolated to itself");
    let text = panic_of(unlucky).await;
    assert!(text.contains("destructor panic"), "{text}");
    let outcomes: Vec<_> = events.finished().into_iter().map(|each| each.1).collect();
    assert_eq!(outcomes, [JobOutcome::Panicked, JobOutcome::Succeeded]);
    assert_eq!(acc.snapshot().in_flight_batches, 0);
}

/// An error of a compensation function whose text cannot be produced.
#[derive(Debug)]
struct Unprintable;

impl fmt::Display for Unprintable {
    fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
        panic!("no text for this error")
    }
}

impl std::error::Error for Unprintable {}

// R08-5, AA-040: a compensation error whose `Display` panics is still announced, and the accumulator goes on
#[tokio::test(start_paused = true)]
async fn a_compensation_error_that_cannot_be_printed_is_still_announced() {
    let probe = Probe::gated();
    let acc = probe
        .builder()
        .max_batch_size(1)
        .accumulation_interval(LONG)
        .compensate(|_| async { Err(Unprintable.into()) })
        .build()
        .unwrap();
    let events = record(&acc);
    let pending = hand_over(&acc, [1, 2]).await;
    probe.entered().await;
    let mut pending = pending.into_iter();
    drop(pending.next());
    probe.release(2);
    assert_eq!(
        within(pending.next().unwrap(), "the next batch").await,
        Ok(4)
    );
    acc.close(Shutdown::Drain);
    within(acc.closed(), "closing").await;
    let failed = events
        .all()
        .into_iter()
        .filter(|event| matches!(event, AccumulatorEvent::CompensationFailed { .. }))
        .count();
    assert_eq!(failed, 1, "{:?}", events.all());
}

// R08-6, AA-037: a result that arrived and was never read is offered for compensation, in a call of its own
#[tokio::test(start_paused = true)]
async fn a_result_nobody_received_is_offered_for_compensation() {
    let probe = Probe::gated();
    let comps = Comps::default();
    let acc = compensating(probe.builder().max_batch_size(2), &comps)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let mut pending = Vec::new();
    for (id, input) in [("kept", 1), ("unread", 2)] {
        let mut submit = acc.submit_with(input, JobOptions::new().id(id));
        assert!(poll!(&mut submit).is_pending());
        pending.push(submit);
    }
    probe.entered().await;
    probe.release(1);
    acc.flush().await; // the batch has ended and both results wait to be read
    assert_eq!(comps.all().len(), 0, "nobody had left when the batch ended");
    let unread = pending.pop().unwrap();
    assert_eq!(pending.pop().unwrap().await, Ok(2));
    drop(unread); // as `select!` or an aborted task does
    acc.close(Shutdown::Drain);
    within(acc.closed(), "closing waits for the compensation").await;
    let unread = ("unread".to_owned(), 2, "completed Ok(4)".to_owned());
    assert_eq!(
        comps.all(),
        [(CompensationReason::CallersGaveUp, vec![unread])]
    );
}

// R08-6: a refusal that was never read is nothing to compensate
#[tokio::test(start_paused = true)]
async fn an_unread_refusal_is_not_compensated() {
    let probe = Probe::open();
    let comps = Comps::default();
    let acc = compensating(probe.builder().max_batch_size(2), &comps)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let pending = hand_over(&acc, [1]).await;
    acc.close(Shutdown::CancelPending);
    drop(pending);
    within(acc.closed(), "closing").await;
    assert_eq!(comps.all().len(), 0);
}

fn keyed_by_input() -> Correlation<u32, u32, Boom> {
    Correlation::keyed(
        |input: &u32| {
            assert!(*input != 13, "no key for 13");
            (input * 2).to_string()
        },
        |result| {
            result
                .as_ref()
                .map_or_else(|_| "failed".to_owned(), u32::to_string)
        },
    )
}

// R08-17: a panic is raised again in the caller with the name of the function that panicked
#[tokio::test(start_paused = true)]
async fn a_panic_names_the_function_that_panicked() {
    let probe = Probe::open();
    let keyed = probe
        .builder()
        .max_batch_size(1)
        .accumulation_interval(MS)
        .correlation(keyed_by_input())
        .build()
        .unwrap();
    let text = panic_of(tokio::spawn(keyed.submit(13))).await;
    assert!(
        text.contains("key function") && text.contains("no key for 13"),
        "{text}"
    );

    let batch: Acc = AsyncAccumulator::builder(|_: Batch<u32>| async { panic!("no batch today") })
        .max_batch_size(1)
        .accumulation_interval(MS)
        .build()
        .unwrap();
    let text = panic_of(tokio::spawn(batch.submit(1))).await;
    assert!(
        text.contains("batch function") && text.contains("no batch today"),
        "{text}"
    );

    /// An input that cannot be copied for compensation.
    #[derive(Debug)]
    struct Unique;
    impl Clone for Unique {
        fn clone(&self) -> Self {
            panic!("there is only one")
        }
    }
    let copied: AsyncAccumulator<Unique, u32, Boom> =
        AsyncAccumulator::builder(|batch: Batch<Unique>| async move {
            Ok(batch.iter().map(|_| Ok(1)).collect())
        })
        .max_batch_size(1)
        .accumulation_interval(MS)
        .compensate(|_| async { Ok(()) })
        .build()
        .unwrap();
    let text = panic_of(tokio::spawn(copied.submit(Unique))).await;
    assert!(
        text.contains("`Clone`") && text.contains("there is only one"),
        "{text}"
    );
}
