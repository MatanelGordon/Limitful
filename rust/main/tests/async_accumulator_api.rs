//! `AsyncAccumulator`: the queue bound, configuration, what a handle and a
//! submission promise, events, snapshots and panics in the caller's code.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod accumulator_support;

use std::{cell::Cell, sync::Arc, time::Duration};

use accumulator_support::{
    Acc, Boom, Events, Kept, Log, MS, Probe, all, doubled, hand_over, limited, record, runtime,
};
use futures::poll;
use limitful::{
    AccumulatorBuilder, AccumulatorEvent, AsyncAccumulator, Batch, ConfigError, Correlation, Error,
    JobOptions, JobOutcome, Overflow, RejectReason, Shutdown, TokioClock, accumulator::Submit,
};

const LONG: Duration = Duration::from_secs(60);

fn invalid<T>(built: Result<T, ConfigError>) -> &'static str {
    match built {
        Err(ConfigError::Invalid { option, .. }) => option,
        Ok(_) => panic!("the configuration is refused"),
        Err(other) => panic!("unexpected {other}"),
    }
}

// INV-3: the queue is bounded and a full queue refuses the newcomer by default
#[tokio::test(start_paused = true)]
async fn a_full_queue_rejects_by_default() {
    let probe = Probe::gated();
    let acc = probe
        .builder()
        .max_batch_size(2)
        .accumulation_interval(LONG)
        .max_queued(2)
        .build()
        .unwrap();
    let events = record(&acc);
    let running = hand_over(&acc, [1, 2]).await;
    probe.entered().await;
    let queued = hand_over(&acc, [3, 4]).await;
    let refused = acc.submit_with(5, JobOptions::new().id("fifth")).await;
    assert_eq!(refused, Err(Error::QueueFull));
    assert!(Error::<Boom>::QueueFull.is_rejection());
    let rejected = events.all().into_iter().find_map(|event| match event {
        AccumulatorEvent::ItemRejected { job_id, reason } => Some((job_id.to_string(), reason)),
        _ => None,
    });
    assert_eq!(
        rejected,
        Some(("fifth".to_owned(), RejectReason::QueueFull))
    );
    probe.release(2);
    assert_eq!(all(running).await, doubled([1, 2]));
    assert_eq!(all(queued).await, doubled([3, 4]));
    assert_eq!(probe.seen.all(), [vec![1, 2], vec![3, 4]]);
}

// R08-14: a queue that cannot hold one full batch is a configuration error that says what to change
#[test]
fn a_queue_smaller_than_a_batch_is_refused_at_build() {
    let probe = Probe::open();
    let sized = |size, queued| {
        let builder = probe.builder().max_batch_size(size);
        builder.accumulation_interval(MS).max_queued(queued).build()
    };
    match sized(10, 4) {
        Err(ConfigError::Invalid { option, reason }) => {
            assert_eq!(option, "max_queued");
            assert!(
                reason.contains("max_batch_size") && reason.contains("10"),
                "{reason}"
            );
        }
        other => panic!("accepted: {other:?}"),
    }
    assert!(sized(10, 10).is_ok(), "one full batch fits");
    // The default queue of 1,024 is too small for a larger batch as well.
    let defaulted = probe
        .builder()
        .max_batch_size(2000)
        .accumulation_interval(MS);
    assert_eq!(invalid(defaulted.build()), "max_queued");
    // A weight budget alone puts no number of items on a batch.
    let weighted = probe
        .builder()
        .weigh_by(|_| 1, 5000, limitful::OverMaxPolicy::Reject);
    assert!(
        weighted
            .accumulation_interval(MS)
            .max_queued(4)
            .build()
            .is_ok()
    );
}

// R02-5: a second `on_event` adds a listener; the first one stays
#[tokio::test(start_paused = true)]
async fn every_listener_given_to_the_builder_is_kept() {
    let probe = Probe::open();
    let (first, second) = (Log::default(), Log::default());
    let (one, two) = (first.clone(), second.clone());
    let acc = probe
        .builder()
        .max_batch_size(1)
        .accumulation_interval(LONG)
        .on_event(move |event: &AccumulatorEvent| one.push(event.clone()))
        .on_event(move |event: &AccumulatorEvent| two.push(event.clone()))
        .build()
        .unwrap();
    assert_eq!(acc.submit(1).await, Ok(2));
    assert_eq!(first.started().len(), 1);
    assert_eq!(second.started().len(), 1);
    assert_eq!(first.all().len(), second.all().len());
}

// R02-4, OB-001: `closed` resolves after the last event: no listener is called once it has
#[tokio::test(start_paused = true)]
async fn closed_resolves_after_the_last_event() {
    use futures::FutureExt;
    let probe = Probe::open();
    let handle: Arc<std::sync::OnceLock<Acc>> = Arc::default();
    let (seen, early) = (Log::default(), Log::default());
    let (sink, closed_early, own) = (seen.clone(), early.clone(), Arc::clone(&handle));
    let acc = probe
        .builder()
        .max_batch_size(4)
        .accumulation_interval(LONG)
        .on_event(move |event: &AccumulatorEvent| {
            sink.push(event.clone());
            let acc = own.get().unwrap();
            if acc.closed().now_or_never().is_some() {
                closed_early.push(event.clone());
            }
        })
        .build()
        .unwrap();
    assert!(handle.set(acc.clone()).is_ok());
    let pending = hand_over(&acc, [1, 2]).await;
    acc.close(Shutdown::Drain);
    acc.closed().await;
    let told = seen.all().len();
    assert!(early.all().is_empty(), "after `closed`: {:?}", early.all());
    assert_eq!(all(pending).await, doubled([1, 2]));
    assert_eq!(seen.all().len(), told, "an event came after `closed`");
    assert_eq!(seen.terminal(), 2);
}

// R08-9: handing over and withdrawing weighted items costs the same however many are queued; with a walk of the open batch per item this does not end within the limit
#[test]
fn weighted_items_are_not_walked_per_submission() {
    const ITEMS: usize = 64_000;
    limited(20, || {
        runtime(true).block_on(async {
            let probe = Probe::open();
            let acc = probe
                .builder()
                .weigh_by(|_| 1, u32::MAX, limitful::OverMaxPolicy::Reject)
                .accumulation_interval(LONG)
                .max_queued(ITEMS)
                .build()
                .unwrap();
            let mut pending = Vec::with_capacity(ITEMS);
            for _ in 0..ITEMS {
                let mut submit = acc.submit(1);
                assert!(poll!(&mut submit).is_pending());
                pending.push(submit);
            }
            let now = acc.snapshot();
            assert_eq!((now.queued, now.queued_weight), (ITEMS, Some(ITEMS as u64)));
            assert_eq!(now.current_batch_size, ITEMS);
            assert_eq!(now.current_batch_weight, Some(64_000));
            // Newest first, so that each withdrawal leaves the head where it is.
            while let Some(submit) = pending.pop() {
                drop(submit);
            }
            let now = acc.snapshot();
            assert_eq!((now.queued, now.current_batch_size), (0, 0));
        });
    });
}

// D-254: invalid values still fail at `build`, naming the option
#[test]
fn invalid_values_fail_at_build() {
    let probe = Probe::open();
    let base = || probe.builder().accumulation_interval(MS);
    assert_eq!(invalid(base().max_batch_size(0).build()), "max_batch_size");
    let zero_weight = base().weigh_by(|_| 1, 0, limitful::OverMaxPolicy::Reject);
    assert_eq!(invalid(zero_weight.build()), "max_batch_weight");
    let sized = || base().max_batch_size(2);
    assert_eq!(
        invalid(
            probe
                .builder()
                .max_batch_size(2)
                .accumulation_interval(Duration::ZERO)
                .build()
        ),
        "accumulation_interval"
    );
    assert_eq!(invalid(sized().max_queued(0).build()), "max_queued");
    assert_eq!(
        invalid(sized().max_concurrent_batches(0).build()),
        "max_concurrent_batches"
    );
    assert_eq!(
        invalid(sized().queue_wait_timeout(Duration::ZERO).build()),
        "queue_wait_timeout"
    );
    assert_eq!(
        invalid(sized().item_execution_timeout(Duration::ZERO).build()),
        "item_execution_timeout"
    );
    assert_eq!(
        invalid(sized().batch_execution_timeout(Duration::ZERO).build()),
        "batch_execution_timeout"
    );
    assert_eq!(
        invalid(sized().pre_admission_timeout(MS).build()),
        "pre_admission_timeout"
    );
    let waiting = sized().overflow(Overflow::Wait { max_waiting: 1 });
    assert_eq!(
        invalid(waiting.pre_admission_timeout(Duration::ZERO).build()),
        "pre_admission_timeout"
    );
}

// RS-008: building spawns nothing, and an accumulator that was never used closes without a runtime
#[test]
fn nothing_runs_before_the_first_submission() {
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(2)
        .accumulation_interval(MS)
        .build()
        .unwrap();
    let now = acc.snapshot();
    assert_eq!(
        (now.queued, now.current_batch_size, now.in_flight_batches),
        (0, 0, 0)
    );
    acc.close(Shutdown::Drain);
    futures::executor::block_on(acc.closed());
}

// A submission needs a tokio runtime for its timers and batches: without one it is refused, not lost
#[test]
fn a_submission_outside_tokio_is_refused() {
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(2)
        .accumulation_interval(MS)
        .build()
        .unwrap();
    let outcome = futures::executor::block_on(acc.submit(1));
    assert!(
        matches!(outcome, Err(Error::InvalidJobOptions { reason }) if reason.contains("tokio"))
    );
    assert_eq!(acc.snapshot().queued, 0);
}

// RS-009, D-116: on a tokio runtime without a time driver the window and the timeouts could not be kept, so the submission is refused
#[test]
fn a_runtime_without_timers_refuses_the_submission() {
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(1)
        .accumulation_interval(MS)
        .build()
        .unwrap();
    let events = record(&acc);
    let timeless = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let outcome = timeless.block_on(acc.submit(1));
    assert!(
        matches!(&outcome, Err(Error::InvalidJobOptions { reason }) if reason.contains("enable_time")),
        "{outcome:?}"
    );
    assert_eq!(events.all().len(), 1, "one rejection: {:?}", events.all());
    assert!(probe.seen.all().is_empty(), "no batch ran");
    // The same accumulator works on a runtime that keeps time.
    assert_eq!(runtime(true).block_on(acc.submit(2)), Ok(4));
}

// R11-9, RS-009, D-116: a clock that is tokio's, injected by hand, is asked like the default one, so the submission is refused and does not panic
#[test]
fn an_injected_tokio_clock_without_timers_refuses_the_submission() {
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(2)
        .accumulation_interval(MS)
        .clock(TokioClock)
        .build()
        .unwrap();
    let timeless = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let outcome = timeless.block_on(acc.submit(1));
    assert!(
        matches!(&outcome, Err(Error::InvalidJobOptions { reason }) if reason.contains("enable_time")),
        "{outcome:?}"
    );
    assert_eq!(acc.snapshot().queued, 0);
}

// A batch id starts with the accumulator's name, which is generated when none is given
#[tokio::test(start_paused = true)]
async fn batch_ids_start_with_the_name() {
    let batch_ids = |acc: &Acc| {
        let events = record(acc);
        move || -> Vec<String> {
            let started = |event| match event {
                AccumulatorEvent::BatchStarted { batch_id, .. } => Some(batch_id),
                _ => None,
            };
            events.all().into_iter().filter_map(started).collect()
        }
    };
    let probe = Probe::open();
    let build = || probe.builder().max_batch_size(1).accumulation_interval(MS);
    let named = build().name("prices").build().unwrap();
    let ids = batch_ids(&named);
    assert_eq!(all(hand_over(&named, [1, 2]).await).await, doubled([1, 2]));
    assert_eq!(ids(), ["prices-1", "prices-2"]);

    let (one, other) = (build().build().unwrap(), build().build().unwrap());
    let (ids, other_ids) = (batch_ids(&one), batch_ids(&other));
    assert_eq!(all(hand_over(&one, [1]).await).await, doubled([1]));
    assert_eq!(all(hand_over(&other, [1]).await).await, doubled([1]));
    let (id, other_id) = (ids().remove(0), other_ids().remove(0));
    assert!(id.starts_with("accumulator-") && id.ends_with("-1"), "{id}");
    assert_ne!(id, other_id, "each accumulator has a name of its own");
}

// `submit` is lazy: nothing is handed over before the first poll
#[tokio::test(start_paused = true)]
async fn a_submit_that_is_never_polled_hands_nothing_over() {
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(1)
        .accumulation_interval(MS)
        .build()
        .unwrap();
    let events = record(&acc);
    drop(acc.submit(1));
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(probe.seen.all().len(), 0);
    assert_eq!(events.all().len(), 0);
}

// D-116: options an accumulator cannot honour are refused, never ignored
#[tokio::test(start_paused = true)]
async fn priority_and_cost_are_refused() {
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(1)
        .accumulation_interval(MS)
        .build()
        .unwrap();
    for options in [JobOptions::new().priority(1), JobOptions::new().cost(2)] {
        let outcome = acc.submit_with(1, options).await;
        assert!(matches!(outcome, Err(Error::InvalidJobOptions { .. })));
    }
    assert_eq!(probe.seen.all().len(), 0);
}

// OB-001: events arrive in commit order, and the snapshot follows the queue
#[tokio::test(start_paused = true)]
async fn events_and_snapshots_follow_a_batch() {
    let probe = Probe::gated();
    let acc = probe
        .builder()
        .name("orders")
        .max_batch_size(2)
        .accumulation_interval(LONG)
        .build()
        .unwrap();
    let events = record(&acc);
    let mut pending = Vec::new();
    // Queued items, the size of the batch they would form, batches in flight:
    // a full batch beside a free slot is formed in the step that fills it.
    let steps = [
        (1, "a", (1, 1, 0)),
        (2, "b", (0, 0, 1)),
        (3, "c", (1, 1, 1)),
        (4, "d", (2, 2, 1)),
        (5, "e", (3, 2, 1)),
    ];
    for (input, id, expected) in steps {
        let mut submit = acc.submit_with(input, JobOptions::new().id(id));
        assert!(poll!(&mut submit).is_pending());
        pending.push(Kept::new(submit));
        let now = acc.snapshot();
        let seen = (now.queued, now.current_batch_size, now.in_flight_batches);
        assert_eq!(seen, expected, "after {id}");
        assert_eq!((now.current_batch_weight, now.waiting), (None, 0));
    }
    probe.entered().await;
    probe.release(1);
    assert_eq!(all(pending.drain(..2).collect()).await, doubled([1, 2]));

    let seen: Vec<String> = events
        .all()
        .into_iter()
        .map(|event| match event {
            AccumulatorEvent::BatchStarted {
                batch_id,
                size,
                reason,
            } => format!("started {batch_id} {size} {reason:?}"),
            AccumulatorEvent::MaxBatch { weight, size } => format!("max {weight:?} {size}"),
            AccumulatorEvent::BatchExceeded {
                weight,
                carried_over,
            } => format!("exceeded {weight:?} {carried_over}"),
            AccumulatorEvent::ItemFinished { job_id, outcome } => {
                format!("item {job_id} {outcome:?}")
            }
            AccumulatorEvent::BatchFinished { batch_id, ok, .. } => {
                format!("finished {batch_id} {ok}")
            }
            other => format!("{other:?}"),
        })
        .collect();
    assert_eq!(
        seen,
        [
            "started orders-1 2 Size",
            "max None 2",
            "item a Succeeded",
            "item b Succeeded",
            "finished orders-1 true",
            // What waited for the slot follows at once, and `e` did not fit.
            "started orders-2 2 Size",
            "max None 2",
            "exceeded None e",
        ]
    );
    probe.release(2);
    acc.flush().await;
    assert_eq!(all(pending).await, doubled([3, 4, 5]));
    assert_eq!(acc.snapshot().in_flight_batches, 0);
}

// OB-003: a panicking listener is counted and changes nothing
#[tokio::test(start_paused = true)]
async fn a_panicking_listener_is_isolated() {
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(1)
        .accumulation_interval(LONG)
        .on_event(|_| panic!("listener"))
        .build()
        .unwrap();
    assert_eq!(acc.submit(4).await, Ok(8));
    assert!(acc.snapshot().listener_panics >= 3);
    let subscription = acc.subscribe(|_| {});
    drop(subscription);
}

// A panic in the batch function reaches every caller of that batch, and the accumulator keeps working
#[tokio::test(start_paused = true)]
async fn a_panicking_batch_is_isolated_to_its_callers() {
    let acc: Acc = AsyncAccumulator::builder(|batch: Batch<u32>| async move {
        assert!(!batch.contains(&13), "unlucky batch");
        Ok(batch.iter().map(|n| Ok(n * 2)).collect())
    })
    .max_batch_size(2)
    .accumulation_interval(LONG)
    .build()
    .unwrap();
    let events = record(&acc);
    let callers: Vec<_> = hand_over(&acc, [13, 1])
        .await
        .into_iter()
        .map(tokio::spawn)
        .collect();
    for caller in callers {
        assert!(caller.await.unwrap_err().is_panic());
    }
    let panicked = |(_, outcome): &(String, JobOutcome)| *outcome == JobOutcome::Panicked;
    assert_eq!(
        events
            .finished()
            .iter()
            .filter(|each| panicked(each))
            .count(),
        2
    );
    assert_eq!(all(hand_over(&acc, [2, 3]).await).await, doubled([2, 3]));
    assert_eq!(acc.snapshot().in_flight_batches, 0);
}

// A panic in a correlation key function is a panic of the batch: its callers see it, and the next batch works
#[tokio::test(start_paused = true)]
async fn a_panicking_key_function_is_isolated_to_its_batch() {
    let probe = Probe::open();
    let acc = probe
        .builder()
        .max_batch_size(1)
        .accumulation_interval(MS)
        .correlation(Correlation::keyed(
            |input: &u32| {
                assert!(*input != 13, "no key for 13");
                (input * 2).to_string()
            },
            |result| {
                result
                    .as_ref()
                    .map_or_else(|_| "failed".to_owned(), u32::to_string)
            },
        ))
        .build()
        .unwrap();
    let events = record(&acc);
    let unlucky = tokio::spawn(acc.submit_with(13, JobOptions::new().id("unlucky")));
    assert!(unlucky.await.unwrap_err().is_panic());
    assert_eq!(acc.submit(4).await, Ok(8));
    let outcomes = events.finished();
    assert_eq!(outcomes[0], ("unlucky".to_owned(), JobOutcome::Panicked));
    assert_eq!(acc.snapshot().in_flight_batches, 0);
}

fn assert_send_sync<T: Send + Sync>() {}
fn assert_send<T: Send>() {}
fn assert_unpin<T: Unpin>() {}
fn assert_send_value<T: Send>(_: &T) {}

/// `Send`, but neither `Sync` nor `Clone`.
struct Opaque(#[allow(dead_code)] Cell<u32>);

// The handle is `Clone + Send + Sync` and the future is `Send`, whatever the item types can do
#[test]
fn handles_and_futures_have_the_auto_traits_users_rely_on() {
    fn clone_without_clone_items(acc: &AsyncAccumulator<Opaque, Opaque, Boom>) {
        let _ = acc.clone();
    }
    fn waits_are_send(acc: &AsyncAccumulator<Opaque, Opaque, Boom>) {
        assert_send_value(&acc.flush());
        assert_send_value(&acc.closed());
    }
    assert_send_sync::<AsyncAccumulator<Opaque, Opaque, Boom>>();
    assert_send_sync::<AccumulatorBuilder<Opaque, Opaque, Boom>>();
    assert_send_sync::<AccumulatorEvent>();
    assert_send_sync::<limitful::AccumulatorSnapshot>();
    assert_send::<Submit<Opaque, Boom>>();
    assert_unpin::<Submit<Opaque, Boom>>();
    let _ = waits_are_send;
    let _ = clone_without_clone_items;
}

// RS-004: every public type is re-exported at the crate root. This list is the
// ones that `limitful::accumulator` also holds, so a missing one fails to build
#[test]
fn the_accumulator_types_are_at_the_crate_root() {
    use limitful::{
        Affected, Compensation, CompensationError, CompensationReason, ItemOutcome, Submit,
    };
    fn same<T>(_: Option<T>, _: Option<T>) {}
    type E = std::io::Error;
    same(
        None::<Affected<u8, u8, E>>,
        None::<limitful::accumulator::Affected<u8, u8, E>>,
    );
    same(
        None::<Compensation<u8, u8, E>>,
        None::<limitful::accumulator::Compensation<u8, u8, E>>,
    );
    same(
        None::<CompensationError>,
        None::<limitful::accumulator::CompensationError>,
    );
    same(
        None::<CompensationReason>,
        None::<limitful::accumulator::CompensationReason>,
    );
    same(
        None::<ItemOutcome<u8, E>>,
        None::<limitful::accumulator::ItemOutcome<u8, E>>,
    );
    same(
        None::<Submit<u8, E>>,
        None::<limitful::accumulator::Submit<u8, E>>,
    );
}
