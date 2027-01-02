//! `AsyncAccumulator` when the batch function and the compensation fail, panic
//! and run late, while callers leave, cancel and run out of time and the
//! accumulator closes, on several threads. Every item ends once, a caller that
//! received its value is never compensated for, and `closed()` waits for the
//! batches and the compensations. Half of the rounds also weigh the items, with
//! both policies for an item that is too heavy by itself. See `stress_support`
//! for how to replay a seed.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;
mod stress_support;

use std::{
    collections::{HashMap, HashSet},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use common::{Meter, threads};
use futures::{
    future::{Either, select},
    poll,
};
use limitful::{
    AccumulatorEvent, AsyncAccumulator, Batch, BoxFuture, CancellationToken, Error, JobOptions,
    ManualClock, Overflow, RateController, Shutdown, StartDeadline,
    accumulator::{Compensation, CompensationError, OverMaxPolicy},
};
use stress_support::{Dice, boom, jobs::Delay, keep_moving, rounds, yields};
use tokio::task::JoinSet;

type Acc = AsyncAccumulator<u64, u64, u64>;
type Results = Result<Vec<Result<u64, u64>>, u64>;
type Undone = Result<(), CompensationError>;

/// What no batch of a round may pass.
struct Bounds {
    size: usize,
    batches: usize,
    weight: Option<u32>,
}

#[derive(Debug, Clone, Copy)]
struct Caller {
    id: u64,
    deadline: Option<u64>,
    fires: Option<Delay>,
    abandons: Option<Delay>,
}

impl Caller {
    fn random(dice: &mut Dice, id: u64) -> Self {
        Self {
            id,
            deadline: dice.one_in(8).then(|| dice.between(0, 12)),
            fires: dice.one_in(6).then(|| Delay::any(dice)),
            abandons: dice.one_in(6).then(|| Delay::any(dice)),
        }
    }
}

#[derive(Debug)]
enum Seen {
    Done(Result<u64, Error<u64>>),
    Panicked,
    Left,
}

#[derive(Default)]
struct Recorded {
    batches: AtomicU64,
    /// Compensations that began and have not ended.
    undoing: AtomicU64,
    /// The items of every batch, in the order of the calls.
    ran: Mutex<Vec<u64>>,
    compensated: Mutex<Vec<String>>,
    /// The size and the weight of every batch that was weighed.
    weighed: Mutex<Vec<(usize, u32)>>,
    events: Mutex<Vec<AccumulatorEvent>>,
}

struct Undoing(Arc<Recorded>);

impl Drop for Undoing {
    fn drop(&mut self) {
        self.0.undoing.fetch_sub(1, Ordering::SeqCst);
    }
}

/// A batch function that is quick, late or stops when asked, and then
/// succeeds, fails, panics or returns too few results.
fn batch_function(
    seed: u64,
    clock: &ManualClock,
    meter: &Meter,
    recorded: &Arc<Recorded>,
) -> impl Fn(Batch<u64>) -> BoxFuture<'static, Results> + Send + Sync + 'static {
    let (inside, sink, time) = (meter.clone(), Arc::clone(recorded), clock.clone());
    move |batch: Batch<u64>| {
        let number = sink.batches.fetch_add(1, Ordering::SeqCst);
        sink.ran.lock().unwrap().extend(batch.iter().copied());
        if let Some(total) = batch.total_weight() {
            sink.weighed.lock().unwrap().push((batch.len(), total));
        }
        let (meter, clock) = (inside.clone(), time.clone());
        Box::pin(async move {
            let mut dice = Dice::new(seed).fork(1_000_000 + number);
            let work = async move {
                match dice.below(4) {
                    0 => yields(dice.below(6)).await,
                    1 => Delay::Ms(dice.between(1, 12)).pass(&clock).await,
                    2 => {
                        // A batch function that stops when it is asked to.
                        let token = batch.cancellation().clone();
                        let late = Delay::Ms(dice.between(1, 8));
                        let _ =
                            select(Box::pin(token.cancelled()), Box::pin(late.pass(&clock))).await;
                    }
                    _ => {}
                }
                match dice.below(12) {
                    0 => Err(0),
                    1 => boom(0),
                    // One result short of the inputs.
                    2 => Ok(batch.iter().skip(1).map(|n| Ok(*n)).collect()),
                    _ => Ok(batch
                        .iter()
                        .map(|n| if dice.one_in(6) { Err(*n) } else { Ok(*n) })
                        .collect()),
                }
            };
            meter.measure(work).await
        })
    }
}

/// A compensation that takes a while, and sometimes fails or panics.
fn compensation(
    seed: u64,
    clock: &ManualClock,
    recorded: &Arc<Recorded>,
) -> impl Fn(Compensation<u64, u64, u64>) -> BoxFuture<'static, Undone> + Send + Sync + 'static {
    let (sink, time) = (Arc::clone(recorded), clock.clone());
    let calls = AtomicU64::new(0);
    move |compensation| {
        sink.undoing.fetch_add(1, Ordering::SeqCst);
        let undoing = Undoing(Arc::clone(&sink));
        let items = compensation.affected.iter();
        sink.compensated
            .lock()
            .unwrap()
            .extend(items.map(|item| item.job_id.to_string()));
        let mut dice = Dice::new(seed).fork(calls.fetch_add(1, Ordering::SeqCst));
        let clock = time.clone();
        Box::pin(async move {
            let _undoing = undoing;
            Delay::any(&mut dice).pass(&clock).await;
            match dice.below(6) {
                0 => Err(CompensationError::from("cannot undo")),
                1 => boom(0),
                _ => Ok(()),
            }
        })
    }
}

fn build(
    seed: u64,
    dice: &mut Dice,
    clock: &ManualClock,
    meter: &Meter,
    recorded: &Arc<Recorded>,
) -> (Acc, Bounds, Option<RateController>) {
    let batch_size = usize::try_from(dice.between(1, 5)).unwrap();
    let batches = usize::try_from(dice.between(1, 3)).unwrap();
    let batch = batch_function(seed, clock, meter, recorded);
    let mut undo_dice = dice.fork(3);
    let compensate = compensation(undo_dice.next(), clock, recorded);
    let mut builder = AsyncAccumulator::builder(batch)
        .max_batch_size(batch_size)
        .accumulation_interval(Duration::from_millis(dice.between(1, 4)))
        .max_queued(batch_size + usize::try_from(dice.below(12)).unwrap())
        .max_concurrent_batches(batches)
        .overflow(match dice.below(3) {
            0 => Overflow::Reject,
            1 => Overflow::UnboundedWait,
            _ => Overflow::Wait {
                max_waiting: usize::try_from(dice.below(8)).unwrap(),
            },
        })
        .clock(clock.clone())
        .on_event({
            let sink = Arc::clone(recorded);
            move |event| sink.events.lock().unwrap().push(event.clone())
        })
        .compensate(compensate);
    if let Some(timeout) = dice.maybe_ms(3, 2, 10) {
        builder = builder.queue_wait_timeout(timeout);
    }
    if let Some(timeout) = dice.maybe_ms(3, 2, 10) {
        builder = builder.item_execution_timeout(timeout);
    }
    if let Some(timeout) = dice.maybe_ms(3, 2, 10) {
        builder = builder.batch_execution_timeout(timeout);
    }
    let max_weight = dice.one_in(2).then(|| {
        let max = u32::try_from(dice.between(3, 12)).unwrap();
        let over_max = if dice.one_in(2) {
            OverMaxPolicy::Reject
        } else {
            OverMaxPolicy::RunAlone
        };
        (max, over_max)
    });
    if let Some((max, over_max)) = max_weight {
        let weight = |n: &u64| u32::try_from(n % 7).unwrap() + 1;
        builder = builder.weigh_by(weight, max, over_max);
    }
    let limit = dice.one_in(3).then(|| {
        let limit = RateController::builder(1)
            .max_queued(2)
            .clock(clock.clone());
        limit.build().unwrap()
    });
    if let Some(limit) = &limit {
        builder = builder.controller(limit.clone());
    }
    let bounds = Bounds {
        size: batch_size,
        batches,
        weight: max_weight.map(|(max, _)| max),
    };
    (builder.build().unwrap(), bounds, limit)
}

async fn submit(acc: Acc, caller: Caller, clock: ManualClock) -> Seen {
    let mut options = JobOptions::new().id(caller.id.to_string());
    if let Some(ms) = caller.deadline {
        options = options.deadline(StartDeadline::within(Duration::from_millis(ms)));
    }
    if let Some(delay) = caller.fires {
        let token = CancellationToken::new();
        options = options.cancellation(token.clone());
        let clock = clock.clone();
        drop(tokio::spawn(async move {
            delay.pass(&clock).await;
            token.cancel();
        }));
    }
    let mut call = acc.submit_with(caller.id, options);
    let Some(delay) = caller.abandons else {
        return Seen::Done(call.await);
    };
    if let std::task::Poll::Ready(outcome) = poll!(&mut call) {
        return Seen::Done(outcome);
    }
    match select(call, Box::pin(delay.pass(&clock))).await {
        Either::Left((outcome, _)) => Seen::Done(outcome),
        Either::Right(_) => Seen::Left,
    }
}

async fn hear(acc: Acc, caller: Caller, clock: ManualClock) -> (Caller, Seen) {
    let seen = match tokio::spawn(submit(acc, caller, clock)).await {
        Ok(seen) => seen,
        Err(error) => {
            let panic = error.into_panic();
            let message = panic.downcast_ref::<String>();
            if !message.is_some_and(|message| message.contains("panicked")) {
                std::panic::resume_unwind(panic);
            }
            Seen::Panicked
        }
    };
    (caller, seen)
}

async fn wait_closed(acc: Acc, recorded: Arc<Recorded>, meter: Meter) {
    acc.closed().await;
    assert_eq!(meter.current(), 0, "a batch ran after `closed()`");
    assert_eq!(
        recorded.undoing.load(Ordering::SeqCst),
        0,
        "a compensation ran after `closed()`"
    );
    let now = acc.snapshot();
    assert_eq!(
        (now.waiting, now.queued, now.in_flight_batches),
        (0, 0, 0),
        "{now:?}"
    );
}

/// How often each item and batch was reported as ended.
fn check_events(events: &[AccumulatorEvent], callers: &[(Caller, Seen)]) {
    let mut ended: HashMap<String, u32> = HashMap::new();
    let (mut started, mut finished) = (HashSet::new(), HashSet::new());
    for event in events {
        match event {
            AccumulatorEvent::ItemFinished { job_id, .. }
            | AccumulatorEvent::ItemRejected { job_id, .. } => {
                *ended.entry(job_id.to_string()).or_default() += 1;
            }
            AccumulatorEvent::BatchStarted { batch_id, .. } => {
                assert!(started.insert(batch_id.clone()), "{batch_id} started twice");
            }
            AccumulatorEvent::BatchFinished { batch_id, .. } => {
                assert!(finished.insert(batch_id.clone()), "{batch_id} ended twice");
            }
            _ => {}
        }
    }
    assert_eq!(started, finished);
    for (caller, seen) in callers {
        let ends = ended.remove(&caller.id.to_string()).unwrap_or(0);
        assert_eq!(ends, 1, "{caller:?} saw {seen:?} and ended {ends} times");
    }
    assert!(ended.is_empty(), "items nobody submitted: {ended:?}");
}

async fn produce(
    acc: Acc,
    clock: ManualClock,
    mut dice: Dice,
    callers: Vec<Caller>,
) -> Vec<(Caller, Seen)> {
    let mut calling = JoinSet::new();
    for caller in callers {
        match dice.below(6) {
            0 => yields(dice.below(4)).await,
            1 => Delay::Ms(dice.between(1, 4)).pass(&clock).await,
            2 if dice.one_in(4) => acc.flush().await,
            _ => {}
        }
        calling.spawn(hear(acc.clone(), caller, clock.clone()));
    }
    let mut heard = Vec::new();
    while let Some(done) = calling.join_next().await {
        heard.push(done.unwrap());
    }
    heard
}

async fn round(seed: u64) {
    let mut dice = Dice::new(seed);
    let clock = ManualClock::new();
    let meter = Meter::default();
    let recorded = Arc::new(Recorded::default());
    let (acc, bounds, limit) = build(seed, &mut dice, &clock, &meter, &recorded);
    let stop = Arc::new(AtomicBool::new(false));
    let time = tokio::spawn(keep_moving(clock.clone(), Arc::clone(&stop)));
    let waiter = tokio::spawn(wait_closed(
        acc.clone(),
        Arc::clone(&recorded),
        meter.clone(),
    ));
    let closer = {
        let (acc, clock, mut dice) = (acc.clone(), clock.clone(), dice.fork(2));
        tokio::spawn(async move {
            let mode = dice.below(5);
            if mode > 1 {
                Delay::Ms(dice.between(1, 20)).pass(&clock).await;
                acc.close(Shutdown::Drain);
            }
            if mode > 2 {
                Delay::any(&mut dice).pass(&clock).await;
                acc.close(Shutdown::CancelPending);
            }
        })
    };
    let mut producers = JoinSet::new();
    for producer in 0..4_u64 {
        let mut dice = dice.fork(10 + producer);
        let mine: Vec<Caller> = (0..12)
            .map(|n| Caller::random(&mut dice, producer * 100 + n))
            .collect();
        producers.spawn(produce(acc.clone(), clock.clone(), dice, mine));
    }
    let mut heard = Vec::new();
    while let Some(done) = producers.join_next().await {
        heard.extend(done.unwrap());
    }
    closer.await.unwrap();
    acc.close(Shutdown::Drain);
    wait_closed(acc.clone(), Arc::clone(&recorded), meter.clone()).await;
    waiter.await.unwrap();
    if let Some(limit) = limit {
        let now = limit.snapshot();
        assert_eq!((now.in_flight, now.queued), (0, 0), "the controller");
    }
    stop.store(true, Ordering::SeqCst);
    time.await.unwrap();

    assert!(
        meter.peak() <= bounds.batches,
        "{} batches at once",
        meter.peak()
    );
    let events = recorded.events.lock().unwrap().clone();
    check_events(&events, &heard);
    for event in &events {
        if let AccumulatorEvent::BatchStarted { size, .. } = event {
            assert!(*size <= bounds.size, "a batch of {size}");
        }
    }
    if let Some(max) = bounds.weight {
        for &(size, total) in recorded.weighed.lock().unwrap().iter() {
            // Only an item that is too heavy by itself may pass the bound.
            assert!(
                total <= max || size == 1,
                "{size} items weigh {total}, over {max}"
            );
        }
    }
    let ran = recorded.ran.lock().unwrap();
    let mut once = HashSet::new();
    assert!(
        ran.iter().all(|item| once.insert(*item)),
        "an item ran twice"
    );
    let compensated = recorded.compensated.lock().unwrap();
    let mut undone = HashSet::new();
    assert!(
        compensated.iter().all(|id| undone.insert(id.clone())),
        "an item was compensated for twice: {compensated:?}"
    );
    for (caller, seen) in &heard {
        let id = caller.id.to_string();
        if let Seen::Done(Ok(value)) = seen {
            assert_eq!(*value, caller.id);
            assert!(!undone.contains(&id), "{id} got its value and was undone");
        }
        if undone.contains(&id) {
            assert!(once.contains(&caller.id), "{id} never ran and was undone");
        }
    }
    assert_eq!(acc.snapshot().listener_panics, 0);
}

// AA-019, AA-037 to AA-041, WAA-003, WAA-005 to WAA-007, INV-1: failing,
// panicking and late batches and compensations, with callers that leave and a
// shutdown; every item ends once
#[test]
fn every_item_ends_once_when_batches_and_compensations_fail() {
    rounds(60, |seed| threads(4).block_on(round(seed)));
}
