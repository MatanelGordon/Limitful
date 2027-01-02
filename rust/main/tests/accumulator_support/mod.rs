//! Batch functions, recorders and shared scenarios for the accumulator tests.
//! Nothing here sleeps on the wall clock.
#![allow(
    dead_code,
    unused_imports,
    unreachable_pub,
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::missing_panics_doc
)]

use std::{
    fmt,
    future::Future,
    sync::{Arc, mpsc},
    time::Duration,
};

use futures::poll;
use limitful::{
    AccumulatorBuilder, AccumulatorEvent, AsyncAccumulator, Batch, BatchReason, CancellationToken,
    Error, JobOutcome, OverMaxPolicy, Set, Shutdown, Unset, accumulator::Submit,
};
use tokio::{sync::Semaphore, time::Instant};

// `ok` is awaited by the controller tests and unused here.
#[allow(clippy::unused_async)]
#[path = "../common/mod.rs"]
mod common;
mod kept;
pub mod signals;
pub use common::{LateClock, Log, MS, Meter, hold, runtime};
pub use kept::Kept;

/// Runs `test` on a thread of its own and fails it when it has not ended
/// within `seconds` of real time. This is only a guard against a hang, for
/// tests that leave paused time: several runtimes, or several threads.
pub fn limited(seconds: u64, test: impl FnOnce() + Send + 'static) {
    let (done, finished) = mpsc::channel();
    let thread = std::thread::spawn(move || {
        test();
        let _ = done.send(());
    });
    match finished.recv_timeout(Duration::from_secs(seconds)) {
        Ok(()) => thread.join().unwrap(),
        Err(mpsc::RecvTimeoutError::Disconnected) => {
            std::panic::resume_unwind(thread.join().unwrap_err())
        }
        Err(mpsc::RecvTimeoutError::Timeout) => panic!("HUNG: no end within {seconds} s"),
    }
}

/// Waits for `work` for at most a minute of paused time.
pub async fn within<F: Future>(work: F, what: &str) -> F::Output {
    match tokio::time::timeout(Duration::from_secs(60), work).await {
        Ok(output) => output,
        Err(_) => panic!("HUNG: {what}"),
    }
}

/// A task error that is neither `Clone` nor `Default`.
#[derive(Debug, PartialEq, Eq)]
pub struct Boom(pub &'static str);

impl fmt::Display for Boom {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "boom: {}", self.0)
    }
}

impl std::error::Error for Boom {}

pub type Acc = AsyncAccumulator<u32, u32, Boom>;
pub type Builder<B = Unset, W = Unset> = AccumulatorBuilder<u32, u32, Boom, B, W>;
pub type Outcome = Result<u32, Error<Boom>>;

/// How a scenario bounds its batches. WAA-008 runs the size scenarios with a
/// constant weight of 1 and the same number as the weight budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Bound {
    Size,
    UnitWeight,
}

impl Bound {
    pub fn apply<W>(self, builder: Builder<Unset, W>, max: u32) -> Builder<Set, W> {
        match self {
            Self::Size => builder.max_batch_size(max as usize),
            Self::UnitWeight => builder.weigh_by(|_| 1, max, OverMaxPolicy::Reject),
        }
    }

    /// The reason a full batch reports under this bound.
    pub fn full(self) -> BatchReason {
        match self {
            Self::Size => BatchReason::Size,
            Self::UnitWeight => BatchReason::Weight,
        }
    }
}

/// A batch function that doubles its inputs and records what it saw.
#[derive(Clone)]
pub struct Probe {
    /// The inputs of each call, in call order.
    pub seen: Log<Vec<u32>>,
    /// The cancellation token of each call.
    pub tokens: Log<CancellationToken>,
    /// How many calls are inside the batch function at once.
    pub meter: Meter,
    /// Calls that returned.
    pub returned: Log<Vec<u32>>,
    entered: Arc<Semaphore>,
    gate: Option<Arc<Semaphore>>,
}

impl Probe {
    /// Batches return at once.
    pub fn open() -> Self {
        Self::new(None)
    }

    /// Each batch waits inside the function until [`release`](Self::release).
    pub fn gated() -> Self {
        Self::new(Some(Arc::new(Semaphore::new(0))))
    }

    fn new(gate: Option<Arc<Semaphore>>) -> Self {
        Self {
            seen: Log::default(),
            tokens: Log::default(),
            meter: Meter::default(),
            returned: Log::default(),
            entered: Arc::new(Semaphore::new(0)),
            gate,
        }
    }

    /// Waits until one more batch is inside the function.
    pub async fn entered(&self) {
        self.entered.acquire().await.unwrap().forget();
    }

    /// Lets `batches` held calls return.
    pub fn release(&self, batches: usize) {
        self.gate
            .as_ref()
            .expect("a gated probe")
            .add_permits(batches);
    }

    pub async fn call(&self, batch: Batch<u32>) -> Result<Vec<Result<u32, Boom>>, Boom> {
        self.seen.push(batch.to_vec());
        self.tokens.push(batch.cancellation().clone());
        self.entered.add_permits(1);
        let items = batch.into_vec();
        self.meter
            .measure(async {
                if let Some(gate) = &self.gate {
                    gate.acquire().await.unwrap().forget();
                }
            })
            .await;
        self.returned.push(items.clone());
        Ok(items.into_iter().map(|n| Ok(n * 2)).collect())
    }

    pub fn builder(&self) -> Builder {
        let probe = self.clone();
        AsyncAccumulator::builder(move |batch: Batch<u32>| {
            let probe = probe.clone();
            async move { probe.call(batch).await }
        })
    }
}

/// Every event of an accumulator from now on.
pub fn record<I, T, E>(acc: &AsyncAccumulator<I, T, E>) -> Log<AccumulatorEvent> {
    let log = Log::default();
    let sink = log.clone();
    acc.subscribe(move |event| sink.push(event.clone()))
        .detach();
    log
}

pub trait Events {
    fn started(&self) -> Vec<(usize, BatchReason)>;
    fn finished(&self) -> Vec<(String, JobOutcome)>;
    fn terminal(&self) -> usize;
}

impl Events for Log<AccumulatorEvent> {
    /// Size and reason of each started batch.
    fn started(&self) -> Vec<(usize, BatchReason)> {
        let started = |event| match event {
            AccumulatorEvent::BatchStarted { size, reason, .. } => Some((size, reason)),
            _ => None,
        };
        self.all().into_iter().filter_map(started).collect()
    }

    /// The outcome of each finished item, by id.
    fn finished(&self) -> Vec<(String, JobOutcome)> {
        let finished = |event| match event {
            AccumulatorEvent::ItemFinished { job_id, outcome } => {
                Some((job_id.to_string(), outcome))
            }
            _ => None,
        };
        self.all().into_iter().filter_map(finished).collect()
    }

    /// How many items reached a terminal outcome or were refused.
    fn terminal(&self) -> usize {
        let terminal = |event: &AccumulatorEvent| {
            matches!(
                event,
                AccumulatorEvent::ItemFinished { .. } | AccumulatorEvent::ItemRejected { .. }
            )
        };
        self.all().iter().filter(|event| terminal(event)).count()
    }
}

/// Hands each input over now, in order, and returns the pending futures.
pub async fn hand_over(acc: &Acc, inputs: impl IntoIterator<Item = u32>) -> Vec<Kept> {
    let mut pending = Vec::new();
    for input in inputs {
        let mut submit = acc.submit(input);
        assert!(poll!(&mut submit).is_pending(), "item {input} is accepted");
        pending.push(Kept::new(submit));
    }
    pending
}

pub async fn all<F: Future<Output = Outcome>>(pending: Vec<F>) -> Vec<Outcome> {
    futures::future::join_all(pending).await
}

pub fn doubled(inputs: impl IntoIterator<Item = u32>) -> Vec<Outcome> {
    inputs.into_iter().map(|n| Ok(n * 2)).collect()
}

/// AA-003 and AA-017, also run under a unit weight for WAA-008: a batch closes
/// the moment it is full, and never holds more than the bound.
pub async fn closes_when_full_and_never_exceeds(bound: Bound) {
    let probe = Probe::open();
    let acc = bound
        .apply(probe.builder(), 3)
        .accumulation_interval(Duration::from_secs(60))
        .build()
        .unwrap();
    let events = record(&acc);
    let start = Instant::now();
    let pending = hand_over(&acc, 1..=6).await;
    assert_eq!(all(pending).await, doubled(1..=6));
    assert_eq!(probe.seen.all(), [vec![1, 2, 3], vec![4, 5, 6]]);
    assert_eq!(start.elapsed(), Duration::ZERO, "the window never ran");
    assert_eq!(events.started(), [(3, bound.full()), (3, bound.full())]);
}

/// AA-004: a partial batch goes when the window that its first item started ends.
pub async fn a_partial_batch_goes_when_the_window_ends(bound: Bound) {
    let probe = Probe::open();
    let acc = bound
        .apply(probe.builder(), 10)
        .accumulation_interval(20 * MS)
        .build()
        .unwrap();
    let events = record(&acc);
    let start = Instant::now();
    let pending = hand_over(&acc, [1, 2, 3]).await;
    assert_eq!(all(pending).await, doubled([1, 2, 3]));
    assert_eq!(probe.seen.all(), [vec![1, 2, 3]]);
    assert_eq!(start.elapsed(), 20 * MS);
    assert_eq!(events.started(), [(3, BatchReason::Interval)]);
}

/// AA-029: a flush over more than one batch's worth makes full batches and one
/// partial batch, never an oversized one.
pub async fn flush_splits_a_backlog_on_the_bound(bound: Bound) {
    let probe = Probe::gated();
    let acc = bound
        .apply(probe.builder(), 3)
        .accumulation_interval(Duration::from_secs(60))
        .build()
        .unwrap();
    let events = record(&acc);
    // The first batch holds the only batching slot while seven more items queue.
    let first = hand_over(&acc, [1, 2, 3]).await;
    probe.entered().await;
    let backlog = hand_over(&acc, 4..=10).await;
    let mut flushed = Box::pin(acc.flush());
    assert!(poll!(flushed.as_mut()).is_pending());
    probe.release(4);
    assert_eq!(all(first).await, doubled([1, 2, 3]));
    assert_eq!(all(backlog).await, doubled(4..=10));
    flushed.await;
    assert_eq!(
        probe.seen.all(),
        [vec![1, 2, 3], vec![4, 5, 6], vec![7, 8, 9], vec![10]]
    );
    assert_eq!(
        events.started(),
        [
            (3, bound.full()),
            (3, bound.full()),
            (3, bound.full()),
            (1, BatchReason::Flush)
        ]
    );
    assert_eq!(probe.meter.peak(), 1);
}

/// AA-018: a drain flushes what is queued, a partial batch included, and then
/// the accumulator is closed.
pub async fn drain_flushes_the_partial_batch(bound: Bound) {
    let probe = Probe::open();
    let acc = bound
        .apply(probe.builder(), 3)
        .accumulation_interval(Duration::from_secs(60))
        .build()
        .unwrap();
    let events = record(&acc);
    let start = Instant::now();
    let pending = hand_over(&acc, [1, 2]).await;
    acc.close(Shutdown::Drain);
    assert!(matches!(acc.submit(9).await, Err(Error::Closed)));
    assert_eq!(all(pending).await, doubled([1, 2]));
    acc.closed().await;
    assert_eq!(probe.seen.all(), [vec![1, 2]]);
    assert_eq!(events.started(), [(2, BatchReason::Shutdown)]);
    assert_eq!(start.elapsed(), Duration::ZERO);
}
