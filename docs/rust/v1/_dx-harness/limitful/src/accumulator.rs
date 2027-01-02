use super::*;

pub struct Batch<I>(Vec<I>);
impl<I> Batch<I> {
    pub fn into_vec(self) -> Vec<I> {
        todo!()
    }
    pub fn cancellation(&self) -> &CancellationToken {
        todo!()
    }
    /// The weights stored at `submit`, summed; `None` without `weigh_by`.
    pub fn total_weight(&self) -> Option<u32> {
        todo!()
    }
}
impl<I> std::ops::Deref for Batch<I> {
    type Target = [I];
    fn deref(&self) -> &[I] {
        todo!()
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OverMaxPolicy {
    Reject,
    RunAlone,
}
pub struct Correlation<I, T, E>(PhantomData<fn(I, T, E)>);
impl<I, T, E> Correlation<I, T, E> {
    pub fn positional() -> Self {
        todo!()
    }
    pub fn positional_lenient() -> Self {
        todo!()
    }
    pub fn keyed(
        input_key: impl Fn(&I) -> String + Send + Sync + 'static,
        output_key: impl Fn(&Result<T, E>) -> String + Send + Sync + 'static,
    ) -> Self {
        todo!()
    }
}
/// Owned by the compensation future. Contains only the affected items.
pub struct Compensation<I, T, E> {
    pub batch_id: String,
    pub reason: CompensationReason,
    pub affected: Vec<Affected<I, T, E>>,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum CompensationReason {
    CallersGaveUp,
    BatchTimedOut,
    InstanceCancelled,
}
pub struct Affected<I, T, E> {
    pub job_id: JobId,
    pub input: I,
    pub outcome: ItemOutcome<T, E>,
}
#[non_exhaustive]
pub enum ItemOutcome<T, E> {
    Completed(Result<T, E>),
    /// The whole batch failed: the one error every caller of the batch received.
    BatchFailed(Arc<E>),
    NoResult,
}
pub type CompensationError = Box<dyn std::error::Error + Send + Sync>;

result_future!(Submit);
type BatchResult<T, E> = Result<Vec<Result<T, E>>, E>;
impl<I: Send + 'static, T: Send + 'static, E: Send + Sync + 'static> AsyncAccumulator<I, T, E> {
    pub fn builder<Fut>(
        batch: impl Fn(Batch<I>) -> Fut + Send + Sync + 'static,
    ) -> AccumulatorBuilder<I, T, E>
    where
        Fut: Future<Output = BatchResult<T, E>> + Send + 'static,
    {
        todo!()
    }
}
pub struct AsyncAccumulator<I, T, E>(PhantomData<fn(I, T, E)>);
impl<I, T, E> Clone for AsyncAccumulator<I, T, E> {
    fn clone(&self) -> Self {
        todo!()
    }
}
impl<I, T, E> AsyncAccumulator<I, T, E> {
    pub fn submit(&self, input: I) -> Submit<T, E> {
        todo!()
    }
    pub fn submit_with(&self, input: I, opts: JobOptions) -> Submit<T, E> {
        todo!()
    }
    pub async fn flush(&self) {
        todo!()
    }
    lifecycle!(mode);
    observe!(AccumulatorEvent, AccumulatorSnapshot);
}
/// `build()` exists only once a batch bound (`max_batch_size` or `weigh_by`) and
/// `accumulation_interval` are set (D-254).
pub struct AccumulatorBuilder<I, T, E, Bound = Unset, Interval = Unset>(
    PhantomData<(fn(I, T, E), Bound, Interval)>,
);
impl<I, T, E, Bound, Interval> AccumulatorBuilder<I, T, E, Bound, Interval> {
    options!(max_queued: usize, max_concurrent_batches: usize, overflow: Overflow,
        pre_admission_timeout: Duration, queue_wait_timeout: Duration, item_execution_timeout: Duration,
        batch_execution_timeout: Duration, correlation: Correlation<I,T,E>, controller: impl Controller,
        clock: impl Clock, synchronization: SynchronizationScope, name: impl Into<Arc<str>>,
        on_event: impl Fn(&AccumulatorEvent) + Send + Sync + 'static);
    pub fn max_batch_size(self, value: usize) -> AccumulatorBuilder<I, T, E, Set, Interval> {
        todo!()
    }
    /// Close batches on a weight budget (tokens, bytes, rows). The weight function,
    /// the budget, and the over-max policy are given together, so none can be missing.
    pub fn weigh_by(
        self,
        weight: impl Fn(&I) -> u32 + Send + Sync + 'static,
        max_batch_weight: u32,
        over_max: OverMaxPolicy,
    ) -> AccumulatorBuilder<I, T, E, Set, Interval> {
        todo!()
    }
    pub fn accumulation_interval(
        self,
        value: Duration,
    ) -> AccumulatorBuilder<I, T, E, Bound, Set> {
        todo!()
    }
    pub fn compensate<Fut>(
        self,
        f: impl Fn(Compensation<I, T, E>) -> Fut + Send + Sync + 'static,
    ) -> Self
    where
        I: Clone,
        Fut: Future<Output = Result<(), CompensationError>> + Send + 'static,
    {
        todo!()
    }
}
impl<I, T, E> AccumulatorBuilder<I, T, E, Set, Set> {
    pub fn build(self) -> Result<AsyncAccumulator<I, T, E>, ConfigError> {
        todo!()
    }
}

#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum BatchReason {
    Size,
    Weight,
    Interval,
    Flush,
    Shutdown,
}
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum AccumulatorEvent {
    BatchStarted {
        batch_id: String,
        size: usize,
        reason: BatchReason,
    },
    BatchFinished {
        batch_id: String,
        ok: bool,
        duration: Duration,
    },
    BatchExceeded {
        weight: Option<u32>,
        carried_over: JobId,
    },
    MaxBatch {
        weight: Option<u32>,
        size: usize,
    },
    ItemFinished {
        job_id: JobId,
        outcome: JobOutcome,
    },
    ItemRejected {
        job_id: JobId,
        reason: RejectReason,
    },
    CompensationFailed {
        batch_id: String,
        job_ids: Vec<JobId>,
        error: String,
    },
    Sample {
        queued: usize,
    },
}
pub struct AccumulatorSnapshot {
    pub queued: usize,
    pub queued_weight: Option<u64>,
    pub current_batch_size: usize,
    pub current_batch_weight: Option<u32>,
    pub in_flight_batches: usize,
    pub listener_panics: u64,
}
