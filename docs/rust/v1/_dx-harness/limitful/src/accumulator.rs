use super::*;

pub struct Batch<I>(Vec<I>);
impl<I> Batch<I> {
    pub fn into_vec(self) -> Vec<I> {
        todo!()
    }
    pub fn cancellation(&self) -> &CancellationToken {
        todo!()
    }
    /// The weights stored at `submit`, summed; `None` for an unweighted accumulator.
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
impl<I: Send + 'static, T: Send + 'static, E: Send + Sync + 'static>
    WeightedAsyncAccumulator<I, T, E>
{
    /// `max_batch_weight` and `over_max` are required named options: `build()`
    /// returns `ConfigError::Missing` without them.
    pub fn builder<Fut>(
        batch: impl Fn(Batch<I>) -> Fut + Send + Sync + 'static,
        weight: impl Fn(&I) -> u32 + Send + Sync + 'static,
    ) -> WeightedBuilder<I, T, E>
    where
        Fut: Future<Output = BatchResult<T, E>> + Send + 'static,
    {
        todo!()
    }
}
macro_rules! accumulator {
    ($handle:ident, $builder:ident) => {
        pub struct $handle<I,T,E>(PhantomData<fn(I,T,E)>);
        impl<I,T,E> Clone for $handle<I,T,E> {
            fn clone(&self) -> Self { todo!() }
        }
        impl<I,T,E> $handle<I,T,E> {
            pub fn submit(&self, input:I) -> Submit<T,E> { todo!() }
            pub fn submit_with(&self, input:I, opts:JobOptions) -> Submit<T,E> { todo!() }
            pub async fn flush(&self) { todo!() }
            lifecycle!(mode);
            observe!(AccumulatorEvent, AccumulatorSnapshot);
        }
        pub struct $builder<I,T,E>(PhantomData<fn(I,T,E)>);
        impl<I,T,E> $builder<I,T,E> {
            options!(max_batch_size: usize, accumulation_interval: Duration, max_queued: usize,
                max_concurrent_batches: usize, overflow: Overflow, pre_admission_timeout: Duration,
                queue_wait_timeout: Duration, item_execution_timeout: Duration, batch_execution_timeout: Duration,
                correlation: Correlation<I,T,E>, controller: impl Controller, clock: impl Clock,
                synchronization: SynchronizationScope, name: impl Into<Arc<str>>,
                on_event: impl Fn(&AccumulatorEvent) + Send + Sync + 'static);
            pub fn compensate<Fut>(
                self, f: impl Fn(Compensation<I,T,E>) -> Fut + Send + Sync + 'static,
            ) -> Self where I: Clone, Fut: Future<Output=Result<(),CompensationError>> + Send + 'static { todo!() }
            pub fn build(self) -> Result<$handle<I,T,E>,ConfigError> { todo!() }
        }
    };
}
accumulator!(AsyncAccumulator, AccumulatorBuilder);
accumulator!(WeightedAsyncAccumulator, WeightedBuilder);
impl<I, T, E> WeightedBuilder<I, T, E> {
    options!(max_batch_weight: u32, over_max: OverMaxPolicy);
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
        error: String,
    },
    Sample {
        queued: usize,
    },
}
pub struct AccumulatorSnapshot {
    pub queued: usize,
    pub current_batch_size: usize,
    pub current_batch_weight: Option<u32>,
    pub in_flight_batches: usize,
    pub listener_panics: u64,
}
