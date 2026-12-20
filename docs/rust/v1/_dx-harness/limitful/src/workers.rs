use super::*;

pub struct SampleContext {
    pub concurrency: usize,
    pub completed_since_last_sample: u64,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartupSampling {
    Immediate,
    Deferred,
}
#[derive(Clone, Copy, Debug)]
pub struct WorkerId(u64);
impl fmt::Display for WorkerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        todo!()
    }
}
pub struct WorkerContext(());
impl WorkerContext {
    pub fn worker_id(&self) -> WorkerId {
        todo!()
    }
}
/// Why a worker stopped looping. It always finished its current invocation first (INV-8).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum StopReason {
    /// Retired because the desired count went down.
    ScaledDown,
    /// The pool closed (`close()` or the last handle dropped).
    Closed,
}
#[non_exhaustive]
#[derive(Debug, Clone)]
pub enum WorkerEvent {
    WorkerStarted {
        worker_id: WorkerId,
    },
    WorkerStopped {
        worker_id: WorkerId,
        reason: StopReason,
    },
    InvocationCompleted {
        worker_id: WorkerId,
        duration: Duration,
    },
    /// The work function returned `Err`; the worker keeps looping.
    InvocationFailed {
        worker_id: WorkerId,
        error: Arc<dyn std::error::Error + Send + Sync>,
    },
    /// The work function panicked; the worker keeps looping. `message` is the
    /// panic payload when it was a string.
    InvocationPanicked {
        worker_id: WorkerId,
        message: Option<String>,
    },
    WorkerCountChanged {
        from: usize,
        to: usize,
        desired: usize,
    },
    Sample {
        working: usize,
    },
}
pub struct WorkersSnapshot {
    pub current_workers: usize,
    pub desired_workers: usize,
    pub working: usize,
    pub completed: u64,
    pub failed: u64,
    pub listener_panics: u64,
}
/// Cheap `Clone` handle. When the last user handle drops, the pool closes (RS-008).
#[derive(Clone)]
#[must_use = "dropping the last ParallelWorkers handle closes the pool"]
pub struct ParallelWorkers(());
impl ParallelWorkers {
    /// `max_workers` is a required named option: `spawn()` returns
    /// `ConfigError::Missing { option: "max_workers" }` without it (D-173, RS-004).
    pub fn builder<Fut, E>(work: impl Fn(WorkerContext) -> Fut + Send + Sync + 'static) -> WorkersBuilder
    where
        Fut: Future<Output = Result<(), E>> + Send + 'static,
        E: std::error::Error + Send + Sync + 'static,
    {
        todo!()
    }
    lifecycle!();
    observe!(WorkerEvent, WorkersSnapshot);
}
pub struct WorkersBuilder(());
impl WorkersBuilder {
    // `sampler` and `adaptive` are mutually exclusive: setting both makes spawn()
    // return ConfigError::Invalid (one capacity seam per pool).
    options!(name: impl Into<Arc<str>>, max_workers: usize, min_workers: usize, max_scaling_delta: usize,
        sample_interval: Duration, startup_sampling: StartupSampling,
        sampler: impl Fn(&SampleContext) -> Option<usize> + Send + Sync + 'static,
        adaptive: AdaptiveCapacityPolicy, clock: impl Clock, synchronization: SynchronizationScope,
        on_event: impl Fn(&WorkerEvent) + Send + Sync + 'static);
    pub fn spawn(self) -> Result<ParallelWorkers, ConfigError> {
        todo!()
    }
}
