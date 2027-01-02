use super::*;
use std::hash::Hash;

/// What a `concurrency_sampler` sees at each sample.
pub struct SampleContext {
    pub concurrency: usize,
    pub effective_concurrency: usize,
    pub in_flight: usize,
    pub queued: usize,
    pub completed_since_last_sample: u64,
}

/// The work of one call of a wrapped function.
pub struct Call<I, F, Fut>(PhantomData<(I, F, Fut)>);
impl<I, F: Fn(I) -> Fut, Fut: Future> Future for Call<I, F, Fut> {
    type Output = Fut::Output;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        todo!()
    }
}

#[must_use]
pub struct Run<F>(PhantomData<F>);
impl<F: Future<Output = Result<T, E>>, T, E> Future for Run<F> {
    type Output = Result<T, Error<E>>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        todo!()
    }
}
result_future!(JobHandle);
impl<T, E> JobHandle<T, E> {
    pub fn cancel(&self) {
        todo!()
    }
    pub fn detach(self) {
        todo!()
    }
    pub fn is_finished(&self) -> bool {
        todo!()
    }
}

/// Duplicate-policy marker: no `deduplicate_by` yet, so `share_job_by` is available.
pub struct Plain;
/// Duplicate-policy marker: `deduplicate_by` was set, so `share_job_by` is not (D-244).
pub struct Deduplicating;

pub struct Controlled<I, F, D = Plain>(PhantomData<(fn(I), D)>, Arc<F>);
impl<I, F, D> Clone for Controlled<I, F, D> {
    fn clone(&self) -> Self {
        todo!()
    }
}
impl<I, F, Fut, T, E> Controlled<I, F, Plain>
where
    F: Fn(I) -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    /// Rejects a duplicate while the first is queued (D-184).
    pub fn deduplicate_by(
        self,
        key: impl Fn(&I) -> String + Send + Sync + 'static,
    ) -> Controlled<I, F, Deduplicating> {
        todo!()
    }
    /// Attaches a duplicate to the queued or running job (D-244). The shared job
    /// runs as a task, so the function, its future, and the value must be shareable.
    pub fn share_job_by(self, key: impl Fn(&I) -> String + Send + Sync + 'static) -> Coalesced<I, F>
    where
        F: Send + Sync + 'static,
        I: Send + 'static,
        Fut: Send + 'static,
        T: Clone + Send + Sync + 'static,
        E: Send + Sync + 'static,
    {
        todo!()
    }
}
impl<I, F, D, Fut, T, E> Controlled<I, F, D>
where
    F: Fn(I) -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    options!(name: impl Into<Arc<str>>,
        classify: impl Fn(&Result<T, E>) -> OutcomeClass + Send + Sync + 'static);
    pub fn call(&self, input: I) -> Run<Call<I, F, Fut>> {
        todo!()
    }
    pub fn call_with(&self, input: I, options: JobOptions) -> Run<Call<I, F, Fut>> {
        todo!()
    }
    pub fn spawn(&self, input: I) -> JobHandle<T, E>
    where
        I: Send + 'static,
        F: Send + Sync + 'static,
        Fut: Send + 'static,
        T: Send + 'static,
        E: Send + 'static,
    {
        todo!()
    }
    pub fn spawn_with(&self, input: I, options: JobOptions) -> JobHandle<T, E>
    where
        I: Send + 'static,
        F: Send + Sync + 'static,
        Fut: Send + 'static,
        T: Send + 'static,
        E: Send + 'static,
    {
        todo!()
    }
}

/// A wrapper whose identical concurrent calls share one job (D-244, RS-021).
pub struct Coalesced<I, F>(PhantomData<fn(I)>, Arc<F>);
impl<I, F> Clone for Coalesced<I, F> {
    fn clone(&self) -> Self {
        todo!()
    }
}
impl<I, F, Fut, T, E> Coalesced<I, F>
where
    F: Fn(I) -> Fut + Send + Sync + 'static,
    I: Send + 'static,
    Fut: Future<Output = Result<T, E>> + Send + 'static,
    T: Clone + Send + Sync + 'static,
    E: Send + Sync + 'static,
{
    options!(name: impl Into<Arc<str>>,
        classify: impl Fn(&Result<T, E>) -> OutcomeClass + Send + Sync + 'static);
    pub fn call(&self, input: I) -> CoalescedCall<T, E> {
        todo!()
    }
    /// `deadline`, `id` and `cancellation` belong to this caller (D-252);
    /// `priority` and `cost` resolve to `Err(Error::InvalidJobOptions { .. })`.
    pub fn call_with(&self, input: I, options: JobOptions) -> CoalescedCall<T, E> {
        todo!()
    }
}
/// One caller's view of a shared job. Dropping it detaches this caller only.
#[must_use]
pub struct CoalescedCall<T, E>(PhantomData<Result<T, E>>);
impl<T, E> Future for CoalescedCall<T, E> {
    type Output = Result<T, Error<Arc<E>>>;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        todo!()
    }
}

// RS-018 requires the same methods generically and without importing Controller.
macro_rules! admission {
    ($v:vis fn) => {
        $v fn run<F: Future<Output = Result<T,E>>, T,E>(&self, work:F) -> Run<F> { todo!() }
        $v fn run_with<F: Future<Output = Result<T,E>>, T,E>(&self, opts: JobOptions, work:F) -> Run<F> { todo!() }
        $v fn spawn<F,T,E>(&self, work:F) -> JobHandle<T,E>
            where F: Future<Output=Result<T,E>> + Send + 'static, T: Send + 'static, E: Send + 'static { todo!() }
        $v fn spawn_with<F,T,E>(&self, opts:JobOptions, work:F) -> JobHandle<T,E>
            where F: Future<Output=Result<T,E>> + Send + 'static, T: Send + 'static, E: Send + 'static { todo!() }
        $v fn wrap<I,F,Fut,T,E>(&self, f:F) -> Controlled<I,F>
            where F: Fn(I) -> Fut, Fut: Future<Output=Result<T,E>> { todo!() }
        $v fn can_start_now(&self, opts:&JobOptions) -> bool { todo!() }
        $v fn estimated_start_at(&self, opts:&JobOptions) -> Option<StartEstimate> { todo!() }
    };
}
mod sealed {
    pub trait Sealed {}
}
pub trait Controller: sealed::Sealed + Clone + Send + Sync + 'static {
    admission!(fn);
}
macro_rules! queue {
    () => { options!(overflow: Overflow, pre_admission_timeout: Duration,
        queue_wait_timeout: Duration, execution_timeout: Duration); };
}
macro_rules! policy {
    () => {
        queue!();
        options!(graceful_shutdown_period: Duration, adaptive: AdaptiveCapacityPolicy, clock: impl Clock,
            synchronization: SynchronizationScope);
    };
}
macro_rules! identity {
    () => { options!(name: impl Into<Arc<str>>, on_event: impl Fn(&ControllerEvent) + Send + Sync + 'static); };
}
macro_rules! throughput_options {
    () => { options!(pacing: Pacing, minimum_start_spacing: Duration, quota: Quota); };
}

#[derive(Clone)]
pub struct RateController(());
impl sealed::Sealed for RateController {}
impl Controller for RateController {}
impl RateController {
    pub fn builder(concurrency: usize) -> RateBuilder {
        todo!()
    }
    admission!(pub fn);
    observe!(ControllerEvent, RateSnapshot);
    lifecycle!(mode);
}
pub struct RateBuilder(());
impl RateBuilder {
    options!(max_queued: usize);
    policy!();
    identity!();
    options!(concurrency_sampler: impl Fn(&SampleContext) -> Option<usize> + Send + Sync + 'static,
        sample_interval: Duration, max_scaling_delta: usize);
    pub fn build(self) -> Result<RateController, ConfigError> {
        todo!()
    }
}

#[derive(Clone)]
pub struct ThroughputController(());
impl sealed::Sealed for ThroughputController {}
impl Controller for ThroughputController {}
impl ThroughputController {
    pub fn builder(limit: u32, per: Duration, strategy: ThroughputStrategy) -> ThroughputBuilder {
        todo!()
    }
    admission!(pub fn);
    observe!(ControllerEvent, ThroughputSnapshot);
    lifecycle!(mode);
}
pub struct ThroughputBuilder(());
impl ThroughputBuilder {
    options!(max_queued: usize);
    policy!();
    identity!();
    throughput_options!();
    pub fn build(self) -> Result<ThroughputController, ConfigError> {
        todo!()
    }
}

macro_rules! groups {
    ($owner:ident, $handle:ident, $key:ident, $bound:path, $snapshot:ty) => {
        #[derive(Clone)]
        pub struct $owner<$key>(PhantomData<$key>);
        impl<$key: $bound> $owner<$key> {
            pub fn group(&self, key: $key) -> $handle<$key> { todo!() }
            pub fn run<F: Future<Output=Result<T,E>>,T,E>(&self, key: $key, work: F) -> Run<F> { todo!() }
            pub fn run_with<F: Future<Output=Result<T,E>>,T,E>(&self, key: $key, opts: JobOptions, work: F) -> Run<F> { todo!() }
            observe!(ControllerEvent, $snapshot);
            lifecycle!(mode);
        }
        #[derive(Clone)]
        pub struct $handle<$key>(PhantomData<$key>);
        impl<$key: $bound> sealed::Sealed for $handle<$key> {}
        impl<$key: $bound> Controller for $handle<$key> {}
        // A group handle admits work and reads its own group; shutdown and events
        // belong to the owning controller (per-group drain is an open item).
        impl<$key: $bound> $handle<$key> {
            admission!(pub fn);
            pub fn snapshot(&self) -> GroupSnapshot { todo!() }
        }
    };
}
pub trait DynamicKey: Clone + Eq + Hash + fmt::Display + Send + Sync + 'static {}
impl<K: Clone + Eq + Hash + fmt::Display + Send + Sync + 'static> DynamicKey for K {}
groups!(
    DynamicGroupController,
    DynamicGroup,
    K,
    DynamicKey,
    DynamicSnapshot
);

impl<K: DynamicKey> DynamicGroupController<K> {
    pub fn builder<P: Into<GroupPolicy>>(
        configure_group: impl Fn(&K) -> P + Send + Sync + 'static,
    ) -> DynamicBuilder<K> {
        todo!()
    }
}
/// `build()` exists only once both required options are set (D-254).
pub struct DynamicBuilder<K, Ttl = Unset, Max = Unset>(PhantomData<(K, Ttl, Max)>);
impl<K: DynamicKey, Ttl, Max> DynamicBuilder<K, Ttl, Max> {
    identity!();
    options!(global_concurrency: usize, clock: impl Clock);
    pub fn idle_time_to_live(self, value: Duration) -> DynamicBuilder<K, Set, Max> {
        todo!()
    }
    pub fn max_active_groups(self, value: usize) -> DynamicBuilder<K, Ttl, Set> {
        todo!()
    }
}
impl<K: DynamicKey> DynamicBuilder<K, Set, Set> {
    pub fn build(self) -> Result<DynamicGroupController<K>, ConfigError> {
        todo!()
    }
}
#[derive(Debug, Clone)]
pub struct GroupPolicy(());
impl GroupPolicy {
    pub fn rate(concurrency: usize) -> RateGroup {
        todo!()
    }
    pub fn throughput(limit: u32, per: Duration, strategy: ThroughputStrategy) -> ThroughputGroup {
        todo!()
    }
    pub fn reject() -> Self {
        todo!()
    }
}
/// A group policy converts and builds only after `max_queued` (D-246).
pub struct RateGroup<Queue = Unset>(PhantomData<Queue>);
impl<Queue> RateGroup<Queue> {
    policy!();
    pub fn max_queued(self, value: usize) -> RateGroup<Set> {
        todo!()
    }
}
impl RateGroup<Set> {
    pub fn build(self) -> Result<GroupPolicy, ConfigError> {
        todo!()
    }
}
impl From<RateGroup<Set>> for GroupPolicy {
    fn from(group: RateGroup<Set>) -> Self {
        todo!()
    }
}
pub struct ThroughputGroup<Queue = Unset>(PhantomData<Queue>);
impl<Queue> ThroughputGroup<Queue> {
    policy!();
    throughput_options!();
    pub fn max_queued(self, value: usize) -> ThroughputGroup<Set> {
        todo!()
    }
}
impl ThroughputGroup<Set> {
    pub fn build(self) -> Result<GroupPolicy, ConfigError> {
        todo!()
    }
}
impl From<ThroughputGroup<Set>> for GroupPolicy {
    fn from(group: ThroughputGroup<Set>) -> Self {
        todo!()
    }
}
