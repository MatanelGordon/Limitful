use super::*;

#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum ProbeFailureKind {
    /// The read ran past `refresh_timeout` and was dropped.
    TimedOut,
    /// The read returned `Err`; the cause is kept and is `ProbeFailure::source()`.
    Failed(Arc<dyn std::error::Error + Send + Sync>),
}
#[derive(Clone, Debug)]
pub struct ProbeFailure {
    pub kind: ProbeFailureKind,
}
impl fmt::Display for ProbeFailure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        todo!()
    }
}
impl std::error::Error for ProbeFailure {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        todo!()
    }
}
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum ProbeEvent {
    Refreshed {
        probe_id: Arc<str>,
        occurred_at: Instant,
        duration: Duration,
        generation: u64,
    },
    RefreshFailed {
        probe_id: Arc<str>,
        occurred_at: Instant,
        failure: ProbeFailure,
    },
    BecameStale {
        probe_id: Arc<str>,
        occurred_at: Instant,
    },
}
#[derive(Clone)]
pub struct ProbeSnapshot<T> {
    pub value: Option<T>,
    pub last_successful_at: Option<Instant>,
    pub last_attempt_at: Option<Instant>,
    pub last_failure: Option<ProbeFailure>,
    pub is_fresh: bool,
    pub generation: u64,
    pub listener_panics: u64,
}
impl<T> ProbeSnapshot<T> {
    pub fn fresh_value(&self) -> Option<&T> {
        todo!()
    }
}
/// Cheap `Clone` handle. When the last user handle drops, the probe closes (RS-008).
#[derive(Clone)]
#[must_use = "dropping the last Probe handle closes the probe"]
pub struct Probe<T>(PhantomData<T>);
impl<T: Clone + Send + Sync + 'static> Probe<T> {
    pub fn builder<Fut, E>(
        read: impl Fn() -> Fut + Send + Sync + 'static,
        every: Duration,
    ) -> ProbeBuilder<T>
    where
        Fut: Future<Output = Result<T, E>> + Send + 'static,
        E: std::error::Error + Send + Sync + 'static,
    {
        todo!()
    }
    pub fn current(&self) -> Option<T> {
        todo!()
    }
    pub fn snapshot(&self) -> ProbeSnapshot<T> {
        todo!()
    }
    /// Latest-snapshot channel (RS-013). Clone what you need out of a `borrow()`
    /// before any `.await`: an outstanding borrow blocks the next publish.
    pub fn watch(&self) -> tokio::sync::watch::Receiver<ProbeSnapshot<T>> {
        todo!()
    }
    /// Lifecycle events, like every other utility's `subscribe` (RS-010).
    pub fn subscribe(&self, f: impl Fn(&ProbeEvent) + Send + Sync + 'static) -> Subscription {
        todo!()
    }
    pub async fn refresh(&self) -> Result<T, ProbeFailure> {
        todo!()
    }
    lifecycle!();
}
pub struct ProbeBuilder<T>(PhantomData<T>);
impl<T> ProbeBuilder<T> {
    options!(fresh_for: Duration, refresh_timeout: Duration,
        scheduler: &ProbeScheduler, clock: impl Clock, name: impl Into<Arc<str>>,
        on_event: impl Fn(&ProbeEvent) + Send + Sync + 'static);
    pub fn spawn(self) -> Result<Probe<T>, ConfigError> {
        todo!()
    }
}
#[derive(Clone)]
#[must_use = "dropping the last ProbeScheduler handle closes the scheduler"]
pub struct ProbeScheduler(());
impl ProbeScheduler {
    pub fn builder() -> SchedulerBuilder {
        todo!()
    }
    lifecycle!();
}
pub struct SchedulerBuilder(());
impl SchedulerBuilder {
    options!(max_concurrent_refreshes: usize, clock: impl Clock);
    pub fn spawn(self) -> Result<ProbeScheduler, ConfigError> {
        todo!()
    }
}
