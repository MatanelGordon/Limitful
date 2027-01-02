use super::*;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ControllerState {
    Created,
    Running,
    Draining,
    Cancelling,
    Closed,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum RejectReason {
    QueueFull,
    WaitingRoomFull,
    DeadlineUnreachable,
    AlreadyQueued,
    InvalidJobOptions,
    Closed,
    UnmatchedGroup,
    GroupCapacityReached,
    InvalidGroupConfiguration,
}
#[derive(Clone, Debug)]
pub enum CancelCause {
    Caller,
    Shutdown,
}
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum JobOutcome {
    Succeeded,
    Failed,
    Panicked,
    Cancelled {
        stage: CancelStage,
        cause: CancelCause,
    },
    TimedOut {
        stage: TimeoutStage,
    },
}
macro_rules! controller_events {
    ($($variant:ident { $($field:ident: $ty:ty),* }),* $(,)?) => {
        #[derive(Clone, Debug)]
        #[non_exhaustive]
        pub enum ControllerEvent {
            $($variant { controller_id: Arc<str>, occurred_at: Instant, $($field: $ty),* }),*
        }
        impl ControllerEvent {
            pub fn controller_id(&self) -> &str {
                todo!()
            }
            pub fn occurred_at(&self) -> Instant {
                todo!()
            }
        }
    };
}
controller_events! {
    JobQueued { task_name: Option<Arc<str>>, group: Option<Arc<str>>, job_id: JobId, queue_depth: usize },
    JobStarted { task_name: Option<Arc<str>>, group: Option<Arc<str>>, job_id: JobId, queued_for: Duration },
    JobFinished { task_name: Option<Arc<str>>, group: Option<Arc<str>>, job_id: JobId, outcome: JobOutcome, duration: Duration },
    JobRejected { task_name: Option<Arc<str>>, group: Option<Arc<str>>, job_id: JobId, reason: RejectReason },
    CallCoalesced { task_name: Option<Arc<str>>, group: Option<Arc<str>>, job_id: JobId, caller_id: JobId },
    CreditsSpent { group: Option<Arc<str>>, cost: u32, remaining: Option<u32> },
    EligibilityDelayed { group: Option<Arc<str>>, until: Instant },
    QuotaAdjusted { balance: u32 },
    ConfigurationUpdated { from_generation: u64, to_generation: u64 },
    EffectiveConcurrencyChanged { from: usize, to: usize, reason: CapacityReason },
    GroupCreated { group: String, policy: GroupPolicy },
    GroupEvicted { group: String, idle_for: Duration },
    GroupCapacityReached { group: String, active_groups: usize },
    ControllerStateChanged { from: ControllerState, to: ControllerState },
    Sample { queued: usize, in_flight: usize },
}

pub struct Totals {
    pub rejected: u64,
}
pub struct RateSnapshot {
    pub state: ControllerState,
    pub concurrency: usize,
    pub effective_concurrency: usize,
    pub in_flight: usize,
    pub queued: usize,
    pub waiting_for_queue: usize,
    pub totals: Totals,
    pub synchronization: Option<sync::SyncHealth>,
    pub listener_panics: u64,
}
pub struct ThroughputSnapshot {
    pub limit: u32,
    pub effective_limit: u32,
    pub per: Duration,
    pub strategy: ThroughputStrategy,
    pub credits_available: u32,
    pub quota_balance: Option<u32>,
    pub next_eligible_in: Option<Duration>,
    pub queued: usize,
    pub generation: u64,
    pub listener_panics: u64,
}
pub struct GroupSnapshot {
    pub concurrency: Option<usize>,
    pub in_flight: usize,
    pub queued: usize,
    pub waiting_for_queue: usize,
    pub listener_panics: u64,
}
#[non_exhaustive]
pub enum AggregateExposure {
    Bounded(usize),
    Computed(usize),
    Unbounded,
}
pub struct DynamicSnapshot {
    pub state: ControllerState,
    pub active_groups: usize,
    pub rate_groups: usize,
    pub throughput_groups: usize,
    pub high_water_mark: usize,
    pub evictions: u64,
    pub refusals: u64,
    pub exposure: AggregateExposure,
    pub listener_panics: u64,
}
