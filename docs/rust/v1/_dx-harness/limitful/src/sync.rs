use super::*;

/// Capability names are the TypeScript contract names in `PascalCase`
/// (`"atomic-concurrency-claim"` -> `AtomicConcurrencyClaim`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Capability {
    Membership,
    AtomicConcurrencyClaim,
    AtomicGroupedClaim,
    AtomicThroughputReservation,
    Leases,
    IdempotentIdentities,
    AuthoritativeTime,
    ConfigurationEpoch,
    HealthAndDegradation,
}
/// A small `Copy` set of capabilities (a bitset): checking it at `build()` allocates nothing.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Capabilities(u16);
impl Capabilities {
    pub const fn empty() -> Self {
        Self(0)
    }
    pub fn contains(self, capability: Capability) -> bool {
        todo!()
    }
    pub fn with(self, capability: Capability) -> Self {
        todo!()
    }
    /// The capabilities in `required` that `self` lacks, for error messages.
    pub fn missing(self, required: Capabilities) -> impl Iterator<Item = Capability> {
        std::iter::empty()
    }
    pub fn iter(self) -> impl Iterator<Item = Capability> {
        std::iter::empty()
    }
}
impl FromIterator<Capability> for Capabilities {
    fn from_iter<I: IntoIterator<Item = Capability>>(iter: I) -> Self {
        todo!()
    }
}
impl<const N: usize> From<[Capability; N]> for Capabilities {
    fn from(capabilities: [Capability; N]) -> Self {
        todo!()
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SynchronizationMode {
    Accurate,
    Loose,
}
/// Built by Limitful from scope, instance incarnation, controller, job, and reservation.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ClaimId(String);
impl ClaimId {
    pub fn as_str(&self) -> &str {
        todo!()
    }
}
impl fmt::Display for ClaimId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        todo!()
    }
}
/// Only permission crosses the boundary: never the payload or the function.
#[derive(Clone, Debug)]
pub struct ClaimRequest {
    pub claim_id: ClaimId,
    pub kind: ClaimKind,
}
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum ClaimKind {
    Concurrency {
        limit: usize,
    },
    Grouped {
        group: String,
        group_limit: usize,
        global_limit: Option<usize>,
    },
    Throughput {
        cost: u32,
        limit: u32,
        per: Duration,
        strategy: ThroughputStrategy,
        epoch: u64,
    },
}
#[derive(Clone, Debug)]
pub struct Claim {
    pub claim_id: ClaimId,
}
impl Claim {
    pub fn new(id: ClaimId) -> Self {
        todo!()
    }
}
#[derive(Debug)]
pub enum ClaimDecision {
    Granted(Claim),
    /// No room now. The job keeps its queue position; Limitful asks again at
    /// `retry_at` when the provider knows it (throughput: the next eligible
    /// instant), otherwise after a local release in the scope or a capped backoff.
    Denied { retry_at: Option<Instant> },
}
#[derive(Debug)]
#[non_exhaustive]
pub enum SyncError {
    Unavailable(Box<dyn std::error::Error + Send + Sync>),
    TimedOut,
}
error_type!(SyncError);
/// What a provider reports about its backend; controllers turn it into a local share.
#[derive(Clone, Debug)]
pub enum ProviderHealth {
    Healthy { members: usize },
    Degraded { last_known_members: Option<usize> },
}
impl ProviderHealth {
    pub fn last_known_members(&self) -> Option<usize> {
        todo!()
    }
}
/// What a controller's snapshot reports about its own scope.
#[derive(Clone, Debug)]
pub enum SyncHealth {
    Healthy { members: usize },
    Degraded { local_share: usize },
}
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum SynchronizationEvent {
    /// From a synchronizer, per scope.
    Degraded { scope: String, local_share: usize },
    /// From a synchronizer, per scope.
    Recovered { scope: String, members: usize },
    /// From the healthcheck.
    PeerEvicted { instance: String },
    /// From the healthcheck.
    MembershipChanged { members: usize },
}
pub trait SynchronizationProvider: Send + Sync + 'static {
    fn mode(&self) -> SynchronizationMode;
    fn capabilities(&self, scope: &str) -> Capabilities;
    fn claim<'a>(
        &'a self,
        scope: &'a str,
        request: ClaimRequest,
    ) -> BoxFuture<'a, Result<ClaimDecision, SyncError>>;
    fn release<'a>(&'a self, scope: &'a str, claim: Claim) -> BoxFuture<'a, Result<(), SyncError>>;
    fn health(&self) -> ProviderHealth;
}
#[derive(Clone)]
pub struct SynchronizationScope(());
impl SynchronizationScope {
    pub fn new(provider: Arc<dyn SynchronizationProvider>, name: impl Into<String>) -> Self {
        todo!()
    }
    pub fn name(&self) -> &str {
        todo!()
    }
    pub fn capabilities(&self) -> Capabilities {
        todo!()
    }
}
#[derive(Clone)]
pub struct InMemorySynchronization(());
impl InMemorySynchronization {
    pub fn new() -> Self {
        todo!()
    }
    pub fn scope(&self, name: impl Into<String>) -> SynchronizationScope {
        todo!()
    }
    lifecycle!();
    pub fn subscribe(
        &self,
        f: impl Fn(&SynchronizationEvent) + Send + Sync + 'static,
    ) -> Subscription {
        todo!()
    }
}
impl SynchronizationProvider for InMemorySynchronization {
    fn mode(&self) -> SynchronizationMode {
        todo!()
    }
    fn capabilities(&self, scope: &str) -> Capabilities {
        todo!()
    }
    fn claim<'a>(
        &'a self,
        scope: &'a str,
        request: ClaimRequest,
    ) -> BoxFuture<'a, Result<ClaimDecision, SyncError>> {
        todo!()
    }
    fn release<'a>(&'a self, scope: &'a str, claim: Claim) -> BoxFuture<'a, Result<(), SyncError>> {
        todo!()
    }
    fn health(&self) -> ProviderHealth {
        todo!()
    }
}
