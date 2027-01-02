use super::*;

#[derive(Debug, Clone, Copy)]
pub enum OutcomeClass {
    Success,
    Throttled,
    Overloaded,
    TransientFailure,
    CallerError,
    Ignore,
}
#[derive(Default)]
pub struct OutcomeCounts {
    pub throttled: u64,
    pub overloaded: u64,
}
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Safety {
    Absent,
    Fresh { pressure: f64 },
    Stale,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum CapacityReason {
    StaleSignal,
    DownstreamThrottled,
    Steady,
    PolicyFailed,
    SustainedDemand,
    DemandSubsided,
}
#[derive(Debug, PartialEq, Eq)]
pub enum CapacityProposal {
    Keep {
        reason: CapacityReason,
    },
    Nominal {
        reason: CapacityReason,
    },
    Set {
        capacity: usize,
        reason: CapacityReason,
    },
}
pub struct AdaptiveSample {
    pub now: Instant,
    pub nominal: usize,
    pub effective: usize,
    pub minimum: usize,
    pub maximum: usize,
    pub outcomes: OutcomeCounts,
    pub safety: Safety,
}
impl AdaptiveSample {
    pub fn new(now: Instant, nominal: usize, effective: usize, maximum: usize) -> Self {
        todo!()
    }
    options!(with_minimum: usize, with_outcomes: OutcomeCounts, with_safety: Safety);
}
pub struct AdaptiveCapacityPolicy(());
impl AdaptiveCapacityPolicy {
    pub fn from_fn<S: Send + 'static>(
        initial: S,
        f: impl Fn(&S, &AdaptiveSample) -> (S, CapacityProposal) + Send + Sync + 'static,
    ) -> Self {
        todo!()
    }
    options!(minimum: usize, evaluate_every: Duration);
}
pub struct DefaultOverclockPolicy(());
impl DefaultOverclockPolicy {
    pub fn builder(maximum: usize) -> OverclockBuilder {
        todo!()
    }
}
pub struct OverclockBuilder(());
impl OverclockBuilder {
    options!(nominal: usize, minimum: usize, evaluate_every: Duration, enter_after: Duration,
        exit_after: Duration, cooldown: Duration, safety: impl Fn() -> Safety + Send + Sync + 'static);
    pub fn build(self) -> Result<AdaptiveCapacityPolicy, ConfigError> {
        todo!()
    }
}
