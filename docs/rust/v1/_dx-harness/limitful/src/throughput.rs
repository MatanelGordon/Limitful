use super::*;

#[derive(Clone, Debug)]
pub enum ThroughputStrategy {
    FixedWindow,
    SlidingWindow,
    TokenBucket {
        capacity: u32,
        start: Start,
    },
}
/// A token bucket's level at activation.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Start {
    Empty,
    Full,
    Tokens(u32),
}
impl ThroughputStrategy {
    pub fn token_bucket(capacity: u32, start: Start) -> Self {
        todo!()
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pacing {
    Burst,
    Smooth,
}
/// A stored allowance, independent of the strategy. Named fields, as in TypeScript's tagged object.
#[derive(Clone, Debug)]
pub enum Quota {
    /// Changes only through `adjust_quota`.
    Manual { capacity: u32, initial_credits: u32 },
    /// Adds `credits` every `every`, capped at `capacity`.
    Refill { capacity: u32, initial_credits: u32, credits: u32, every: Duration },
    /// Replaces the balance with `credits` every `every`; starts at `credits`.
    Reset { capacity: u32, credits: u32, every: Duration },
}
/// A balance operation; it never changes the configuration generation.
#[derive(Clone, Copy, Debug)]
pub enum QuotaAdjustment {
    /// Adds credits, capped at capacity.
    Add(u32),
    /// Removes exactly this many, or fails with `InsufficientBalance` and changes nothing.
    Subtract(u32),
    /// Removes up to this many, stopping at zero.
    SubtractAtMost(u32),
    /// Replaces the balance, capped at capacity.
    Set(u32),
}
#[derive(Debug)]
#[non_exhaustive]
pub enum QuotaAdjustmentError {
    NoQuota,
    InsufficientBalance { balance: u32 },
    Closed,
}
error_type!(QuotaAdjustmentError);
pub struct ThroughputUpdate(());
impl ThroughputUpdate {
    pub fn new(limit: u32, per: Duration, strategy: ThroughputStrategy) -> Self {
        todo!()
    }
    options!(expected_generation: u64, max_queued: usize, pacing: Pacing,
        minimum_start_spacing: Duration, quota: Quota);
    pub fn without_quota(self) -> Self {
        todo!()
    }
    pub fn without_minimum_start_spacing(self) -> Self {
        todo!()
    }
}
#[derive(Debug)]
#[non_exhaustive]
pub enum UpdateError {
    StaleGeneration { current: u64 },
    Invalid { option: &'static str, reason: String },
    Closed,
}
error_type!(UpdateError);

// Live-update methods live here so the throughput page owns them.
impl ThroughputController {
    pub async fn update(&self, update: ThroughputUpdate) -> Result<u64, UpdateError> {
        todo!()
    }
    /// Applies at once and wakes the scheduler; returns the new balance.
    pub async fn adjust_quota(&self, adjustment: QuotaAdjustment) -> Result<u32, QuotaAdjustmentError> {
        todo!()
    }
}
