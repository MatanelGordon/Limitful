//! The three throughput strategies.

use std::{collections::VecDeque, time::Duration};

use tokio::time::Instant;

use super::{credits::nanos, gate::Readiness};
use crate::throughput::{Start, ThroughputStrategy};

/// Distinct start moments a sliding window remembers exactly. Beyond this, old
/// neighbors are merged into the later of the two, which can only delay a start.
const MAX_ENTRIES: usize = 4096;

/// A limit, its period and its strategy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Rule {
    pub(crate) limit: u32,
    pub(crate) per: Duration,
    pub(crate) strategy: ThroughputStrategy,
}

impl Rule {
    /// The most credits that can ever be available at once.
    pub(super) fn max_cost(self) -> u32 {
        self.capacity().unwrap_or(self.limit)
    }

    pub(super) fn is_sliding(self) -> bool {
        self.strategy == ThroughputStrategy::SlidingWindow
    }

    /// A token bucket's capacity.
    pub(super) fn capacity(self) -> Option<u32> {
        match self.strategy {
            ThroughputStrategy::TokenBucket { capacity, .. } => Some(capacity),
            ThroughputStrategy::FixedWindow | ThroughputStrategy::SlidingWindow => None,
        }
    }

    /// How long the rate takes to produce this many credits, rounded up.
    pub(super) fn time_for(self, credits: u32) -> Duration {
        let total = self.per.as_nanos().saturating_mul(u128::from(credits));
        nanos(total.div_ceil(u128::from(self.limit.max(1))))
    }
}

/// What a strategy remembers about past starts.
#[derive(Debug, Clone)]
pub(super) enum Window {
    /// Credits spent since the window's start.
    Fixed {
        start: Instant,
        used: u32,
    },
    Sliding(Log),
    Bucket(Bucket),
}

impl Window {
    pub(super) fn open(rule: Rule, now: Instant) -> Self {
        match rule.strategy {
            ThroughputStrategy::FixedWindow => Self::Fixed {
                start: now,
                used: 0,
            },
            ThroughputStrategy::SlidingWindow => Self::Sliding(Log::default()),
            ThroughputStrategy::TokenBucket { capacity, start } => Self::Bucket(Bucket {
                level: u128::from(start.tokens(capacity)) * rule.per.as_nanos(),
                at: now,
            }),
        }
    }

    /// Forgets what no longer matters. `longest` is the longest period still in use.
    pub(super) fn roll(&mut self, rule: Rule, longest: Duration, now: Instant) {
        match self {
            Self::Fixed { start, used } => {
                let passed = now.saturating_duration_since(*start).as_nanos();
                let per = rule.per.as_nanos().max(1);
                if passed >= per {
                    // Windows stay aligned to the first one, however late this runs.
                    *start = now - nanos(passed % per);
                    *used = 0;
                }
            }
            Self::Sliding(log) => log.forget(longest, now),
            Self::Bucket(bucket) => bucket.refill(rule, now),
        }
    }

    /// `cost` is at most the rule's maximum.
    pub(super) fn readiness(&self, rule: Rule, cost: u32, now: Instant) -> Readiness {
        if self.available(rule, now) >= cost {
            return Readiness::Ready;
        }
        let at = match self {
            Self::Fixed { start, .. } => start.checked_add(rule.per),
            Self::Sliding(log) => log.room_at(rule, cost, now),
            Self::Bucket(bucket) => bucket.holds_at(rule, cost),
        };
        Readiness::from_instant(at)
    }

    pub(super) fn available(&self, rule: Rule, now: Instant) -> u32 {
        match self {
            Self::Fixed { used, .. } => rule.limit.saturating_sub(*used),
            Self::Sliding(log) => rule.limit.saturating_sub(log.spent(rule.per, now)),
            Self::Bucket(bucket) => bucket.tokens(rule),
        }
    }

    pub(super) fn spend(&mut self, rule: Rule, cost: u32, now: Instant) {
        match self {
            Self::Fixed { used, .. } => *used = used.saturating_add(cost),
            Self::Sliding(log) => log.push(now, cost),
            Self::Bucket(bucket) => {
                let spent = u128::from(cost) * rule.per.as_nanos();
                bucket.level = bucket.level.saturating_sub(spent);
            }
        }
    }

    /// The window of a different strategy that takes over at `at`. It starts with
    /// what this one remembers, so a switch is never a fresh allowance.
    pub(super) fn hand_over(&self, old: Rule, new: Rule, at: Instant, now: Instant) -> Self {
        let mut next = Self::open(new, at);
        if let Self::Bucket(bucket) = &mut next {
            bucket.level = 0;
        }
        match self {
            Self::Fixed { used, .. } => next.carry(new, *used, now),
            Self::Sliding(log) => {
                for &(at, cost) in &log.0 {
                    next.carry(new, cost, at);
                }
            }
            Self::Bucket(bucket) => {
                let missing = old.max_cost().saturating_sub(bucket.tokens(old));
                next.carry(new, missing, now);
            }
        }
        next
    }

    /// Counts a start made under the old rule against a window that opens later.
    pub(super) fn carry(&mut self, rule: Rule, cost: u32, at: Instant) {
        match self {
            Self::Fixed { start, used } => {
                // Only starts less than one period before the window count.
                if start.saturating_duration_since(at) < rule.per {
                    *used = used.saturating_add(cost);
                }
            }
            Self::Sliding(log) => log.push(at, cost),
            // It opens empty already.
            Self::Bucket(_) => {}
        }
    }
}

/// Starts in order, as (moment, credits).
#[derive(Debug, Clone, Default)]
pub(super) struct Log(VecDeque<(Instant, u32)>);

impl Log {
    fn push(&mut self, at: Instant, cost: u32) {
        if cost == 0 {
            return;
        }
        if let Some((last, spent)) = self.0.back_mut() {
            if *last >= at {
                *spent = spent.saturating_add(cost);
                return;
            }
        }
        if self.0.len() >= MAX_ENTRIES {
            self.halve();
        }
        self.0.push_back((at, cost));
    }

    /// Merges neighbors, keeping the later moment of each pair.
    fn halve(&mut self) {
        let entries = std::mem::take(&mut self.0);
        let mut entries = entries.into_iter();
        while let Some((at, cost)) = entries.next() {
            self.0.push_back(match entries.next() {
                Some((later, more)) => (later, cost.saturating_add(more)),
                None => (at, cost),
            });
        }
    }

    fn forget(&mut self, longest: Duration, now: Instant) {
        while let Some(&(at, _)) = self.0.front() {
            if now.saturating_duration_since(at) < longest {
                break;
            }
            self.0.pop_front();
        }
    }

    /// Credits spent less than `per` ago.
    fn spent(&self, per: Duration, now: Instant) -> u32 {
        self.0
            .iter()
            .rev()
            .take_while(|(at, _)| now.saturating_duration_since(*at) < per)
            .fold(0, |sum, (_, cost)| sum.saturating_add(*cost))
    }

    /// When enough old starts have left the window to fit `cost`.
    fn room_at(&self, rule: Rule, cost: u32, now: Instant) -> Option<Instant> {
        let allowed = u64::from(rule.limit.saturating_sub(cost));
        let mut spent = 0_u64;
        for &(at, each) in self.0.iter().rev() {
            if now.saturating_duration_since(at) >= rule.per {
                break;
            }
            spent += u64::from(each);
            if spent > allowed {
                return at.checked_add(rule.per);
            }
        }
        Some(now)
    }
}

/// A token bucket.
#[derive(Debug, Clone)]
pub(super) struct Bucket {
    /// Tokens times the period in nanoseconds, so that refill has no remainder:
    /// each nanosecond adds exactly `limit`.
    level: u128,
    /// When `level` was last brought up to date.
    at: Instant,
}

impl Bucket {
    fn refill(&mut self, rule: Rule, now: Instant) {
        let passed = now.saturating_duration_since(self.at).as_nanos();
        let full = u128::from(rule.max_cost()) * rule.per.as_nanos();
        let added = passed.saturating_mul(u128::from(rule.limit));
        self.level = self.level.saturating_add(added).min(full);
        self.at = self.at.max(now);
    }

    fn tokens(&self, rule: Rule) -> u32 {
        u32::try_from(self.level / rule.per.as_nanos().max(1)).unwrap_or(u32::MAX)
    }

    fn holds_at(&self, rule: Rule, cost: u32) -> Option<Instant> {
        let missing = (u128::from(cost) * rule.per.as_nanos()).saturating_sub(self.level);
        let wait = nanos(missing.div_ceil(u128::from(rule.limit.max(1))));
        self.at.checked_add(wait)
    }

    /// Keeps the tokens through a change of rate, period or capacity.
    pub(super) fn change(&mut self, old: Rule, new: Rule, now: Instant) {
        self.refill(old, now);
        let (old_per, new_per) = (old.per.as_nanos().max(1), new.per.as_nanos());
        // Both periods fit 64 bits, so neither product overflows.
        let whole = (self.level / old_per) * new_per;
        let part = (self.level % old_per) * new_per / old_per;
        self.level = (whole + part).min(u128::from(new.max_cost()) * new_per);
    }
}

impl Start {
    fn tokens(self, capacity: u32) -> u32 {
        match self {
            Self::Empty => 0,
            Self::Full => capacity,
            Self::Tokens(tokens) => tokens.min(capacity),
        }
    }
}
