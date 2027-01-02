//! The three throughput strategies.

use std::{collections::VecDeque, time::Duration};

use tokio::time::Instant;

use super::{credits::nanos, gate::Readiness};
use crate::throughput::{Start, ThroughputStrategy};

/// Distinct start moments a sliding window remembers exactly. A busier window
/// remembers each further start one step late at most, a step being its period
/// divided by this. That can only delay the starts after it.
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

    /// The most credits a sliding window lets start in a span of this length,
    /// both ends included: its limit in each period begun.
    fn most_within(self, span: Duration) -> u32 {
        let periods = span.as_nanos() / self.per.as_nanos().max(1) + 1;
        u32::try_from(periods.saturating_mul(u128::from(self.limit))).unwrap_or(u32::MAX)
    }
}

/// How far back the rule in force accounts for the starts.
#[derive(Debug, Clone, Copy)]
pub(super) struct Reign {
    /// Since when the rule has decided every start.
    pub(super) since: Instant,
    /// Whether it is the first rule: nothing started before it.
    pub(super) first: bool,
}

/// Credits that a window counts when nobody knows how many there were: no
/// limit has room beside them, also not one raised later.
const UNKNOWN: u32 = u32::MAX;

/// What a strategy remembers about past starts.
#[derive(Debug, Clone)]
pub(super) enum Window {
    Fixed {
        start: Instant,
        /// Credits spent since the window's start.
        used: u32,
        /// Credits spent before the first window opened that count against it.
        /// A later switch does not hand them on: they are part of what it
        /// assumes about the rules before this one.
        carried: u32,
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
                carried: 0,
            },
            ThroughputStrategy::SlidingWindow => Self::Sliding(Log::new(rule.per)),
            ThroughputStrategy::TokenBucket { capacity, start } => Self::Bucket(Bucket {
                level: u128::from(start.tokens(capacity)) * rule.per.as_nanos(),
                at: now,
            }),
        }
    }

    /// How many entries a sliding window holds.
    #[cfg(test)]
    pub(super) fn remembered(&self) -> usize {
        match self {
            Self::Sliding(log) => log.entries.len(),
            Self::Fixed { .. } | Self::Bucket(_) => 0,
        }
    }

    /// Forgets what no longer matters. `longest` is the longest period still in use.
    pub(super) fn roll(&mut self, rule: Rule, longest: Duration, now: Instant) {
        match self {
            Self::Fixed {
                start,
                used,
                carried,
            } => {
                let passed = now.saturating_duration_since(*start).as_nanos();
                let per = rule.per.as_nanos().max(1);
                if passed >= per {
                    // Windows stay aligned to the first one, however late this runs.
                    *start = now - nanos(passed % per);
                    *used = 0;
                    *carried = 0;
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
            Self::Fixed { used, carried, .. } => {
                rule.limit.saturating_sub(used.saturating_add(*carried))
            }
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
    ///
    /// A sliding window may reach back further than that. There it counts the
    /// most that the old rule can have let start while it was in force, and
    /// [`UNKNOWN`] for the time of any rule before: nobody remembers what that
    /// one let start.
    ///
    /// Counts go into a sliding window as they are, never cut to the new limit:
    /// a limit raised later reads them again. A fixed window reads a count only
    /// against its own limit, which nothing raises while it is in force, and an
    /// assumed count stands there for one full window at most: blocking for a
    /// whole long period on a number that nobody saw helps no one.
    pub(super) fn hand_over(
        &self,
        (old, reign): (Rule, Reign),
        new: Rule,
        at: Instant,
        now: Instant,
    ) -> Self {
        let mut next = Self::open(new, at);
        // How far a new sliding period reaches back beyond `from`.
        let reach = if new.is_sliding() {
            new.per
        } else {
            Duration::ZERO
        };
        let unseen = |from: Instant| reach.saturating_sub(at.saturating_duration_since(from));
        // The part of that in which the old rule decided the starts.
        let ruled = |from: Instant| {
            let reigned = from.saturating_duration_since(reign.since);
            unseen(from).min(reigned)
        };
        let before_reign = unseen(reign.since);
        match &mut next {
            Self::Bucket(bucket) => bucket.level = 0,
            Self::Sliding(log) => {
                // What started before it opens did so under another strategy.
                log.era = Some(at);
                // What it is not told here: the starts before its first period,
                // or those of an earlier rule, which are only assumed below.
                log.lost = match (before_reign.is_zero(), reign.first) {
                    (true, _) => at.checked_sub(new.per),
                    (false, true) => None,
                    (false, false) => Some(reign.since),
                };
            }
            Self::Fixed { .. } => {}
        }
        if !reign.first && !before_reign.is_zero() {
            next.carry(new, UNKNOWN, reign.since);
        }
        match self {
            Self::Fixed { start, used, .. } => {
                // One full limit for every earlier window of the old rule.
                let windows = ruled(*start).as_nanos().div_ceil(nanos_of(old.per));
                let before = clamp(windows.saturating_mul(u128::from(old.limit)));
                next.carry(new, before, *start);
                next.hand_in(new, *used, now);
            }
            Self::Sliding(log) => {
                let most = if new.is_sliding() {
                    UNKNOWN
                } else {
                    log.most_at_once(old)
                };
                for &(at, cost) in &log.entries {
                    next.carry(new, cost.min(most), at);
                }
            }
            Self::Bucket(bucket) => {
                // What it held when the span began and what the rate added
                // since: whatever of that is gone was spent.
                let span = ruled(now);
                let whole_life = reign.first && span == now.saturating_duration_since(reign.since);
                let held = match old.strategy {
                    ThroughputStrategy::TokenBucket { capacity, start } if whole_life => {
                        start.tokens(capacity)
                    }
                    _ => old.max_cost(),
                };
                let added = (span.as_nanos() * u128::from(old.limit)).div_ceil(nanos_of(old.per));
                // Cut to fit only at the end: the sum may pass the largest number
                // while what is gone from it does not.
                let most = added.saturating_add(u128::from(held));
                let spent = most.saturating_sub(u128::from(bucket.tokens(old)));
                next.carry(new, clamp(spent), now);
            }
        }
        next
    }

    /// [`carry`](Self::carry) for what a fixed window before has counted in its
    /// current span: starts that were seen, and a sliding window notes how many.
    fn hand_in(&mut self, rule: Rule, cost: u32, at: Instant) {
        if let Self::Sliding(log) = self {
            log.handed = cost;
        }
        self.carry(rule, cost, at);
    }

    /// Counts a start made under the old rule against a window that opens later.
    pub(super) fn carry(&mut self, rule: Rule, cost: u32, at: Instant) {
        match self {
            Self::Fixed { start, carried, .. } => {
                // Only starts less than one period before the window count.
                if start.saturating_duration_since(at) < rule.per {
                    *carried = carried.saturating_add(cost);
                }
            }
            Self::Sliding(log) => log.push(at, cost),
            // It opens empty already.
            Self::Bucket(_) => {}
        }
    }
}

/// Starts in order, as (moment, credits). It holds a few thousand entries at
/// most, however many jobs start.
#[derive(Debug, Clone)]
pub(super) struct Log {
    entries: VecDeque<(Instant, u32)>,
    /// The credits of all entries.
    total: u64,
    /// The longest period the log is read with. Nothing younger is forgotten.
    span: Duration,
    /// The first start, from which the steps of a busy window are counted.
    origin: Option<Instant>,
    /// The latest start that was forgotten.
    lost: Option<Instant>,
    /// The loosest that the rules replaced so far have been together: their
    /// highest limit and their shortest period.
    widest: Option<Rule>,
    /// Starts before this moment were made under another strategy, and the log
    /// did not see them all. `None` means it saw every start.
    era: Option<Instant>,
    /// The starts that a fixed window before had counted when it handed over.
    handed: u32,
}

impl Log {
    fn new(span: Duration) -> Self {
        Self {
            entries: VecDeque::new(),
            total: 0,
            span,
            origin: None,
            lost: None,
            widest: None,
            era: None,
            handed: 0,
        }
    }

    /// The most that one entry can hold of starts that were seen: a full window
    /// of the loosest rule read from this log, or what was handed to it. An entry
    /// with more is an assumption.
    fn most_at_once(&self, rule: Rule) -> u32 {
        let widest = self.widest.map_or(0, |widest| widest.limit);
        rule.limit.max(widest).max(self.handed)
    }

    fn push(&mut self, at: Instant, cost: u32) {
        if cost == 0 {
            return;
        }
        let origin = *self.origin.get_or_insert(at);
        if self.entries.len() < MAX_ENTRIES {
            self.add(at, cost);
        } else {
            self.add(step_after(origin, at, self.step()), cost);
        }
    }

    /// Counts credits at this moment, or at the last entry's if that is later.
    fn add(&mut self, at: Instant, cost: u32) {
        match self.entries.back_mut() {
            Some((last, spent)) if *last >= at => {
                let sum = spent.saturating_add(cost);
                self.total += u64::from(sum - *spent);
                *spent = sum;
            }
            _ => {
                self.entries.push_back((at, cost));
                self.total += u64::from(cost);
            }
        }
    }

    /// How far apart a busy window keeps the moments it remembers.
    fn step(&self) -> Duration {
        nanos(self.span.as_nanos().div_ceil(MAX_ENTRIES as u128).max(1))
    }

    /// Forgets the starts that are `longest` old, the longest period in use.
    fn forget(&mut self, longest: Duration, now: Instant) {
        let grew = longest > self.span;
        self.span = longest;
        if grew {
            self.coarsen();
        }
        while let Some(&(at, cost)) = self.entries.front() {
            if now.saturating_duration_since(at) < longest {
                break;
            }
            self.entries.pop_front();
            self.total -= u64::from(cost);
            self.lost = self.lost.max(Some(at));
        }
    }

    /// Moves every start of a busy window to the end of its step, once the steps
    /// have grown: a longer period must not keep more entries than a shorter one.
    fn coarsen(&mut self) {
        let Some(origin) = self.origin.filter(|_| self.entries.len() >= MAX_ENTRIES) else {
            return;
        };
        let step = self.step();
        self.total = 0;
        for (at, cost) in std::mem::take(&mut self.entries) {
            self.add(step_after(origin, at, step), cost);
        }
    }

    /// Credits spent less than `per` ago. `forget` ran for this moment.
    fn spent(&self, per: Duration, now: Instant) -> u32 {
        let spent = if per >= self.span {
            self.total
        } else {
            let recent = self.entries.iter().rev();
            recent
                .take_while(|(at, _)| now.saturating_duration_since(*at) < per)
                .fold(0, |sum, (_, cost)| sum + u64::from(*cost))
        };
        u32::try_from(spent).unwrap_or(u32::MAX)
    }

    /// When enough old starts have left the window to fit `cost`.
    fn room_at(&self, rule: Rule, cost: u32, now: Instant) -> Option<Instant> {
        let allowed = u64::from(rule.limit.saturating_sub(cost));
        if rule.per >= self.span {
            // Every entry counts: the oldest ones leave first.
            let mut spent = self.total;
            for &(at, each) in &self.entries {
                spent -= u64::from(each);
                if spent <= allowed {
                    return at.checked_add(rule.per);
                }
            }
            return Some(now);
        }
        let mut spent = 0_u64;
        for &(at, each) in self.entries.iter().rev() {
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

    /// Makes way for a rule that replaces `old` now. If its period is longer, its
    /// window reaches back to starts that are forgotten: it counts the most that
    /// the rules so far allowed there, and [`UNKNOWN`] where it cannot know.
    pub(super) fn reach_back(&mut self, old: Rule, new: Rule, now: Instant) {
        let widest = self.widest.map_or(old, |seen| Rule {
            limit: seen.limit.max(old.limit),
            per: seen.per.min(old.per),
            ..old
        });
        self.widest = Some(widest);
        let Some(lost) = self.lost.filter(|_| new.per > self.span) else {
            return;
        };
        let unseen = new.per.saturating_sub(now.saturating_duration_since(lost));
        if unseen.is_zero() {
            return;
        }
        let known = match self.era {
            Some(era) => (now.checked_sub(new.per) >= Some(era)).then_some(unseen),
            // Nothing started before the first start.
            None => Some(self.origin.map_or(unseen, |first| {
                unseen.min(lost.saturating_duration_since(first))
            })),
        };
        let assumed = known.map_or(UNKNOWN, |span| widest.most_within(span));
        self.assume(lost, assumed);
    }

    /// Counts `assumed` credits at `lost`, the latest start that was forgotten.
    /// What is already counted there or before is part of them, so one entry
    /// takes their place: a run of updates does not grow the log.
    fn assume(&mut self, lost: Instant, assumed: u32) {
        let mut counted = 0_u64;
        while let Some(&(_, cost)) = self.entries.front().filter(|&&(at, _)| at <= lost) {
            self.entries.pop_front();
            counted += u64::from(cost);
        }
        let assumed = assumed.max(u32::try_from(counted).unwrap_or(u32::MAX));
        self.entries.push_front((lost, assumed));
        self.total = self.total - counted + u64::from(assumed);
    }
}

fn nanos_of(per: Duration) -> u128 {
    per.as_nanos().max(1)
}

fn clamp(credits: u128) -> u32 {
    u32::try_from(credits).unwrap_or(u32::MAX)
}

/// The end of the step that `at` falls into, counted from `origin`. Never before `at`.
fn step_after(origin: Instant, at: Instant, step: Duration) -> Instant {
    let since = at.saturating_duration_since(origin).as_nanos();
    let steps = since.div_ceil(step.as_nanos().max(1));
    let rounded = origin.checked_add(nanos(steps.saturating_mul(step.as_nanos())));
    rounded.map_or(at, |rounded| rounded.max(at))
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

#[cfg(test)]
mod tests {
    use super::*;

    const MS: Duration = Duration::from_millis(1);

    fn sliding(limit: u32, per: Duration) -> Rule {
        Rule {
            limit,
            per,
            strategy: ThroughputStrategy::SlidingWindow,
        }
    }

    fn entries(window: &Window) -> usize {
        match window {
            Window::Sliding(log) => log.entries.len(),
            Window::Fixed { .. } | Window::Bucket(_) => 0,
        }
    }

    /// Starts a job that costs one credit, if the window allows it now.
    fn start(window: &mut Window, rule: Rule, now: Instant) -> Readiness {
        window.roll(rule, rule.per, now);
        let ready = window.readiness(rule, 1, now);
        if ready == Readiness::Ready {
            window.spend(rule, 1, now);
        }
        ready
    }

    // TC-002: a window with far more starts than the log keeps apart serves demand
    // equal to its limit, lets nothing start early, and stays small
    #[test]
    fn a_busy_log_keeps_its_rate_and_stays_small() {
        let zero = Instant::now();
        let rule = sliding(60_000, MS * 60_000);
        let mut window = Window::open(rule, zero);
        let mut starts = Vec::new();
        for ms in 0..150_000 {
            let now = zero + MS * ms;
            if start(&mut window, rule, now) == Readiness::Ready {
                starts.push(now);
            }
            assert!(entries(&window) <= 2 * MAX_ENTRIES + 1);
        }
        assert!(starts.len() >= 149_950, "{} of 150000", starts.len());
        for (early, late) in starts.iter().zip(&starts[60_000..]) {
            assert!(
                *late - *early >= rule.per,
                "more than the limit in a period"
            );
        }
    }

    // TC-002: in a busy window a start waits less than one step longer than the
    // exact rule asks, and never shorter
    #[test]
    fn a_busy_log_delays_a_start_by_less_than_a_step() {
        let zero = Instant::now();
        let rule = sliding(10_000, MS * 10_000);
        let step = rule.per / 4096 + Duration::from_nanos(1);
        let mut window = Window::open(rule, zero);
        let (mut now, mut starts, mut dice) = (zero, Vec::new(), 7_u64);
        while starts.len() < 40_000 {
            dice ^= dice << 13;
            dice ^= dice >> 7;
            dice ^= dice << 17;
            now += Duration::from_micros(dice % 700);
            if let Readiness::At(at) = start(&mut window, rule, now) {
                // The exact rule: the start 10,000 starts ago is one period old.
                let exact = starts[starts.len() - 10_000] + rule.per;
                assert!(at >= exact && at - exact < step, "{:?}", at - exact);
                now = at;
                assert_eq!(start(&mut window, rule, now), Readiness::Ready);
            }
            starts.push(now);
        }
        assert!(entries(&window) > MAX_ENTRIES, "the window was busy");
    }

    // A period that grows makes a busy log coarser, not longer, and loses no start
    #[test]
    fn a_longer_period_coarsens_a_busy_log() {
        let zero = Instant::now();
        let rule = sliding(1_000_000, MS * 1_000);
        let mut window = Window::open(rule, zero);
        for n in 0..9_000 {
            start(&mut window, rule, zero + Duration::from_micros(100) * n);
        }
        assert!(entries(&window) > MAX_ENTRIES);
        let (longer, now) = (sliding(1_000_000, MS * 10_000), zero + MS * 900);
        window.roll(longer, longer.per, now);
        assert!(entries(&window) <= MAX_ENTRIES);
        assert_eq!(window.available(longer, now), 1_000_000 - 9_000);
    }
}
