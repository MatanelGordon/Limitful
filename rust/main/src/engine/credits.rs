//! What a throughput limit has left to spend, and when more arrives.
//!
//! Everything here is a pure function of the configuration, the starts committed
//! so far and the time passed in, so it can be copied and played forward. All
//! rounding is towards starting later.

use std::time::Duration;

use tokio::time::Instant;

use super::{
    gate::Readiness,
    window::{Rule, Window},
};
use crate::throughput::{Pacing, Quota, QuotaChange};

/// A checked `ThroughputUpdate`. `None` keeps the current setting.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Change {
    pub(crate) rule: Rule,
    pub(crate) pacing: Option<Pacing>,
    pub(crate) minimum: Option<Duration>,
    pub(crate) quota: Option<QuotaChange>,
}

/// The gates of one throughput controller. A job starts when all of them agree.
#[derive(Debug, Clone)]
pub(crate) struct Credits {
    pub(crate) rate: Rate,
    pub(crate) spacing: Spacing,
    pub(crate) quota: Option<Balance>,
    pub(crate) generation: u64,
}

impl Credits {
    /// The first moment from `now` on at which a job of this cost may start.
    pub(super) fn readiness(&mut self, cost: u32, now: Instant) -> Readiness {
        self.roll(now);
        match self.check(cost, now) {
            Readiness::At(_) => self.clone().play_to(cost, now),
            settled => settled,
        }
    }

    /// Spends the cost of a job that starts now.
    pub(super) fn spend(&mut self, cost: u32, now: Instant) {
        self.roll(now);
        self.rate.spend(cost, now);
        self.spacing.start(cost, now, &self.rate);
        if let Some(quota) = &mut self.quota {
            quota.credits = quota.credits.saturating_sub(cost);
        }
    }

    /// Applies a new configuration. The caller checked it.
    pub(crate) fn update(&mut self, change: &Change, now: Instant) {
        self.roll(now);
        self.rate.update(change.rule, now);
        self.spacing
            .change(change.pacing, change.minimum, &self.rate);
        if let Some(quota) = change.quota {
            match (&mut self.quota, quota) {
                (Some(balance), change) => balance.update(change, now),
                (none, QuotaChange::To(quota)) => *none = Some(Balance::new(quota, now)),
                (None, QuotaChange::Remove) => {}
            }
        }
        self.generation += 1;
        self.roll(now);
    }

    /// Plays these costs forward in order and returns when the last one starts.
    /// `None` means that time alone does not get there.
    pub(super) fn start_of_last(
        &self,
        costs: impl IntoIterator<Item = u32>,
        now: Instant,
    ) -> Option<Instant> {
        let mut future = self.clone();
        let mut at = now;
        for cost in costs {
            at = match future.play_to(cost, at) {
                Readiness::Ready => at,
                Readiness::At(next) => next,
                Readiness::Blocked => return None,
            };
            future.spend(cost, at);
        }
        Some(at)
    }

    /// The most a job may cost under the newest configuration.
    pub(crate) fn max_cost(&self) -> u32 {
        let rate = self.rate.newest().max_cost();
        match self.quota.as_ref().and_then(Balance::newest) {
            Some(quota) => rate.min(quota.capacity()),
            None => rate,
        }
    }

    /// Credits a job could spend now, ignoring spacing.
    pub(crate) fn available(&mut self, now: Instant) -> u32 {
        self.roll(now);
        let rate = self.rate.available(now);
        self.quota.as_ref().map_or(rate, |q| rate.min(q.credits))
    }

    pub(crate) fn roll(&mut self, now: Instant) {
        self.rate.roll(now);
        if self.quota.as_mut().is_some_and(|quota| !quota.roll(now)) {
            self.quota = None;
        }
    }

    /// Moves this copy forward until the job may start.
    fn play_to(&mut self, cost: u32, now: Instant) -> Readiness {
        let mut at = now;
        loop {
            self.roll(at);
            match self.check(cost, at) {
                Readiness::Ready if at == now => return Readiness::Ready,
                Readiness::Ready => return Readiness::At(at),
                Readiness::At(next) => at = next,
                Readiness::Blocked => return Readiness::Blocked,
            }
        }
    }

    /// One step: ready, or the next moment worth looking at again.
    fn check(&self, cost: u32, now: Instant) -> Readiness {
        let quota = self
            .quota
            .as_ref()
            .map_or(Readiness::Ready, |quota| quota.readiness(cost));
        let gates = [
            self.spacing.readiness(now),
            self.rate.readiness(cost, now),
            quota,
        ];
        gates
            .into_iter()
            .fold(Readiness::Ready, Readiness::stricter)
    }
}

impl Readiness {
    /// Both must agree. `Blocked` wins: time alone does not lift it.
    fn stricter(self, other: Self) -> Self {
        match (self, other) {
            (Self::Blocked, _) | (_, Self::Blocked) => Self::Blocked,
            (Self::Ready, each) | (each, Self::Ready) => each,
            (Self::At(a), Self::At(b)) => Self::At(a.max(b)),
        }
    }

    /// `None` is a moment too far away to represent.
    pub(super) fn from_instant(at: Option<Instant>) -> Self {
        at.map_or(Self::Blocked, Self::At)
    }
}

/// The selected strategy, and the changes staged for it.
#[derive(Debug, Clone)]
pub(crate) struct Rate {
    pub(crate) rule: Rule,
    window: Window,
    /// Older sliding limits that still hold until the given moment.
    older: Vec<(Rule, Instant)>,
    next: Option<Next>,
}

/// A rule waiting for the old one's boundary.
#[derive(Debug, Clone)]
struct Next {
    at: Instant,
    rule: Rule,
    window: Window,
    /// Whether the new window counts starts from before it opens. One fixed window
    /// after another does not, just as without a change.
    carries: bool,
}

impl Rate {
    pub(crate) fn new(rule: Rule, now: Instant) -> Self {
        Self {
            rule,
            window: Window::open(rule, now),
            older: Vec::new(),
            next: None,
        }
    }

    /// The rule that will hold once every staged change has landed.
    pub(crate) fn newest(&self) -> Rule {
        self.next.as_ref().map_or(self.rule, |next| next.rule)
    }

    fn roll(&mut self, now: Instant) {
        if let Some(next) = self.next.take_if(|next| next.at <= now) {
            self.rule = next.rule;
            self.window = next.window;
            self.older.clear();
        }
        self.older.retain(|&(_, until)| until > now);
        let longest = self
            .older
            .iter()
            .map(|(rule, _)| rule.per)
            .fold(self.rule.per, Duration::max);
        self.window.roll(self.rule, longest, now);
    }

    fn readiness(&self, cost: u32, now: Instant) -> Readiness {
        let mut verdict = if cost > self.rule.max_cost() {
            Readiness::Blocked
        } else {
            self.window.readiness(self.rule, cost, now)
        };
        for &(rule, until) in &self.older {
            let under_old = if cost > rule.limit {
                Readiness::At(until)
            } else {
                match self.window.readiness(rule, cost, now) {
                    Readiness::At(at) => Readiness::At(at.min(until)),
                    settled => settled,
                }
            };
            verdict = verdict.stricter(under_old);
        }
        // A staged rule may open earlier than the current one: look again then.
        match (&self.next, verdict) {
            (Some(next), Readiness::Blocked) => Readiness::At(next.at),
            (Some(next), Readiness::At(at)) => Readiness::At(at.min(next.at)),
            (_, verdict) => verdict,
        }
    }

    fn spend(&mut self, cost: u32, now: Instant) {
        self.window.spend(self.rule, cost, now);
        if let Some(next) = self.next.as_mut().filter(|next| next.carries) {
            next.window.carry(next.rule, cost, now);
        }
    }

    fn available(&self, now: Instant) -> u32 {
        let older = self.older.iter().map(|(rule, _)| *rule);
        older
            .map(|rule| self.window.available(rule, now))
            .fold(self.window.available(self.rule, now), u32::min)
    }

    /// Stages a new rule so that no start comes earlier than both rules allow.
    pub(crate) fn update(&mut self, rule: Rule, now: Instant) {
        self.roll(now);
        self.next = None;
        match &mut self.window {
            Window::Sliding(_) if rule.is_sliding() => {
                if let Some(until) = now.checked_add(self.rule.per) {
                    let old = self.rule;
                    self.older
                        .retain(|(each, _)| each.limit < old.limit || each.per > old.per);
                    self.older.push((old, until));
                }
                self.rule = rule;
            }
            Window::Bucket(bucket) if rule.capacity().is_some() => {
                bucket.change(self.rule, rule, now);
                self.rule = rule;
            }
            window => {
                let at = match window {
                    Window::Fixed { start, .. } => start.checked_add(self.rule.per),
                    Window::Sliding(_) | Window::Bucket(_) => now.checked_add(self.rule.per),
                };
                // An unreachable boundary keeps the old rule for good.
                let Some(at) = at else { return };
                let carries = rule.strategy != self.rule.strategy;
                let window = if carries {
                    window.hand_over(self.rule, rule, at, now)
                } else {
                    Window::open(rule, at)
                };
                self.next = Some(Next {
                    at,
                    rule,
                    window,
                    carries,
                });
            }
        }
    }

    /// The longest time one credit takes under any rule in force or staged.
    fn slowest(&self, cost: u32) -> Duration {
        let staged = self.next.iter().map(|next| next.rule);
        let older = self.older.iter().map(|&(rule, _)| rule);
        staged
            .chain(older)
            .map(|rule| rule.time_for(cost))
            .fold(self.rule.time_for(cost), Duration::max)
    }
}

/// Minimum distance between starts.
#[derive(Debug, Clone)]
pub(crate) struct Spacing {
    pub(crate) pacing: Pacing,
    pub(crate) minimum: Option<Duration>,
    not_before: Option<Instant>,
    last: Option<(Instant, u32)>,
}

impl Spacing {
    pub(crate) fn new(pacing: Pacing, minimum: Option<Duration>) -> Self {
        Self {
            pacing,
            minimum,
            not_before: None,
            last: None,
        }
    }

    fn readiness(&self, now: Instant) -> Readiness {
        match self.not_before {
            Some(at) if at > now => Readiness::At(at),
            _ => Readiness::Ready,
        }
    }

    /// Spaces the next start from this one, never from a tick that was missed.
    fn start(&mut self, cost: u32, now: Instant, rate: &Rate) {
        self.last = Some((now, cost));
        self.not_before = Some(later(now, self.after(cost, rate)));
    }

    fn after(&self, cost: u32, rate: &Rate) -> Duration {
        let paced = match self.pacing {
            Pacing::Burst => Duration::ZERO,
            Pacing::Smooth => rate.slowest(cost),
        };
        paced.max(self.minimum.unwrap_or_default())
    }

    /// After a change, the next start obeys the stricter of the old and new spacing.
    fn change(&mut self, pacing: Option<Pacing>, minimum: Option<Duration>, rate: &Rate) {
        self.pacing = pacing.unwrap_or(self.pacing);
        self.minimum = minimum.or(self.minimum);
        if let Some((at, cost)) = self.last {
            let spaced = Some(later(at, self.after(cost, rate)));
            self.not_before = self.not_before.max(spaced);
        }
    }
}

/// `at + wait`, or a moment nobody will live to see if that is too far away.
fn later(at: Instant, wait: Duration) -> Instant {
    const CENTURY: Duration = Duration::from_secs(100 * 365 * 24 * 60 * 60);
    at.checked_add(wait).unwrap_or_else(|| at + CENTURY)
}

/// A stored allowance, and the quota staged to replace its rules.
#[derive(Debug, Clone)]
pub(crate) struct Balance {
    pub(crate) credits: u32,
    rules: Quota,
    /// Where the current interval began.
    anchor: Instant,
    /// What takes over at the next boundary.
    next: Option<QuotaChange>,
}

impl Balance {
    pub(crate) fn new(quota: Quota, now: Instant) -> Self {
        Self {
            credits: quota.opening_balance(),
            rules: quota,
            anchor: now,
            next: None,
        }
    }

    /// The quota that will hold once a staged change has landed.
    pub(crate) fn newest(&self) -> Option<Quota> {
        match self.next {
            None => Some(self.rules),
            Some(QuotaChange::To(rules)) => Some(rules),
            Some(QuotaChange::Remove) => None,
        }
    }

    /// The most the balance may hold until the next boundary.
    pub(crate) fn capacity(&self) -> u32 {
        let staged = self.newest().map_or(u32::MAX, Quota::capacity);
        self.rules.capacity().min(staged)
    }

    /// Replenishes for the intervals that passed. Returns false once the quota is gone.
    fn roll(&mut self, now: Instant) -> bool {
        if let Some(next) = self.next {
            let boundary = self
                .rules
                .every()
                .map_or(Some(self.anchor), |every| self.anchor.checked_add(every));
            let Some(boundary) = boundary.filter(|&at| at <= now) else {
                return true;
            };
            self.next = None;
            self.anchor = boundary;
            let QuotaChange::To(rules) = next else {
                return false;
            };
            self.rules = rules;
            self.replenish(1);
        }
        if let Some(every) = self.rules.every() {
            let passed = now.saturating_duration_since(self.anchor);
            let intervals = passed.as_nanos() / every.as_nanos().max(1);
            if intervals > 0 {
                let rest = passed.as_nanos() % every.as_nanos().max(1);
                self.anchor = now - nanos(rest);
                self.replenish(u32::try_from(intervals).unwrap_or(u32::MAX));
            }
        }
        true
    }

    fn replenish(&mut self, intervals: u32) {
        match self.rules {
            Quota::Manual { .. } => {}
            Quota::Refill {
                capacity, credits, ..
            } => {
                let added = credits.saturating_mul(intervals);
                self.credits = self.credits.saturating_add(added).min(capacity);
            }
            Quota::Reset { credits, .. } => self.credits = credits,
        }
    }

    fn readiness(&self, cost: u32) -> Readiness {
        let Some(missing) = cost.checked_sub(self.credits).filter(|&n| n > 0) else {
            return Readiness::Ready;
        };
        let Some(every) = self.rules.every() else {
            return Readiness::Blocked;
        };
        let intervals = match (self.next, self.rules) {
            // Look again when the staged rules take over.
            (Some(_), _) => 1,
            (
                None,
                Quota::Refill {
                    capacity, credits, ..
                },
            ) if cost <= capacity => missing.div_ceil(credits.max(1)),
            (None, Quota::Reset { credits, .. }) if cost <= credits => 1,
            // Only an adjustment or an update can bring the balance this high.
            _ => return Readiness::Blocked,
        };
        let wait = every.checked_mul(intervals);
        Readiness::from_instant(wait.and_then(|wait| self.anchor.checked_add(wait)))
    }

    /// Changes the rules at the next boundary. A smaller capacity holds at once.
    pub(crate) fn update(&mut self, change: QuotaChange, now: Instant) {
        self.next = Some(change);
        self.credits = self.credits.min(self.capacity());
        if self.rules.every().is_none() {
            // A manual quota has no boundary to wait for.
            self.anchor = now;
            if let QuotaChange::To(rules) = change {
                self.rules = rules;
                self.next = None;
            }
        }
    }
}

/// A whole number of nanoseconds as a duration, saturating.
pub(super) fn nanos(nanos: u128) -> Duration {
    const SECOND: u128 = 1_000_000_000;
    let seconds = u64::try_from(nanos / SECOND).unwrap_or(u64::MAX);
    let rest = u32::try_from(nanos % SECOND).unwrap_or(0);
    Duration::new(seconds, rest)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::throughput::{Start, ThroughputStrategy};

    const MS: Duration = Duration::from_millis(1);

    /// A small deterministic generator, so a failure always reproduces.
    struct Dice(u64);

    impl Dice {
        fn roll(&mut self, sides: u32) -> u32 {
            self.0 ^= self.0 << 13;
            self.0 ^= self.0 >> 7;
            self.0 ^= self.0 << 17;
            u32::try_from(self.0 % u64::from(sides)).unwrap_or(0)
        }
    }

    fn credits(rule: Rule, now: Instant) -> Credits {
        Credits {
            rate: Rate::new(rule, now),
            spacing: Spacing::new(Pacing::Burst, None),
            quota: None,
            generation: 1,
        }
    }

    fn rule(limit: u32, per: u32, strategy: ThroughputStrategy) -> Rule {
        Rule {
            limit,
            per: MS * per,
            strategy,
        }
    }

    /// Starts random jobs as early as allowed and returns them as (ms, cost).
    /// At step `change_at` the rule becomes `then`.
    fn simulate(
        dice: &mut Dice,
        first: Rule,
        change: Option<(usize, Rule)>,
    ) -> (Vec<(Duration, u32)>, Duration) {
        let zero = Instant::now();
        let mut now = zero;
        let mut changed_at = Duration::MAX;
        let mut credits = credits(first, now);
        let mut starts = Vec::new();
        for step in 0..60 {
            if let Some((_, rule)) = change.filter(|&(at, _)| at == step) {
                let (pacing, minimum, quota) = (None, None, None);
                credits.update(
                    &Change {
                        rule,
                        pacing,
                        minimum,
                        quota,
                    },
                    now,
                );
                changed_at = now - zero;
            }
            if dice.roll(4) == 0 {
                now += MS * dice.roll(150);
            }
            let cost = 1 + dice.roll(credits.max_cost());
            let predicted = credits.start_of_last([cost], now);
            match credits.readiness(cost, now) {
                Readiness::Ready => assert_eq!(predicted, Some(now)),
                Readiness::At(at) => {
                    assert!(at > now);
                    assert_eq!(predicted, Some(at));
                    // The moment before is still too early: no start is delayed for nothing.
                    let before = at - Duration::from_nanos(1);
                    assert_ne!(credits.clone().readiness(cost, before), Readiness::Ready);
                    now = at;
                    assert_eq!(credits.readiness(cost, now), Readiness::Ready);
                }
                Readiness::Blocked => panic!("cost {cost} must be startable"),
            }
            credits.spend(cost, now);
            starts.push((now - zero, cost));
        }
        (starts, changed_at)
    }

    /// The most credits started in any half-open span of `per`.
    fn busiest(starts: &[(Duration, u32)], per: Duration) -> u32 {
        let spans = starts.iter().map(|&(from, _)| {
            let inside = starts
                .iter()
                .filter(|(at, _)| (from..from + per).contains(at));
            inside.map(|(_, cost)| cost).sum()
        });
        spans.max().unwrap_or(0)
    }

    // TC-002: no span of one period holds more than the limit
    #[test]
    fn a_sliding_window_never_exceeds_its_limit() {
        for seed in 1..200 {
            let mut dice = Dice(seed);
            let rule = rule(
                1 + dice.roll(9),
                1 + dice.roll(99),
                ThroughputStrategy::SlidingWindow,
            );
            let (starts, _) = simulate(&mut dice, rule, None);
            assert!(busiest(&starts, rule.per) <= rule.limit, "seed {seed}");
        }
    }

    // TC-001: no aligned window holds more than the limit
    #[test]
    fn a_fixed_window_never_exceeds_its_limit() {
        for seed in 1..200 {
            let mut dice = Dice(seed);
            let rule = rule(
                1 + dice.roll(9),
                1 + dice.roll(99),
                ThroughputStrategy::FixedWindow,
            );
            let (starts, _) = simulate(&mut dice, rule, None);
            let window = |at: Duration| at.as_nanos() / rule.per.as_nanos();
            for &(at, _) in &starts {
                let same = starts
                    .iter()
                    .filter(|(each, _)| window(*each) == window(at));
                assert!(
                    same.map(|(_, cost)| cost).sum::<u32>() <= rule.limit,
                    "seed {seed}"
                );
            }
        }
    }

    // TC-003: any span holds at most the stored burst plus what arrived meanwhile
    #[test]
    fn a_token_bucket_never_exceeds_burst_plus_refill() {
        for seed in 1..200 {
            let mut dice = Dice(seed);
            let capacity = 1 + dice.roll(9);
            let strategy = ThroughputStrategy::token_bucket(capacity, Start::Full);
            let rule = rule(1 + dice.roll(9), 1 + dice.roll(99), strategy);
            let (starts, _) = simulate(&mut dice, rule, None);
            for (i, &(from, _)) in starts.iter().enumerate() {
                let mut spent = 0_u128;
                for &(at, cost) in &starts[i..] {
                    spent += u128::from(cost) * rule.per.as_nanos();
                    let refilled = at.saturating_sub(from).as_nanos() * u128::from(rule.limit);
                    let allowed = u128::from(capacity) * rule.per.as_nanos() + refilled;
                    assert!(spent <= allowed, "seed {seed}");
                }
            }
        }
    }

    // A raised or lowered sliding limit never lets a span exceed the looser rule,
    // and spans that began after the change keep to the new one
    #[test]
    fn a_changed_sliding_window_obeys_both_rules() {
        for seed in 1..400 {
            let mut dice = Dice(seed);
            let sliding = ThroughputStrategy::SlidingWindow;
            let old = rule(1 + dice.roll(9), 1 + dice.roll(99), sliding);
            let new = rule(1 + dice.roll(9), 1 + dice.roll(99), sliding);
            let (starts, changed_at) = simulate(&mut dice, old, Some((30, new)));
            let before: Vec<_> = starts
                .iter()
                .copied()
                .filter(|s| s.0 < changed_at + old.per)
                .collect();
            assert!(busiest(&before, old.per) <= old.limit, "seed {seed}");
            let after: Vec<_> = starts[30..].to_vec();
            assert!(busiest(&after, new.per) <= new.limit, "seed {seed}");
        }
    }

    // Every pair of strategies keeps every job startable through a change
    #[test]
    fn every_strategy_change_hands_over() {
        for seed in 1..400 {
            let mut dice = Dice(seed);
            let mut any = || {
                let strategy = match dice.roll(3) {
                    0 => ThroughputStrategy::FixedWindow,
                    1 => ThroughputStrategy::SlidingWindow,
                    _ => ThroughputStrategy::token_bucket(1 + dice.roll(9), Start::Full),
                };
                rule(1 + dice.roll(9), 1 + dice.roll(99), strategy)
            };
            let (old, new) = (any(), any());
            simulate(&mut dice, old, Some((30, new)));
        }
    }

    #[test]
    fn a_switch_is_not_a_fresh_allowance() {
        let now = Instant::now();
        let mut credits = credits(rule(4, 100, ThroughputStrategy::SlidingWindow), now);
        credits.spend(1, now);
        let fixed = rule(4, 1_000, ThroughputStrategy::FixedWindow);
        credits.rate.update(fixed, now);
        credits.spend(3, now + MS * 50);
        // All four starts were less than one new period ago when the window opens.
        assert_eq!(credits.available(now + MS * 100), 0);
        assert_eq!(credits.available(now + MS * 1_100), 4);
    }

    #[test]
    fn a_long_log_is_merged_and_stays_strict() {
        let now = Instant::now();
        let limit = 10_000;
        let mut credits = credits(rule(limit, 60_000, ThroughputStrategy::SlidingWindow), now);
        for n in 0..limit {
            let at = now + MS * n;
            assert_eq!(credits.readiness(1, at), Readiness::Ready);
            credits.spend(1, at);
        }
        let Readiness::At(next) = credits.readiness(1, now + MS * limit) else {
            panic!("the window is full");
        };
        let exact = now + MS * 60_000;
        assert!(
            next >= exact && next < exact + MS * 50,
            "{:?}",
            next - exact
        );
    }

    #[test]
    fn refill_rounds_towards_later_without_drift() {
        let now = Instant::now();
        let strategy = ThroughputStrategy::token_bucket(1, Start::Empty);
        let mut credits = credits(rule(3, 1_000, strategy), now);
        let mut at = now;
        for _ in 0..3_000 {
            at = match credits.readiness(1, at) {
                Readiness::At(next) => next,
                other => panic!("expected a wait, got {other:?}"),
            };
            credits.spend(1, at);
        }
        let exact = now + Duration::from_secs(1_000);
        assert!(at >= exact && at - exact < Duration::from_nanos(3_001));
    }
}
