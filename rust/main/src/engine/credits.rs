//! What a throughput limit has left to spend, and when more arrives.
//!
//! Everything here is a pure function of the configuration, the starts committed
//! so far and the time passed in, so it can be copied and played forward. All
//! rounding is towards starting later.

use std::time::Duration;

use tokio::time::Instant;

use super::{
    gate::Readiness,
    window::{Reign, Rule, Window},
};
use crate::throughput::{Pacing, Quota, QuotaChange, Setting};

/// Replaced sliding rules that are still enforced, at most. More are merged.
const MAX_OLDER: usize = 8;

/// A checked `ThroughputUpdate`. `None` keeps the current setting.
#[derive(Debug, Clone, Copy)]
pub(crate) struct Change {
    pub(crate) rule: Rule,
    pub(crate) pacing: Option<Pacing>,
    pub(crate) minimum: Option<Setting<Duration>>,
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

    /// One look for a copy that is played forward: ready now, or not before the
    /// moment given, which is worth another look.
    pub(super) fn look(&mut self, cost: u32, now: Instant) -> Readiness {
        self.roll(now);
        self.check(cost, now)
    }

    /// The most a job may cost under the newest configuration.
    pub(crate) fn max_cost(&self) -> u32 {
        let rate = self.rate.newest().max_cost();
        match self.quota.as_ref().and_then(Balance::newest) {
            Some(quota) => rate.min(quota.capacity()),
            None => rate,
        }
    }

    /// The most a job may cost and still start by waiting, under the newest
    /// configuration. A quota that resets to less than its capacity gets higher
    /// only through an adjustment. A manual quota counts in full: its credit
    /// comes by hand by design.
    fn max_by_waiting(&self) -> u32 {
        match self.quota.as_ref().and_then(Balance::newest) {
            Some(Quota::Reset { credits, .. }) => self.max_cost().min(credits),
            _ => self.max_cost(),
        }
    }

    /// Whether replacing this configuration by `next` leaves one of the queued
    /// jobs with these costs unable to start by waiting. If so: the highest such
    /// cost, the option of `next` that it is too expensive for, and the most that
    /// a job may cost. A job that already waits for an adjustment is not in the
    /// way, and hides no cheaper one.
    pub(crate) fn strands(&self, next: &Self, costs: &[u32]) -> Option<(u32, &'static str, u32)> {
        let (capacity, most) = (next.max_cost(), next.max_by_waiting());
        let waited = self.max_by_waiting();
        let stranded = |cost: &u32| *cost > capacity || (*cost > most && *cost <= waited);
        let cost = costs.iter().copied().filter(stranded).max()?;
        let rule = next.rate.newest();
        let option = match rule.capacity() {
            _ if cost <= rule.max_cost() => "quota",
            Some(_) => "strategy",
            None => "limit",
        };
        Some((cost, option, most))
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
    /// How long `rule` has been in force.
    reign: Reign,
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
            reign: Reign {
                since: now,
                first: true,
            },
        }
    }

    /// The rule that will hold once every staged change has landed.
    pub(crate) fn newest(&self) -> Rule {
        self.next.as_ref().map_or(self.rule, |next| next.rule)
    }

    fn roll(&mut self, now: Instant) {
        if let Some(next) = self.next.take_if(|next| next.at <= now) {
            self.succeed(next.rule, next.at);
            self.rule = next.rule;
            self.window = next.window;
            // The switch waited for the last of them.
            self.older.clear();
        }
        // A staged sliding window forgets as the one in force does, or it grows
        // with every start until it lands.
        if let Some(next) = &mut self.next {
            next.window.roll(next.rule, next.rule.per, now);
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
        // A switch that is staged keeps its moment: the same update sent again and
        // again must not put it off for ever.
        let staged = self.next.take().map(|next| next.at);
        let (old, reign) = (self.rule, self.reign);
        match &mut self.window {
            Window::Sliding(log) if rule.is_sliding() => {
                log.reach_back(old, rule, now);
                if let Some(until) = now.checked_add(old.per) {
                    self.keep(old, until);
                }
                self.succeed(rule, now);
                self.rule = rule;
            }
            Window::Bucket(bucket) if rule.capacity().is_some() => {
                bucket.change(old, rule, now);
                self.succeed(rule, now);
                self.rule = rule;
            }
            window => {
                let boundary = match window {
                    Window::Fixed { start, .. } => start.checked_add(old.per),
                    Window::Sliding(_) | Window::Bucket(_) => now.checked_add(old.per),
                };
                // An unreachable boundary keeps the old rule for good.
                let Some(at) = staged.or(boundary) else {
                    return;
                };
                // Replaced sliding rules are enforced to their end, so the switch
                // waits for the last of them.
                let lapses = self.older.iter().map(|&(_, until)| until);
                let at = lapses.fold(at, Instant::max);
                let carries = rule.strategy != old.strategy;
                let window = if carries {
                    window.hand_over((old, reign), rule, at, now)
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

    /// Notes that `rule` takes over at `at`. The rule in force sent again is no
    /// change: it goes on accounting for the starts as far back as it did.
    fn succeed(&mut self, rule: Rule, at: Instant) {
        if rule != self.rule {
            self.reign = Reign {
                since: at,
                first: false,
            };
        }
    }

    /// Keeps enforcing a replaced sliding rule until `until`. Beyond `MAX_OLDER`
    /// rules, the two oldest become one that is as strict as both and lasts as
    /// long as the later one.
    fn keep(&mut self, old: Rule, until: Instant) {
        self.older
            .retain(|(each, _)| each.limit < old.limit || each.per > old.per);
        self.older.push((old, until));
        if self.older.len() > MAX_OLDER {
            let (oldest, lapses) = self.older.remove(0);
            if let Some((next, until)) = self.older.first_mut() {
                next.limit = next.limit.min(oldest.limit);
                next.per = next.per.max(oldest.per);
                *until = (*until).max(lapses);
            }
        }
    }

    /// How many entries the sliding windows in force and staged hold.
    #[cfg(test)]
    fn remembered(&self) -> usize {
        let staged = self.next.iter().map(|next| next.window.remembered());
        self.window.remembered() + staged.sum::<usize>()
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
    fn change(&mut self, pacing: Option<Pacing>, minimum: Option<Setting<Duration>>, rate: &Rate) {
        self.pacing = pacing.unwrap_or(self.pacing);
        self.minimum = match minimum {
            Some(Setting::To(spacing)) => Some(spacing),
            Some(Setting::Remove) => None,
            None => self.minimum,
        };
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
mod tests;
