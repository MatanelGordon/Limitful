//! How the gates of a throughput limit behave over time, without an engine.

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

/// Random jobs, each started as early as allowed.
struct Played {
    /// When each job started and what it cost.
    starts: Vec<(Duration, u32)>,
    /// When the rule was changed.
    changed_at: Duration,
    /// When the new rule took the place of the old one.
    landed_at: Duration,
}

impl Played {
    fn before(&self, end: Duration) -> Vec<(Duration, u32)> {
        let early = self.starts.iter().filter(|start| start.0 < end);
        early.copied().collect()
    }

    /// The starts made while the old rule was in force, and the others. A start
    /// at the very moment of the change came before it if it was asked for first.
    fn around_the_change(&self) -> [Vec<(Duration, u32)>; 2] {
        let starts = self.starts.iter().copied().enumerate();
        let (new, old): (Vec<_>, Vec<_>) =
            starts.partition(|&(job, (at, _))| job >= CHANGE && at >= self.landed_at);
        [old, new].map(|side| side.into_iter().map(|(_, start)| start).collect())
    }
}

/// The job before which `simulate` changes the rule.
const CHANGE: usize = 30;

/// Starts 60 random jobs as early as allowed. Before job `CHANGE` the rule
/// becomes `change`.
fn simulate(dice: &mut Dice, first: Rule, change: Option<Rule>) -> Played {
    let zero = Instant::now();
    let mut now = zero;
    let (mut changed_at, mut landed_at) = (Duration::MAX, Duration::MAX);
    let mut credits = credits(first, now);
    let mut starts = Vec::new();
    for step in 0..60 {
        if let Some(rule) = change.filter(|_| step == CHANGE) {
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
            landed_at = credits.rate.next.as_ref().map_or(now, |next| next.at) - zero;
        }
        if dice.roll(4) == 0 {
            now += MS * dice.roll(150);
        }
        let cost = 1 + dice.roll(credits.max_cost());
        let predicted = looked(&credits, cost, now);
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
    Played {
        starts,
        changed_at,
        landed_at,
    }
}

/// The most credits in the trailing period of a start made under the new rule,
/// with the starts before the change counted too.
fn fullest_trailing(played: &Played, per: Duration) -> u32 {
    let starts = played.starts.iter().enumerate();
    let under_new = starts.filter(|&(job, &(at, _))| job >= CHANGE && at >= played.landed_at);
    let spent = under_new.map(|(_, &(at, _))| {
        let trailing = played.starts.iter().filter(|each| {
            let age = at.checked_sub(each.0);
            age.is_some_and(|age| age < per)
        });
        trailing.map(|(_, cost)| cost).sum()
    });
    spent.max().unwrap_or(0)
}

/// When the job starts, found by single looks at a copy, as a forecast does.
fn looked(credits: &Credits, cost: u32, now: Instant) -> Option<Instant> {
    let (mut copy, mut at) = (credits.clone(), now);
    loop {
        match copy.look(cost, at) {
            Readiness::Ready => return Some(at),
            Readiness::At(next) => at = next,
            Readiness::Blocked => return None,
        }
    }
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

/// Whether the starts keep to the rule. Fixed windows are counted from `anchor`.
fn obeys(rule: Rule, starts: &[(Duration, u32)], anchor: Duration) -> bool {
    let per = rule.per.as_nanos();
    match rule.strategy {
        ThroughputStrategy::FixedWindow => {
            let window = |at: Duration| at.saturating_sub(anchor).as_nanos() / per;
            starts.iter().all(|&(at, _)| {
                let same = starts.iter().filter(|each| window(each.0) == window(at));
                same.map(|(_, cost)| cost).sum::<u32>() <= rule.limit
            })
        }
        ThroughputStrategy::SlidingWindow => busiest(starts, rule.per) <= rule.limit,
        // Any span holds at most the stored burst plus what arrived meanwhile.
        ThroughputStrategy::TokenBucket { capacity, .. } => {
            starts.iter().enumerate().all(|(i, &(from, _))| {
                let mut spent = 0_u128;
                starts[i..].iter().all(|&(at, cost)| {
                    spent += u128::from(cost) * per;
                    let refilled = at.saturating_sub(from).as_nanos() * u128::from(rule.limit);
                    spent <= u128::from(capacity) * per + refilled
                })
            })
        }
    }
}

/// A random rule of any strategy.
fn any_rule(dice: &mut Dice) -> Rule {
    let strategy = match dice.roll(3) {
        0 => ThroughputStrategy::FixedWindow,
        1 => ThroughputStrategy::SlidingWindow,
        _ => ThroughputStrategy::token_bucket(1 + dice.roll(9), Start::Full),
    };
    rule(1 + dice.roll(9), 1 + dice.roll(99), strategy)
}

// TC-001, TC-002, TC-003: no aligned window, no span of one period, and no span at
// all holds more than its strategy allows
#[test]
fn no_strategy_exceeds_its_limit() {
    for seed in 1..600 {
        let mut dice = Dice(seed);
        let rule = any_rule(&mut dice);
        let played = simulate(&mut dice, rule, None);
        assert!(obeys(rule, &played.starts, Duration::ZERO), "seed {seed}");
    }
}

// TC-017 is blocked; Rust's documented staging: a changed sliding limit holds the
// old rule for one more old period, and the new rule counts every start in its
// trailing window, also the ones made before the change
#[test]
fn a_changed_sliding_window_obeys_both_rules() {
    for seed in 1..400 {
        let mut dice = Dice(seed);
        let sliding = ThroughputStrategy::SlidingWindow;
        let old = rule(1 + dice.roll(9), 1 + dice.roll(99), sliding);
        let new = rule(1 + dice.roll(9), 1 + dice.roll(99), sliding);
        let played = simulate(&mut dice, old, Some(new));
        let before = played.before(played.changed_at + old.per);
        assert!(obeys(old, &before, Duration::ZERO), "seed {seed}");
        let spent = fullest_trailing(&played, new.per);
        assert!(spent <= new.limit, "seed {seed}: {spent}");
    }
}

// TC-017 is blocked; Rust's documented staging: through a change of any strategy
// to any other, the old rule holds until the new one lands, the new one holds
// from then on, and every job can still start
#[test]
fn every_strategy_change_keeps_both_limits() {
    for seed in 1..600 {
        let mut dice = Dice(seed);
        let (old, new) = (any_rule(&mut dice), any_rule(&mut dice));
        let played = simulate(&mut dice, old, Some(new));
        let [before, after] = played.around_the_change();
        assert!(obeys(old, &before, Duration::ZERO), "seed {seed}: old");
        assert!(obeys(new, &after, played.landed_at), "seed {seed}: new");
        // A sliding window also counts what started before it took over.
        let spent = fullest_trailing(&played, new.per);
        assert!(
            !new.is_sliding() || spent <= new.limit,
            "seed {seed}: {spent}"
        );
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

// A sliding limit raised step by step keeps a short list of old rules, and the
// strictest of them still holds
#[test]
fn many_raises_keep_few_old_rules() {
    let zero = Instant::now();
    let sliding = ThroughputStrategy::SlidingWindow;
    let mut credits = credits(rule(1, 1_000, sliding), zero);
    credits.spend(1, zero);
    for step in 1..=500 {
        let raised = rule(1 + step, 1_000, sliding);
        credits.rate.update(raised, zero + MS * step);
    }
    assert!(credits.rate.older.len() <= MAX_OLDER);
    assert_eq!(credits.available(zero + MS * 999), 0, "one per second");
    // The rules that were merged last as long as the latest of them.
    assert_eq!(credits.available(zero + MS * 1_200), 1);
    assert_eq!(credits.available(zero + MS * 1_500), 501);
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
