//! Random starts and random updates of a `ThroughputController`, against every
//! bound that its rules promise. Time is a clock moved by hand on a
//! `current_thread` runtime, so a seed replays exactly; see `stress_support`.
//!
//! - A sliding window in force: no trailing period holds more than its limit,
//!   whichever rule started what is in it.
//! - A replaced sliding window holds for one more of its periods.
//! - A fixed window: no window of the rule holds more than its limit, and its
//!   first one counts what the sliding window before it let start.
//! - A token bucket never starts more than it held and refilled.
//! - A timed quota: no interval starts more than it was reset to.
//!
//! And one bound the other way, so that starts are not held back for nothing: a
//! fixed window with far more room than anything before it could have used
//! opens with most of that room. Half of the seeds send such windows, with a
//! quota that never gets in their way.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod common;
mod stress_support;

use std::{
    convert::Infallible,
    future::{poll_fn, ready},
    sync::{Arc, Mutex},
    task::{Poll, Waker},
    time::Duration,
};

use common::MS;
use limitful::{
    BoxFuture, Clock, ControllerEvent, JobOptions, Pacing, Quota, Start, ThroughputController,
    ThroughputStrategy, ThroughputUpdate,
};
use stress_support::{Dice, rounds};
use tokio::time::Instant;

const SLIDING: ThroughputStrategy = ThroughputStrategy::SlidingWindow;
const FIXED: ThroughputStrategy = ThroughputStrategy::FixedWindow;

/// A clock moved by hand. `ManualClock` yields many times at every step, which
/// is too slow for the millions of steps made here.
#[derive(Clone)]
struct Hand(Arc<Mutex<Time>>);

/// The time, and who waits for a later one.
type Time = (Instant, Vec<(Instant, Waker)>);

impl Hand {
    /// Moves time and lets the tasks run that waited for no more than that.
    async fn advance(&self, by: Duration) {
        let due: Vec<Waker> = {
            let mut time = self.0.lock().unwrap();
            time.0 += by;
            let now = time.0;
            let (due, later): (Vec<_>, Vec<_>) = time.1.drain(..).partition(|&(at, _)| at <= now);
            time.1 = later;
            due.into_iter().map(|(_, waker)| waker).collect()
        };
        if due.is_empty() {
            return;
        }
        due.into_iter().for_each(Waker::wake);
        for _ in 0..4 {
            tokio::task::yield_now().await;
        }
    }
}

impl Clock for Hand {
    fn now(&self) -> Instant {
        self.0.lock().unwrap().0
    }

    fn sleep_until(&self, until: Instant) -> BoxFuture<'static, ()> {
        let time = Arc::clone(&self.0);
        Box::pin(poll_fn(move |cx| {
            let mut time = time.lock().unwrap();
            if time.0 >= until {
                return Poll::Ready(());
            }
            time.1.push((until, cx.waker().clone()));
            Poll::Pending
        }))
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
struct Rule {
    limit: u32,
    per: Duration,
    strategy: ThroughputStrategy,
}

fn number(dice: &mut Dice, low: u64, high: u64) -> u32 {
    u32::try_from(dice.between(low, high)).unwrap()
}

fn rule(dice: &mut Dice) -> Rule {
    let capacity = number(dice, 1, 12);
    let start = match dice.below(3) {
        0 => Start::Empty,
        1 => Start::Full,
        _ => Start::Tokens(capacity / 2),
    };
    let strategy = match dice.below(6) {
        0 => FIXED,
        1 => ThroughputStrategy::TokenBucket { capacity, start },
        _ => SLIDING,
    };
    let longest = if dice.one_in(5) { 300 } else { 60 };
    Rule {
        limit: number(dice, 1, 9),
        per: MS * number(dice, 1, longest),
        strategy,
    }
}

/// The highest limit and capacity of every other rule.
const MOST: u32 = 12;

/// A limit far above what the rules before it can have let start.
const ROOMY: u32 = 100_000;

/// A rule to send: any at all, or one that stresses what the controller has
/// to remember, made from the newest one.
fn next_rule(dice: &mut Dice, newest: Rule) -> Rule {
    let mut next = newest;
    match dice.below(6) {
        // A higher limit over a longer period.
        0 | 1 => {
            next.limit = (newest.limit + number(dice, 1, 8)).min(12);
            next.per = (newest.per * number(dice, 2, 12)).min(MS * 600);
        }
        // A low limit, perhaps with another strategy.
        2 => {
            next = rule(dice);
            next.limit = number(dice, 1, 2);
        }
        _ => return rule(dice),
    }
    if dice.one_in(2) {
        next.strategy = SLIDING;
    }
    next
}

/// What the rules have promised about the starts so far.
struct Book {
    zero: Instant,
    /// Every start, as (time since `zero`, cost), in order.
    starts: Vec<(Duration, u32)>,
    /// The rule sent last.
    newest: Rule,
    /// Whether roomy fixed windows are sent.
    roomy: bool,
    /// The rule in force at the latest look, and since when.
    rule: Rule,
    since: Duration,
    /// The rule that was in force before that one.
    before: Option<Rule>,
    /// Whether time only moved in steps that show when a rule took over.
    exact: bool,
    /// The starts made under the rule in force.
    own: Vec<(Duration, u32)>,
    /// Replaced sliding rules, and until when they hold.
    replaced: Vec<(Rule, Duration)>,
    /// What a token bucket holds, and when that was worked out.
    level: f64,
    level_at: Duration,
    /// The quota's interval, and what each update reset it to, by time.
    every: Duration,
    quotas: Vec<(Duration, u32)>,
    log: Vec<String>,
}

impl Book {
    fn refill(&mut self, now: Duration) {
        if let ThroughputStrategy::TokenBucket { capacity, .. } = self.rule.strategy {
            let passed = now.saturating_sub(self.level_at).as_secs_f64();
            let rate = f64::from(self.rule.limit) / self.rule.per.as_secs_f64();
            self.level = (self.level + passed * rate).min(f64::from(capacity));
        }
        self.level_at = self.level_at.max(now);
    }

    /// A roomy window opens with room left. Whatever is assumed about the rules
    /// before it is a few of their limits, or of what they let start.
    fn opens_with_room(&self, available: u32, rule: Rule) {
        let started: u32 = self.starts.iter().map(|(_, cost)| cost).sum();
        let least = rule.limit - 4 * (started + 3 * MOST);
        self.require(
            available >= least,
            &format!("only {available} of {rule:?} are free, {started} ever started"),
        );
    }

    /// Notes which rule is in force at `now`.
    fn look(&mut self, now: Duration, rule: Rule, available: u32) {
        self.refill(now);
        if rule == self.rule {
            return;
        }
        self.log.push(format!("{now:?} in force: {rule:?}"));
        match rule.strategy {
            ThroughputStrategy::TokenBucket { capacity, .. } => {
                let stays = self.rule.strategy.capacity_of().is_some();
                // A bucket that stays one keeps its tokens; a new one is empty.
                self.level = if stays {
                    self.level.min(f64::from(capacity))
                } else {
                    0.0
                };
            }
            _ => self.level = 0.0,
        }
        if rule.limit >= ROOMY {
            self.opens_with_room(available, rule);
        }
        self.before = Some(self.rule);
        self.rule = rule;
        self.since = now;
        self.own.clear();
    }

    /// Records a start and checks every bound that holds at its moment.
    fn start(&mut self, at: Duration, cost: u32) {
        self.refill(at);
        self.starts.push((at, cost));
        self.own.push((at, cost));
        self.log.push(format!("{at:?} start {cost}"));
        let rule = self.rule;
        match rule.strategy {
            SLIDING => self.trailing(at, rule),
            FIXED if self.exact => self.window(at, rule),
            ThroughputStrategy::TokenBucket { .. } if self.exact => {
                self.level -= f64::from(cost);
                let short = self.level;
                self.require(short > -1e-6, &format!("the bucket is short: {short}"));
            }
            _ => {}
        }
        let holding: Vec<Rule> = self
            .replaced
            .iter()
            .filter(|&&(_, until)| at < until)
            .map(|&(rule, _)| rule)
            .collect();
        for replaced in holding {
            self.trailing(at, replaced);
        }
        self.quota(at);
    }

    fn trailing(&self, at: Duration, rule: Rule) {
        let recent = self.starts.iter().rev();
        let spent: u32 = recent
            .take_while(|(each, _)| at.saturating_sub(*each) < rule.per)
            .map(|(_, cost)| cost)
            .sum();
        self.require(
            spent <= rule.limit,
            &format!("{spent} started in the {:?} of {rule:?}", rule.per),
        );
    }

    fn window(&self, at: Duration, rule: Rule) {
        let number = |at: Duration| at.saturating_sub(self.since).as_nanos() / rule.per.as_nanos();
        let mine: u32 = self
            .own
            .iter()
            .filter(|(each, _)| number(*each) == number(at))
            .map(|(_, cost)| cost)
            .sum();
        self.require(
            mine <= rule.limit,
            &format!("{mine} started in one window of {rule:?}"),
        );
        // The first window after a sliding one counts what that one still knew.
        let Some(before) = self.before.filter(|before| before.strategy == SLIDING) else {
            return;
        };
        if number(at) == 0 {
            let reach = rule.per.min(before.per);
            let recent = self.starts.iter().rev();
            let spent: u32 = recent
                .take_while(|(each, _)| self.since.saturating_sub(*each) < reach)
                .map(|(_, cost)| cost)
                .sum();
            self.require(
                spent <= rule.limit,
                &format!("{spent} started around the switch to {rule:?}"),
            );
        }
    }

    fn quota(&self, at: Duration) {
        let interval = at.as_nanos() / self.every.as_nanos();
        let began = self.every * u32::try_from(interval).unwrap();
        // What was sent before the interval began set its balance.
        let sent = self.quotas.iter().rev().find(|(when, _)| *when < began);
        let balance = sent.map_or(self.quotas[0].1, |&(_, credits)| credits);
        let recent = self.starts.iter().rev();
        let spent: u32 = recent
            .take_while(|(each, _)| *each >= began)
            .map(|(_, cost)| cost)
            .sum();
        self.require(
            spent <= balance,
            &format!("{spent} of a quota of {balance} since {began:?}"),
        );
    }

    fn require(&self, holds: bool, what: &str) {
        let tail = self.log.len().saturating_sub(80);
        assert!(
            holds,
            "{what}, at {:?}\n{}",
            self.starts.last().map(|start| start.0),
            self.log[tail..].join("\n")
        );
    }
}

trait CapacityOf {
    fn capacity_of(self) -> Option<u32>;
}

impl CapacityOf for ThroughputStrategy {
    fn capacity_of(self) -> Option<u32> {
        match self {
            Self::TokenBucket { capacity, .. } => Some(capacity),
            _ => None,
        }
    }
}

fn in_force(pace: &ThroughputController) -> Rule {
    let seen = pace.snapshot();
    Rule {
        limit: seen.limit,
        per: seen.per,
        strategy: seen.strategy,
    }
}

/// A run of one seed.
struct Round {
    clock: Hand,
    pace: ThroughputController,
    started: Arc<Mutex<Vec<(Instant, u32)>>>,
    checked: usize,
    book: Book,
}

impl Round {
    fn now(&self) -> Duration {
        self.clock.now() - self.book.zero
    }

    /// Checks what started since the latest look. It all started at this
    /// instant, under the rule that is in force now, except what a commit
    /// started before it applied an update: that came under the rule before.
    fn observe(&mut self) {
        let now = self.now();
        let new: Vec<(Instant, u32)> = self.started.lock().unwrap()[self.checked..].to_vec();
        self.checked += new.len();
        let update = new.iter().position(|&(_, cost)| cost == 0);
        let (before, after) = new.split_at(update.unwrap_or(0));
        for &(at, cost) in before {
            self.book.start(at - self.book.zero, cost);
        }
        let available = self.pace.snapshot().credits_available;
        self.book.look(now, in_force(&self.pace), available);
        for &(at, cost) in after.iter().filter(|&&(_, cost)| cost > 0) {
            self.book.start(at - self.book.zero, cost);
        }
    }

    async fn pass(&mut self, by: u32) {
        let (steps, each) = if self.book.exact {
            (by, MS)
        } else {
            (1, MS * by)
        };
        for _ in 0..steps {
            self.clock.advance(each).await;
            self.observe();
        }
    }

    async fn update(&mut self, dice: &mut Dice) {
        let mut next = next_rule(dice, self.book.newest);
        next.limit = next.limit.min(MOST);
        if self.book.roomy && dice.one_in(4) {
            next.strategy = FIXED;
            next.limit = ROOMY + number(dice, 0, 9);
        }
        let mut update = ThroughputUpdate::new(next.limit, next.per, next.strategy);
        if dice.one_in(8) {
            let pacing = [Pacing::Burst, Pacing::Smooth][usize::from(dice.one_in(2))];
            update = update.pacing(pacing);
        }
        let credits = dice.one_in(6).then(|| number(dice, 9, 40));
        let credits = credits.map(|credits| if self.book.roomy { 10 * ROOMY } else { credits });
        if let Some(credits) = credits {
            update = update.quota(Quota::Reset {
                capacity: credits,
                credits,
                every: self.book.every,
            });
        }
        let old = self.book.rule;
        if self.pace.update(update).await.is_err() {
            return;
        }
        self.book.newest = next;
        let now = self.now();
        self.book.log.push(format!("{now:?} update {next:?}"));
        if old.strategy == SLIDING && next.strategy == SLIDING {
            self.book.replaced.push((old, now + old.per));
        }
        if let Some(credits) = credits {
            self.book.log.push(format!("{now:?} quota {credits}"));
            self.book.quotas.push((now, credits));
        }
        self.observe();
    }

    /// Submits jobs, each waiting in the queue if the controller has one.
    async fn submit(&mut self, dice: &mut Dice, queue: bool) {
        let jobs = if dice.one_in(4) { 12 } else { 1 };
        for _ in 0..jobs {
            let cost = number(dice, 1, 9.min(u64::from(self.book.rule.limit)));
            let options = JobOptions::new().cost(cost);
            let work = ready(Ok::<_, Infallible>(()));
            if queue {
                self.pace.spawn_with(options, work).detach();
            } else {
                let _refused = self.pace.run_with(options, work).await;
            }
            self.observe();
        }
    }
}

async fn play(seed: u64) {
    let mut dice = Dice::new(seed);
    let queued = if dice.one_in(3) {
        usize::try_from(dice.between(1, 8)).unwrap()
    } else {
        0
    };
    // Large steps with a queue would hide which rule started a queued job.
    let exact = queued > 0 || !dice.one_in(3);
    let clock = Hand(Arc::new(Mutex::new((Instant::now(), Vec::new()))));
    let first = rule(&mut dice);
    let every = MS * number(&mut dice, 20, 400);
    let roomy = dice.one_in(2);
    let credits = number(&mut dice, 9, 60);
    let credits = if roomy { 10 * ROOMY } else { credits };
    let zero = clock.now();
    let pace = ThroughputController::builder(first.limit, first.per, first.strategy)
        .quota(Quota::Reset {
            capacity: credits,
            credits,
            every,
        })
        .max_queued(queued)
        .clock(clock.clone())
        .build()
        .unwrap();
    let started = Arc::new(Mutex::new(Vec::new()));
    let sink = Arc::clone(&started);
    // An update is noted as a start that costs nothing, in its place among them.
    let _subscription = pace.subscribe(move |event| {
        let noted = match *event {
            ControllerEvent::CreditsSpent {
                cost, occurred_at, ..
            } => (occurred_at, cost),
            ControllerEvent::ConfigurationUpdated { occurred_at, .. } => (occurred_at, 0),
            _ => return,
        };
        sink.lock().unwrap().push(noted);
    });
    let level = match first.strategy {
        ThroughputStrategy::TokenBucket { capacity, start } => match start {
            Start::Empty => 0,
            Start::Full => capacity,
            Start::Tokens(tokens) => tokens.min(capacity),
        },
        _ => 0,
    };
    let book = Book {
        zero,
        starts: Vec::new(),
        newest: first,
        roomy,
        rule: first,
        since: Duration::ZERO,
        before: None,
        exact,
        own: Vec::new(),
        replaced: Vec::new(),
        level: f64::from(level),
        level_at: Duration::ZERO,
        every,
        quotas: vec![(Duration::ZERO, credits)],
        log: vec![format!("first: {first:?}, quota {credits} each {every:?}")],
    };
    let mut round = Round {
        clock,
        pace,
        started,
        checked: 0,
        book,
    };
    for _ in 0..120 {
        match dice.below(10) {
            0 | 1 => round.update(&mut dice).await,
            2..=4 => {
                let by = number(&mut dice, 1, 40);
                round.pass(by).await;
            }
            _ => round.submit(&mut dice, queued > 0).await,
        }
    }
}

// TC-001, TC-002, TC-003, TC-017 is blocked; Rust's documented staging: whatever
// updates came before, no window of any rule holds more than its bound
#[test]
fn no_sequence_of_updates_passes_a_bound() {
    rounds(1_500, |seed| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .build()
            .unwrap();
        runtime.block_on(play(seed));
    });
}
