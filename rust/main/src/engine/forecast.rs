//! When a waiting job would start, if only time decided it.
//!
//! A forecast plays a copy of the credits forward through the steps the scheduler
//! takes: it starts the head of the queue, lets a caller outside in after every
//! start, and drops a job when its own time runs out. It changes nothing.

use std::{
    collections::{BTreeSet, HashMap, HashSet, btree_set},
    iter::Peekable,
    time::Duration,
};

use tokio::time::Instant;

use super::{
    Gate, Job, Place, Settings, State,
    credits::Credits,
    gate::Readiness,
    queue::{Queue, Room},
};

/// Stands for a job that is not submitted yet.
pub(super) const NEWCOMER: u64 = u64::MAX;

/// A job that has not started.
#[derive(Debug, Clone, Copy)]
pub(super) struct Waiter {
    pub(super) cost: u32,
    pub(super) priority: i32,
    /// When its current stage times out.
    pub(super) expiry: Option<Instant>,
    /// Its own start deadline, which it keeps when it enters the queue.
    pub(super) start_by: Option<Instant>,
}

/// The jobs that have not started, as the engine holds them.
pub(super) struct Line<'a, W> {
    pub(super) credits: &'a Credits,
    pub(super) queue: &'a Queue,
    /// Callers outside the full queue, in arrival order.
    pub(super) outside: &'a Room,
    /// Every timeout of the engine, those of running jobs too.
    pub(super) expiries: &'a BTreeSet<(Instant, u64)>,
    pub(super) max_queued: usize,
    pub(super) queue_wait_timeout: Option<Duration>,
    /// Jobs whose token has fired: they leave as soon as their callers notice.
    pub(super) cancelled: Vec<u64>,
    /// A job of the line. `None` for a job that runs or is unknown.
    pub(super) waiter: W,
}

/// What is asked of a forecast.
#[derive(Debug, Clone, Copy)]
pub(super) struct Question {
    /// The job whose start is asked for. Its own timeouts do not count.
    pub(super) target: u64,
    /// What `NEWCOMER` stands for. It joins the line last.
    pub(super) newcomer: Option<Waiter>,
    pub(super) now: Instant,
    /// The answer matters only up to this moment: later is later.
    pub(super) limit: Option<Instant>,
}

/// When the target starts, and how many times the credits were asked. `None`
/// means that time alone does not get there. With a limit, a start after it is
/// reported as some moment after it.
pub(super) fn forecast<W>(line: &Line<'_, W>, question: Question) -> (Option<Instant>, usize)
where
    W: Fn(u64) -> Option<Waiter>,
{
    let settled: HashSet<u64> = line.cancelled.iter().copied().collect();
    let mut queue = line.queue.clone();
    for seq in &line.cancelled {
        queue.remove(*seq);
    }
    let mut outside = line.outside.clone();
    for seq in &line.cancelled {
        outside.remove(*seq);
    }
    // It arrived last, and its number is the highest.
    if question.newcomer.is_some() {
        outside.push(NEWCOMER);
    }
    let mut replay = Replay {
        line,
        question,
        credits: line.credits.clone(),
        queue,
        outside,
        settled,
        entered: HashMap::new(),
        entries: BTreeSet::new(),
        engine: line.expiries.iter().peekable(),
        wake: None,
        steps: 0,
    };
    (replay.run(), replay.steps)
}

impl State {
    /// When the job `target` would start, if only time decides that: the jobs
    /// ahead count unless their token has fired or their own time runs out first.
    /// `NEWCOMER` is a job with the cost and the priority given, submitted now.
    /// A start after `limit` is reported as some moment after it.
    pub(super) fn start_of(
        &self,
        settings: &Settings,
        target: u64,
        (cost, priority): (u32, i32),
        now: Instant,
        limit: Option<Instant>,
    ) -> Option<Instant> {
        let Gate::Credits(credits) = &self.gate else {
            return None;
        };
        let waits = |job: &Job| !matches!(job.place, Place::Running { .. });
        // Only the jobs that wait are looked at: those that run may be many more.
        let waiting = self.queue.iter().chain(self.waiting.iter());
        let cancelled = |seq: &u64| self.jobs.get(seq).is_some_and(Job::is_cancelled);
        let line = Line {
            credits,
            queue: &self.queue,
            outside: &self.waiting,
            expiries: &self.expiries,
            max_queued: self.max_queued,
            queue_wait_timeout: settings.queue_wait_timeout,
            cancelled: waiting.filter(cancelled).collect(),
            waiter: |seq| {
                let job = self.jobs.get(&seq).filter(|job| waits(job))?;
                Some(Waiter {
                    cost: job.cost,
                    priority: job.priority,
                    expiry: job.expiry,
                    start_by: job.start_by,
                })
            },
        };
        let newcomer = Waiter {
            cost,
            priority,
            expiry: None,
            start_by: None,
        };
        let question = Question {
            target,
            newcomer: (target == NEWCOMER).then_some(newcomer),
            now,
            limit,
        };
        forecast(&line, question).0
    }
}

struct Replay<'a, W> {
    line: &'a Line<'a, W>,
    question: Question,
    credits: Credits,
    queue: Queue,
    outside: Room,
    /// Jobs whose timeout in the engine no longer counts: they started, left, or
    /// entered the queue, which gave them another.
    settled: HashSet<u64>,
    /// The timeouts of jobs that entered the queue here, by job and in order.
    entered: HashMap<u64, Option<Instant>>,
    entries: BTreeSet<(Instant, u64)>,
    engine: Peekable<btree_set::Iter<'a, (Instant, u64)>>,
    /// When the head of the line is worth another look.
    wake: Option<Instant>,
    steps: usize,
}

impl<W: Fn(u64) -> Option<Waiter>> Replay<'_, W> {
    fn run(&mut self) -> Option<Instant> {
        let mut now = self.question.now;
        loop {
            // A start allowed at this very moment wins over a timeout at this moment.
            if self.pump(now) || (self.expire(now) && self.pump(now)) {
                return Some(now);
            }
            let next = earliest(self.wake, self.next_expiry().map(|(at, _)| at))?;
            if self.question.limit.is_some_and(|limit| next > limit) {
                // It is proven late only when time is what the line waits for.
                return self.wake.map(|_| next);
            }
            now = next;
        }
    }

    /// Starts jobs in order until the next one cannot start. Returns whether the
    /// target started.
    fn pump(&mut self, now: Instant) -> bool {
        self.wake = None;
        loop {
            let head = self.queue.head();
            if let Some(seq) = head.or_else(|| self.outside.first()) {
                let Some(waiter) = self.waiter(seq).filter(|_| !self.is_stale(seq, now)) else {
                    self.remove(seq);
                    continue;
                };
                self.steps += 1;
                match self.credits.look(waiter.cost, now) {
                    Readiness::Ready => {
                        self.credits.spend(waiter.cost, now);
                        if head.is_some() {
                            self.queue.pop();
                        } else {
                            self.outside.remove(seq);
                        }
                        self.settle(seq);
                        if seq == self.question.target {
                            return true;
                        }
                        while self.let_one_in(now) {}
                        continue;
                    }
                    Readiness::At(at) => self.wake = Some(at),
                    Readiness::Blocked => {}
                }
            }
            if !self.let_one_in(now) {
                return false;
            }
        }
    }

    /// Moves the first caller outside into the queue, if there is room. Returns
    /// whether the line changed.
    fn let_one_in(&mut self, now: Instant) -> bool {
        if self.queue.len() >= self.line.max_queued {
            return false;
        }
        let Some(seq) = self.outside.first() else {
            return false;
        };
        self.outside.remove(seq);
        self.settle(seq);
        let Some(waiter) = self.waiter(seq).filter(|_| !self.is_stale(seq, now)) else {
            return true;
        };
        self.queue.push(seq, waiter.priority);
        let timeout = self.line.queue_wait_timeout;
        let expiry = earliest(timeout.and_then(|d| now.checked_add(d)), waiter.start_by);
        self.entered.insert(seq, expiry);
        self.entries.extend(expiry.map(|at| (at, seq)));
        true
    }

    /// Drops every job whose time has run out. Returns whether one was.
    fn expire(&mut self, now: Instant) -> bool {
        let mut any = false;
        while let Some((_, seq)) = self.next_expiry().filter(|&(at, _)| at <= now) {
            self.remove(seq);
            any = true;
        }
        any
    }

    /// The next timeout of a job that is still in the line.
    fn next_expiry(&mut self) -> Option<(Instant, u64)> {
        let target = self.question.target;
        while let Some(&&(_, seq)) = self.engine.peek() {
            if seq != target && !self.settled.contains(&seq) && (self.line.waiter)(seq).is_some() {
                break;
            }
            self.engine.next();
        }
        let here = self.entries.iter().find(|&&(_, seq)| seq != target);
        match (self.engine.peek().copied().copied(), here.copied()) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    fn waiter(&self, seq: u64) -> Option<Waiter> {
        if seq == NEWCOMER {
            self.question.newcomer
        } else {
            (self.line.waiter)(seq)
        }
    }

    /// Whether the job's time ran out before `now`, unnoticed so far.
    fn is_stale(&self, seq: u64, now: Instant) -> bool {
        let expiry = match self.entered.get(&seq) {
            Some(expiry) => *expiry,
            None => self.waiter(seq).and_then(|waiter| waiter.expiry),
        };
        seq != self.question.target && expiry.is_some_and(|at| at < now)
    }

    /// Takes a job out of the line.
    fn remove(&mut self, seq: u64) {
        if !self.queue.remove(seq) {
            self.outside.remove(seq);
        }
        self.settle(seq);
    }

    /// Forgets the job's timeouts.
    fn settle(&mut self, seq: u64) {
        if let Some(Some(at)) = self.entered.remove(&seq) {
            self.entries.remove(&(at, seq));
        }
        self.settled.insert(seq);
    }
}

fn earliest(a: Option<Instant>, b: Option<Instant>) -> Option<Instant> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Pacing, ThroughputStrategy,
        engine::{Rate, Rule, Spacing},
    };

    const SECOND: Duration = Duration::from_secs(1);

    fn credits(limit: u32, now: Instant) -> Credits {
        let rule = Rule {
            limit,
            per: SECOND,
            strategy: ThroughputStrategy::SlidingWindow,
        };
        Credits {
            rate: Rate::new(rule, now),
            spacing: Spacing::new(Pacing::Burst, None),
            quota: None,
            generation: 1,
        }
    }

    fn waiter(expiry: Option<Instant>) -> Waiter {
        Waiter {
            cost: 1,
            priority: 0,
            expiry,
            start_by: None,
        }
    }

    /// Asks when a newcomer starts behind `queued` jobs, one start per second.
    fn behind(queued: u64, limit: Option<Duration>) -> (Option<Duration>, usize) {
        let now = Instant::now();
        let mut queue = Queue::default();
        (0..queued).for_each(|seq| queue.push(seq, 0));
        let line = Line {
            credits: &credits(1, now),
            queue: &queue,
            outside: &Room::default(),
            expiries: &BTreeSet::new(),
            max_queued: usize::MAX,
            queue_wait_timeout: None,
            cancelled: Vec::new(),
            waiter: |_| Some(waiter(None)),
        };
        let question = Question {
            target: NEWCOMER,
            newcomer: Some(waiter(None)),
            now,
            limit: limit.map(|limit| now + limit),
        };
        let (start, steps) = forecast(&line, question);
        (start.map(|at| at - now), steps)
    }

    // JO-016: behind a thousand jobs at one per second, the newcomer starts after
    // a thousand seconds
    #[test]
    fn a_forecast_plays_the_whole_line() {
        let (start, steps) = behind(1000, None);
        assert_eq!(start, Some(SECOND * 1000));
        assert!((1001..=2100).contains(&steps), "{steps} steps");
    }

    // JO-018 with D-166: a deadline is checked under the engine's lock, so the
    // forecast stops where the deadline is passed, however long the line is
    #[test]
    fn a_forecast_stops_once_the_deadline_is_passed() {
        let (start, steps) = behind(1000, Some(SECOND * 3));
        assert!(start.is_some_and(|at| at > SECOND * 3), "{start:?}");
        assert!(steps <= 10, "{steps} steps for a deadline 3 starts away");
        let (start, steps) = behind(100_000, Some(SECOND * 3));
        assert!(start.is_some_and(|at| at > SECOND * 3), "{start:?}");
        assert!(steps <= 10, "{steps} steps behind a longer line");
    }

    // QA-020 at scale (D-166): a caller whose time runs out in a forecast costs
    // no walk through the waiting room
    #[test]
    fn callers_that_give_up_do_not_walk_the_waiting_room() {
        const CALLERS: u64 = 400_000;
        let (done, finished) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let now = Instant::now();
            let gives_up = now + SECOND * 60;
            let mut queue = Queue::default();
            queue.push(0, 0);
            let mut outside = Room::default();
            (1..=CALLERS).for_each(|seq| outside.push(seq));
            let expiries = (1..=CALLERS).map(|seq| (gives_up, seq)).collect();
            let line = Line {
                credits: &credits(1, now),
                queue: &queue,
                outside: &outside,
                expiries: &expiries,
                max_queued: 1,
                queue_wait_timeout: None,
                cancelled: Vec::new(),
                waiter: |seq| Some(waiter((seq > 0).then_some(gives_up))),
            };
            let question = Question {
                target: NEWCOMER,
                newcomer: Some(waiter(None)),
                now,
                limit: None,
            };
            let _ = done.send(forecast(&line, question).0.map(|at| at - now));
        });
        // A hang guard: a walk for each caller takes minutes.
        let start = finished.recv_timeout(Duration::from_secs(40));
        assert_eq!(start, Ok(Some(SECOND * 62)));
    }

    // JO-018 with D-115: a job ahead that runs out of time before it starts, or
    // whose token has fired, is not in the way
    #[test]
    fn jobs_that_will_not_start_are_not_in_the_way() {
        let now = Instant::now();
        let mut queue = Queue::default();
        (0..4).for_each(|seq| queue.push(seq, 0));
        // Job 1 gives up after 0.5 s, before its turn at 1 s. Job 2 is cancelled.
        let expiries = BTreeSet::from([(now + SECOND / 2, 1)]);
        let line = Line {
            credits: &credits(1, now),
            queue: &queue,
            outside: &Room::default(),
            expiries: &expiries,
            max_queued: usize::MAX,
            queue_wait_timeout: None,
            cancelled: vec![2],
            waiter: |seq| Some(waiter((seq == 1).then_some(now + SECOND / 2))),
        };
        let question = Question {
            target: NEWCOMER,
            newcomer: Some(waiter(None)),
            now,
            limit: None,
        };
        // Jobs 0 and 3 start at 0 s and 1 s.
        assert_eq!(forecast(&line, question).0, Some(now + SECOND * 2));
    }
}
