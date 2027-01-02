//! Property tests: a simulated host drives the scheduler with random event streams
//! and checks the invariants after every step.

use std::collections::{BTreeMap, BTreeSet};

use limitful_cmd_engine::{Action, JobResult, Limits, Outcome, Scheduler, SchedulerConfig};
use proptest::prelude::*;
use serde_json::json;

#[derive(Debug, Clone)]
struct PolicyGen {
    attempts: u32,
    delay_ms: u16,
    exponential: bool,
    max_delay_ms: Option<u16>,
    retry_on: bool,
}

#[derive(Debug, Clone)]
struct ConfigGen {
    concurrency: u32,
    groups: Vec<u32>,
    rate: Option<(u32, u16)>,
    keep_going: bool,
    policies: Vec<PolicyGen>,
    seed: u64,
    permits: bool,
}

impl ConfigGen {
    fn build(&self) -> Scheduler {
        let policies: Vec<_> = self
            .policies
            .iter()
            .map(|p| {
                json!({
                    "attempts": p.attempts,
                    "delay_ms": p.delay_ms,
                    "backoff": if p.exponential { "exponential" } else { "fixed" },
                    "max_delay_ms": p.max_delay_ms,
                    "retry_on": if p.retry_on { json!([1, 75]) } else { json!(null) },
                })
            })
            .collect();
        let groups: Vec<_> = self
            .groups
            .iter()
            .enumerate()
            .map(|(i, c)| json!({"name": format!("g{i}"), "concurrency": c}))
            .collect();
        let config = json!({
            "concurrency": self.concurrency,
            "groups": groups,
            "rate": self.rate.map(|(count, per)| json!({"count": count, "per_ms": u32::from(per) + 50})),
            "keep_going": self.keep_going,
            "retry_policies": policies,
            "seed": self.seed,
            "permits": self.permits,
        });
        let parsed =
            SchedulerConfig::from_json(&config.to_string()).expect("generated config is valid");
        Scheduler::new(&parsed).expect("valid scheduler")
    }
}

#[derive(Debug, Clone)]
enum Op {
    Submit {
        group: u8,
        policy: u8,
    },
    Finish {
        pick: usize,
        kind: u8,
    },
    Advance(u16),
    FireTimer,
    Close,
    Cancel,
    Limits {
        concurrency: u8,
        groups: Vec<u8>,
    },
    Permit {
        pick: usize,
        grant: bool,
        after: u16,
    },
}

fn policy_gen() -> impl Strategy<Value = PolicyGen> {
    (
        1u32..5,
        0u16..400,
        any::<bool>(),
        proptest::option::of(0u16..300),
        any::<bool>(),
    )
        .prop_map(
            |(attempts, delay_ms, exponential, max_delay_ms, retry_on)| PolicyGen {
                attempts,
                delay_ms,
                exponential,
                max_delay_ms,
                retry_on,
            },
        )
}

fn config_gen(permits: bool, with_rate: bool) -> impl Strategy<Value = ConfigGen> {
    (
        1u32..6,
        proptest::collection::vec(1u32..5, 0..4),
        proptest::option::of((1u32..5, 0u16..900)),
        any::<bool>(),
        proptest::collection::vec(policy_gen(), 0..3),
        any::<u64>(),
    )
        .prop_map(
            move |(concurrency, groups, rate, keep_going, policies, seed)| ConfigGen {
                concurrency,
                groups,
                rate: if with_rate { rate } else { None },
                keep_going,
                policies,
                seed,
                permits,
            },
        )
}

fn op_gen(with_limits: bool, with_permits: bool) -> impl Strategy<Value = Op> {
    let mut choices: Vec<(u32, BoxedStrategy<Op>)> = vec![
        (
            6,
            (any::<u8>(), any::<u8>())
                .prop_map(|(group, policy)| Op::Submit { group, policy })
                .boxed(),
        ),
        (
            6,
            (any::<usize>(), any::<u8>())
                .prop_map(|(pick, kind)| Op::Finish { pick, kind })
                .boxed(),
        ),
        (3, (0u16..700).prop_map(Op::Advance).boxed()),
        (4, Just(Op::FireTimer).boxed()),
        (1, Just(Op::Close).boxed()),
        (1, Just(Op::Cancel).boxed()),
    ];
    if with_limits {
        choices.push((
            2,
            (0u8..9, proptest::collection::vec(0u8..7, 0..4))
                .prop_map(|(concurrency, groups)| Op::Limits {
                    concurrency,
                    groups,
                })
                .boxed(),
        ));
    }
    if with_permits {
        choices.push((
            4,
            (any::<usize>(), any::<bool>(), 0u16..300)
                .prop_map(|(pick, grant, after)| Op::Permit { pick, grant, after })
                .boxed(),
        ));
    }
    proptest::strategy::Union::new_weighted(choices)
}

fn outcome(kind: u8) -> Outcome {
    match kind % 6 {
        0 | 1 => Outcome::Exit { code: 0 },
        2 => Outcome::Exit { code: 1 },
        3 => Outcome::Exit { code: 75 },
        4 => Outcome::Timeout,
        _ => {
            if kind % 12 == 5 {
                Outcome::SpawnError
            } else {
                Outcome::Cancelled
            }
        }
    }
}

struct Host {
    s: Scheduler,
    permits: bool,
    groups: usize,
    policies: usize,
    max_concurrency: usize,
    max_groups: Vec<usize>,
    eff_concurrency: usize,
    eff_groups: Vec<usize>,
    now: f64,
    next_id: u32,
    running: BTreeMap<u32, i32>,
    awaiting: BTreeSet<u32>,
    retry_wait: BTreeSet<u32>,
    submitted: BTreeSet<u32>,
    done: BTreeMap<u32, JobResult>,
    closed: bool,
    stopped: bool,
    idles: usize,
    last_wait: Option<f64>,
    start_times: Vec<f64>,
    log: Vec<Action>,
}

impl Host {
    fn new(cfg: &ConfigGen) -> Self {
        let max_groups: Vec<usize> = cfg.groups.iter().map(|&g| g as usize).collect();
        Self {
            s: cfg.build(),
            permits: cfg.permits,
            groups: cfg.groups.len(),
            policies: cfg.policies.len(),
            max_concurrency: cfg.concurrency as usize,
            eff_concurrency: cfg.concurrency as usize,
            eff_groups: max_groups.clone(),
            max_groups,
            now: 0.0,
            next_id: 0,
            running: BTreeMap::new(),
            awaiting: BTreeSet::new(),
            retry_wait: BTreeSet::new(),
            submitted: BTreeSet::new(),
            done: BTreeMap::new(),
            closed: false,
            stopped: false,
            idles: 0,
            last_wait: None,
            start_times: Vec::new(),
            log: Vec::new(),
        }
    }

    fn apply(&mut self, actions: Vec<Action>) {
        for action in &actions {
            match *action {
                Action::Start { job, group, .. } if self.permits => {
                    assert!(
                        self.awaiting.remove(&job),
                        "start without a granted permit: {job}"
                    );
                    assert_eq!(self.running.get(&job), Some(&group));
                }
                Action::Start { job, group, .. } | Action::RequestPermit { job, group, .. } => {
                    assert!(
                        !self.stopped,
                        "a job started after launching stopped: {job}"
                    );
                    assert!(
                        self.running.insert(job, group).is_none(),
                        "job {job} started twice"
                    );
                    self.retry_wait.remove(&job);
                    if matches!(action, Action::RequestPermit { .. }) {
                        self.awaiting.insert(job);
                    } else {
                        self.start_times.push(self.now);
                    }
                    self.check_limits(group);
                }
                Action::RetryScheduled { job, .. } => {
                    assert!(
                        !self.running.contains_key(&job),
                        "a retrying job still counts as running"
                    );
                    self.retry_wait.insert(job);
                }
                Action::JobDone { job, result, .. } => {
                    assert!(
                        self.submitted.contains(&job),
                        "job_done for unknown job {job}"
                    );
                    assert!(
                        self.done.insert(job, result).is_none(),
                        "two job_done for {job}"
                    );
                    assert!(!self.running.contains_key(&job));
                    self.retry_wait.remove(&job);
                }
                Action::WaitUntil { at_ms } => {
                    assert!(at_ms.is_finite());
                    self.last_wait = Some(at_ms);
                }
                Action::StoppedLaunching => self.stopped = true,
                Action::Idle => {
                    self.idles += 1;
                    assert!(self.closed);
                }
            }
        }
        self.log.extend(actions);
    }

    fn check_limits(&self, group: i32) {
        assert!(
            self.running.len() <= self.eff_concurrency,
            "{} running above the limit {}",
            self.running.len(),
            self.eff_concurrency
        );
        if let Ok(g) = usize::try_from(group) {
            let in_group = self.running.values().filter(|&&x| x == group).count();
            assert!(
                in_group <= self.eff_groups[g],
                "group {g}: {in_group} above {}",
                self.eff_groups[g]
            );
        }
    }

    fn check_consistency(&self) {
        let stats = self.s.stats();
        assert_eq!(stats.running, self.running.len());
        assert!(self
            .retry_wait
            .iter()
            .all(|j| !self.running.contains_key(j)));
        assert_eq!(
            self.submitted.len(),
            self.done.len() + stats.queued + stats.running + stats.waiting_retry,
            "a job went missing: {stats:?}"
        );
        assert!(self.running.len() <= self.max_concurrency);
    }

    fn step(&mut self, op: &Op) {
        match op {
            Op::Submit { group, policy } => {
                let id = self.next_id;
                self.next_id += 1;
                let group = i32::from(*group) % (i32::try_from(self.groups).unwrap() + 1) - 1;
                let policy = i32::from(*policy) % (i32::try_from(self.policies).unwrap() + 1) - 1;
                match self.s.submit(self.now, id, group, policy) {
                    Ok(actions) => {
                        assert!(!self.closed, "submit after close must fail");
                        self.submitted.insert(id);
                        self.apply(actions);
                    }
                    Err(e) => assert!(self.closed, "unexpected error: {e}"),
                }
            }
            Op::Finish { pick, kind } => {
                let candidates: Vec<u32> = self
                    .running
                    .keys()
                    .copied()
                    .filter(|j| !self.awaiting.contains(j))
                    .collect();
                if candidates.is_empty() {
                    return;
                }
                let job = candidates[pick % candidates.len()];
                self.running.remove(&job);
                let actions = self
                    .s
                    .job_finished(self.now, job, outcome(*kind))
                    .expect("running job");
                self.apply(actions);
            }
            Op::Advance(ms) => {
                self.now += f64::from(*ms);
                let actions = self.s.tick(self.now).unwrap();
                self.apply(actions);
            }
            Op::FireTimer => {
                if let Some(at) = self.last_wait {
                    self.now = self.now.max(at);
                }
                let actions = self.s.tick(self.now).unwrap();
                self.apply(actions);
            }
            Op::Close => {
                self.closed = true;
                let actions = self.s.close_input(self.now).unwrap();
                self.apply(actions);
            }
            Op::Cancel => {
                self.closed = true;
                self.stopped = true;
                let actions = self.s.cancel_all(self.now).unwrap();
                self.apply(actions);
            }
            Op::Limits {
                concurrency,
                groups,
            } => {
                let groups: Vec<u32> = groups
                    .iter()
                    .take(self.groups)
                    .map(|&g| u32::from(g))
                    .collect();
                let limits = Limits {
                    concurrency: Some(u32::from(*concurrency)),
                    groups: Some(groups.clone()),
                    rate: None,
                };
                self.eff_concurrency = (*concurrency as usize).clamp(1, self.max_concurrency);
                for (i, g) in groups.iter().enumerate() {
                    self.eff_groups[i] = (*g as usize).clamp(1, self.max_groups[i]);
                }
                let actions = self.s.set_limits(self.now, &limits).unwrap();
                self.apply(actions);
            }
            Op::Permit { pick, grant, after } => {
                let awaiting: Vec<u32> = self.awaiting.iter().copied().collect();
                if awaiting.is_empty() {
                    return;
                }
                let job = awaiting[pick % awaiting.len()];
                let actions = if *grant {
                    self.s.permit_granted(self.now, job).unwrap()
                } else {
                    self.awaiting.remove(&job);
                    self.running.remove(&job);
                    self.s
                        .permit_denied(self.now, job, f64::from(*after))
                        .unwrap()
                };
                self.apply(actions);
            }
        }
        self.check_consistency();
    }

    /// Finishes everything successfully and lets time pass until the engine is idle.
    fn drain(&mut self) {
        self.closed = true;
        let actions = self.s.close_input(self.now).unwrap();
        self.apply(actions);
        for _ in 0..20_000 {
            if self.idles > 0 && self.running.is_empty() {
                break;
            }
            let awaiting: Vec<u32> = self.awaiting.iter().copied().collect();
            for job in awaiting {
                let actions = self.s.permit_granted(self.now, job).unwrap();
                self.apply(actions);
            }
            let jobs: Vec<u32> = self.running.keys().copied().collect();
            for job in jobs {
                self.running.remove(&job);
                let actions = self
                    .s
                    .job_finished(self.now, job, Outcome::Exit { code: 0 })
                    .unwrap();
                self.apply(actions);
            }
            self.now = self
                .last_wait
                .map_or(self.now + 1.0, |w| w.max(self.now + 0.001));
            let actions = self.s.tick(self.now).unwrap();
            self.apply(actions);
        }
        assert!(self.idles >= 1, "the scheduler never went idle");
        assert_eq!(self.idles, 1, "idle is emitted once");
        self.check_consistency();
        let stats = self.s.stats();
        assert_eq!(
            (stats.queued, stats.running, stats.waiting_retry),
            (0, 0, 0)
        );
        assert_eq!(self.submitted.len(), self.done.len(), "no dropped input");
        assert_eq!(
            stats.done + stats.failed + stats.cancelled + stats.not_started,
            self.submitted.len()
        );
    }
}

fn run(cfg: &ConfigGen, ops: &[Op]) -> Host {
    let mut host = Host::new(cfg);
    for op in ops {
        host.step(op);
    }
    host
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(200))]

    /// Never above the ceiling or a group limit, retrying jobs hold no slot, and
    /// nothing is lost: submitted == done + queued + running + waiting at every step.
    #[test]
    fn limits_hold_and_nothing_is_lost(
        cfg in config_gen(false, true),
        ops in proptest::collection::vec(op_gen(true, false), 0..80),
    ) {
        let mut host = run(&cfg, &ops);
        host.drain();
    }

    /// The same, with the permit step in the loop (granted and denied at random).
    #[test]
    fn permits_keep_the_local_limits(
        cfg in config_gen(true, true),
        ops in proptest::collection::vec(op_gen(true, true), 0..80),
    ) {
        let mut host = run(&cfg, &ops);
        host.drain();
    }

    /// At most `count` starts in any window of `per_ms`.
    #[test]
    fn the_rate_window_is_never_exceeded(
        cfg in config_gen(false, true).prop_filter("needs a rate", |c| c.rate.is_some()),
        ops in proptest::collection::vec(op_gen(false, false), 0..80),
    ) {
        let mut host = run(&cfg, &ops);
        host.drain();
        let (count, per) = cfg.rate.unwrap();
        let (count, per) = (count as usize, f64::from(u32::from(per) + 50));
        let t = &host.start_times;
        for i in 0..t.len().saturating_sub(count) {
            prop_assert!(t[i + count] - t[i] >= per, "starts {:?} break {count} per {per}", &t[i..=i + count]);
        }
    }

    /// Same events and same seed: same actions.
    #[test]
    fn the_same_seed_gives_the_same_actions(
        cfg in config_gen(false, true),
        ops in proptest::collection::vec(op_gen(true, false), 0..60),
    ) {
        let mut a = run(&cfg, &ops);
        a.drain();
        let mut b = run(&cfg, &ops);
        b.drain();
        prop_assert_eq!(format!("{:?}", a.log), format!("{:?}", b.log));
    }

    /// Every submit to a valid group index is accepted, every invalid one is a
    /// typed error, and either way exactly one `job_done` eventually arrives per job.
    #[test]
    fn every_submitted_job_gets_exactly_one_job_done(
        cfg in config_gen(false, false),
        groups in proptest::collection::vec(-3i32..8, 1..30),
    ) {
        let mut host = Host::new(&cfg);
        for (id, group) in groups.iter().enumerate() {
            let id = u32::try_from(id).unwrap();
            let valid = *group >= -1 && *group < i32::try_from(cfg.groups.len()).unwrap();
            match host.s.submit(host.now, id, *group, -1) {
                Ok(actions) => {
                    prop_assert!(valid);
                    host.submitted.insert(id);
                    host.apply(actions);
                }
                Err(e) => {
                    prop_assert!(!valid);
                    prop_assert!(e.message().contains("group"));
                }
            }
            host.check_consistency();
        }
        host.drain();
    }
}
