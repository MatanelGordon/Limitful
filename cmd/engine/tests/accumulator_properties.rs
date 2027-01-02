//! Property tests: a simulated host drives the accumulator with random event streams.

use std::collections::BTreeMap;

use limitful_cmd_engine::{Accumulator, AccumulatorConfig, BatchAction, JobResult, Outcome};
use proptest::prelude::*;
use serde_json::json;

#[derive(Debug, Clone)]
enum Op {
    Add(u8),
    Advance(u16),
    FireTimer,
    Finish(u8),
    Close,
}

fn op_gen() -> impl Strategy<Value = Op> {
    prop_oneof![
        6 => (0u8..7).prop_map(Op::Add),
        3 => (0u16..400).prop_map(Op::Advance),
        3 => Just(Op::FireTimer),
        4 => any::<u8>().prop_map(Op::Finish),
        1 => Just(Op::Close),
    ]
}

fn outcome(kind: u8) -> Outcome {
    match kind % 4 {
        0 | 1 => Outcome::Exit { code: 0 },
        2 => Outcome::Exit { code: 1 },
        _ => Outcome::Timeout,
    }
}

struct Host {
    a: Accumulator,
    max: usize,
    now: f64,
    /// Model of the inputs waiting for the next batch, in first-seen order.
    pending: Vec<String>,
    /// Inputs that were new (not already waiting) when they arrived.
    fresh_adds: usize,
    batched: usize,
    current: Option<(u32, Vec<String>)>,
    /// Batch ids in the order they first ran.
    first_runs: Vec<u32>,
    done: BTreeMap<u32, JobResult>,
    closed: bool,
    idles: usize,
    last_wait: Option<f64>,
    log: Vec<BatchAction>,
}

impl Host {
    fn new(window: Option<u16>, max: u32, attempts: u32, seed: u64) -> Self {
        let config = json!({
            "window_ms": window,
            "max": max,
            "seed": seed,
            "retry_policy": {"attempts": attempts, "delay_ms": 30, "backoff": "exponential"},
        });
        let parsed = AccumulatorConfig::from_json(&config.to_string()).expect("valid config");
        Self {
            a: Accumulator::new(&parsed).expect("valid accumulator"),
            max: max as usize,
            now: 0.0,
            pending: Vec::new(),
            fresh_adds: 0,
            batched: 0,
            current: None,
            first_runs: Vec::new(),
            done: BTreeMap::new(),
            closed: false,
            idles: 0,
            last_wait: None,
            log: Vec::new(),
        }
    }

    fn apply(&mut self, actions: Vec<BatchAction>) {
        for action in &actions {
            match action {
                BatchAction::RunBatch {
                    batch,
                    attempt,
                    items,
                } => {
                    if *attempt == 1 {
                        assert!(
                            self.current.is_none(),
                            "a second batch started while one was active"
                        );
                        assert!(items.len() <= self.max, "batch over max");
                        let distinct: std::collections::BTreeSet<_> = items.iter().collect();
                        assert_eq!(distinct.len(), items.len(), "duplicate inside a batch");
                        assert_eq!(
                            items[..],
                            self.pending[..items.len()],
                            "not first-seen order"
                        );
                        self.pending.drain(..items.len());
                        self.batched += items.len();
                        self.first_runs.push(*batch);
                        self.current = Some((*batch, items.clone()));
                    } else {
                        let (id, same) = self
                            .current
                            .as_ref()
                            .expect("a retry of a batch that is not active");
                        assert_eq!(id, batch);
                        assert_eq!(same, items, "a retry must re-run the same items");
                    }
                }
                BatchAction::BatchDone { batch, result, .. } => {
                    assert_eq!(self.current.as_ref().map(|c| c.0), Some(*batch));
                    assert!(self.done.insert(*batch, *result).is_none());
                    self.current = None;
                }
                BatchAction::WaitUntil { at_ms } => self.last_wait = Some(*at_ms),
                BatchAction::Idle => {
                    self.idles += 1;
                    assert!(self.closed && self.current.is_none() && self.pending.is_empty());
                }
                BatchAction::RetryScheduled { batch, .. } => {
                    assert_eq!(self.current.as_ref().map(|c| c.0), Some(*batch));
                }
                BatchAction::RequestPermit { .. } => unreachable!("permits are off"),
            }
        }
        self.log.extend(actions);
    }

    fn step(&mut self, op: &Op) {
        match op {
            Op::Add(n) => {
                let item = format!("item{n}");
                match self.a.add(self.now, &item) {
                    Ok(actions) => {
                        assert!(!self.closed);
                        if !self.pending.contains(&item) {
                            self.pending.push(item);
                            self.fresh_adds += 1;
                        }
                        // The model takes the item before the engine's decisions are applied.
                        self.apply(actions);
                    }
                    Err(e) => assert!(self.closed, "unexpected error: {e}"),
                }
            }
            Op::Advance(ms) => {
                self.now += f64::from(*ms);
                let actions = self.a.tick(self.now).unwrap();
                self.apply(actions);
            }
            Op::FireTimer => {
                if let Some(at) = self.last_wait {
                    self.now = self.now.max(at);
                }
                let actions = self.a.tick(self.now).unwrap();
                self.apply(actions);
            }
            Op::Finish(kind) => {
                let Some((id, _)) = self.current.clone() else {
                    return;
                };
                if self.a.stats().waiting_retry == 1 {
                    return; // backing off: nothing is running
                }
                let actions = self.a.batch_finished(self.now, id, outcome(*kind)).unwrap();
                self.apply(actions);
            }
            Op::Close => {
                self.closed = true;
                let actions = self.a.close_input(self.now).unwrap();
                self.apply(actions);
            }
        }
        let stats = self.a.stats();
        assert_eq!(stats.pending, self.pending.len());
        assert!(
            stats.running + stats.waiting_retry <= 1,
            "two batches at once"
        );
    }

    fn drain(&mut self) {
        self.closed = true;
        let actions = self.a.close_input(self.now).unwrap();
        self.apply(actions);
        for _ in 0..20_000 {
            if self.idles > 0 {
                break;
            }
            if let Some((id, _)) = self.current.clone() {
                if self.a.stats().waiting_retry == 0 {
                    let actions = self
                        .a
                        .batch_finished(self.now, id, Outcome::Exit { code: 0 })
                        .unwrap();
                    self.apply(actions);
                    continue;
                }
            }
            self.now = self
                .last_wait
                .map_or(self.now + 1.0, |w| w.max(self.now + 0.001));
            let actions = self.a.tick(self.now).unwrap();
            self.apply(actions);
        }
        assert_eq!(self.idles, 1, "idle once, at the end");
        assert!(self.pending.is_empty());
        assert_eq!(
            self.batched, self.fresh_adds,
            "an input was lost or duplicated"
        );
        assert_eq!(self.done.len(), self.first_runs.len());
    }
}

fn run(host: &mut Host, ops: &[Op]) {
    for op in ops {
        host.step(op);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(300))]

    /// Every distinct waiting input is batched exactly once, in first-seen order,
    /// batches never exceed `max`, and never two run at once (backoff included).
    #[test]
    fn no_item_is_lost_or_duplicated_and_one_batch_runs_at_a_time(
        window in proptest::option::of(0u16..300),
        max in 1u32..6,
        attempts in 1u32..4,
        seed in any::<u64>(),
        ops in proptest::collection::vec(op_gen(), 0..100),
    ) {
        let mut host = Host::new(window, max, attempts, seed);
        run(&mut host, &ops);
        host.drain();
    }

    /// Same events and same seed: same actions.
    #[test]
    fn the_same_seed_gives_the_same_actions(
        window in proptest::option::of(0u16..300),
        max in 1u32..6,
        seed in any::<u64>(),
        ops in proptest::collection::vec(op_gen(), 0..60),
    ) {
        let mut a = Host::new(window, max, 3, seed);
        run(&mut a, &ops);
        a.drain();
        let mut b = Host::new(window, max, 3, seed);
        run(&mut b, &ops);
        b.drain();
        prop_assert_eq!(format!("{:?}", a.log), format!("{:?}", b.log));
    }
}
