//! Scheduler unit tests with a fake clock (the `now` values are picked by hand).

use super::*;

const EXIT0: Outcome = Outcome::Exit { code: 0 };
const EXIT1: Outcome = Outcome::Exit { code: 1 };

fn build(json: &str) -> Scheduler {
    let config = SchedulerConfig::from_json(json).expect("valid config");
    Scheduler::new(&config).expect("valid scheduler")
}

fn starts(actions: &[Action]) -> Vec<u32> {
    actions
        .iter()
        .filter_map(|a| match a {
            Action::Start { job, .. } => Some(*job),
            _ => None,
        })
        .collect()
}

fn requests(actions: &[Action]) -> Vec<u32> {
    actions
        .iter()
        .filter_map(|a| match a {
            Action::RequestPermit { job, .. } => Some(*job),
            _ => None,
        })
        .collect()
}

fn dones(actions: &[Action]) -> Vec<(u32, JobResult)> {
    actions
        .iter()
        .filter_map(|a| match a {
            Action::JobDone { job, result, .. } => Some((*job, *result)),
            _ => None,
        })
        .collect()
}

fn wait(actions: &[Action]) -> Option<f64> {
    actions.iter().find_map(|a| match a {
        Action::WaitUntil { at_ms } => Some(*at_ms),
        _ => None,
    })
}

fn retry_delay(actions: &[Action]) -> Option<f64> {
    actions.iter().find_map(|a| match a {
        Action::RetryScheduled { delay_ms, .. } => Some(*delay_ms),
        _ => None,
    })
}

fn has(actions: &[Action], wanted: &Action) -> bool {
    actions.contains(wanted)
}

const RETRY_FIXED: &str = r#"{"concurrency": 1,
    "retry_policies": [{"attempts": 3, "delay_ms": 500}]}"#;

mod admission;
mod lifecycle;
mod retry;
