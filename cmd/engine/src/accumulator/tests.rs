//! Accumulator unit tests with a fake clock.

use super::*;

const EXIT0: Outcome = Outcome::Exit { code: 0 };
const EXIT1: Outcome = Outcome::Exit { code: 1 };

fn build(json: &str) -> Accumulator {
    let config = AccumulatorConfig::from_json(json).expect("valid config");
    Accumulator::new(&config).expect("valid accumulator")
}

fn runs(actions: &[BatchAction]) -> Vec<(u32, u32, Vec<String>)> {
    actions
        .iter()
        .filter_map(|a| match a {
            BatchAction::RunBatch {
                batch,
                attempt,
                items,
            } => Some((*batch, *attempt, items.clone())),
            _ => None,
        })
        .collect()
}

fn wait(actions: &[BatchAction]) -> Option<f64> {
    actions.iter().find_map(|a| match a {
        BatchAction::WaitUntil { at_ms } => Some(*at_ms),
        _ => None,
    })
}

fn items(list: &[&str]) -> Vec<String> {
    list.iter().map(|s| (*s).to_owned()).collect()
}

fn done(actions: &[BatchAction]) -> Vec<(u32, JobResult, u32)> {
    actions
        .iter()
        .filter_map(|a| match a {
            BatchAction::BatchDone {
                batch,
                result,
                attempts,
                ..
            } => Some((*batch, *result, *attempts)),
            _ => None,
        })
        .collect()
}

fn has(actions: &[BatchAction], wanted: &BatchAction) -> bool {
    actions.contains(wanted)
}

const WINDOW_200: &str = r#"{"window_ms": 200, "max": 1000}"#;

// README: `batch` defaults to a 200ms quiet window
#[test]
fn a_batch_runs_when_the_window_passes_with_no_new_input() {
    let mut a = build(WINDOW_200);
    let out = a.add(0.0, "a.ts").unwrap();
    assert!(runs(&out).is_empty());
    assert_eq!(wait(&out), Some(200.0));
    let out = a.tick(199.0).unwrap();
    assert!(runs(&out).is_empty());
    let out = a.tick(200.0).unwrap();
    assert_eq!(runs(&out), vec![(0, 1, items(&["a.ts"]))]);
}

// README: 20 saves in a second = one build
#[test]
fn any_arrival_restarts_the_window_so_a_burst_is_one_batch() {
    let mut a = build(WINDOW_200);
    for (i, t) in (0..20).map(|i| (i, f64::from(i) * 50.0)) {
        let out = a.add(t, &format!("f{i}")).unwrap();
        assert!(runs(&out).is_empty(), "no run mid-burst at {t}");
    }
    let out = a.tick(950.0 + 199.0).unwrap();
    assert!(runs(&out).is_empty());
    let out = a.tick(950.0 + 200.0).unwrap();
    let batches = runs(&out);
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].2.len(), 20);
}

#[test]
fn a_duplicate_is_absorbed_but_still_restarts_the_window() {
    let mut a = build(WINDOW_200);
    a.add(0.0, "x").unwrap();
    let out = a.add(150.0, "x").unwrap();
    assert_eq!(wait(&out), Some(350.0));
    let out = a.tick(350.0).unwrap();
    assert_eq!(runs(&out), vec![(0, 1, items(&["x"]))]);
}

#[test]
fn items_are_deduplicated_in_first_seen_order() {
    let mut a = build(WINDOW_200);
    for item in ["b", "a", "b", "c", "a"] {
        a.add(0.0, item).unwrap();
    }
    assert_eq!(runs(&a.tick(200.0).unwrap())[0].2, items(&["b", "a", "c"]));
}

// README: `--max 50 --window 2s`
#[test]
fn max_distinct_items_run_immediately() {
    let mut a = build(r#"{"window_ms": 2000, "max": 3}"#);
    assert!(runs(&a.add(0.0, "1").unwrap()).is_empty());
    assert!(
        runs(&a.add(0.0, "1").unwrap()).is_empty(),
        "duplicates do not count"
    );
    assert!(runs(&a.add(0.0, "2").unwrap()).is_empty());
    let out = a.add(0.0, "3").unwrap();
    assert_eq!(runs(&out), vec![(0, 1, items(&["1", "2", "3"]))]);
}

// README: `--window off` means only --max and end of input start a batch, like `xargs -n`
#[test]
fn with_the_window_off_only_max_and_close_flush() {
    let mut a = build(r#"{"window_ms": null, "max": 2}"#);
    let out = a.add(0.0, "a").unwrap();
    assert_eq!(wait(&out), None, "no timer without a window");
    assert!(runs(&a.tick(1e9).unwrap()).is_empty());
    assert_eq!(
        runs(&a.add(1.0, "b").unwrap()),
        vec![(0, 1, items(&["a", "b"]))]
    );
    a.batch_finished(2.0, 0, EXIT0).unwrap();
    a.add(3.0, "c").unwrap();
    let out = a.close_input(4.0).unwrap();
    assert_eq!(runs(&out), vec![(1, 1, items(&["c"]))]);
}

#[test]
fn closing_the_input_flushes_the_rest_and_idles_after_the_last_batch() {
    let mut a = build(WINDOW_200);
    a.add(0.0, "a").unwrap();
    let out = a.close_input(10.0).unwrap();
    assert_eq!(runs(&out), vec![(0, 1, items(&["a"]))]);
    assert!(!has(&out, &BatchAction::Idle));
    let out = a.batch_finished(20.0, 0, EXIT0).unwrap();
    assert_eq!(done(&out), vec![(0, JobResult::Success, 1)]);
    assert!(has(&out, &BatchAction::Idle));
}

#[test]
fn closing_with_nothing_pending_is_idle_at_once() {
    let mut a = build(WINDOW_200);
    assert!(has(&a.close_input(0.0).unwrap(), &BatchAction::Idle));
}

#[test]
fn one_batch_runs_at_a_time_and_new_inputs_form_the_next_batch() {
    let mut a = build(r#"{"window_ms": 100, "max": 2}"#);
    a.add(0.0, "a").unwrap();
    let out = a.add(0.0, "b").unwrap();
    assert_eq!(runs(&out).len(), 1);
    // Arrivals while batch 0 runs, even enough to fill a batch, do not start another.
    assert!(runs(&a.add(10.0, "c").unwrap()).is_empty());
    assert!(runs(&a.add(10.0, "d").unwrap()).is_empty());
    assert!(runs(&a.tick(1e6).unwrap()).is_empty());
    let out = a.batch_finished(500.0, 0, EXIT0).unwrap();
    assert_eq!(runs(&out), vec![(1, 1, items(&["c", "d"]))]);
}

#[test]
fn an_item_in_the_running_batch_can_be_queued_again_for_the_next() {
    let mut a = build(r#"{"window_ms": 100, "max": 1}"#);
    a.add(0.0, "a").unwrap(); // batch 0 runs with "a"
    a.add(1.0, "a").unwrap(); // changed again meanwhile
    let out = a.batch_finished(5.0, 0, EXIT0).unwrap();
    assert_eq!(runs(&out), vec![(1, 1, items(&["a"]))]);
}

#[test]
fn a_leftover_over_max_flushes_in_the_next_batches() {
    let mut a = build(r#"{"window_ms": null, "max": 2}"#);
    a.add(0.0, "1").unwrap();
    a.add(0.0, "2").unwrap(); // batch 0
    for item in ["3", "4", "5"] {
        a.add(1.0, item).unwrap();
    }
    a.close_input(2.0).unwrap();
    let out = a.batch_finished(3.0, 0, EXIT0).unwrap();
    assert_eq!(runs(&out), vec![(1, 1, items(&["3", "4"]))]);
    let out = a.batch_finished(4.0, 1, EXIT0).unwrap();
    assert_eq!(runs(&out), vec![(2, 1, items(&["5"]))]);
}

#[test]
fn a_window_already_elapsed_during_a_run_fires_as_soon_as_the_batch_ends() {
    let mut a = build(r#"{"window_ms": 100, "max": 1}"#);
    a.add(0.0, "a").unwrap();
    a.add(10.0, "b").unwrap();
    let out = a.batch_finished(1000.0, 0, EXIT0).unwrap();
    assert_eq!(runs(&out), vec![(1, 1, items(&["b"]))]);
}

// ------------------------------------------------------------------ retry

const RETRY: &str = r#"{"window_ms": 100, "max": 10,
    "retry_policy": {"attempts": 3, "delay_ms": 500}}"#;

#[test]
fn a_failed_batch_is_retried_as_the_same_batch_with_the_same_items() {
    let mut a = build(RETRY);
    a.add(0.0, "a").unwrap();
    a.add(0.0, "b").unwrap();
    let first = runs(&a.tick(100.0).unwrap());
    let out = a.batch_finished(150.0, 0, EXIT1).unwrap();
    assert!(has(
        &out,
        &BatchAction::RetryScheduled {
            batch: 0,
            failed_attempt: 1,
            next_attempt: 2,
            delay_ms: 500.0
        }
    ));
    assert_eq!(wait(&out), Some(650.0));
    assert_eq!(a.stats().waiting_retry, 1);
    let out = a.tick(650.0).unwrap();
    assert_eq!(runs(&out), vec![(0, 2, first[0].2.clone())]);
}

#[test]
fn inputs_arriving_during_backoff_form_the_next_batch() {
    let mut a = build(RETRY);
    a.add(0.0, "old").unwrap();
    a.tick(100.0).unwrap();
    a.batch_finished(150.0, 0, EXIT1).unwrap();
    a.add(200.0, "new").unwrap();
    let out = a.tick(400.0).unwrap();
    assert!(
        runs(&out).is_empty(),
        "the retrying batch still owns the slot"
    );
    assert_eq!(wait(&out), Some(650.0));
    let out = a.tick(650.0).unwrap();
    assert_eq!(runs(&out), vec![(0, 2, items(&["old"]))]);
    let out = a.batch_finished(700.0, 0, EXIT0).unwrap();
    assert_eq!(runs(&out), vec![(1, 1, items(&["new"]))]);
}

#[test]
fn exhausted_attempts_fail_the_batch_and_the_tool_keeps_going() {
    let mut a = build(r#"{"window_ms": 10, "max": 10, "retry_policy": {"attempts": 2}}"#);
    a.add(0.0, "a").unwrap();
    a.tick(10.0).unwrap();
    a.batch_finished(11.0, 0, EXIT1).unwrap(); // retry: delay 0
    let out = a.batch_finished(12.0, 0, EXIT1).unwrap();
    assert_eq!(done(&out), vec![(0, JobResult::Failed, 2)]);
    assert_eq!(a.stats().failed, 1);
    a.add(20.0, "b").unwrap();
    assert_eq!(runs(&a.tick(30.0).unwrap()), vec![(1, 1, items(&["b"]))]);
}

#[test]
fn no_policy_means_one_attempt() {
    let mut a = build(WINDOW_200);
    a.add(0.0, "a").unwrap();
    a.tick(200.0).unwrap();
    let out = a.batch_finished(201.0, 0, EXIT1).unwrap();
    assert_eq!(done(&out), vec![(0, JobResult::Failed, 1)]);
}

#[test]
fn retry_on_and_cancel_follow_the_shared_retry_rules() {
    let json = r#"{"window_ms": 10, "max": 10,
        "retry_policy": {"attempts": 5, "retry_on": [75]}}"#;
    let mut a = build(json);
    a.add(0.0, "a").unwrap();
    a.tick(10.0).unwrap();
    let out = a
        .batch_finished(11.0, 0, Outcome::Exit { code: 75 })
        .unwrap();
    assert!(out
        .iter()
        .any(|x| matches!(x, BatchAction::RetryScheduled { .. })));
    let out = a.batch_finished(12.0, 0, Outcome::Cancelled).unwrap();
    assert_eq!(done(&out), vec![(0, JobResult::Cancelled, 2)]);
    let mut a = build(json);
    a.add(0.0, "a").unwrap();
    a.tick(10.0).unwrap();
    let out = a.batch_finished(11.0, 0, EXIT1).unwrap();
    assert_eq!(done(&out), vec![(0, JobResult::Failed, 1)]);
}

#[test]
fn exponential_backoff_uses_the_seeded_jitter() {
    let delays = |seed: u64| {
        let mut a = build(&format!(
            r#"{{"window_ms": 10, "max": 10, "seed": {seed}, "retry_policy":
                {{"attempts": 4, "delay_ms": 1000, "backoff": "exponential"}}}}"#
        ));
        a.add(0.0, "a").unwrap();
        a.tick(10.0).unwrap();
        let mut now = 10.0;
        let mut seen = Vec::new();
        for _ in 0..3 {
            let out = a.batch_finished(now, 0, EXIT1).unwrap();
            let delay = out
                .iter()
                .find_map(|x| match x {
                    BatchAction::RetryScheduled { delay_ms, .. } => Some(*delay_ms),
                    _ => None,
                })
                .unwrap();
            seen.push(delay);
            now += delay;
            a.tick(now).unwrap();
        }
        seen
    };
    let d = delays(4);
    for (got, base) in d.iter().zip([1000.0, 2000.0, 4000.0]) {
        assert!((base..=base * 1.25).contains(got), "{got}");
    }
    assert_eq!(d, delays(4));
    assert_ne!(d, delays(5));
}

// ----------------------------------------------------------------- permits

#[test]
fn permits_replace_run_batch_with_a_request_then_run_on_grant() {
    let mut a = build(r#"{"window_ms": 10, "max": 10, "permits": true}"#);
    a.add(0.0, "a").unwrap();
    let out = a.tick(10.0).unwrap();
    assert!(has(
        &out,
        &BatchAction::RequestPermit {
            batch: 0,
            attempt: 1
        }
    ));
    assert!(runs(&out).is_empty());
    assert_eq!(a.stats().running, 1);
    let out = a.permit_granted(11.0, 0).unwrap();
    assert_eq!(runs(&out), vec![(0, 1, items(&["a"]))]);
}

#[test]
fn a_denied_permit_asks_again_after_retry_after_with_the_same_attempt() {
    let mut a = build(r#"{"window_ms": 10, "max": 10, "permits": true}"#);
    a.add(0.0, "a").unwrap();
    a.tick(10.0).unwrap();
    let out = a.permit_denied(20.0, 0, 100.0).unwrap();
    assert_eq!(wait(&out), Some(120.0));
    assert!(!out
        .iter()
        .any(|x| matches!(x, BatchAction::RequestPermit { .. })));
    let out = a.tick(120.0).unwrap();
    assert!(has(
        &out,
        &BatchAction::RequestPermit {
            batch: 0,
            attempt: 1
        }
    ));
}

#[test]
fn permit_events_for_the_wrong_batch_are_errors() {
    let mut a = build(r#"{"window_ms": 10, "max": 10, "permits": true}"#);
    assert!(a.permit_granted(0.0, 0).is_err());
    a.add(0.0, "a").unwrap();
    a.tick(10.0).unwrap();
    assert!(a.permit_granted(10.0, 5).is_err());
    a.permit_granted(10.0, 0).unwrap();
    assert!(a.permit_granted(10.0, 0).is_err());
    assert!(a.permit_denied(10.0, 0, 1.0).is_err());
}

// ------------------------------------------------------------------ cancel

#[test]
fn cancel_discards_waiting_inputs_and_counts_them() {
    let mut a = build(WINDOW_200);
    a.add(0.0, "a").unwrap();
    a.add(1.0, "b").unwrap();
    let out = a.cancel(2.0).unwrap();
    assert!(has(&out, &BatchAction::Idle));
    assert_eq!(a.stats().discarded_items, 2);
    assert!(a.add(3.0, "c").is_err());
    assert!(runs(&a.tick(1e9).unwrap()).is_empty());
}

#[test]
fn cancel_reports_a_running_batch_as_cancelled_and_never_retries_it() {
    let mut a = build(RETRY);
    a.add(0.0, "a").unwrap();
    a.tick(100.0).unwrap();
    a.add(110.0, "next").unwrap();
    a.cancel(120.0).unwrap();
    let out = a.batch_finished(130.0, 0, EXIT1).unwrap();
    assert_eq!(done(&out), vec![(0, JobResult::Failed, 1)]);
    assert!(has(&out, &BatchAction::Idle));
    assert_eq!(a.stats().discarded_items, 1);
}

#[test]
fn cancel_during_backoff_discards_the_retry() {
    let mut a = build(RETRY);
    a.add(0.0, "a").unwrap();
    a.tick(100.0).unwrap();
    a.batch_finished(110.0, 0, EXIT1).unwrap();
    let out = a.cancel(120.0).unwrap();
    assert_eq!(done(&out), vec![(0, JobResult::NotStarted, 1)]);
    assert!(has(&out, &BatchAction::Idle));
}

// ------------------------------------------------------------------ misc

#[test]
fn config_errors_are_actionable() {
    let err = |json: &str| AccumulatorConfig::from_json(json).unwrap_err().to_string();
    assert!(err(r#"{"window_ms": null, "max": 0}"#).contains("max must be at least 1"));
    assert!(err(r#"{"max": 1, "window_ms": -5}"#).contains("window_ms"));
    assert!(err(r#"{"max": 1, "window_ms": null, "windw_ms": 5}"#).contains("windw_ms"));
    assert!(
        err(r#"{"max": 1, "window_ms": null, "retry_policy": {"attempts": 0}}"#)
            .contains("attempts")
    );
    assert!(
        err("{}").contains("window_ms"),
        "a missing window_ms is not silently off"
    );
    assert!(err(r#"{"window_ms": null}"#).contains("max"));
}

#[test]
fn bad_events_are_errors_not_panics() {
    let mut a = build(WINDOW_200);
    assert!(a
        .batch_finished(0.0, 0, EXIT0)
        .unwrap_err()
        .message()
        .contains("unknown batch"));
    assert!(a.add(f64::NAN, "x").is_err());
    a.add(0.0, "x").unwrap();
    a.tick(200.0).unwrap();
    a.close_input(200.0).unwrap();
    assert!(a.add(201.0, "y").unwrap_err().message().contains("closed"));
    a.batch_finished(202.0, 0, EXIT0).unwrap();
    assert!(a.batch_finished(203.0, 0, EXIT0).is_err());
}

#[test]
fn a_zero_window_flushes_every_arrival() {
    let mut a = build(r#"{"window_ms": 0, "max": 5}"#);
    assert_eq!(runs(&a.add(0.0, "a").unwrap()), vec![(0, 1, items(&["a"]))]);
}

#[test]
fn stats_summarise_batches_for_the_stdin_exit_code() {
    let mut a = build(r#"{"window_ms": null, "max": 1}"#);
    a.add(0.0, "a").unwrap();
    a.batch_finished(1.0, 0, EXIT0).unwrap();
    a.add(2.0, "b").unwrap();
    a.batch_finished(3.0, 1, EXIT1).unwrap();
    let stats = a.stats();
    assert_eq!((stats.done, stats.failed, stats.pending), (1, 1, 0));
}

#[test]
fn the_same_events_and_seed_give_the_same_actions() {
    let run = || {
        let mut a = build(
            r#"{"window_ms": 50, "max": 3, "seed": 8, "retry_policy":
                {"attempts": 3, "delay_ms": 20, "backoff": "exponential"}}"#,
        );
        let mut log = Vec::new();
        for i in 0..20 {
            let now = f64::from(i) * 30.0;
            log.extend(a.add(now, &format!("i{}", i % 7)).unwrap());
            log.extend(a.tick(now + 60.0).unwrap());
            if let Ok(out) = a.batch_finished(now + 61.0, u32::try_from(i / 4).unwrap_or(0), EXIT1)
            {
                log.extend(out);
            }
        }
        format!("{log:?}")
    };
    assert_eq!(run(), run());
}

#[test]
fn a_retry_after_that_would_overflow_is_rejected_and_changes_nothing() {
    let mut a = build(r#"{"window_ms": 10, "max": 5, "permits": true}"#);
    a.add(0.0, "a").unwrap();
    a.tick(10.0).unwrap();
    assert!(a.permit_denied(0.0, 0, 1e308).is_err());
    assert!(a.permit_denied(0.0, 0, f64::INFINITY).is_err());
    assert!(a.add(1e300, "b").is_err());
    let out = a.permit_denied(20.0, 0, 5.0).unwrap();
    assert_eq!(wait(&out), Some(25.0));
}
