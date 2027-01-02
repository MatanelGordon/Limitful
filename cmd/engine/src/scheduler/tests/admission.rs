//! Admission tests: the ceiling, groups and the start rate.

use super::*;

// ---------------------------------------------------------------- ceiling

#[test]
fn the_ceiling_is_hard_and_finishing_a_job_starts_the_next() {
    let mut s = build(r#"{"concurrency": 2}"#);
    assert_eq!(starts(&s.submit(0.0, 1, -1, -1).unwrap()), vec![1]);
    assert_eq!(starts(&s.submit(0.0, 2, -1, -1).unwrap()), vec![2]);
    assert!(starts(&s.submit(0.0, 3, -1, -1).unwrap()).is_empty());
    assert_eq!(s.stats().running, 2);
    assert_eq!(s.stats().queued, 1);

    let out = s.job_finished(5.0, 1, EXIT0).unwrap();
    assert_eq!(dones(&out), vec![(1, JobResult::Success)]);
    assert_eq!(starts(&out), vec![3]);
    assert_eq!(s.stats().done, 1);
}

// README: `each -j 4 -- npm test {} ::: pkg-a pkg-b pkg-c pkg-d pkg-e`
#[test]
fn readme_example_five_inputs_with_j4_start_four() {
    let mut s = build(r#"{"concurrency": 4}"#);
    let mut started = Vec::new();
    for job in 0..5 {
        started.extend(starts(&s.submit(0.0, job, -1, -1).unwrap()));
    }
    assert_eq!(started, vec![0, 1, 2, 3]);
    assert_eq!(s.stats().queued, 1);
}

#[test]
fn start_actions_carry_the_attempt_and_group() {
    let mut s = build(r#"{"concurrency": 2, "groups": [{"name": "a", "concurrency": 1}]}"#);
    let out = s.submit(0.0, 7, 0, -1).unwrap();
    assert!(has(
        &out,
        &Action::Start {
            job: 7,
            attempt: 1,
            group: 0
        }
    ));
    let out = s.submit(0.0, 8, -1, -1).unwrap();
    assert!(has(
        &out,
        &Action::Start {
            job: 8,
            attempt: 1,
            group: -1
        }
    ));
}

// ------------------------------------------------------------------ config

#[test]
fn config_errors_are_actionable() {
    let err = |json: &str| SchedulerConfig::from_json(json).unwrap_err().to_string();
    assert!(err(r#"{"concurrency": 0}"#).contains("concurrency must be at least 1"));
    assert!(err(r#"{"concurency": 2}"#).contains("concurency"));
    assert!(
        err(r#"{"concurrency": 1, "groups": [{"name":"x","concurrency":0}]}"#).contains("\"x\"")
    );
    assert!(
        err(r#"{"concurrency": 1, "rate": {"count": 0, "per_ms": 1000}}"#).contains("rate.count")
    );
    assert!(err(r#"{"concurrency": 1, "retry_policies": [{"attempts": 0}]}"#).contains("attempts"));
    assert!(err("not json").contains("invalid scheduler config"));
}

// ------------------------------------------------------------------ groups

#[test]
fn a_group_limit_caps_its_jobs_below_the_ceiling() {
    let mut s = build(r#"{"concurrency": 4, "groups": [{"name": "a", "concurrency": 2}]}"#);
    let mut started = Vec::new();
    for job in 0..4 {
        started.extend(starts(&s.submit(0.0, job, 0, -1).unwrap()));
    }
    assert_eq!(started, vec![0, 1]);
    assert_eq!(s.stats().queued, 2);
}

#[test]
fn group_limits_are_maximums_not_reservations() {
    // b is idle: a may use every overall slot up to its own maximum.
    let mut s = build(
        r#"{"concurrency": 3, "groups": [
            {"name": "a", "concurrency": 3}, {"name": "b", "concurrency": 3}]}"#,
    );
    let mut started = Vec::new();
    for job in 0..4 {
        started.extend(starts(&s.submit(0.0, job, 0, -1).unwrap()));
    }
    assert_eq!(started, vec![0, 1, 2]);
    // Nothing is held back for b: once a finishes, the ceiling is what limits b.
    let out = s.submit(0.0, 10, 1, -1).unwrap();
    assert!(starts(&out).is_empty());
    let out = s.job_finished(1.0, 0, EXIT0).unwrap();
    assert_eq!(starts(&out), vec![3]); // oldest waiting job wins, not b
}

#[test]
fn contention_goes_to_the_globally_longest_waiting_job_regardless_of_group() {
    let mut s = build(
        r#"{"concurrency": 1, "groups": [
            {"name": "a", "concurrency": 1}, {"name": "b", "concurrency": 1}]}"#,
    );
    s.submit(0.0, 1, 0, -1).unwrap(); // running
    s.submit(1.0, 2, 1, -1).unwrap(); // waits longest
    s.submit(2.0, 3, 0, -1).unwrap();
    s.submit(3.0, 4, 1, -1).unwrap();
    let out = s.job_finished(10.0, 1, EXIT0).unwrap();
    assert_eq!(starts(&out), vec![2]);
    let out = s.job_finished(11.0, 2, EXIT0).unwrap();
    assert_eq!(starts(&out), vec![3]);
    let out = s.job_finished(12.0, 3, EXIT0).unwrap();
    assert_eq!(starts(&out), vec![4]);
}

#[test]
fn an_ineligible_older_job_does_not_block_an_eligible_newer_one() {
    let mut s = build(
        r#"{"concurrency": 2, "groups": [
            {"name": "a", "concurrency": 1}, {"name": "b", "concurrency": 2}]}"#,
    );
    s.submit(0.0, 1, 0, -1).unwrap(); // a running (a is now full)
    s.submit(0.0, 2, 1, -1).unwrap(); // b running (overall full)
    s.submit(1.0, 3, 0, -1).unwrap(); // older, but a is full
    s.submit(2.0, 4, 1, -1).unwrap(); // newer, b below its limit
    let out = s.job_finished(5.0, 2, EXIT0).unwrap();
    assert_eq!(starts(&out), vec![4]);
}

#[test]
fn jobs_without_a_group_only_need_an_overall_slot() {
    let mut s = build(r#"{"concurrency": 2, "groups": [{"name": "a", "concurrency": 1}]}"#);
    assert_eq!(starts(&s.submit(0.0, 1, 0, -1).unwrap()), vec![1]);
    assert!(starts(&s.submit(0.0, 2, 0, -1).unwrap()).is_empty()); // group full
    assert_eq!(starts(&s.submit(0.0, 3, -1, -1).unwrap()), vec![3]);
}

#[test]
fn an_unknown_group_or_policy_is_a_typed_error_and_changes_nothing() {
    let mut s = build(r#"{"concurrency": 2, "groups": [{"name": "a", "concurrency": 1}]}"#);
    let err = s.submit(0.0, 1, 5, -1).unwrap_err();
    assert!(err.message().contains("unknown group index 5"), "{err}");
    assert!(s.submit(0.0, 1, -2, -1).is_err());
    let err = s.submit(0.0, 1, 0, 0).unwrap_err();
    assert!(err.message().contains("retry policy"), "{err}");
    assert_eq!(s.stats(), SchedulerStats::default());
    assert_eq!(starts(&s.submit(0.0, 1, 0, -1).unwrap()), vec![1]);
}

// -------------------------------------------------------------------- rate

#[test]
fn rate_limits_starts_per_window_and_asks_the_host_to_tick() {
    let mut s = build(r#"{"concurrency": 10, "rate": {"count": 2, "per_ms": 1000}}"#);
    assert_eq!(starts(&s.submit(0.0, 1, -1, -1).unwrap()), vec![1]);
    assert_eq!(starts(&s.submit(100.0, 2, -1, -1).unwrap()), vec![2]);
    let out = s.submit(200.0, 3, -1, -1).unwrap();
    assert!(starts(&out).is_empty());
    assert_eq!(wait(&out), Some(1000.0));

    let out = s.tick(999.0).unwrap();
    assert!(starts(&out).is_empty());
    assert_eq!(wait(&out), Some(1000.0));

    let out = s.tick(1000.0).unwrap();
    assert_eq!(starts(&out), vec![3]);
}

// README: `--rate 10/s`
#[test]
fn readme_rate_ten_per_second() {
    let mut s = build(r#"{"concurrency": 100, "rate": {"count": 10, "per_ms": 1000}}"#);
    let mut first_second = 0;
    for job in 0..25 {
        first_second += starts(&s.submit(0.0, job, -1, -1).unwrap()).len();
    }
    assert_eq!(first_second, 10);
    assert_eq!(starts(&s.tick(1000.0).unwrap()).len(), 10);
    assert_eq!(starts(&s.tick(2000.0).unwrap()).len(), 5);
}

#[test]
fn rate_per_minute_window() {
    let mut s = build(r#"{"concurrency": 5, "rate": {"count": 1, "per_ms": 60000}}"#);
    assert_eq!(starts(&s.submit(0.0, 1, -1, -1).unwrap()), vec![1]);
    let out = s.submit(0.0, 2, -1, -1).unwrap();
    assert_eq!(wait(&out), Some(60000.0));
}

#[test]
fn a_retry_attempt_is_a_new_start_and_counts_against_the_rate() {
    let mut s = build(
        r#"{"concurrency": 5, "rate": {"count": 1, "per_ms": 1000},
            "retry_policies": [{"attempts": 2}]}"#,
    );
    assert_eq!(starts(&s.submit(0.0, 1, -1, 0).unwrap()), vec![1]);
    // Fails at once with no delay: the retry must wait for the window.
    let out = s.job_finished(10.0, 1, EXIT1).unwrap();
    assert!(starts(&out).is_empty());
    assert_eq!(wait(&out), Some(1000.0));
    let out = s.tick(1000.0).unwrap();
    assert_eq!(starts(&out), vec![1]);
}
