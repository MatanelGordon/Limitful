//! Retry tests: delays, backoff, `retry_on`, and waiting without a slot.

use super::*;
use crate::retry::Backoff;

#[test]
fn a_waiting_job_holds_no_slot() {
    let mut s = build(RETRY_FIXED);
    s.submit(0.0, 1, -1, 0).unwrap();
    s.submit(0.0, 2, -1, -1).unwrap();
    let out = s.job_finished(100.0, 1, EXIT1).unwrap();
    assert_eq!(
        retry_delay(&out),
        Some(500.0),
        "fixed backoff waits delay_ms"
    );
    assert!(has(
        &out,
        &Action::RetryScheduled {
            job: 1,
            failed_attempt: 1,
            next_attempt: 2,
            delay_ms: 500.0
        }
    ));
    // The slot was released first, so the queued job 2 starts during the backoff.
    assert_eq!(starts(&out), vec![2]);
    assert_eq!(wait(&out), Some(600.0));
    let stats = s.stats();
    assert_eq!((stats.running, stats.waiting_retry), (1, 1));
}

#[test]
fn a_waiting_job_holds_no_group_slot_either() {
    let mut s = build(
        r#"{"concurrency": 3, "groups": [{"name": "a", "concurrency": 1}],
            "retry_policies": [{"attempts": 2, "delay_ms": 1000}]}"#,
    );
    s.submit(0.0, 1, 0, 0).unwrap();
    s.submit(0.0, 2, 0, -1).unwrap(); // blocked by the group limit
    let out = s.job_finished(10.0, 1, EXIT1).unwrap();
    assert_eq!(starts(&out), vec![2]); // job 1 gave its group slot up
}

#[test]
fn a_retry_re_enters_admission_at_the_back_of_its_queue() {
    let mut s = build(
        r#"{"concurrency": 1, "retry_policies": [{"attempts": 2}]}"#, // delay 0
    );
    s.submit(0.0, 1, -1, 0).unwrap();
    s.submit(0.0, 2, -1, -1).unwrap();
    s.submit(0.0, 3, -1, -1).unwrap();
    let out = s.job_finished(1.0, 1, EXIT1).unwrap();
    assert_eq!(starts(&out), vec![2]); // not job 1 again: no retry prioritisation
    let out = s.job_finished(2.0, 2, EXIT0).unwrap();
    assert_eq!(starts(&out), vec![3]);
    let out = s.job_finished(3.0, 3, EXIT0).unwrap();
    assert!(has(
        &out,
        &Action::Start {
            job: 1,
            attempt: 2,
            group: -1
        }
    ));
}

#[test]
fn the_waiting_job_wakes_on_tick_and_goes_back_of_the_queue() {
    let mut s = build(RETRY_FIXED);
    s.submit(0.0, 1, -1, 0).unwrap();
    s.job_finished(0.0, 1, EXIT1).unwrap(); // waits until 500
    s.submit(10.0, 2, -1, -1).unwrap(); // running
    s.submit(20.0, 3, -1, -1).unwrap(); // queued before job 1 wakes
    let out = s.tick(500.0).unwrap();
    assert!(starts(&out).is_empty(), "the slot is taken");
    assert_eq!(s.stats().queued, 2);
    let out = s.job_finished(600.0, 2, EXIT0).unwrap();
    assert_eq!(starts(&out), vec![3]); // job 3 was queued first
}

// README: attempts 5, delay 1s, exponential -> 1s, 2s, 4s, 8s before jitter
#[test]
fn readme_retry_example_exponential_one_two_four_eight_seconds() {
    let mut s = build(
        r#"{"concurrency": 1, "seed": 11, "retry_policies": [
            {"attempts": 5, "delay_ms": 1000, "backoff": "exponential"}]}"#,
    );
    s.submit(0.0, 1, -1, 0).unwrap();
    let mut now = 0.0;
    for (n, base) in [(1, 1000.0), (2, 2000.0), (3, 4000.0), (4, 8000.0)] {
        let out = s.job_finished(now, 1, EXIT1).unwrap();
        let delay = retry_delay(&out).expect("a retry is scheduled");
        assert!(
            (base..=base * 1.25).contains(&delay),
            "retry {n}: {delay} not in [{base}, {}]",
            base * 1.25
        );
        now += delay;
        let out = s.tick(now).unwrap();
        assert!(has(
            &out,
            &Action::Start {
                job: 1,
                attempt: n + 1,
                group: -1
            }
        ));
    }
    // Attempt 5 was the last: the job is failed with the last attempt's outcome.
    let out = s.job_finished(now, 1, Outcome::Exit { code: 9 }).unwrap();
    assert!(has(
        &out,
        &Action::JobDone {
            job: 1,
            result: JobResult::Failed,
            attempts: 5,
            last_outcome: Some(Outcome::Exit { code: 9 })
        }
    ));
}

#[test]
fn exponential_delay_is_capped_by_max_delay_after_jitter() {
    let mut s = build(
        r#"{"concurrency": 1, "retry_policies": [
            {"attempts": 6, "delay_ms": 1000, "backoff": "exponential", "max_delay_ms": 3000}]}"#,
    );
    s.submit(0.0, 1, -1, 0).unwrap();
    let mut now = 0.0;
    for _ in 0..4 {
        let out = s.job_finished(now, 1, EXIT1).unwrap();
        let delay = retry_delay(&out).unwrap();
        assert!(delay <= 3000.0, "{delay}");
        now += delay;
        s.tick(now).unwrap();
    }
}

#[test]
fn jitter_is_reproducible_from_the_seed() {
    let delays = |seed: u64| {
        let mut s = build(&format!(
            r#"{{"concurrency": 1, "seed": {seed}, "retry_policies": [
                {{"attempts": 4, "delay_ms": 1000, "backoff": "exponential"}}]}}"#
        ));
        s.submit(0.0, 1, -1, 0).unwrap();
        let mut now = 0.0;
        let mut out = Vec::new();
        for _ in 0..3 {
            let delay = retry_delay(&s.job_finished(now, 1, EXIT1).unwrap()).unwrap();
            out.push(delay);
            now += delay;
            s.tick(now).unwrap();
        }
        out
    };
    assert_eq!(delays(5), delays(5));
    assert_ne!(delays(5), delays(6));
}

#[test]
fn retry_on_only_retries_the_listed_exit_codes() {
    let json = r#"{"concurrency": 1, "retry_policies": [{"attempts": 3, "retry_on": [75]}]}"#;
    let mut s = build(json);
    s.submit(0.0, 1, -1, 0).unwrap();
    let out = s.job_finished(0.0, 1, Outcome::Exit { code: 75 }).unwrap();
    assert!(retry_delay(&out).is_some());

    let mut s = build(json);
    s.submit(0.0, 1, -1, 0).unwrap();
    let out = s.job_finished(0.0, 1, EXIT1).unwrap();
    assert_eq!(retry_delay(&out), None);
    assert_eq!(dones(&out), vec![(1, JobResult::Failed)]);
}

#[test]
fn a_timeout_retries_unless_retry_on_is_set() {
    let mut s = build(r#"{"concurrency": 1, "retry_policies": [{"attempts": 2}]}"#);
    s.submit(0.0, 1, -1, 0).unwrap();
    let out = s.job_finished(0.0, 1, Outcome::Timeout).unwrap();
    assert!(retry_delay(&out).is_some());

    let mut s =
        build(r#"{"concurrency": 1, "retry_policies": [{"attempts": 2, "retry_on": [1]}]}"#);
    s.submit(0.0, 1, -1, 0).unwrap();
    let out = s.job_finished(0.0, 1, Outcome::Timeout).unwrap();
    assert_eq!(dones(&out), vec![(1, JobResult::Failed)]);
}

#[test]
fn a_spawn_error_is_never_retried() {
    let mut s = build(r#"{"concurrency": 1, "retry_policies": [{"attempts": 5}]}"#);
    s.submit(0.0, 1, -1, 0).unwrap();
    let out = s.job_finished(0.0, 1, Outcome::SpawnError).unwrap();
    assert!(has(
        &out,
        &Action::JobDone {
            job: 1,
            result: JobResult::Failed,
            attempts: 1,
            last_outcome: Some(Outcome::SpawnError)
        }
    ));
}

#[test]
fn cancellation_is_terminal_and_never_consults_retry_on() {
    let mut s =
        build(r#"{"concurrency": 1, "retry_policies": [{"attempts": 5, "retry_on": [1]}]}"#);
    s.submit(0.0, 1, -1, 0).unwrap();
    let out = s.job_finished(0.0, 1, Outcome::Cancelled).unwrap();
    assert_eq!(dones(&out), vec![(1, JobResult::Cancelled)]);
    assert_eq!(retry_delay(&out), None);
    assert_eq!(s.stats().cancelled, 1);
}

#[test]
fn attempts_include_the_first_run() {
    let mut s =
        build(r#"{"concurrency": 1, "keep_going": true, "retry_policies": [{"attempts": 2}]}"#);
    s.submit(0.0, 1, -1, 0).unwrap();
    assert!(retry_delay(&s.job_finished(0.0, 1, EXIT1).unwrap()).is_some());
    let out = s.job_finished(0.0, 1, EXIT1).unwrap();
    assert!(has(
        &out,
        &Action::JobDone {
            job: 1,
            result: JobResult::Failed,
            attempts: 2,
            last_outcome: Some(EXIT1)
        }
    ));
}

#[test]
fn a_job_with_no_policy_never_retries() {
    let mut s = build(r#"{"concurrency": 1, "retry_policies": [{"attempts": 5}]}"#);
    s.submit(0.0, 1, -1, -1).unwrap();
    let out = s.job_finished(0.0, 1, EXIT1).unwrap();
    assert_eq!(dones(&out), vec![(1, JobResult::Failed)]);
}

#[test]
fn different_policies_apply_per_job() {
    let mut s = build(
        r#"{"concurrency": 4, "keep_going": true, "retry_policies": [
            {"attempts": 2}, {"attempts": 1}]}"#,
    );
    s.submit(0.0, 1, -1, 0).unwrap();
    s.submit(0.0, 2, -1, 1).unwrap();
    assert!(retry_delay(&s.job_finished(0.0, 1, EXIT1).unwrap()).is_some());
    assert_eq!(
        dones(&s.job_finished(0.0, 2, EXIT1).unwrap()),
        vec![(2, JobResult::Failed)]
    );
}

#[test]
fn backoff_default_is_fixed() {
    let policy: RetryPolicy = serde_json::from_str(r#"{"attempts": 2}"#).unwrap();
    assert_eq!(policy.backoff, Backoff::Fixed);
}

// ------------------------------------------------------- review follow-ups

#[test]
fn a_retry_that_became_due_is_queued_before_input_that_arrives_on_a_late_tick() {
    // A fails at 10 (due at 110), B runs, C is submitted at 200 with no tick between.
    let mut s =
        build(r#"{"concurrency": 1, "retry_policies": [{"attempts": 2, "delay_ms": 100}]}"#);
    s.submit(0.0, 1, -1, 0).unwrap(); // A
    s.submit(1.0, 2, -1, -1).unwrap(); // B waits
    let out = s.job_finished(10.0, 1, EXIT1).unwrap();
    assert_eq!(starts(&out), vec![2]); // B runs, A waits until 110
    s.submit(200.0, 3, -1, -1).unwrap(); // C, no tick at 110
    let out = s.job_finished(210.0, 2, EXIT0).unwrap();
    assert_eq!(starts(&out), vec![1], "A was due first, so A goes before C");
    let out = s.job_finished(211.0, 1, EXIT0).unwrap();
    assert_eq!(starts(&out), vec![3]);
}

#[test]
fn retries_due_at_the_same_instant_re_enter_in_failure_order_not_id_order() {
    let mut s = build(
        r#"{"concurrency": 2, "retry_policies": [
            {"attempts": 2, "delay_ms": 200}, {"attempts": 2, "delay_ms": 100}]}"#,
    );
    s.submit(0.0, 5, -1, 0).unwrap();
    s.submit(0.0, 2, -1, 1).unwrap();
    s.job_finished(0.0, 5, EXIT1).unwrap(); // fails first, due at 200
    s.job_finished(100.0, 2, EXIT1).unwrap(); // fails second, also due at 200
    let out = s.tick(200.0).unwrap();
    assert_eq!(starts(&out), vec![5, 2], "job 5 failed first");
}
