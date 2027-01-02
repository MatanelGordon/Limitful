//! Lifecycle tests: stopping, cancelling, idle, permits, limits and errors.

use super::*;

// ------------------------------------------------------------- keep-going

#[test]
fn the_first_failure_stops_launching_and_queued_jobs_are_not_started() {
    let mut s = build(r#"{"concurrency": 1}"#);
    s.submit(0.0, 1, -1, -1).unwrap();
    s.submit(0.0, 2, -1, -1).unwrap();
    s.submit(0.0, 3, -1, -1).unwrap();
    let out = s.job_finished(1.0, 1, EXIT1).unwrap();
    assert!(has(&out, &Action::StoppedLaunching));
    assert_eq!(
        dones(&out),
        vec![
            (1, JobResult::Failed),
            (2, JobResult::NotStarted),
            (3, JobResult::NotStarted)
        ]
    );
    assert!(starts(&out).is_empty());
    // Later input is announced as not started, never silently dropped.
    let out = s.submit(2.0, 4, -1, -1).unwrap();
    assert_eq!(dones(&out), vec![(4, JobResult::NotStarted)]);
    assert_eq!(s.stats().not_started, 3);
}

#[test]
fn running_jobs_finish_after_stopped_launching() {
    let mut s = build(r#"{"concurrency": 2}"#);
    s.submit(0.0, 1, -1, -1).unwrap();
    s.submit(0.0, 2, -1, -1).unwrap();
    s.job_finished(1.0, 1, EXIT1).unwrap();
    let out = s.job_finished(2.0, 2, EXIT0).unwrap();
    assert_eq!(dones(&out), vec![(2, JobResult::Success)]);
}

#[test]
fn stopping_launching_also_ends_retry_backoff() {
    let mut s =
        build(r#"{"concurrency": 2, "retry_policies": [{"attempts": 3, "delay_ms": 1000}]}"#);
    s.submit(0.0, 1, -1, 0).unwrap();
    s.submit(0.0, 2, -1, -1).unwrap();
    s.job_finished(1.0, 1, EXIT1).unwrap(); // job 1 waits to retry
    let out = s.job_finished(2.0, 2, EXIT1).unwrap(); // job 2 fails for good
    assert!(has(&out, &Action::StoppedLaunching));
    assert!(dones(&out).contains(&(1, JobResult::NotStarted)));
    assert!(out.iter().all(|a| !matches!(a, Action::WaitUntil { .. })));
}

#[test]
fn a_failing_job_after_stop_is_not_retried() {
    let mut s = build(r#"{"concurrency": 2, "retry_policies": [{"attempts": 3}]}"#);
    s.submit(0.0, 1, -1, 0).unwrap();
    s.submit(0.0, 2, -1, -1).unwrap();
    s.job_finished(1.0, 2, EXIT1).unwrap(); // stops launching
    let out = s.job_finished(2.0, 1, EXIT1).unwrap();
    assert_eq!(dones(&out), vec![(1, JobResult::Failed)]);
}

#[test]
fn keep_going_keeps_launching_after_a_failure() {
    let mut s = build(r#"{"concurrency": 1, "keep_going": true}"#);
    s.submit(0.0, 1, -1, -1).unwrap();
    s.submit(0.0, 2, -1, -1).unwrap();
    let out = s.job_finished(1.0, 1, EXIT1).unwrap();
    assert!(!has(&out, &Action::StoppedLaunching));
    assert_eq!(starts(&out), vec![2]);
}

// -------------------------------------------------------------- cancel_all

#[test]
fn cancel_all_discards_queued_and_waiting_and_running_are_reported_cancelled() {
    let mut s =
        build(r#"{"concurrency": 2, "retry_policies": [{"attempts": 3, "delay_ms": 1000}]}"#);
    s.submit(0.0, 1, -1, 0).unwrap();
    s.submit(0.0, 2, -1, -1).unwrap();
    s.submit(0.0, 3, -1, -1).unwrap();
    s.submit(0.0, 4, -1, -1).unwrap();
    s.job_finished(1.0, 1, EXIT1).unwrap(); // job 1 waits, job 3 starts
    let out = s.cancel_all(2.0).unwrap();
    let mut got = dones(&out);
    got.sort_unstable_by_key(|d| d.0);
    assert_eq!(
        got,
        vec![(1, JobResult::NotStarted), (4, JobResult::NotStarted)]
    );
    assert!(starts(&out).is_empty());
    assert!(
        !out.iter().any(|a| matches!(a, Action::Idle)),
        "jobs 2 and 3 still run"
    );

    assert_eq!(
        dones(&s.job_finished(3.0, 2, Outcome::Cancelled).unwrap()),
        vec![(2, JobResult::Cancelled)]
    );
    let out = s.job_finished(3.0, 3, Outcome::Cancelled).unwrap();
    assert!(has(&out, &Action::Idle), "input closed and nothing left");
    let stats = s.stats();
    assert_eq!(
        (stats.cancelled, stats.not_started, stats.running),
        (2, 2, 0)
    );
}

#[test]
fn after_cancel_all_a_failure_is_not_retried_and_new_input_is_refused() {
    let mut s = build(r#"{"concurrency": 1, "retry_policies": [{"attempts": 3}]}"#);
    s.submit(0.0, 1, -1, 0).unwrap();
    s.cancel_all(1.0).unwrap();
    assert!(s.submit(2.0, 2, -1, -1).is_err());
    let out = s.job_finished(3.0, 1, EXIT1).unwrap();
    assert_eq!(dones(&out), vec![(1, JobResult::Failed)]);
}

// ---------------------------------------------------------------------- idle

#[test]
fn idle_is_emitted_once_when_input_is_closed_and_nothing_remains() {
    let mut s = build(r#"{"concurrency": 1}"#);
    assert!(
        has(&s.close_input(0.0).unwrap(), &Action::Idle),
        "empty run"
    );

    let mut s = build(r#"{"concurrency": 1}"#);
    s.submit(0.0, 1, -1, -1).unwrap();
    let out = s.close_input(1.0).unwrap();
    assert!(!has(&out, &Action::Idle));
    let out = s.job_finished(2.0, 1, EXIT0).unwrap();
    assert!(has(&out, &Action::Idle));
    assert!(!has(&s.tick(3.0).unwrap(), &Action::Idle), "only once");
}

#[test]
fn idle_waits_for_a_retry_in_backoff() {
    let mut s = build(RETRY_FIXED);
    s.submit(0.0, 1, -1, 0).unwrap();
    s.close_input(0.0).unwrap();
    let out = s.job_finished(1.0, 1, EXIT1).unwrap();
    assert!(!has(&out, &Action::Idle));
}

// ------------------------------------------------------------------ permits

const PERMITS: &str = r#"{"concurrency": 1, "permits": true}"#;

#[test]
fn with_permits_a_start_becomes_a_request_and_counts_as_running() {
    let mut s = build(PERMITS);
    let out = s.submit(0.0, 1, -1, -1).unwrap();
    assert_eq!(requests(&out), vec![1]);
    assert!(starts(&out).is_empty());
    // The local ceiling holds while Redis is being asked.
    let out = s.submit(0.0, 2, -1, -1).unwrap();
    assert!(requests(&out).is_empty());
    assert_eq!(s.stats().running, 1);

    let out = s.permit_granted(1.0, 1).unwrap();
    assert_eq!(starts(&out), vec![1]);
    let out = s.job_finished(2.0, 1, EXIT0).unwrap();
    assert_eq!(requests(&out), vec![2]);
}

#[test]
fn a_denied_permit_returns_the_job_to_the_front_and_waits_for_retry_after() {
    let mut s = build(r#"{"concurrency": 1, "permits": true}"#);
    s.submit(0.0, 1, -1, -1).unwrap();
    s.submit(0.0, 2, -1, -1).unwrap();
    let out = s.permit_denied(10.0, 1, 250.0).unwrap();
    assert!(requests(&out).is_empty(), "not before retry_after_ms");
    assert_eq!(wait(&out), Some(260.0));
    assert_eq!(s.stats().running, 0);
    assert_eq!(s.stats().queued, 2);

    let out = s.tick(259.0).unwrap();
    assert!(requests(&out).is_empty());
    let out = s.tick(260.0).unwrap();
    assert_eq!(requests(&out), vec![1], "the denied job is still first");
    assert!(has(
        &out,
        &Action::RequestPermit {
            job: 1,
            attempt: 1,
            group: -1
        }
    ));
}

#[test]
fn a_denied_permit_refunds_the_rate_slot() {
    let mut s =
        build(r#"{"concurrency": 2, "permits": true, "rate": {"count": 1, "per_ms": 10000}}"#);
    assert_eq!(requests(&s.submit(0.0, 1, -1, -1).unwrap()), vec![1]);
    s.permit_denied(1.0, 1, 5.0).unwrap();
    let out = s.tick(6.0).unwrap();
    assert_eq!(
        requests(&out),
        vec![1],
        "the refused request did not use the window"
    );
}

#[test]
fn permit_events_for_the_wrong_job_are_errors() {
    let mut s = build(PERMITS);
    s.submit(0.0, 1, -1, -1).unwrap();
    assert!(s.permit_granted(0.0, 99).is_err());
    s.permit_granted(0.0, 1).unwrap();
    assert!(s.permit_granted(0.0, 1).is_err(), "already running");
    assert!(s.permit_denied(0.0, 1, 1.0).is_err());
    let mut s = build(PERMITS);
    s.submit(0.0, 1, -1, -1).unwrap();
    assert!(s.permit_denied(0.0, 1, f64::NAN).is_err());
    assert!(s.permit_denied(0.0, 1, -1.0).is_err());
}

#[test]
fn a_denial_after_stopping_launching_is_not_started() {
    let mut s = build(r#"{"concurrency": 2, "permits": true}"#);
    s.submit(0.0, 1, -1, -1).unwrap();
    s.submit(0.0, 2, -1, -1).unwrap();
    s.permit_granted(0.0, 2).unwrap();
    s.job_finished(1.0, 2, EXIT1).unwrap(); // stops launching
    let out = s.permit_denied(2.0, 1, 100.0).unwrap();
    assert_eq!(dones(&out), vec![(1, JobResult::NotStarted)]);
}

#[test]
fn a_retry_goes_through_the_permit_step_again() {
    let mut s =
        build(r#"{"concurrency": 1, "permits": true, "retry_policies": [{"attempts": 2}]}"#);
    s.submit(0.0, 1, -1, 0).unwrap();
    s.permit_granted(0.0, 1).unwrap();
    let out = s.job_finished(1.0, 1, EXIT1).unwrap();
    assert!(has(
        &out,
        &Action::RequestPermit {
            job: 1,
            attempt: 2,
            group: -1
        }
    ));
}

// --------------------------------------------------------------- set_limits

fn limits(json: &str) -> Limits {
    serde_json::from_str(json).expect("valid limits")
}

#[test]
fn lowering_the_concurrency_stops_new_starts_until_running_drops_below() {
    let mut s = build(r#"{"concurrency": 4}"#);
    for job in 0..3 {
        s.submit(0.0, job, -1, -1).unwrap();
    }
    s.set_limits(1.0, &limits(r#"{"concurrency": 1}"#)).unwrap();
    s.submit(1.0, 3, -1, -1).unwrap();
    assert!(starts(&s.job_finished(2.0, 0, EXIT0).unwrap()).is_empty());
    assert!(starts(&s.job_finished(2.0, 1, EXIT0).unwrap()).is_empty());
    // Job 2 is the only one left running: the new limit of 1 is full.
    assert_eq!(starts(&s.job_finished(3.0, 2, EXIT0).unwrap()), vec![3]);
}

#[test]
fn raising_the_concurrency_starts_queued_jobs_up_to_the_configured_ceiling() {
    let mut s = build(r#"{"concurrency": 3}"#);
    s.set_limits(0.0, &limits(r#"{"concurrency": 1}"#)).unwrap();
    for job in 0..4 {
        s.submit(0.0, job, -1, -1).unwrap();
    }
    assert_eq!(s.stats().running, 1);
    let out = s
        .set_limits(1.0, &limits(r#"{"concurrency": 99}"#))
        .unwrap();
    assert_eq!(starts(&out), vec![1, 2], "clamped to the configured 3");
}

#[test]
fn limits_never_drop_below_one() {
    let mut s = build(r#"{"concurrency": 3, "groups": [{"name": "a", "concurrency": 2}]}"#);
    s.set_limits(0.0, &limits(r#"{"concurrency": 0, "groups": [0]}"#))
        .unwrap();
    assert_eq!(starts(&s.submit(0.0, 1, 0, -1).unwrap()), vec![1]);
    assert!(starts(&s.submit(0.0, 2, 0, -1).unwrap()).is_empty());
}

#[test]
fn group_limits_and_rate_can_be_lowered() {
    let mut s = build(
        r#"{"concurrency": 5, "groups": [{"name": "a", "concurrency": 3}],
            "rate": {"count": 4, "per_ms": 1000}}"#,
    );
    s.set_limits(
        0.0,
        &limits(r#"{"groups": [1], "rate": {"count": 2, "per_ms": 1000}}"#),
    )
    .unwrap();
    let mut started = Vec::new();
    for job in 0..3 {
        started.extend(starts(&s.submit(0.0, job, 0, -1).unwrap()));
    }
    assert_eq!(started, vec![0]);
    let mut s = build(r#"{"concurrency": 5, "rate": {"count": 4, "per_ms": 1000}}"#);
    s.set_limits(0.0, &limits(r#"{"rate": {"count": 1, "per_ms": 1000}}"#))
        .unwrap();
    assert_eq!(starts(&s.submit(0.0, 1, -1, -1).unwrap()), vec![1]);
    assert!(starts(&s.submit(0.0, 2, -1, -1).unwrap()).is_empty());
}

#[test]
fn set_limits_rejects_what_it_cannot_apply() {
    let mut s = build(r#"{"concurrency": 2}"#);
    assert!(s.set_limits(0.0, &limits(r#"{"groups": [1]}"#)).is_err());
    assert!(s
        .set_limits(0.0, &limits(r#"{"rate": {"count": 1, "per_ms": 1000}}"#))
        .is_err());
    assert!(serde_json::from_str::<Limits>(r#"{"concurency": 1}"#).is_err());
}

// ------------------------------------------------------------------- errors

#[test]
fn bad_events_are_errors_not_panics() {
    let mut s = build(r#"{"concurrency": 1}"#);
    assert!(s
        .job_finished(0.0, 1, EXIT0)
        .unwrap_err()
        .message()
        .contains("unknown job 1"));
    s.submit(0.0, 1, -1, -1).unwrap();
    assert!(s
        .submit(0.0, 1, -1, -1)
        .unwrap_err()
        .message()
        .contains("already submitted"));
    s.submit(0.0, 2, -1, -1).unwrap(); // queued
    assert!(s
        .job_finished(0.0, 2, EXIT0)
        .unwrap_err()
        .message()
        .contains("not running"));
    assert!(s.submit(f64::NAN, 3, -1, -1).is_err());
    assert!(s.tick(f64::INFINITY).is_err());
    s.close_input(0.0).unwrap();
    assert!(s
        .submit(0.0, 4, -1, -1)
        .unwrap_err()
        .message()
        .contains("closed"));
}

#[test]
fn a_clock_that_goes_backwards_does_not_rewind_the_engine() {
    let mut s = build(RETRY_FIXED);
    s.submit(100.0, 1, -1, 0).unwrap();
    let out = s.job_finished(50.0, 1, EXIT1).unwrap(); // earlier than the last event
    assert_eq!(wait(&out), Some(600.0));
}

#[test]
fn finished_job_ids_may_be_reused() {
    let mut s = build(r#"{"concurrency": 1}"#);
    s.submit(0.0, 1, -1, -1).unwrap();
    s.job_finished(0.0, 1, EXIT0).unwrap();
    assert_eq!(starts(&s.submit(1.0, 1, -1, -1).unwrap()), vec![1]);
}

// ------------------------------------------------------------ determinism

#[test]
fn the_same_events_and_seed_give_the_same_actions() {
    let run = || {
        let mut s = build(
            r#"{"concurrency": 2, "seed": 3, "keep_going": true,
                "rate": {"count": 3, "per_ms": 500},
                "retry_policies": [{"attempts": 4, "delay_ms": 100, "backoff": "exponential"}]}"#,
        );
        let mut log = Vec::new();
        for job in 0..6 {
            log.extend(s.submit(f64::from(job), job, -1, 0).unwrap());
        }
        let mut now = 10.0;
        for _ in 0..30 {
            now += 37.0;
            log.extend(s.tick(now).unwrap());
            for job in 0..6 {
                if let Ok(out) = s.job_finished(now, job, EXIT1) {
                    log.extend(out);
                }
            }
        }
        format!("{log:?}")
    };
    assert_eq!(run(), run());
}

#[test]
fn stats_track_every_state() {
    let mut s = build(RETRY_FIXED);
    s.submit(0.0, 1, -1, 0).unwrap();
    s.submit(0.0, 2, -1, -1).unwrap();
    s.submit(0.0, 3, -1, -1).unwrap();
    assert_eq!((s.stats().running, s.stats().queued), (1, 2));
    s.job_finished(1.0, 1, EXIT1).unwrap(); // 1 waits; 2 starts
    let stats = s.stats();
    assert_eq!(
        (stats.running, stats.queued, stats.waiting_retry),
        (1, 1, 1)
    );
    s.job_finished(2.0, 2, EXIT0).unwrap();
    assert_eq!(s.stats().done, 1);
}

// ------------------------------------------------------- review follow-ups

#[test]
fn a_rate_count_of_zero_is_clamped_to_one_like_the_other_limits() {
    let mut s = build(r#"{"concurrency": 5, "rate": {"count": 4, "per_ms": 1000}}"#);
    s.set_limits(0.0, &limits(r#"{"rate": {"count": 0, "per_ms": 1000}}"#))
        .expect("a zero count is clamped, not rejected");
    assert_eq!(starts(&s.submit(0.0, 1, -1, -1).unwrap()), vec![1]);
    let out = s.submit(0.0, 2, -1, -1).unwrap();
    assert!(starts(&out).is_empty(), "one start per window");
    assert_eq!(wait(&out), Some(1000.0));
    // Above the configured count is clamped down to it.
    let mut s = build(r#"{"concurrency": 9, "rate": {"count": 2, "per_ms": 1000}}"#);
    s.set_limits(0.0, &limits(r#"{"rate": {"count": 50, "per_ms": 1000}}"#))
        .unwrap();
    let started: usize = (0..4)
        .map(|job| starts(&s.submit(0.0, job, -1, -1).unwrap()).len())
        .sum();
    assert_eq!(started, 2);
}

#[test]
fn a_failed_set_limits_applies_nothing() {
    let groups = r#"{"concurrency": 3, "groups": [{"name": "a", "concurrency": 3}],
        "rate": {"count": 9, "per_ms": 1000}}"#;
    for bad in [
        r#"{"concurrency": 1, "rate": {"count": 1, "per_ms": 0}}"#,
        r#"{"concurrency": 1, "groups": [1, 1]}"#,
        r#"{"concurrency": 1, "rate": {"count": 1, "per_ms": -5}}"#,
    ] {
        let mut s = build(groups);
        assert!(s.set_limits(0.0, &limits(bad)).is_err(), "{bad}");
        let started: usize = (0..3)
            .map(|job| starts(&s.submit(0.0, job, 0, -1).unwrap()).len())
            .sum();
        assert_eq!(
            started, 3,
            "the rejected {bad} must not lower the concurrency"
        );
    }
}

#[test]
fn a_non_finite_or_absurd_clock_or_delay_is_an_error_not_a_null_timer() {
    let mut s = build(PERMITS);
    s.submit(0.0, 1, -1, -1).unwrap();
    for bad in [f64::MAX, f64::INFINITY, 1e300] {
        assert!(
            s.permit_denied(0.0, 1, bad).is_err(),
            "retry_after_ms {bad}"
        );
    }
    assert!(s.submit(f64::MAX, 2, -1, -1).is_err());
    assert!(s.tick(1e300).is_err());
    assert!(s.tick(-1e300).is_err());
    // The job is still awaiting its permit: the rejected calls changed nothing.
    assert_eq!(starts(&s.permit_granted(1.0, 1).unwrap()), vec![1]);
}

#[test]
fn a_huge_but_allowed_retry_after_serialises_a_real_timer() {
    let mut s = build(PERMITS);
    s.submit(0.0, 1, -1, -1).unwrap();
    s.submit(0.0, 2, -1, -1).unwrap();
    let out = s.permit_denied(9.0e15, 1, 9.0e15).unwrap();
    let at = wait(&out).expect("a timer is armed");
    assert!(at.is_finite() && at > 0.0);
    assert!(serde_json::to_string(&out).unwrap().contains("at_ms"));
    assert!(!serde_json::to_string(&out).unwrap().contains("null"));
}
