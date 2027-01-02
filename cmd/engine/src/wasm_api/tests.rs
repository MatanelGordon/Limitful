//! The JSON surface: what the host sees across the wasm boundary, run natively.

use serde_json::{json, Value};

use super::*;

fn parse_json(s: &str) -> Value {
    serde_json::from_str(s).expect("the engine returns valid JSON")
}

fn scheduler(config: &Value) -> WasmScheduler {
    WasmScheduler::new(&config.to_string()).unwrap_or_else(|_| unreachable!("valid config"))
}

#[test]
fn actions_are_json_tagged_by_kind() {
    let mut s = scheduler(&json!({"concurrency": 1}));
    let out = parse_json(&s.submit(0.0, 7, -1, -1));
    assert_eq!(
        out,
        json!([{"kind": "start", "job": 7, "attempt": 1, "group": -1}])
    );
    let out = parse_json(&s.submit(0.0, 8, -1, -1));
    assert_eq!(out, json!([]));
    let out = parse_json(&s.job_finished(5.0, 7, r#"{"kind":"exit","code":1}"#));
    let kinds: Vec<&str> = out
        .as_array()
        .unwrap()
        .iter()
        .map(|a| a["kind"].as_str().unwrap())
        .collect();
    assert_eq!(kinds, ["job_done", "stopped_launching", "job_done"]);
    assert_eq!(out[0]["result"], "failed");
    assert_eq!(out[0]["last_outcome"], json!({"kind": "exit", "code": 1}));
    assert_eq!(out[2]["result"], "not_started");
    assert_eq!(out[2]["last_outcome"], Value::Null);
}

#[test]
fn every_outcome_kind_parses() {
    let mut s = scheduler(&json!({"concurrency": 9, "keep_going": true}));
    for (job, outcome) in [
        (1, json!({"kind": "exit", "code": 0})),
        (2, json!({"kind": "timeout"})),
        (3, json!({"kind": "spawn_error"})),
        (4, json!({"kind": "cancelled"})),
    ] {
        s.submit(0.0, job, -1, -1);
        let out = parse_json(&s.job_finished(0.0, job, &outcome.to_string()));
        assert_eq!(out[0]["kind"], "job_done", "{outcome}");
    }
    let stats = parse_json(&s.stats());
    assert_eq!(
        stats,
        json!({"queued": 0, "running": 0, "waiting_retry": 0, "done": 1,
               "failed": 2, "cancelled": 1, "not_started": 0})
    );
}

#[test]
fn errors_come_back_as_a_typed_error_object() {
    let mut s = scheduler(&json!({"concurrency": 1}));
    let out = parse_json(&s.submit(0.0, 1, 3, -1));
    assert_eq!(out["kind"], "error");
    assert!(out["message"]
        .as_str()
        .unwrap()
        .contains("unknown group index 3"));
    let out = parse_json(&s.job_finished(0.0, 1, "{\"kind\":\"nope\"}"));
    assert_eq!(out["kind"], "error");
    assert!(out["message"]
        .as_str()
        .unwrap()
        .starts_with("invalid outcome"));
    let out = parse_json(&s.set_limits(0.0, "{\"bogus\":1}"));
    assert_eq!(out["kind"], "error");
    let out = parse_json(&s.tick(f64::NAN));
    assert_eq!(out["kind"], "error");
}

#[test]
fn constructors_reject_bad_configs() {
    // `JsError` cannot be built natively, so check the fallible step it wraps.
    assert!(build_scheduler("{\"concurrency\":0}").is_err());
    assert!(build_scheduler("nonsense").is_err());
    assert!(build_accumulator("{\"max\":0}").is_err());
    assert!(build_scheduler("{\"concurrency\":2}").is_ok());
}

#[test]
fn every_scheduler_action_kind_serialises() {
    let mut s = scheduler(&json!({
        "concurrency": 1,
        "rate": {"count": 1, "per_ms": 1000},
        "retry_policies": [{"attempts": 2, "delay_ms": 100}],
        "permits": true
    }));
    let all = [
        parse_json(&s.submit(0.0, 1, -1, 0)),
        parse_json(&s.permit_granted(0.0, 1)),
        parse_json(&s.job_finished(1.0, 1, r#"{"kind":"exit","code":2}"#)),
        parse_json(&s.tick(1000.0)),
        parse_json(&s.permit_denied(1000.0, 1, 50.0)),
        parse_json(&s.tick(1050.0)),
        parse_json(&s.permit_granted(1100.0, 1)),
        parse_json(&s.job_finished(1101.0, 1, r#"{"kind":"exit","code":0}"#)),
        parse_json(&s.close_input(1102.0)),
    ];
    let kinds: std::collections::BTreeSet<String> = all
        .iter()
        .flat_map(|v| v.as_array().unwrap().iter())
        .map(|a| a["kind"].as_str().unwrap().to_owned())
        .collect();
    for kind in [
        "request_permit",
        "start",
        "wait_until",
        "retry_scheduled",
        "job_done",
        "idle",
    ] {
        assert!(kinds.contains(kind), "missing {kind} in {kinds:?}");
    }
}

#[test]
fn the_accumulator_surface_round_trips() {
    let mut a = WasmAccumulator::new(r#"{"window_ms": 100, "max": 5}"#)
        .unwrap_or_else(|_| unreachable!("valid config"));
    assert_eq!(
        parse_json(&a.add(0.0, "x.ts")),
        json!([{"kind": "wait_until", "at_ms": 100.0}])
    );
    let out = parse_json(&a.tick(100.0));
    assert_eq!(
        out,
        json!([{"kind": "run_batch", "batch": 0, "attempt": 1, "items": ["x.ts"]}])
    );
    let out = parse_json(&a.batch_finished(101.0, 0, r#"{"kind":"exit","code":3}"#));
    assert_eq!(out[0]["kind"], "batch_done");
    assert_eq!(out[0]["result"], "failed");
    assert_eq!(parse_json(&a.stats())["failed"], 1);
    assert_eq!(parse_json(&a.close_input(102.0)), json!([{"kind": "idle"}]));
    assert_eq!(parse_json(&a.add(103.0, "y"))["kind"], "error");
    assert_eq!(parse_json(&a.cancel(104.0)), json!([]));
    assert_eq!(parse_json(&a.permit_granted(1.0, 0))["kind"], "error");
    assert_eq!(parse_json(&a.permit_denied(1.0, 0, 1.0))["kind"], "error");
    assert_eq!(parse_json(&a.batch_finished(1.0, 0, "{}"))["kind"], "error");
}

#[test]
fn an_overflowing_clock_or_retry_after_is_an_error_object_and_no_timer_is_null() {
    let mut s = scheduler(&json!({"concurrency": 1, "permits": true}));
    s.submit(0.0, 1, -1, -1);
    for reply in [
        s.permit_denied(0.0, 1, 1e308),
        s.permit_denied(1e308, 1, 1e308),
        s.tick(1.7e308),
        s.submit(f64::MAX, 2, -1, -1),
    ] {
        assert_eq!(parse_json(&reply)["kind"], "error", "{reply}");
    }
    let ok = s.permit_denied(0.0, 1, 5.0);
    assert!(!ok.contains("null"), "{ok}");
    let mut a = WasmAccumulator::new(r#"{"window_ms": 10, "max": 5, "permits": true}"#)
        .unwrap_or_else(|_| unreachable!("valid config"));
    a.add(0.0, "x");
    a.tick(10.0);
    assert_eq!(parse_json(&a.permit_denied(0.0, 0, 1e308))["kind"], "error");
    assert_eq!(parse_json(&a.add(1e308, "y"))["kind"], "error");
}

#[test]
fn an_accumulator_config_must_say_what_the_window_is() {
    assert!(
        build_accumulator(r#"{"max": 5}"#).is_err(),
        "missing window_ms"
    );
    assert!(build_accumulator(r#"{"max": 5, "window_ms": null}"#).is_ok());
    assert!(build_accumulator(r#"{"max": 5, "window_ms": 1e300}"#).is_err());
}
