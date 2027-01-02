# limitful-telemetry

[Limitful](https://crates.io/crates/limitful) events as
[`tracing`](https://crates.io/crates/tracing) events, and as counters,
histograms and gauges through the [`metrics`](https://crates.io/crates/metrics)
facade.

Limitful itself never logs and depends on no telemetry library. This crate holds
the listeners. Each facade is a Cargo feature and neither is on by default:

```toml
[dependencies]
limitful = "0.1"
limitful-telemetry = { version = "0.1", features = ["tracing", "metrics"] }
tokio = { version = "1", features = ["macros", "rt"] }
```

```rust
use limitful::RateController;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Install your `tracing` subscriber and your `metrics` exporter first.
    let limit = RateController::builder(16)
        .name("payments")
        .max_queued(1_000)
        // Counters and histograms, labelled component="payments".
        .on_event(limitful_telemetry::metrics::controller_listener("payments"))
        .build()?;
    // One `tracing` event per controller event, under the target `limitful`.
    limit
        .subscribe(limitful_telemetry::tracing::controller_listener())
        .detach();

    let answer = limit.run(async { Ok::<_, std::io::Error>(42) }).await?;
    assert_eq!(answer, 42);

    // Gauges come from a snapshot, whenever you want fresh values.
    limitful_telemetry::metrics::record_rate_snapshot("payments", &limit.snapshot());
    Ok(())
}
```

## `tracing` feature

`tracing::controller_listener()` emits one event per controller event under the
target `limitful`: job and group events at `DEBUG`, rejections at `WARN`,
lifecycle and capacity changes at `INFO`, samples and credits at `TRACE`. Fields
include `controller_id`, `job_id`, `queued_for_seconds`, `duration_seconds`,
`outcome` and `reason`. Durations are numbers of seconds. An event newer than
this crate is recorded whole, in one field named `event`.

Every event is a root event, outside any span: a controller often delivers a
job's event on another job's task, so the current span may belong to another
request. Find a job's events by `job_id`.

## `metrics` feature

| Name | Kind | Labels |
| --- | --- | --- |
| `limitful_jobs_started_total` | counter | `component` |
| `limitful_jobs_finished_total` | counter | `component`, `outcome` |
| `limitful_jobs_rejected_total` | counter | `component`, `reason` |
| `limitful_queue_wait_seconds` | histogram | `component` |
| `limitful_job_seconds` | histogram | `component` |
| `limitful_in_flight` | gauge | `component` |
| `limitful_queued` | gauge | `component` |
| `limitful_effective_concurrency` | gauge | `component` |

Counters and histograms come from `metrics::controller_listener(component)`;
the gauges from `metrics::record_rate_snapshot(component, &snapshot)`. A gauge
keeps the value it was last set to, so record one more snapshot after the
controller has closed. A task that records snapshots in a loop holds a handle,
which keeps the controller alive: close the controller, or abort the task.

Give each controller a `component` of its own. The gauges of one `component`
hold the values of the controller recorded last, while the counters and
histograms of controllers that share one add up.

Job ids, task names and group keys never become labels.

## Minimum Rust version

1.86, the same as `limitful`.
