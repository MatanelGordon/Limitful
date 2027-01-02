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
```

```rust
use limitful::RateController;
use limitful_telemetry::{metrics, tracing};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Install your `tracing` subscriber and your `metrics` exporter first.
    let limit = RateController::builder(16)
        .name("payments")
        .max_queued(1_000)
        // Counters and histograms, labelled component="payments".
        .on_event(metrics::controller_listener("payments"))
        .build()?;
    // One `tracing` event per controller event, under the target `limitful`.
    limit.subscribe(tracing::controller_listener()).detach();

    let answer = limit.run(async { Ok::<_, std::io::Error>(42) }).await?;
    assert_eq!(answer, 42);

    // Gauges come from a snapshot, whenever you want fresh values.
    metrics::record_rate_snapshot("payments", &limit.snapshot());
    Ok(())
}
```

## `tracing` feature

`tracing::controller_listener()` emits one event per controller event under the
target `limitful`: job events at `DEBUG`, rejections at `WARN`, lifecycle and
capacity changes at `INFO`, samples and credits at `TRACE`. Fields include
`controller_id`, `job_id`, `queued_for`, `duration`, `outcome` and `reason`.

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
the gauges from `metrics::record_rate_snapshot(component, &snapshot)`.

Job ids, task names and group keys never become labels.

## Minimum Rust version

1.86, the same as `limitful`.
