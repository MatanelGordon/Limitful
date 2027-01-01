# limitful-opentelemetry

[OpenTelemetry](https://crates.io/crates/opentelemetry) metric instruments for
[Limitful](https://crates.io/crates/limitful) controllers.

Limitful itself depends on no telemetry library. This crate records a
controller's events and snapshots into instruments on a meter of yours. You
configure the OpenTelemetry SDK and its exporter.

```toml
[dependencies]
limitful = "1"
limitful-opentelemetry = "1"
opentelemetry = "0.33"
```

```rust
use limitful::RateController;
use limitful_opentelemetry::ControllerMetrics;
use opentelemetry::KeyValue;

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Install your SDK meter provider first; without one this records nothing.
    let meter = opentelemetry::global::meter("payments-service");
    let metrics = ControllerMetrics::new(&meter)
        .attributes([KeyValue::new("component", "payments")])
        .allow_task_names(["charge", "refund"]); // only these wrapper names become attribute values

    let limit = RateController::builder(16)
        .max_queued(1_000)
        .on_event(metrics.listener()) // counters and histograms
        .build()?;
    metrics.observe_rate(&limit).detach(); // gauges read snapshot() on collection

    let answer = limit.run(async { Ok::<_, std::io::Error>(42) }).await?;
    assert_eq!(answer, 42);
    Ok(())
}
```

## Instruments

| Name | Kind | Unit | Own attributes |
| --- | --- | --- | --- |
| `limitful.jobs.started` | counter | `{job}` | `task_name` |
| `limitful.jobs.finished` | counter | `{job}` | `outcome`, `task_name` |
| `limitful.jobs.rejected` | counter | `{job}` | `reason`, `task_name` |
| `limitful.queue_wait` | histogram | `s` | `task_name` |
| `limitful.job` | histogram | `s` | `task_name` |
| `limitful.in_flight` | observable gauge | `{job}` | |
| `limitful.queued` | observable gauge | `{job}` | |
| `limitful.effective_concurrency` | observable gauge | `{job}` | |

Every measurement also carries the attributes you give to `attributes(..)`.
`task_name` is recorded only for the names you allow. Job ids and group keys
never become attributes.

## Minimum Rust version

1.86, the same as `limitful`.
