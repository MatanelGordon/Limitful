# limitful-opentelemetry

[OpenTelemetry](https://crates.io/crates/opentelemetry) metric instruments for
[Limitful](https://crates.io/crates/limitful) controllers.

Limitful itself depends on no telemetry library. This crate records a
controller's events and snapshots into instruments on a meter of yours. You
configure the OpenTelemetry SDK and its exporter.

```toml
[dependencies]
limitful = "0.1"
limitful-opentelemetry = "0.1"
opentelemetry = "0.33"
tokio = { version = "1", features = ["macros", "rt"] }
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
    // Gauges read snapshot() on collection. Detached, they keep `limit` alive at
    // least until it has closed.
    metrics.observe_rate(&limit).detach();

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

One set can serve several controllers: the counters and histograms add up, and
each gauge reports the sum over the controllers the set observes. To tell
controllers apart, give each its own set with its own attributes. Observe each
controller once through a set: one that is observed twice is counted twice.

`observe_rate` holds a handle to the controller, and a handle keeps a controller
alive: one that you drop without closing it lives on while it is observed, and
a concurrency sampler that it has is still called. Dropping the returned
`Subscription` ends the observation. A detached observation ends at the first
collection after the controller has closed; for a controller that you end by
dropping it instead of closing it, keep the `Subscription` and drop it too.

A collection never drops a controller, because the SDK collects under a lock of
its own. The handle of a closed controller is dropped by your next call to
`observe_rate` on the set, or when you next drop a `Subscription` of the set or
the set itself. No background task does it.

This crate records metrics only. The library spans of Limitful's design
(admission wait, batch, backoff wait) are not in Rust v1.

The two histograms record seconds and ask the SDK for these bucket boundaries,
in seconds, from a millisecond to ten minutes:

`0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60,
120, 300, 600`

A view of yours on the SDK's meter provider replaces them.

## Minimum Rust version

1.86, the same as `limitful`.
