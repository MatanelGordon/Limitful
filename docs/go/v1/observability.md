# Observe work without owning it

Core exports raw values and never logs by itself. Each observed owner
exposes `Snapshot()` with only the fields it can report.
Treat nested maps and slices as read-only detached copies. Don't infer
admission from a dashboard read. `InFlight` counts functions that have not
returned, including those whose [caller has already left](controller.md#who-stops-what).

| Snapshot type | Fields (counts are `int`) |
| --- | --- |
| `QueueSnapshot` | `InFlight`, `Queued`, `Waiting`, `QueuedCost` |
| `CapacitySnapshot` | `Nominal`, `Effective`, `Minimum`, `Maximum`, `Reason string` |
| `WorkerSnapshot` | Embedded `CapacitySnapshot`, `Workers`, `DesiredWorkers` |
| `RateSnapshot` | Embedded `QueueSnapshot` and `WorkerSnapshot` |
| `ThroughputSnapshot` | Embedded `QueueSnapshot` and `CapacitySnapshot`, `CreditsLeft`, `QuotaBalance` |
| `GroupedSnapshot` | Embedded `QueueSnapshot` and `Groups map[string]GroupSnapshot`, each an embedded `QueueSnapshot` and `Allocation` |
| `DynamicSnapshot` | Embedded `QueueSnapshot`, `ActiveGroups`, `ConcurrencyGroups`, `ThroughputGroups`, `PeakActiveGroups`, `EvictedGroups` and `RefusedJobs` (`uint64`), `Bound ConcurrencyBound`, `MaxInFlight` |
| `BatchSnapshot`, `WeightedSnapshot` | Queue fields, `BatchSize`, `InFlightBatches`; weighted embeds `BatchSnapshot` and adds `QueuedWeight` |
| `RetrySnapshot` | Deferred queue `Attempts`, `Delayed` |
| `ProviderSnapshot` | Provider or healthcheck `LiveInstances`, `LimitDivisor`, `Degraded bool`, `Reconciling bool` |
| `ProbeSnapshot[T]` | [Reading and freshness](probe.md#observability) |

## Channel or callback?

Use a receive-only subscription for a long-lived collector. `Subscribe(buffer int)`
returns `*Subscription` with `Events <-chan Event` and idempotent `Stop()`.
Supply a nonnegative capacity. Each subscriber receives its own stream, not
one competing consumer queue. Shutdown closes the channel after delivery.
A full channel never blocks the job: the new event is dropped and
`sub.Dropped()` counts it ([GO-010](decisions.md#go-010-how-do-events-reach-go-consumers)). Export that count beside the events, so
loss is visible.

```go
package examples

import (
	"context"
	"log/slog"

	"github.com/MatanelGordon/Limitful/go"
)

func collect(ctx context.Context, c *limitful.RateController, log *slog.Logger) error {
	sub := c.Subscribe(32)
	defer sub.Stop()
	for {
		select {
		case <-ctx.Done():
			if n := sub.Dropped(); n > 0 {
				log.Warn("events dropped", "count", n)
			}
			return ctx.Err()
		case e, ok := <-sub.Events:
			if !ok {
				return nil
			}
			if e.Err != nil {
				log.Warn("job failed", "kind", e.Kind, "stage", e.Stage, "error", e.Err)
			}
		}
	}
}
```

Size the buffer for bursts; a slow receiver loses events, never time in
`Do`. The `ctx.Done()` branch above runs `defer sub.Stop()` even when no
event arrives. When every event matters, use
`WithObserver(func(Event))`: it calls synchronously outside locks, including
at startup, and never drops. It may run concurrently, so synchronize mutable state.
An observer's panic is contained and reported to the subscriptions as `Failed`;
without a subscription nobody hears of it. In a test, report from an observer
with `t.Error`, never `t.Fatal`, which would end the goroutine of a job. Neither mechanism promises a global order.
Neither replaces the caller result except for [deferred retry](retry-decorator.md).

## Raw fields and slog

`Event` carries `Kind EventKind`, `OccurredAt time.Time`, `Duration time.Duration`,
`Stage Stage`, `Err error`, `ControllerID`, `JobID`, `TaskName`, `Group`, `WorkerID`, `BatchID`, `Reason`
(strings), `Size`, `Attempts`, `Weight`, `Previous`, `Current`, `Desired` (ints) as
applicable. Every submission emits exactly one `ItemComplete`, a refusal
included, with a nil error for success. The `Stage` of an accumulator's item
whose batch never started is `PreAdmission`, `QueueWait` or `Queued`, never
empty. Only a nil context or function is
refused without an event. `RetryFinished` carries `Attempts`.
`CallCoalesced` reports a call that [joined another's job](controller.md#share-one-job-between-identical-calls);
it can arrive after that job's `ItemComplete`.
Worker counts, compensation, capacity and health events are listed on the
owning pages. `ControllerID` is generated per owner; `TaskName` is the
[`Named`](controller.md#name-an-operation) operation, empty for unnamed jobs,
and is a safe metric label because you choose its values; dynamic `Group` is
`fmt.Sprint(key)` for diagnostics, never used as routing identity. `EventKind`,
`Stage` and `OutcomeClass` implement `String() string` with stable lower-case
hyphenated names. Filter high-volume events before formatting.

```go
package examples

import (
	"log/slog"

	"github.com/MatanelGordon/Limitful/go"
)

func checkout(log *slog.Logger) (*limitful.RateController, error) {
	jobs := log.WithGroup("checkout")
	return limitful.NewRateController(8, limitful.WithMaxQueued(100), limitful.WithObserver(func(e limitful.Event) {
		if e.Kind == limitful.ItemComplete && e.Err != nil {
			jobs.Warn("incomplete", "stage", e.Stage, "duration", e.Duration, "error", e.Err)
		}
	}))
}
```

## Prometheus: pull current depth

The optional `go/prometheus` module exposes
`NewCollector(name string, queue func() limitful.QueueSnapshot) (prometheus.Collector, error)`
for the gauges `limitful_in_flight`, `limitful_queued`, `limitful_waiting` and
`limitful_queued_cost`. Their only label is `component`, the name you give.
Every queue owner's snapshot embeds `QueueSnapshot`, so the same constructor serves rate,
throughput, grouped, dynamic and both accumulators: pass a function that
reads it. Keep the collector to unregister at shutdown.

If the function panics, the scrape fails, and by default `promhttp` then serves no
metrics at all. Set `promhttp.HandlerOpts{ErrorHandling: promhttp.ContinueOnError}`
to keep serving the others.

```go
package examples

import (
	"github.com/MatanelGordon/Limitful/go"
	lfprom "github.com/MatanelGordon/Limitful/go/prometheus"
	"github.com/prometheus/client_golang/prometheus"
)

func register(reg prometheus.Registerer, checkout *limitful.RateController, tenants *limitful.DynamicGroupController[string, string]) ([]prometheus.Collector, error) {
	sources := map[string]func() limitful.QueueSnapshot{
		"checkout": func() limitful.QueueSnapshot { return checkout.Snapshot().QueueSnapshot },
		"tenants":  func() limitful.QueueSnapshot { return tenants.Snapshot().QueueSnapshot },
	}
	var collectors []prometheus.Collector
	for name, queue := range sources {
		collector, err := lfprom.NewCollector(name, queue)
		if err != nil {
			return collectors, err
		}
		if err := reg.Register(collector); err != nil {
			return collectors, err
		}
		collectors = append(collectors, collector)
	}
	return collectors, nil
}
```

For a custom queue-only metric, use the registry directly. Do not
put job IDs, tenant keys, arbitrary reasons or errors in metric labels.

```go
package examples

import (
	"errors"

	"github.com/MatanelGordon/Limitful/go"
	"github.com/prometheus/client_golang/prometheus"
)

func serveMetrics(reg prometheus.Registerer, c *limitful.RateController, serve func() error) error {
	gauge := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "checkout_queued",
		Help: "Orders waiting inside the checkout gate.",
	}, func() float64 { return float64(c.Snapshot().Queued) })
	if err := reg.Register(gauge); err != nil {
		return err
	}
	err := serve()
	if !reg.Unregister(gauge) {
		return errors.Join(err, errors.New("checkout gauge was not registered"))
	}
	return err
}
```

## OpenTelemetry: inject providers

The `go/opentelemetry` module accepts caller-owned providers.
`NewObserver` records into them and never touches the global ones. Its three
parts are independent:

- `Observe` counts outcomes. Pass it to `WithObserver`.
- `ObserveQueue` exports the current depth of a queue. Register each queue once.
- `Do` is the controller's `Do` with a span for the wait. Spans that your function
  starts are children of your own span, never of the wait.

```go
package examples

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
	lfotel "github.com/MatanelGordon/Limitful/go/opentelemetry"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

type orders struct {
	gate      *limitful.RateController
	telemetry *lfotel.Observer
}

func newOrders(meters metric.MeterProvider, traces trace.TracerProvider) (*orders, error) {
	telemetry, err := lfotel.NewObserver(meters, traces, "orders")
	if err != nil {
		return nil, err
	}
	gate, err := limitful.NewRateController(8, limitful.WithMaxQueued(100), limitful.WithObserver(telemetry.Observe))
	if err != nil {
		return nil, err
	}
	queue := func() limitful.QueueSnapshot { return gate.Snapshot().QueueSnapshot }
	if err := telemetry.ObserveQueue(queue); err != nil {
		return nil, err
	}
	return &orders{gate, telemetry}, nil
}

func (o *orders) save(ctx context.Context, write func(context.Context) error) error {
	return o.telemetry.Do(ctx, o.gate, write)
}

func (o *orders) close() error {
	o.gate.Close(limitful.Drain)
	return o.telemetry.Close()
}
```

Create both once per service and share them. You supply exporters, sampling and
attribute filtering. At shutdown close the
**controllers, then the observer, then the providers**: each still records what
the one before it reports. `Observer.Close` stops recording. It does not flush or
shut down the providers, which may serve the rest of your application: do that
yourself, last.

| Name | Kind | Recorded by | Attributes besides `component` |
| --- | --- | --- | --- |
| `limitful.jobs.finished` | counter | `Observe` | `outcome`, `task_name` |
| `limitful.jobs.rejected` | counter | `Observe` | `reason`, `task_name` |
| `limitful.job` | histogram, seconds | `Observe` | `task_name` |
| `limitful.queue_wait` | histogram, seconds | `Do` | none |
| `limitful.in_flight`, `limitful.queued`, `limitful.waiting`, `limitful.queued_cost` | up-down counters, read at each collection | `ObserveQueue` | none |
| `limitful.queue_wait` | span | `Do` | `outcome` and `reason`, if the job never started |

`component` is the name given to `NewObserver`. `outcome` is `succeeded`,
`failed`, `panicked`, `cancelled` or `timed_out`, and on a span also
`rejected`. `reason` is the category of the refusal, such as `queue_full`.
`task_name` is absent for unnamed jobs. Job IDs, groups and error texts are
never attributes.

Every job submitted through `Do` gets a span, also one that starts at once. To drop
them, give `NewObserver` the tracer provider of `go.opentelemetry.io/otel/trace/noop`,
or let your sampler refuse the name. Queues that share a `component` add up in one
series. There are no spans for batches or backoff. Removing the adapter changes telemetry only. See [GO-010](decisions.md#go-010-how-do-events-reach-go-consumers).
