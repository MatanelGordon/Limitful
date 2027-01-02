# Limitful for OpenTelemetry

Records what [Limitful](../README.md) controllers do as OpenTelemetry metrics and spans.
You bring the providers. The package never reads or sets the global ones.

No version is published yet. From the first release on:

```sh
go get github.com/MatanelGordon/Limitful/go/opentelemetry
```

```go
observer, err := lfotel.NewObserver(meters, traces, "checkout")
if err != nil {
	fmt.Println(err)
	return
}
checkout, err := limitful.NewRateController(8, limitful.WithObserver(observer.Observe))
```

`lfotel` is this package. `meters` and `traces` are your providers, and `checkout` becomes
the `component` of every metric and span.

The observer counts finished and refused jobs and measures how long they ran. To measure
how long they waited, run them with `observer.Do(ctx, checkout, fn)` instead of
`checkout.Do(ctx, fn)`, which adds a metric and a span for the wait. To export how many
jobs run and wait right now, register the queue once:

```go
if err := observer.ObserveQueue(func() limitful.QueueSnapshot {
	return checkout.Snapshot().QueueSnapshot
}); err != nil {
	fmt.Println(err)
	return
}
```

Close the controllers first, so that the last events are recorded, then the observer,
then your providers.

The [package documentation](observer.go) lists every metric and attribute, and
[example_test.go](example_test.go) is a whole program.
