# Limitful for Prometheus

Exports the saturation of [Limitful](../README.md) controllers, accumulators and other
queue owners as gauges. They are read when Prometheus scrapes.

No version is published yet. From the first release on:

```sh
go get github.com/MatanelGordon/Limitful/go/prometheus
```

```go
collector, err := lfprom.NewCollector("checkout", func() limitful.QueueSnapshot {
	return checkout.Snapshot().QueueSnapshot
})
if err != nil {
	fmt.Println(err)
	return
}
registry := prometheus.NewRegistry()
if err := registry.Register(collector); err != nil {
	fmt.Println(err)
	return
}
```

`lfprom` is this package, and `checkout` is a controller. Its name becomes the only label,
`component`. Use one fixed name for each owner, never a tenant.

There are gauges for the running jobs, the queued jobs and their cost, and the callers
that wait outside a full queue. For counts of outcomes and for durations use the
[OpenTelemetry module](../opentelemetry/README.md).

Unregister the collector at shutdown, because it keeps the controller reachable.

The [package documentation](collector.go) lists the names, and
[example_test.go](example_test.go) is a whole program.
