package prometheus_test

import (
	"context"
	"fmt"

	"github.com/prometheus/client_golang/prometheus"

	limitful "github.com/MatanelGordon/Limitful/go"
	lfprom "github.com/MatanelGordon/Limitful/go/prometheus"
)

func ExampleNewCollector() {
	checkout, err := limitful.NewRateController(8, limitful.WithMaxQueued(100))
	if err != nil {
		fmt.Println(err)
		return
	}
	defer checkout.Close(limitful.Drain)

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
	defer registry.Unregister(collector)

	// The gauges are read when Prometheus scrapes, here from inside a job.
	_ = checkout.Do(context.Background(), func(context.Context) error {
		families, err := registry.Gather()
		for _, family := range families {
			fmt.Println(family.GetName(), family.GetMetric()[0].GetGauge().GetValue())
		}
		return err
	})
	// Output:
	// limitful_in_flight 1
	// limitful_queued 0
	// limitful_queued_cost 0
	// limitful_waiting 0
}
