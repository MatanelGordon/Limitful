package prometheus

import (
	"github.com/MatanelGordon/Limitful/go"
	"github.com/prometheus/client_golang/prometheus"
)

// NewCollector exports queue gauges for any owner: pass a function that
// returns its QueueSnapshot (observability.md § Prometheus).
func NewCollector(name string, queue func() limitful.QueueSnapshot) (prometheus.Collector, error) {
	panic("unimplemented")
}
