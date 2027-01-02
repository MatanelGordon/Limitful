// Package prometheus exports the saturation of Limitful controllers to
// Prometheus.
//
// A collector reads its owner when Prometheus scrapes, so it costs the jobs
// nothing in between. It belongs to no registry until you register it, and the
// package never uses the default one.
//
// # Metrics
//
// All metrics are gauges. Their only label is component, the name given to
// [NewCollector].
//
//	limitful_in_flight    Jobs whose function has not returned.
//	limitful_queued       Jobs admitted and waiting to start.
//	limitful_waiting      Callers waiting outside a full queue.
//	limitful_queued_cost  Total cost of the queued jobs.
package prometheus

import (
	"errors"
	"runtime/debug"
	"unicode/utf8"

	"github.com/prometheus/client_golang/prometheus"

	limitful "github.com/MatanelGordon/Limitful/go"
)

type collector struct {
	queue                                 func() limitful.QueueSnapshot
	inFlight, queued, waiting, queuedCost *prometheus.Desc
}

// NewCollector returns a collector of the queue that the function reads. Every
// queue owner's snapshot embeds [limitful.QueueSnapshot], so it serves them all:
//
//	func() limitful.QueueSnapshot { return checkout.Snapshot().QueueSnapshot }
//
// The name becomes the value of the component label. Choose a fixed name for
// each owner, never a tenant or another open-ended value. The collector of a
// dynamic group controller covers all its groups together: the key of a group is
// never a label.
//
// A registry accepts each name once and returns a
// [prometheus.AlreadyRegisteredError] for a second collector of the same name.
// The collector keeps its owner reachable, so unregister it at shutdown. Until
// then a closed owner reads as idle.
//
// Concurrent scrapes call queue concurrently. Snapshot methods allow that, also
// during Close.
//
// If queue panics, the scrape fails with a [*limitful.PanicError]. By default the
// HTTP handler of promhttp then answers every scrape of the registry with an
// error and no metrics at all. Set its ErrorHandling to promhttp.ContinueOnError
// to keep serving the other collectors.
//
// The error matches [limitful.ErrInvalidConfig] when name is empty or not valid
// UTF-8, or queue is nil.
func NewCollector(name string, queue func() limitful.QueueSnapshot) (prometheus.Collector, error) {
	switch {
	case name == "":
		return nil, invalid("name: must not be empty")
	case !utf8.ValidString(name):
		return nil, invalid("name: must be valid UTF-8")
	case queue == nil:
		return nil, invalid("queue: must not be nil")
	}
	describe := func(metric, help string) *prometheus.Desc {
		return prometheus.NewDesc(metric, help, nil, prometheus.Labels{"component": name})
	}
	return &collector{
		queue:      queue,
		inFlight:   describe("limitful_in_flight", "Jobs whose function has not returned."),
		queued:     describe("limitful_queued", "Jobs admitted and waiting to start."),
		waiting:    describe("limitful_waiting", "Callers waiting outside a full queue."),
		queuedCost: describe("limitful_queued_cost", "Total cost of the queued jobs."),
	}, nil
}

func invalid(problem string) error {
	return &limitful.Error{Kind: limitful.ErrInvalidConfig, Cause: errors.New(problem)}
}

// Describe implements [prometheus.Collector].
func (c *collector) Describe(descs chan<- *prometheus.Desc) {
	descs <- c.inFlight
	descs <- c.queued
	descs <- c.waiting
	descs <- c.queuedCost
}

// Collect implements [prometheus.Collector]. It reads the owner once, so that
// the gauges of one scrape agree with each other.
func (c *collector) Collect(metrics chan<- prometheus.Metric) {
	snapshot, err := c.read()
	if err != nil {
		metrics <- prometheus.NewInvalidMetric(c.inFlight, err)
		return
	}
	gauge := func(desc *prometheus.Desc, value int) {
		metrics <- prometheus.MustNewConstMetric(desc, prometheus.GaugeValue, float64(value))
	}
	gauge(c.inFlight, snapshot.InFlight)
	gauge(c.queued, snapshot.Queued)
	gauge(c.waiting, snapshot.Waiting)
	gauge(c.queuedCost, snapshot.QueuedCost)
}

// read isolates a panic in the caller's function: a registry collects on its own
// goroutine, where a panic would end the process.
func (c *collector) read() (snapshot limitful.QueueSnapshot, err error) {
	defer func() {
		if value := recover(); value != nil {
			err = &limitful.PanicError{Value: value, Stack: debug.Stack()}
		}
	}()
	return c.queue(), nil
}
