package opentelemetry

import (
	"context"
	"errors"
	"runtime/debug"

	"go.opentelemetry.io/otel/metric"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// queueMetrics are the saturation of a queue owner. They are up-down counters
// because those of several owners add up.
type queueMetrics struct {
	inFlight, queued, waiting, queuedCost metric.Int64ObservableUpDownCounter
}

func (m *queueMetrics) create(meter metric.Meter) error {
	var errs [4]error
	m.inFlight, errs[0] = meter.Int64ObservableUpDownCounter("limitful.in_flight",
		metric.WithUnit("{job}"), metric.WithDescription("Jobs whose function has not returned."))
	m.queued, errs[1] = meter.Int64ObservableUpDownCounter("limitful.queued",
		metric.WithUnit("{job}"), metric.WithDescription("Jobs admitted and waiting to start."))
	m.waiting, errs[2] = meter.Int64ObservableUpDownCounter("limitful.waiting",
		metric.WithUnit("{caller}"), metric.WithDescription("Callers waiting outside a full queue."))
	m.queuedCost, errs[3] = meter.Int64ObservableUpDownCounter("limitful.queued_cost",
		metric.WithUnit("{cost}"), metric.WithDescription("Total cost of the queued jobs."))
	return errors.Join(errs[:]...)
}

// ObserveQueue exports the queue that the function reads, until Close. Every
// queue owner's snapshot embeds [limitful.QueueSnapshot], so it serves them all:
//
//	func() limitful.QueueSnapshot { return checkout.Snapshot().QueueSnapshot }
//
// The meter provider calls queue at each collection, and not in between. Queues
// with the same component add up, also those of one observer, so register each
// queue once. The queue of a dynamic group controller covers all its groups
// together. Until Close, the observer keeps the owner reachable, and a closed
// owner reads as idle.
//
// If queue panics, the collection fails with a [*limitful.PanicError]. The
// periodic reader of the SDK then exports nothing, so a queue that always panics
// silences every metric of that reader.
//
// The error matches [limitful.ErrInvalidConfig] when queue is nil or the
// observer is closed. Otherwise it is the meter provider's.
func (o *Observer) ObserveQueue(queue func() limitful.QueueSnapshot) error {
	if queue == nil {
		return invalid("queue: must not be nil")
	}
	m := &o.queueMetrics
	registration, err := o.meter.RegisterCallback(func(_ context.Context, to metric.Observer) error {
		s, err := read(queue)
		if err != nil {
			return err
		}
		component := o.attributes(labels{})
		to.ObserveInt64(m.inFlight, int64(s.InFlight), component)
		to.ObserveInt64(m.queued, int64(s.Queued), component)
		to.ObserveInt64(m.waiting, int64(s.Waiting), component)
		to.ObserveInt64(m.queuedCost, int64(s.QueuedCost), component)
		return nil
	}, m.inFlight, m.queued, m.waiting, m.queuedCost)
	if err != nil {
		return err
	}
	if !o.keep(registration) {
		return errors.Join(invalid("observer: is closed"), registration.Unregister())
	}
	return nil
}

// keep leaves a registration for Close to end. It reports false when Close has
// already begun. The provider is never called under the lock: it may be waiting
// for a collection, which runs the caller's functions.
func (o *Observer) keep(r metric.Registration) bool {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed.Load() {
		return false
	}
	o.registrations = append(o.registrations, r)
	return true
}

func read(queue func() limitful.QueueSnapshot) (s limitful.QueueSnapshot, err error) {
	defer func() {
		if value := recover(); value != nil {
			err = &limitful.PanicError{Value: value, Stack: debug.Stack()}
		}
	}()
	return queue(), nil
}
