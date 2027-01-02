// Package opentelemetry records what Limitful controllers do as OpenTelemetry
// metrics and spans.
//
// You bring the providers, with their exporters, sampling and views. The package
// never reads or sets the global ones. Removing it changes telemetry and nothing
// else.
//
// # Metrics
//
//	limitful.jobs.finished  counter        {job}     Jobs that reached an outcome, by outcome.
//	limitful.jobs.rejected  counter        {job}     Jobs refused at admission, by reason.
//	limitful.job            histogram      s         Running time of work that started.
//	limitful.queue_wait     histogram      s         Time from submission to start.
//	limitful.in_flight      updowncounter  {job}     Jobs whose function has not returned.
//	limitful.queued         updowncounter  {job}     Jobs admitted and waiting to start.
//	limitful.waiting        updowncounter  {caller}  Callers waiting outside a full queue.
//	limitful.queued_cost    updowncounter  {cost}    Total cost of the queued jobs.
//
// [Observer.Observe] records the first three from events. [Observer.Do] records
// the wait, which no event carries. [Observer.ObserveQueue] reads the others at
// each collection.
//
// The running time of work whose caller left ends there, even if the function is
// still returning. Work that never started has none.
//
// # Attributes
//
// Every metric and span has component, the name given to [NewObserver].
//
//   - outcome is succeeded, failed, panicked, cancelled or timed_out.
//   - reason is the category of the refusal, such as queue_full or closed.
//   - task_name is the operation given to [limitful.Named], on the metrics that
//     come from events. It is absent for unnamed jobs. You choose the names, so
//     keep them few and fixed. Past its limit of series for each metric, 2,000
//     unless you set another, the SDK merges all new ones into a single series
//     with only the attribute otel.metric.overflow.
//
// Job IDs, controller IDs and error texts are never attributes, because they are
// unbounded. Neither are group names: the group of a dynamic controller is the
// caller's key, and an event does not say which kind of group it names.
//
// # Spans
//
// The one span is limitful.queue_wait, from [Observer.Do]. Every job gets one,
// also a job that starts at once. To drop them, pass NewObserver the tracer
// provider of go.opentelemetry.io/otel/trace/noop, or have your sampler refuse
// them by name. No span of yours is lost with them, because none is their child.
//
// # Shutdown
//
// Close the controllers first, so that their last events are recorded, then the
// observer, then the providers. The providers are yours: only you flush them and
// shut them down.
package opentelemetry

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"unicode/utf8"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	limitful "github.com/MatanelGordon/Limitful/go"
)

const scope = "github.com/MatanelGordon/Limitful/go/opentelemetry"

// secondsBuckets are the bounds that the semantic conventions advise for
// durations in seconds.
var secondsBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10}

// Observer records the telemetry of the controllers that it is attached to.
// Create one with [NewObserver]. It is safe for concurrent use.
type Observer struct {
	tracer trace.Tracer
	meter  metric.Meter
	attributeSets

	finished, rejected metric.Int64Counter
	running, queueWait metric.Float64Histogram
	queueMetrics       queueMetrics

	closed        atomic.Bool // set under mu, read without it
	mu            sync.Mutex  // guards registrations
	registrations []metric.Registration
}

// NewObserver returns an observer that records with these providers under name,
// the value of the component attribute. Attach it to a controller with
// [limitful.WithObserver] and [Observer.Observe].
//
// Controllers that share an observer, or whose observers share a name and a
// provider, are added up in the same series. Use a name for each controller to
// tell them apart, never a tenant or another open-ended value.
//
// The error matches [limitful.ErrInvalidConfig] when a provider is nil, or name
// is empty or not valid UTF-8. To record only metrics or only spans, pass the
// other provider from its noop package. An instrument that the meter provider
// refuses is an error too.
func NewObserver(meters metric.MeterProvider, traces trace.TracerProvider, name string) (*Observer, error) {
	switch {
	case meters == nil:
		return nil, invalid("meters: must not be nil")
	case traces == nil:
		return nil, invalid("traces: must not be nil")
	case name == "":
		return nil, invalid("name: must not be empty")
	case !utf8.ValidString(name):
		return nil, invalid("name: must be valid UTF-8")
	}
	o := &Observer{
		tracer: traces.Tracer(scope),
		meter:  meters.Meter(scope),
		attributeSets: attributeSets{
			component: attribute.String("component", name),
			built:     map[labels]metric.MeasurementOption{},
		},
	}
	if err := o.createInstruments(); err != nil {
		return nil, fmt.Errorf("limitful: create instruments: %w", err)
	}
	return o, nil
}

func invalid(problem string) error {
	return &limitful.Error{Kind: limitful.ErrInvalidConfig, Cause: errors.New(problem)}
}

func (o *Observer) createInstruments() error {
	var errs [5]error
	o.finished, errs[0] = o.meter.Int64Counter("limitful.jobs.finished",
		metric.WithUnit("{job}"), metric.WithDescription("Jobs that reached an outcome."))
	o.rejected, errs[1] = o.meter.Int64Counter("limitful.jobs.rejected",
		metric.WithUnit("{job}"), metric.WithDescription("Jobs refused at admission."))
	o.running, errs[2] = o.meter.Float64Histogram("limitful.job",
		metric.WithUnit("s"), metric.WithDescription("Running time of work that started."),
		metric.WithExplicitBucketBoundaries(secondsBuckets...))
	o.queueWait, errs[3] = o.meter.Float64Histogram("limitful.queue_wait",
		metric.WithUnit("s"), metric.WithDescription("Time from a job's submission to its start."),
		metric.WithExplicitBucketBoundaries(secondsBuckets...))
	errs[4] = o.queueMetrics.create(o.meter)
	return errors.Join(errs[:]...)
}

// Observe records one event. Pass it to [limitful.WithObserver]. It records the
// outcome of every job ([limitful.ItemComplete]) and ignores all other kinds.
//
// It runs on the goroutine that caused the event, so it only adds to the
// instruments of the meter provider and exports nothing.
func (o *Observer) Observe(e limitful.Event) {
	if e.Kind != limitful.ItemComplete || o.closed.Load() {
		return
	}
	ctx := context.Background()
	r := classify(e.Err, e.Stage)
	if r.reason != "" {
		o.rejected.Add(ctx, 1, o.attributes(labels{task: e.TaskName, reason: r.reason}))
		return
	}
	o.finished.Add(ctx, 1, o.attributes(labels{task: e.TaskName, outcome: r.outcome}))
	if r.ran {
		o.running.Record(ctx, e.Duration.Seconds(), o.attributes(labels{task: e.TaskName}))
	}
}

// Close stops recording and unregisters every queue. What was recorded stays
// recorded. Later events are ignored, and Do goes straight to the controller.
//
// It does not flush or shut down the providers, which may serve the rest of the
// application. Do that yourself, after Close.
//
// The error is the meter provider's, when a queue cannot be unregistered.
// Calling Close again does nothing. Do not call it from a function given to
// ObserveQueue.
func (o *Observer) Close() error {
	o.mu.Lock()
	o.closed.Store(true)
	registrations := o.registrations
	o.registrations = nil
	o.mu.Unlock()
	var errs []error
	for _, r := range registrations {
		errs = append(errs, r.Unregister())
	}
	return errors.Join(errs...)
}
