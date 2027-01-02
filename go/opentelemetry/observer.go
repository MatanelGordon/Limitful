// Package opentelemetry records what Limitful controllers do as OpenTelemetry
// metrics and spans.
//
// You bring the providers, with their exporters, sampling and views. The package
// never reads or sets the global ones. Removing it changes telemetry and nothing
// else.
//
// # Metrics
//
//	limitful.jobs.finished  counter    {job}  Jobs that reached an outcome, by outcome.
//	limitful.jobs.rejected  counter    {job}  Jobs refused at admission, by reason.
//	limitful.job            histogram  s      Running time of work that started.
//	limitful.queue_wait     histogram  s      Time from submission to start.
//
// [Observer.Observe] records the first three from events. [Observer.Do] records
// the last one, which no event carries.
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
//     keep them few and fixed.
//
// Job IDs, controller IDs and error texts are never attributes, because they are
// unbounded. Neither are group names: the group of a dynamic controller is the
// caller's key, and an event does not say which kind of group it names.
//
// # Spans
//
// The one span is limitful.queue_wait, from [Observer.Do].
package opentelemetry

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"

	limitful "github.com/MatanelGordon/Limitful/go"
)

const scope = "github.com/MatanelGordon/Limitful/go/opentelemetry"

// flushTimeout bounds how long Close waits for an unreachable collector.
const flushTimeout = 10 * time.Second

// secondsBuckets are the bounds that the semantic conventions advise for
// durations in seconds.
var secondsBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10}

// Observer records the telemetry of the controllers that it is attached to.
// Create one with [NewObserver]. It is safe for concurrent use.
type Observer struct {
	tracer    trace.Tracer
	component attribute.KeyValue
	// unnamed are the attributes of a measurement without a task name.
	unnamed metric.MeasurementOption

	finished, rejected metric.Int64Counter
	running, queueWait metric.Float64Histogram

	closed atomic.Bool
	flush  func() error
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
	component := attribute.String("component", name)
	o := &Observer{
		tracer:    traces.Tracer(scope),
		component: component,
		unnamed:   metric.WithAttributeSet(attribute.NewSet(component)),
		flush:     sync.OnceValue(func() error { return flush(meters, traces) }),
	}
	if err := o.createInstruments(meters.Meter(scope)); err != nil {
		return nil, fmt.Errorf("limitful: create instruments: %w", err)
	}
	return o, nil
}

func invalid(problem string) error {
	return &limitful.Error{Kind: limitful.ErrInvalidConfig, Cause: errors.New(problem)}
}

func (o *Observer) createInstruments(meter metric.Meter) error {
	var errs [4]error
	o.finished, errs[0] = meter.Int64Counter("limitful.jobs.finished",
		metric.WithUnit("{job}"), metric.WithDescription("Jobs that reached an outcome."))
	o.rejected, errs[1] = meter.Int64Counter("limitful.jobs.rejected",
		metric.WithUnit("{job}"), metric.WithDescription("Jobs refused at admission."))
	o.running, errs[2] = meter.Float64Histogram("limitful.job",
		metric.WithUnit("s"), metric.WithDescription("Running time of work that started."),
		metric.WithExplicitBucketBoundaries(secondsBuckets...))
	o.queueWait, errs[3] = meter.Float64Histogram("limitful.queue_wait",
		metric.WithUnit("s"), metric.WithDescription("Time from a job's submission to its start."),
		metric.WithExplicitBucketBoundaries(secondsBuckets...))
	return errors.Join(errs[:]...)
}

// Observe records one event. Pass it to [limitful.WithObserver]. It records the
// outcome of every job ([limitful.ItemComplete]) and ignores all other kinds.
//
// It runs on the goroutine that caused the event and only adds to the counters
// of the meter provider: it takes no lock of its own and exports nothing.
func (o *Observer) Observe(e limitful.Event) {
	if e.Kind != limitful.ItemComplete || o.closed.Load() {
		return
	}
	ctx := context.Background()
	r := classify(e.Err)
	if r.reason != "" {
		o.rejected.Add(ctx, 1, o.attributes(e.TaskName, attribute.String("reason", r.reason)))
		return
	}
	o.finished.Add(ctx, 1, o.attributes(e.TaskName, attribute.String("outcome", r.outcome)))
	if r.ran {
		o.running.Record(ctx, e.Duration.Seconds(), o.attributes(e.TaskName))
	}
}

// attributes returns the component, the task name if there is one, and extra.
func (o *Observer) attributes(task string, extra ...attribute.KeyValue) metric.MeasurementOption {
	if task == "" && len(extra) == 0 {
		return o.unnamed
	}
	all := append(make([]attribute.KeyValue, 0, 3), o.component)
	all = append(all, extra...)
	if task != "" {
		all = append(all, attribute.String("task_name", task))
	}
	return metric.WithAttributeSet(attribute.NewSet(all...))
}

// Close stops recording and flushes the providers if they can be flushed, as
// those of the OpenTelemetry SDK can. It returns the errors of the flush, waits
// at most ten seconds for it, and leaves the providers running: they are yours
// to shut down, after Close.
//
// Close the controllers first, so that their last events are recorded. Later
// events are ignored, and Do goes straight to the controller. What was recorded
// before stays recorded. Calling Close again returns the same error.
func (o *Observer) Close() error {
	o.closed.Store(true)
	return o.flush()
}

// flush exports what the providers hold, through the optional method that the
// API interfaces do not have.
func flush(providers ...any) error {
	ctx, cancel := context.WithTimeout(context.Background(), flushTimeout)
	defer cancel()
	var errs []error
	for _, provider := range providers {
		if p, ok := provider.(interface{ ForceFlush(context.Context) error }); ok {
			errs = append(errs, p.ForceFlush(ctx))
		}
	}
	return errors.Join(errs...)
}
