package opentelemetry_test

import (
	"context"
	"errors"
	"testing"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	limitful "github.com/MatanelGordon/Limitful/go"
	lfotel "github.com/MatanelGordon/Limitful/go/opentelemetry"
)

// telemetry is an SDK that keeps everything in memory.
type telemetry struct {
	t      testing.TB
	reader *metric.ManualReader
	meters *metric.MeterProvider
	spans  *tracetest.SpanRecorder
	traces *trace.TracerProvider
}

func newTelemetry(t testing.TB) *telemetry {
	reader, spans := metric.NewManualReader(), tracetest.NewSpanRecorder()
	return &telemetry{
		t:      t,
		reader: reader,
		meters: metric.NewMeterProvider(metric.WithReader(reader)),
		spans:  spans,
		traces: trace.NewTracerProvider(trace.WithSpanProcessor(spans)),
	}
}

func (s *telemetry) observer(name string) *lfotel.Observer {
	s.t.Helper()
	o, err := lfotel.NewObserver(s.meters, s.traces, name)
	if err != nil {
		s.t.Fatal(err)
	}
	return o
}

// collect returns every metric recorded so far, by name.
func (s *telemetry) collect() map[string]metricdata.Metrics {
	s.t.Helper()
	found, err := s.read()
	if err != nil {
		s.t.Error(err)
	}
	return found
}

// read is collect for a collection that may fail.
func (s *telemetry) read() (map[string]metricdata.Metrics, error) {
	var all metricdata.ResourceMetrics
	err := s.reader.Collect(s.t.Context(), &all)
	found := map[string]metricdata.Metrics{}
	for _, scope := range all.ScopeMetrics {
		for _, m := range scope.Metrics {
			found[m.Name] = m
		}
	}
	return found, err
}

// counts returns the value of each series of a metric: the sum of a counter or
// the number of measurements of a histogram. The key is the encoded attributes,
// such as "component=checkout,outcome=failed".
func (s *telemetry) counts(name string) map[string]int {
	s.t.Helper()
	found := map[string]int{}
	switch data := s.collect()[name].Data.(type) {
	case metricdata.Sum[int64]:
		for _, p := range data.DataPoints {
			found[encode(p.Attributes)] = int(p.Value)
		}
	case metricdata.Histogram[float64]:
		for _, p := range data.DataPoints {
			found[encode(p.Attributes)] = int(p.Count)
		}
	}
	return found
}

// seconds returns the sum of each series of a histogram.
func (s *telemetry) seconds(name string) map[string]float64 {
	s.t.Helper()
	found := map[string]float64{}
	if data, ok := s.collect()[name].Data.(metricdata.Histogram[float64]); ok {
		for _, p := range data.DataPoints {
			found[encode(p.Attributes)] = p.Sum
		}
	}
	return found
}

func encode(set attribute.Set) string { return set.Encoded(attribute.DefaultEncoder()) }

// controllerFunc is a controller made of one function.
type controllerFunc func(context.Context, func(context.Context) error) error

func (f controllerFunc) Do(ctx context.Context, fn func(context.Context) error) error {
	return f(ctx, fn)
}

// open admits every job at once, on the caller's goroutine.
var open = controllerFunc(func(ctx context.Context, fn func(context.Context) error) error { return fn(ctx) })

// refusing never runs a job.
func refusing(err error) limitful.Controller {
	return controllerFunc(func(context.Context, func(context.Context) error) error { return err })
}

func newRate(t testing.TB, concurrency int, options ...limitful.RateOption) *limitful.RateController {
	t.Helper()
	c, err := limitful.NewRateController(concurrency, options...)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func nothing(context.Context) error { return nil }

var errDisk = errors.New("disk full")
