// Package opentelemetry stubs github.com/MatanelGordon/Limitful/go/opentelemetry
// (observability.md § OpenTelemetry). Bodies panic.
package opentelemetry

import (
	"context"

	"github.com/MatanelGordon/Limitful/go"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

// Observer turns raw events into metrics and targeted spans.
type Observer struct{}

func NewObserver(meters metric.MeterProvider, traces trace.TracerProvider, name string) (*Observer, error) {
	panic("unimplemented")
}

func (o *Observer) Observe(e limitful.Event) { panic("unimplemented") }

func (o *Observer) Do(ctx context.Context, c limitful.Controller, fn func(context.Context) error) error {
	panic("unimplemented")
}

func (o *Observer) Close() error { panic("unimplemented") }
