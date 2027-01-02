package opentelemetry_test

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	limitful "github.com/MatanelGordon/Limitful/go"
	lfotel "github.com/MatanelGordon/Limitful/go/opentelemetry"
)

func ExampleNewObserver() {
	// Your own providers, with your exporters, sampling and views.
	spans := tracetest.NewSpanRecorder()
	meters := metric.NewMeterProvider(metric.WithReader(metric.NewManualReader()))
	traces := trace.NewTracerProvider(trace.WithSpanProcessor(spans))

	observer, err := lfotel.NewObserver(meters, traces, "checkout")
	if err != nil {
		fmt.Println(err)
		return
	}
	checkout, err := limitful.NewRateController(8, limitful.WithObserver(observer.Observe))
	if err != nil {
		fmt.Println(err)
		return
	}

	// Do is checkout.Do with a span for the wait.
	err = observer.Do(context.Background(), checkout, func(context.Context) error { return nil })
	fmt.Println("outcome:", err)

	// Close the controller first, so that the last events are recorded.
	checkout.Close(limitful.Drain)
	if err := observer.Close(); err != nil {
		fmt.Println(err)
	}
	fmt.Println("span:", spans.Ended()[0].Name())
	// Output:
	// outcome: <nil>
	// span: limitful.queue_wait
}
