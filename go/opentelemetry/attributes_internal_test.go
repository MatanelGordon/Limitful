package opentelemetry

import (
	"fmt"
	"testing"

	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"
)

func newIdleObserver(t *testing.T) *Observer {
	t.Helper()
	o, err := NewObserver(metricnoop.NewMeterProvider(), tracenoop.NewTracerProvider(), "checkout")
	if err != nil {
		t.Fatal(err)
	}
	return o
}

// Task names are the caller's, so an open-ended name must not fill the memory.
// It must not push out the few sets without a name either.
func TestKeptAttributeSetsAreBounded(t *testing.T) {
	o := newIdleObserver(t)
	for i := range maxNamedSets + 500 {
		o.attributes(labels{task: fmt.Sprint("task-", i), outcome: "succeeded"})
	}
	if n := len(o.built); n != maxNamedSets {
		t.Errorf("%d sets are kept, want %d", n, maxNamedSets)
	}
	unnamed := labels{outcome: "succeeded"}
	o.attributes(unnamed)
	if _, kept := o.built[unnamed]; !kept {
		t.Error("the set without a task name is not kept")
	}
}

// Building a set is most of the cost of a measurement, and it allocates.
func TestAttributeSetsAreBuiltOnce(t *testing.T) {
	o := newIdleObserver(t)
	for _, l := range []labels{{}, {outcome: "failed"}, {task: "refund", outcome: "failed"}} {
		if n := testing.AllocsPerRun(100, func() { o.attributes(l) }); n != 0 {
			t.Errorf("%+v: %v allocations for a set that exists", l, n)
		}
	}
}
