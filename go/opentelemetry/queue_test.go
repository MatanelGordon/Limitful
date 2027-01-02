package opentelemetry_test

import (
	"context"
	"errors"
	"maps"
	"sync"
	"testing"

	"go.opentelemetry.io/otel/metric"
	metricnoop "go.opentelemetry.io/otel/metric/noop"
	tracenoop "go.opentelemetry.io/otel/trace/noop"

	limitful "github.com/MatanelGordon/Limitful/go"
	lfotel "github.com/MatanelGordon/Limitful/go/opentelemetry"
)

func fixed(s limitful.QueueSnapshot) func() limitful.QueueSnapshot {
	return func() limitful.QueueSnapshot { return s }
}

// depth returns the four queue metrics of one component, or nil if there is
// none.
func (s *telemetry) depth(component string) map[string]int {
	s.t.Helper()
	found := map[string]int{}
	for _, name := range []string{"in_flight", "queued", "waiting", "queued_cost"} {
		if value, ok := s.counts("limitful." + name)["component="+component]; ok {
			found[name] = value
		}
	}
	return found
}

func observeQueue(t testing.TB, o *lfotel.Observer, queue func() limitful.QueueSnapshot) {
	t.Helper()
	if err := o.ObserveQueue(queue); err != nil {
		t.Fatal(err)
	}
}

func TestQueueIsReadAtEveryCollection(t *testing.T) {
	sdk := newTelemetry(t)
	reads := 0
	observeQueue(t, sdk.observer("checkout"), func() limitful.QueueSnapshot {
		reads++
		return limitful.QueueSnapshot{InFlight: reads, Queued: 2, Waiting: 3, QueuedCost: 4}
	})
	if reads != 0 {
		t.Error("the owner was read before a collection")
	}
	units := map[string]string{
		"limitful.in_flight": "{job}", "limitful.queued": "{job}",
		"limitful.waiting": "{caller}", "limitful.queued_cost": "{cost}",
	}
	all := sdk.collect()
	if len(all) != len(units) || reads != 1 {
		t.Errorf("%d metrics from %d readings", len(all), reads)
	}
	for name, unit := range units {
		if m := all[name]; m.Unit != unit || m.Description == "" {
			t.Errorf("%s: unit %q, description %q", name, m.Unit, m.Description)
		}
	}
	got := sdk.counts("limitful.in_flight")
	if !maps.Equal(got, map[string]int{"component=checkout": 2}) {
		t.Errorf("got %v", got)
	}
}

// OB-004: the exported values are what the controller is doing. A closed
// controller reads as idle until the observer closes too.
func TestQueueOfARateController(t *testing.T) {
	sdk := newTelemetry(t)
	o := sdk.observer("checkout")
	c := newRate(t, 1, limitful.WithMaxQueued(5))
	observeQueue(t, o, func() limitful.QueueSnapshot { return c.Snapshot().QueueSnapshot })
	idle := map[string]int{"in_flight": 0, "queued": 0, "waiting": 0, "queued_cost": 0}

	started, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		done <- c.Do(t.Context(), func(context.Context) error {
			close(started)
			<-release
			return nil
		})
	}()
	<-started
	busy := maps.Clone(idle)
	busy["in_flight"] = 1
	if got := sdk.depth("checkout"); !maps.Equal(got, busy) {
		t.Errorf("while a job runs: got %v", got)
	}
	close(release)
	if err := <-done; err != nil {
		t.Error(err)
	}
	c.Close(limitful.Drain)
	if got := sdk.depth("checkout"); !maps.Equal(got, idle) {
		t.Errorf("after the controller closed: got %v", got)
	}
	if err := o.Close(); err != nil {
		t.Error(err)
	}
	if got := sdk.depth("checkout"); len(got) != 0 {
		t.Errorf("after the observer closed: got %v", got)
	}
}

// Queues under one name add up, whether they share the observer or not.
func TestQueuesOfOneNameAddUp(t *testing.T) {
	sdk := newTelemetry(t)
	checkout, again, search := sdk.observer("checkout"), sdk.observer("checkout"), sdk.observer("search")
	observeQueue(t, checkout, fixed(limitful.QueueSnapshot{InFlight: 1}))
	observeQueue(t, checkout, fixed(limitful.QueueSnapshot{InFlight: 2}))
	observeQueue(t, again, fixed(limitful.QueueSnapshot{InFlight: 4}))
	observeQueue(t, search, fixed(limitful.QueueSnapshot{InFlight: 8}))
	inFlight := func(want map[string]int) {
		t.Helper()
		if got := sdk.counts("limitful.in_flight"); !maps.Equal(got, want) {
			t.Errorf("got %v, want %v", got, want)
		}
	}
	inFlight(map[string]int{"component=checkout": 7, "component=search": 8})
	if err := checkout.Close(); err != nil {
		t.Error(err)
	}
	inFlight(map[string]int{"component=checkout": 4, "component=search": 8})
}

func TestPanicInTheQueueFailsTheCollection(t *testing.T) {
	sdk := newTelemetry(t)
	observeQueue(t, sdk.observer("checkout"), func() limitful.QueueSnapshot { panic("no controller yet") })
	_, err := sdk.read()
	var panicked *limitful.PanicError
	if !errors.As(err, &panicked) || panicked.Value != "no controller yet" || len(panicked.Stack) == 0 {
		t.Errorf("got %v", err)
	}
}

func TestObserveQueueRefusals(t *testing.T) {
	sdk := newTelemetry(t)
	o := sdk.observer("checkout")
	if err := o.ObserveQueue(nil); !errors.Is(err, limitful.ErrInvalidConfig) {
		t.Errorf("a nil queue: got %v", err)
	}
	if err := o.Close(); err != nil {
		t.Error(err)
	}
	if err := o.ObserveQueue(fixed(limitful.QueueSnapshot{})); !errors.Is(err, limitful.ErrInvalidConfig) {
		t.Errorf("a closed observer: got %v", err)
	}
	if got := sdk.collect(); len(got) != 0 {
		t.Errorf("got %v", got)
	}
}

// stubbornMeters is a provider that fails to register or to unregister.
type stubbornMeters struct {
	metricnoop.MeterProvider
	register, unregister error
}

func (m stubbornMeters) Meter(string, ...metric.MeterOption) metric.Meter {
	return stubbornMeter{stubbornMeters: m}
}

type stubbornMeter struct {
	metricnoop.Meter
	stubbornMeters
}

func (m stubbornMeter) RegisterCallback(metric.Callback, ...metric.Observable) (metric.Registration, error) {
	return stubbornRegistration{err: m.unregister}, m.register
}

type stubbornRegistration struct {
	metricnoop.Registration
	err error
}

func (r stubbornRegistration) Unregister() error { return r.err }

func TestProviderErrorsAreReturned(t *testing.T) {
	observer := func(meters metric.MeterProvider) *lfotel.Observer {
		o, err := lfotel.NewObserver(meters, tracenoop.NewTracerProvider(), "checkout")
		if err != nil {
			t.Fatal(err)
		}
		return o
	}
	if err := observer(stubbornMeters{register: errDisk}).ObserveQueue(fixed(limitful.QueueSnapshot{})); !errors.Is(err, errDisk) {
		t.Errorf("register: got %v", err)
	}
	o := observer(stubbornMeters{unregister: errDisk})
	observeQueue(t, o, fixed(limitful.QueueSnapshot{}))
	if err := o.Close(); !errors.Is(err, errDisk) {
		t.Errorf("unregister: got %v", err)
	}
	if err := o.Close(); err != nil {
		t.Errorf("there is nothing left to unregister: got %v", err)
	}
}

// A queue registered while the observer closes is either unregistered or
// refused, never left behind.
func TestObserveQueueDuringClose(t *testing.T) {
	sdk := newTelemetry(t)
	for range 50 {
		o := sdk.observer("checkout")
		var all sync.WaitGroup
		for range 3 {
			all.Go(func() {
				if err := o.ObserveQueue(fixed(limitful.QueueSnapshot{})); err != nil && !errors.Is(err, limitful.ErrInvalidConfig) {
					t.Error(err)
				}
			})
		}
		all.Go(func() { sdk.collect() })
		all.Go(func() {
			if err := o.Close(); err != nil {
				t.Error(err)
			}
		})
		all.Wait()
	}
	if got := sdk.collect(); len(got) != 0 {
		t.Errorf("left behind: %v", got)
	}
}
