package prometheus_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	limitful "github.com/MatanelGordon/Limitful/go"
	lfprom "github.com/MatanelGordon/Limitful/go/prometheus"
)

// fixed is an owner whose state never changes.
func fixed(s limitful.QueueSnapshot) func() limitful.QueueSnapshot {
	return func() limitful.QueueSnapshot { return s }
}

func newCollector(t testing.TB, name string, queue func() limitful.QueueSnapshot) prometheus.Collector {
	t.Helper()
	c, err := lfprom.NewCollector(name, queue)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// expect compares everything that reg exports with the text format in want.
func expect(t testing.TB, reg prometheus.Gatherer, want string) {
	t.Helper()
	if err := testutil.GatherAndCompare(reg, strings.NewReader(want)); err != nil {
		t.Error(err)
	}
}

func TestCollectorExportsTheQueueOfEveryOwner(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(
		newCollector(t, "checkout", fixed(limitful.QueueSnapshot{InFlight: 1, Queued: 2, Waiting: 3, QueuedCost: 4})),
		newCollector(t, "tenants", fixed(limitful.QueueSnapshot{InFlight: 5})),
	)
	expect(t, reg, `
# HELP limitful_in_flight Jobs whose function has not returned.
# TYPE limitful_in_flight gauge
limitful_in_flight{component="checkout"} 1
limitful_in_flight{component="tenants"} 5
# HELP limitful_queued Jobs admitted and waiting to start.
# TYPE limitful_queued gauge
limitful_queued{component="checkout"} 2
limitful_queued{component="tenants"} 0
# HELP limitful_queued_cost Total cost of the queued jobs.
# TYPE limitful_queued_cost gauge
limitful_queued_cost{component="checkout"} 4
limitful_queued_cost{component="tenants"} 0
# HELP limitful_waiting Callers waiting outside a full queue.
# TYPE limitful_waiting gauge
limitful_waiting{component="checkout"} 3
limitful_waiting{component="tenants"} 0
`)
}

func TestMetricsFollowTheNamingConventions(t *testing.T) {
	problems, err := testutil.CollectAndLint(newCollector(t, "checkout", fixed(limitful.QueueSnapshot{})))
	if err != nil || len(problems) != 0 {
		t.Errorf("problems %v, error %v", problems, err)
	}
}

// The gauges of one scrape belong together, so they come from one reading.
func TestOneScrapeReadsTheOwnerOnce(t *testing.T) {
	reads := 0
	c := newCollector(t, "checkout", func() limitful.QueueSnapshot {
		reads++
		return limitful.QueueSnapshot{}
	})
	if reads != 0 {
		t.Error("the owner was read before a scrape")
	}
	if got := testutil.CollectAndCount(c); got != 4 || reads != 1 {
		t.Errorf("%d metrics from %d readings", got, reads)
	}
}

func TestInvalidArgumentsAreRefused(t *testing.T) {
	queue := fixed(limitful.QueueSnapshot{})
	for what, try := range map[string]func() (prometheus.Collector, error){
		"name: must not be empty":   func() (prometheus.Collector, error) { return lfprom.NewCollector("", queue) },
		"name: must be valid UTF-8": func() (prometheus.Collector, error) { return lfprom.NewCollector("a\xff", queue) },
		"queue: must not be nil":    func() (prometheus.Collector, error) { return lfprom.NewCollector("checkout", nil) },
	} {
		c, err := try()
		if c != nil || !errors.Is(err, limitful.ErrInvalidConfig) || !strings.Contains(err.Error(), what) {
			t.Errorf("%s: got %v, %v", what, c, err)
		}
	}
}

func TestANameCanBeRegisteredOnce(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	first := newCollector(t, "checkout", fixed(limitful.QueueSnapshot{Queued: 1}))
	second := newCollector(t, "checkout", fixed(limitful.QueueSnapshot{Queued: 2}))
	if err := reg.Register(first); err != nil {
		t.Fatal(err)
	}
	for _, again := range []prometheus.Collector{first, second} {
		var already prometheus.AlreadyRegisteredError
		if err := reg.Register(again); !errors.As(err, &already) || already.ExistingCollector != first {
			t.Errorf("got %v", err)
		}
	}
	// Once the first is gone, its name is free and its series have ended.
	if !reg.Unregister(first) {
		t.Fatal("the collector was not registered")
	}
	if n, err := testutil.GatherAndCount(reg); n != 0 || err != nil {
		t.Errorf("%d metrics left, error %v", n, err)
	}
	if err := reg.Register(second); err != nil {
		t.Error(err)
	}
}

// A panic in the caller's function would otherwise end the process, because a
// registry collects on goroutines of its own.
func TestPanicInTheSourceFailsTheScrape(t *testing.T) {
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(
		newCollector(t, "broken", func() limitful.QueueSnapshot { panic("no controller yet") }),
		newCollector(t, "checkout", fixed(limitful.QueueSnapshot{Queued: 2})),
	)
	families, err := reg.Gather()
	var panicked *limitful.PanicError
	if !errors.As(unwrapOne(err), &panicked) || panicked.Value != "no controller yet" || len(panicked.Stack) == 0 {
		t.Errorf("got %v", err)
	}
	if len(families) != 4 {
		t.Errorf("the healthy owner exported %d of 4 metrics", len(families))
	}
}

// unwrapOne returns the single error of a failed scrape.
func unwrapOne(err error) error {
	var all prometheus.MultiError
	if errors.As(err, &all) && len(all) == 1 {
		return all[0]
	}
	return err
}

// rateQueue reads the queue of a real controller.
func rateQueue(c *limitful.RateController) func() limitful.QueueSnapshot {
	return func() limitful.QueueSnapshot { return c.Snapshot().QueueSnapshot }
}

// OB-004: the exported values are what the controller is doing.
func TestCollectorFollowsARateController(t *testing.T) {
	c, err := limitful.NewRateController(1, limitful.WithMaxQueued(5))
	if err != nil {
		t.Fatal(err)
	}
	reg := prometheus.NewPedanticRegistry()
	reg.MustRegister(newCollector(t, "checkout", rateQueue(c)))
	check := func(inFlight, queued string) {
		t.Helper()
		if err := testutil.GatherAndCompare(reg, strings.NewReader(`
# HELP limitful_in_flight Jobs whose function has not returned.
# TYPE limitful_in_flight gauge
limitful_in_flight{component="checkout"} `+inFlight+`
# HELP limitful_queued Jobs admitted and waiting to start.
# TYPE limitful_queued gauge
limitful_queued{component="checkout"} `+queued+`
`), "limitful_in_flight", "limitful_queued"); err != nil {
			t.Error(err)
		}
	}

	check("0", "0")
	started, release := make(chan struct{}), make(chan struct{})
	var jobs sync.WaitGroup
	jobs.Go(func() {
		_ = c.Do(t.Context(), func(context.Context) error {
			close(started)
			<-release
			return nil
		})
	})
	<-started
	check("1", "0")
	close(release)
	jobs.Wait()
	c.Close(limitful.Drain)
	// A closed controller is idle, not gone: its gauges stay until the collector
	// is unregistered.
	check("0", "0")
}

// Scrapes race with jobs, with Close and with Unregister. The race detector is
// the judge.
func TestScrapeDuringClose(t *testing.T) {
	c, err := limitful.NewRateController(2, limitful.WithMaxQueued(100))
	if err != nil {
		t.Fatal(err)
	}
	reg := prometheus.NewPedanticRegistry()
	collector := newCollector(t, "checkout", rateQueue(c))
	reg.MustRegister(collector)
	var all sync.WaitGroup
	for range 4 {
		all.Go(func() {
			for range 50 {
				_ = c.Do(t.Context(), func(context.Context) error { return nil })
			}
		})
		all.Go(func() {
			for range 50 {
				if _, err := reg.Gather(); err != nil {
					t.Error(err)
				}
			}
		})
	}
	all.Go(func() {
		c.Close(limitful.CancelPending)
		reg.Unregister(collector)
	})
	all.Wait()
}
