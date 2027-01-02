// Newcomer program 3 (round 2): per-tenant throttling with dynamic groups,
// one event hook feeding slog and a Prometheus counter, and HTTP status
// mapping at the edge.
//
// Written from docs/go/v1 alone. FRICTION comments mark every guess.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/MatanelGordon/Limitful/go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// plan is what billing knows about a tenant.
type plan struct {
	Concurrency int // simultaneous requests
	PerMinute   int // 0 means no start-rate limit
}

// tenantGate holds two dynamic owners: one for slots, one for starts.
// dynamic-group-controller.md § Composition shows that a tenant with both a
// periodic allowance and a concurrency ceiling needs two owners, nested
// non-atomically. FRICTION: every plan I have seen has both numbers, so the
// common case is the documented workaround.
type tenantGate struct {
	slots *limitful.DynamicGroupController[string, string]
	pace  *limitful.DynamicGroupController[string, string]
}

func newTenantGate(plans func(string) plan, reg prometheus.Registerer, log *slog.Logger) (*tenantGate, error) {
	events := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "tenant_gate_events_total",
		Help: "Limitful events across all tenants, by owner and kind.",
	}, []string{"owner", "kind"})
	if err := reg.Register(events); err != nil {
		return nil, err
	}
	// One observer shape serves both owners. observability.md documents a
	// stable String() on EventKind, which makes a bounded label; tenant keys
	// stay out of labels as the page says.
	observe := func(owner string) func(limitful.Event) {
		return func(e limitful.Event) {
			events.WithLabelValues(owner, e.Kind.String()).Inc()
			switch e.Kind {
			case limitful.GroupCapacityReached:
				log.Warn("active tenant cap reached", "owner", owner)
			case limitful.ItemComplete:
				if e.Err != nil {
					log.Debug("tenant job incomplete", "owner", owner, "stage", e.Stage, "error", e.Err)
				}
			}
		}
	}
	key := func(tenant string) string { return tenant }
	slots, err := limitful.NewDynamicGroupControllerFunc(key, func(tenant string) limitful.GroupConfig {
		return limitful.ConcurrencyGroup(plans(tenant).Concurrency, limitful.MaxQueued(32),
			limitful.WithQueueWaitTimeout(time.Second),
			limitful.WithExecutionTimeout(10*time.Second))
	}, 10*time.Minute, 10_000,
		limitful.WithGlobalConcurrency(256),
		limitful.WithObserver(observe("slots")))
	if err != nil {
		return nil, err
	}
	pace, err := limitful.NewDynamicGroupControllerFunc(key, func(tenant string) limitful.GroupConfig {
		perMinute := plans(tenant).PerMinute
		if perMinute == 0 {
			// FRICTION: there is no "unlimited" ThroughputGroup and a child
			// cannot be skipped, so tenants without a start-rate limit get a
			// number large enough never to bind.
			perMinute = 1_000_000
		}
		return limitful.ThroughputGroup(perMinute, time.Minute, limitful.SlidingWindow(), limitful.MaxQueued(32),
			limitful.WithQueueWaitTimeout(time.Second))
	}, 10*time.Minute, 10_000,
		limitful.WithObserver(observe("pace")))
	if err != nil {
		slots.Close(limitful.Drain)
		return nil, err
	}
	return &tenantGate{slots: slots, pace: pace}, nil
}

// Do admits one tenant request: starts are paced first, then a slot is held
// while the handler runs (order from throughput-controller.md § Composition).
// FRICTION: For(tenant) returns *GroupGate, which has DoWith, but no page
// says it satisfies JobController; I found out by compiling. FRICTION: an
// inner refusal (slots full) comes back from the outer DoWith wrapped in
// *TaskError, so only errors.Is, never a type switch, classifies it.
//
// fn uses a ResponseWriter, so Do returns only when fn is no longer running:
// both levels join (controller.md § Wait for the function when it uses
// something you must give back).
func (g *tenantGate) Do(ctx context.Context, tenant string, job limitful.JobOptions, fn func(context.Context) error) error {
	return joined(ctx, g.pace.For(tenant), job, func(work context.Context) error {
		return joined(work, g.slots.For(tenant), limitful.JobOptions{}, fn)
	})
}

func joined(ctx context.Context, gate limitful.JobController, job limitful.JobOptions, fn func(context.Context) error) error {
	finished := make(chan struct{})
	err := gate.DoWith(ctx, job, func(work context.Context) error {
		defer close(finished)
		return fn(work)
	})
	if e, ok := err.(*limitful.Error); ok && e.Stage == limitful.Executing {
		<-finished
	}
	return err
}

// Close stops what the HTTP server's own shutdown did not wait for.
func (g *tenantGate) Close() {
	g.pace.Close(limitful.CancelPending)
	g.slots.Close(limitful.CancelPending)
}

func (g *tenantGate) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tenant := r.Header.Get("X-Tenant")
		if tenant == "" {
			http.Error(w, "missing X-Tenant", http.StatusBadRequest)
			return
		}
		job := limitful.JobOptions{Deadline: time.Now().Add(2 * time.Second)} // latest acceptable start

		started := false // g.Do joins the function, so this is safe to read
		err := g.Do(r.Context(), tenant, job, func(work context.Context) error {
			started = true
			next.ServeHTTP(w, r.WithContext(work))
			return nil
		})
		if err == nil || started {
			return // integrations.md § HTTP server: never write twice
		}
		switch {
		case errors.Is(err, limitful.ErrGroupCapacityReached):
			http.Error(w, "too many active tenants", http.StatusServiceUnavailable)
		case errors.Is(err, limitful.ErrGroupResolutionFailed):
			http.Error(w, "tenant plan misconfigured", http.StatusInternalServerError)
		case errors.Is(err, limitful.ErrClosed):
			http.Error(w, "shutting down", http.StatusServiceUnavailable)
		case errors.Is(err, limitful.ErrQueueFull), errors.Is(err, limitful.ErrTimedOut), errors.Is(err, limitful.ErrDeadlineUnreachable):
			w.Header().Set("Retry-After", "1")
			http.Error(w, "tenant busy", http.StatusTooManyRequests)
		default:
			http.Error(w, "unavailable", http.StatusServiceUnavailable)
		}
	})
}

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	reg := prometheus.NewRegistry()
	plans := func(tenant string) plan {
		if tenant == "bulk" {
			return plan{Concurrency: 8, PerMinute: 600}
		}
		return plan{Concurrency: 4}
	}
	gate, err := newTenantGate(plans, reg, log)
	if err != nil {
		log.Error("startup", "error", err)
		os.Exit(1)
	}
	// FRICTION: lfprom.NewCollector accepts only *RateController, so the
	// dynamic owner's depth is exported by hand from Snapshot().
	reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "tenant_gate_active_tenants",
		Help: "Tenants with a live child controller.",
	}, func() float64 { return float64(gate.slots.Snapshot().ActiveGroups) }))

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.Handle("/v1/", gate.middleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})))
	srv := &http.Server{Addr: ":8080", Handler: mux, ReadHeaderTimeout: 5 * time.Second}

	signals := make(chan os.Signal, 2)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	serveErr := make(chan error, 1)
	go func() { serveErr <- srv.ListenAndServe() }()
	select {
	case <-signals:
	case err := <-serveErr:
		log.Error("serve", "error", err)
	}
	// channels.md § Shut down on a process signal. Here the HTTP server drains,
	// with its own time limit, so the gates have no grace period and a second
	// Ctrl+C stops the running handlers at once.
	go func() {
		for s := range signals {
			if s == os.Interrupt {
				signal.Stop(signals) // a third press ends the process
				gate.Close()
				return
			}
		}
	}()
	// README § Lifecycle and shutdown: accept no new requests, then close the
	// gates (blocks until running handlers return), then release dependencies.
	shutdown, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdown); err != nil {
		log.Warn("http shutdown", "error", err)
	}
	gate.Close()
}
