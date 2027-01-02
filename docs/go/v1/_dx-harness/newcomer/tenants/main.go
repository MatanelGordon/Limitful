// Newcomer program 3: per-tenant throttling with dynamic groups, plus an
// event hook wired to Prometheus and slog.
//
// Written from docs/go/v1 only. FRICTION comments mark every guess.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/MatanelGordon/Limitful/go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

type plan struct {
	Concurrency int
	PerMinute   int
}

func newTenantGate(plans func(string) plan, reg prometheus.Registerer, log *slog.Logger) (*limitful.DynamicGroupController[string, string], error) {
	events := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "tenant_gate_events_total",
		Help: "Limitful lifecycle events across all tenants.",
	}, []string{"kind"})
	if err := reg.Register(events); err != nil {
		return nil, err
	}
	configure := func(tenant string) limitful.GroupConfig {
		p := plans(tenant)
		// FRICTION: a child is EITHER concurrency OR throughput. A plan with
		// both "4 at once" and "600 per minute" needs two controllers and
		// nested gates that "do not acquire atomically".
		if p.PerMinute > 0 {
			return limitful.ThroughputGroup(p.PerMinute, time.Minute, limitful.SlidingWindow(), limitful.MaxQueued(32),
				limitful.WithExecutionTimeout(5*time.Second))
		}
		return limitful.ConcurrencyGroup(p.Concurrency, limitful.MaxQueued(32),
			limitful.WithQueueWaitTimeout(time.Second), limitful.WithExecutionTimeout(5*time.Second))
	}
	key := func(tenant string) string { return tenant }
	return limitful.NewDynamicGroupControllerFunc(key, configure, 10*time.Minute, 10_000,
		limitful.WithGlobalConcurrency(256),
		limitful.WithObserver(func(e limitful.Event) {
			events.WithLabelValues(e.Kind.String()).Inc()
			if e.Kind == limitful.ItemComplete && e.Err != nil {
				log.Debug("tenant job incomplete", "stage", e.Stage, "error", e.Err)
			}
		}))
}

func throttle(gate *limitful.DynamicGroupController[string, string], next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tenant := r.Header.Get("X-Tenant")
		if tenant == "" {
			http.Error(w, "missing tenant", http.StatusBadRequest)
			return
		}
		finished := make(chan struct{})
		err := gate.For(tenant).Do(r.Context(), func(work context.Context) error {
			defer close(finished)
			next.ServeHTTP(w, r.WithContext(work))
			return nil
		})
		if err == nil {
			return
		}
		if _, ok := errors.AsType[*limitful.PanicError](err); ok {
			panic(http.ErrAbortHandler) // next may have written already
		}
		e, refused := err.(*limitful.Error)
		if refused && e.Stage == limitful.Executing {
			<-finished // the client left and next still uses w
		}
		if !refused || e.Stage == limitful.Executing || e.Stage == limitful.Execution {
			return // next ran; never write twice
		}
		switch {
		case errors.Is(err, limitful.ErrQueueFull), errors.Is(err, limitful.ErrWaitingRoomFull),
			errors.Is(err, limitful.ErrTimedOut):
			http.Error(w, "tenant busy", http.StatusTooManyRequests)
		case errors.Is(err, limitful.ErrGroupCapacityReached):
			http.Error(w, "too many active tenants", http.StatusServiceUnavailable)
		case errors.Is(err, limitful.ErrGroupResolutionFailed):
			http.Error(w, "tenant misconfigured", http.StatusInternalServerError)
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
			return plan{PerMinute: 600}
		}
		return plan{Concurrency: 4}
	}
	gate, err := newTenantGate(plans, reg, log)
	if err != nil {
		log.Error("config", "error", err)
		os.Exit(1)
	}
	defer gate.Close(limitful.Drain)

	active := prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "tenant_gate_active_groups",
		Help: "Tenants with a live child controller.",
	}, func() float64 { return float64(gate.Snapshot().ActiveGroups) })
	reg.MustRegister(active)

	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(reg, promhttp.HandlerOpts{}))
	mux.Handle("/work", throttle(gate, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte("ok\n"))
	})))
	srv := &http.Server{Addr: ":8080", Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Error("serve", "error", err)
	}
}
