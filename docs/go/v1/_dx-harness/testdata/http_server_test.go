package examples

import (
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/MatanelGordon/Limitful/go"
)

func newTestGate(t *testing.T) *limitful.RateController {
	t.Helper()
	c, err := limitful.NewRateController(1, limitful.WithMaxQueued(1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close(limitful.CancelPending) })
	return c
}

func serve(ctx context.Context, h http.Handler) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequestWithContext(ctx, http.MethodGet, "/", nil))
	return w
}

func TestMiddlewarePassesTheResponse(t *testing.T) {
	h := middleware(newTestGate(t), slog.New(slog.DiscardHandler), http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "short and stout", http.StatusTeapot)
	}))
	if w := serve(t.Context(), h); w.Code != http.StatusTeapot || w.Body.String() != "short and stout\n" {
		t.Errorf("got %d %q", w.Code, w.Body)
	}
}

// A disconnected client must not get the ResponseWriter back before the handler
// is done with it. The race detector would see a second writer.
func TestMiddlewareWaitsForTheHandler(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	h := middleware(newTestGate(t), slog.New(slog.DiscardHandler), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-r.Context().Done() // the client's cancellation reaches the handler
		<-release
		w.WriteHeader(http.StatusAccepted)
	}))
	ctx, disconnect := context.WithCancel(t.Context())
	served := make(chan *httptest.ResponseRecorder, 1)
	go func() { served <- serve(ctx, h) }()
	<-entered
	disconnect()
	select {
	case <-served:
		t.Fatal("the middleware returned while the handler was running")
	default:
	}
	close(release)
	if w := <-served; w.Code != http.StatusAccepted {
		t.Errorf("the handler's status was replaced by %d", w.Code)
	}
}

func TestMiddlewareRefuses(t *testing.T) {
	c := newTestGate(t)
	entered, release := make(chan struct{}, 2), make(chan struct{})
	h := middleware(c, slog.New(slog.DiscardHandler), http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		entered <- struct{}{}
		<-release
	}))
	done := make(chan struct{}, 2)
	for range 2 { // one runs, one is queued
		go func() { serve(t.Context(), h); done <- struct{}{} }()
	}
	<-entered
	for c.Snapshot().Queued == 0 {
		// the second request is on its way
	}
	if w := serve(t.Context(), h); w.Code != http.StatusTooManyRequests {
		t.Errorf("full queue: status %d", w.Code)
	}
	close(release)
	<-done
	<-done
	c.Close(limitful.Drain)
	if w := serve(t.Context(), h); w.Code != http.StatusServiceUnavailable {
		t.Errorf("closed gate: status %d", w.Code)
	}
}

func TestMiddlewareAbortsAfterAPanic(t *testing.T) {
	h := middleware(newTestGate(t), slog.New(slog.DiscardHandler), http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		panic("boom")
	}))
	defer func() {
		if got := recover(); got != http.ErrAbortHandler {
			t.Errorf("recovered %v", got)
		}
	}()
	serve(t.Context(), h)
	t.Error("the panic was swallowed")
}
