package limitful_test

import (
	"context"
	"errors"
	"sync"
	"testing"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// newRate returns a controller, failing the test when it is refused.
func newRate(t testing.TB, concurrency int, options ...limitful.RateOption) *limitful.RateController {
	t.Helper()
	c, err := limitful.NewRateController(concurrency, options...)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// submit runs fn under c on its own goroutine and returns its outcome.
func submit(ctx context.Context, c limitful.Controller, fn func(context.Context) error) <-chan error {
	done := make(chan error, 1)
	go func() { done <- c.Do(ctx, fn) }()
	return done
}

// submitWith is submit with job options.
func submitWith(ctx context.Context, c limitful.JobController, job limitful.JobOptions, fn func(context.Context) error) <-chan error {
	done := make(chan error, 1)
	go func() { done <- c.DoWith(ctx, job, fn) }()
	return done
}

// heldJob is a running job that returns when the test says so, whatever
// happens to its context.
type heldJob struct {
	// work is the context the function received.
	work context.Context
	// outcome is what the caller got.
	outcome <-chan error

	release chan error
}

// hold starts a job under c and returns once its function runs.
func hold(ctx context.Context, c limitful.Controller) *heldJob {
	h := &heldJob{release: make(chan error, 1)}
	started := make(chan struct{})
	h.outcome = submit(ctx, c, func(work context.Context) error {
		h.work = work
		close(started)
		return <-h.release
	})
	<-started
	return h
}

// finish lets the function return err. It does not wait for the caller.
func (h *heldJob) finish(err error) { h.release <- err }

// nothing is a job that succeeds at once.
func nothing(context.Context) error { return nil }

// mustNotRun is a job that fails the test when it runs.
func mustNotRun(t testing.TB) func(context.Context) error {
	return func(context.Context) error {
		t.Error("a job that must not run was run")
		return nil
	}
}

// refusalOf returns err as the decision by Limitful that it must be.
func refusalOf(t testing.TB, err error) *limitful.Error {
	t.Helper()
	refusal, ok := err.(*limitful.Error)
	if !ok {
		t.Fatalf("got %T %v, want a *limitful.Error", err, err)
	}
	return refusal
}

// wantRefusal checks that err is a decision by Limitful of this kind and stage.
func wantRefusal(t testing.TB, err error, kind error, stage limitful.Stage) {
	t.Helper()
	if got := refusalOf(t, err).Stage; !errors.Is(err, kind) || got != stage {
		t.Errorf("got %v at %q, want %v at %q", err, got, kind, stage)
	}
}

// wantNil checks that an outcome is a success.
func wantNil(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Errorf("unexpected error: %v", err)
	}
}

// meter counts the functions running at the same time, seen from inside them.
type meter struct {
	mu                  sync.Mutex
	running, peak, runs int
}

// during runs fn and counts it.
func (m *meter) during(fn func()) {
	m.mu.Lock()
	m.running++
	m.runs++
	m.peak = max(m.peak, m.running)
	m.mu.Unlock()
	defer func() {
		m.mu.Lock()
		m.running--
		m.mu.Unlock()
	}()
	fn()
}

func (m *meter) read() (running, peak, runs int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.running, m.peak, m.runs
}

// recorder is an observer that keeps every event.
type recorder struct {
	mu     sync.Mutex
	events []limitful.Event
}

func (r *recorder) observe(e limitful.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events = append(r.events, e)
}

// of returns the recorded events of one kind, in order.
func (r *recorder) of(kind limitful.EventKind) []limitful.Event {
	r.mu.Lock()
	defer r.mu.Unlock()
	var found []limitful.Event
	for _, e := range r.events {
		if e.Kind == kind {
			found = append(found, e)
		}
	}
	return found
}
