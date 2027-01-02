package opentelemetry_test

import (
	"context"
	"errors"
	"maps"
	"testing"
	"testing/synctest"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// onlySpan returns the one wait span that has ended.
func (s *telemetry) onlySpan() sdktrace.ReadOnlySpan {
	s.t.Helper()
	started, ended := s.spans.Started(), s.spans.Ended()
	if len(started) != 1 || len(ended) != 1 || ended[0].Name() != "limitful.queue_wait" {
		s.t.Fatalf("%d spans started, %d ended: %v", len(started), len(ended), ended)
	}
	return ended[0]
}

func attributesOf(span sdktrace.ReadOnlySpan) string {
	return encode(attribute.NewSet(span.Attributes()...))
}

// The user's spans stay children of the user's span: the wait is a sibling that
// ends when the work starts.
func TestWorkKeepsTheCallersTrace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		sdk := newTelemetry(t)
		o := sdk.observer("checkout")
		c := newRate(t, 1, limitful.WithMaxQueued(1))
		defer c.Close(limitful.Drain)
		go func() {
			_ = c.Do(t.Context(), func(context.Context) error { time.Sleep(3 * time.Second); return nil })
		}()
		synctest.Wait()

		tracer := sdk.traces.Tracer("app")
		ctx, request := tracer.Start(t.Context(), "request")
		if err := o.Do(ctx, c, func(work context.Context) error {
			if trace.SpanContextFromContext(work).SpanID() != request.SpanContext().SpanID() {
				t.Error("the work does not see the caller's span")
			}
			_, save := tracer.Start(work, "save")
			defer save.End()
			time.Sleep(2 * time.Second)
			return nil
		}); err != nil {
			t.Error(err)
		}
		request.End()

		spans := map[string]sdktrace.ReadOnlySpan{}
		for _, span := range sdk.spans.Ended() {
			spans[span.Name()] = span
		}
		if len(spans) != 3 {
			t.Fatalf("got %d spans", len(spans))
		}
		for _, name := range []string{"limitful.queue_wait", "save"} {
			if spans[name].Parent().SpanID() != request.SpanContext().SpanID() {
				t.Errorf("%s is not a child of the request", name)
			}
		}
		wait := spans["limitful.queue_wait"]
		if got := wait.EndTime().Sub(wait.StartTime()); got != 3*time.Second {
			t.Errorf("the wait span lasted %v", got)
		}
		if got := attributesOf(wait); got != "component=checkout" || wait.Status().Code != codes.Unset {
			t.Errorf("attributes %s, status %v", got, wait.Status())
		}
		if got := sdk.seconds("limitful.queue_wait"); !maps.Equal(got, map[string]float64{"component=checkout": 3}) {
			t.Errorf("recorded waits %v", got)
		}
	})
}

func TestWaitThatNeverEndedInWork(t *testing.T) {
	for name, tt := range map[string]struct {
		err        error
		attributes string
		status     codes.Code
	}{
		"refused":   {refusal(limitful.ErrQueueFull, ""), "component=checkout,outcome=rejected,reason=queue_full", codes.Error},
		"timed out": {refusal(limitful.ErrTimedOut, limitful.QueueWait), "component=checkout,outcome=timed_out", codes.Error},
		"cancelled": {refusal(limitful.ErrCancelled, limitful.Queued), "component=checkout,outcome=cancelled", codes.Unset},
		"foreign":   {errDisk, "component=checkout,outcome=failed", codes.Error},
	} {
		t.Run(name, func(t *testing.T) {
			sdk := newTelemetry(t)
			if err := sdk.observer("checkout").Do(t.Context(), refusing(tt.err), nothing); err != tt.err {
				t.Errorf("got %v, want the controller's own error", err)
			}
			span := sdk.onlySpan()
			if got := attributesOf(span); got != tt.attributes || span.Status().Code != tt.status {
				t.Errorf("attributes %s, status %v", got, span.Status())
			}
			if got := sdk.counts("limitful.queue_wait"); len(got) != 0 {
				t.Errorf("recorded waits %v", got)
			}
		})
	}
}

// A caller that leaves as its job starts may hear Executing before the function
// is entered. The wait is over then, and the late entry must not end it again.
func TestCallerLeavesBeforeTheFunctionIsEntered(t *testing.T) {
	sdk := newTelemetry(t)
	var late func(context.Context) error
	err := sdk.observer("checkout").Do(t.Context(), controllerFunc(func(_ context.Context, fn func(context.Context) error) error {
		late = fn
		return refusal(limitful.ErrCancelled, limitful.Executing)
	}), func(context.Context) error { return errDisk })
	if !errors.Is(err, limitful.ErrCancelled) {
		t.Errorf("got %v", err)
	}
	if got := late(t.Context()); got != errDisk {
		t.Errorf("the function returned %v", got)
	}
	if got := attributesOf(sdk.onlySpan()); got != "component=checkout" {
		t.Errorf("attributes %s", got)
	}
	if got := sdk.counts("limitful.queue_wait"); !maps.Equal(got, map[string]int{"component=checkout": 1}) {
		t.Errorf("recorded waits %v", got)
	}
}

// A controller that runs the function again, as a retry does, waited once.
func TestRepeatedWorkIsOneWait(t *testing.T) {
	sdk := newTelemetry(t)
	runs := 0
	err := sdk.observer("checkout").Do(t.Context(), controllerFunc(func(ctx context.Context, fn func(context.Context) error) error {
		_ = fn(ctx)
		return fn(ctx)
	}), func(context.Context) error { runs++; return nil })
	if err != nil || runs != 2 {
		t.Errorf("%d runs, error %v", runs, err)
	}
	sdk.onlySpan()
}

// Errors, panics and refusals of a real controller reach the caller unchanged.
func TestDoChangesNoOutcome(t *testing.T) {
	sdk := newTelemetry(t)
	o := sdk.observer("checkout")
	c := newRate(t, 1, limitful.WithObserver(o.Observe))
	var task *limitful.TaskError
	if err := o.Do(t.Context(), c, func(context.Context) error { return errDisk }); !errors.As(err, &task) || task.Err != errDisk {
		t.Errorf("got %v", err)
	}
	var panicked *limitful.PanicError
	if err := o.Do(t.Context(), c, func(context.Context) error { panic("boom") }); !errors.As(err, &panicked) || panicked.Value != "boom" {
		t.Errorf("got %v", err)
	}
	if err := o.Do(t.Context(), c, nil); !errors.Is(err, limitful.ErrInvalidConfig) {
		t.Errorf("a nil function: got %v", err)
	}
	c.Close(limitful.Drain)
	if err := o.Do(t.Context(), c, nothing); !errors.Is(err, limitful.ErrClosed) {
		t.Errorf("got %v", err)
	}
	want := map[string]int{"component=checkout,outcome=failed": 1, "component=checkout,outcome=panicked": 1}
	if got := sdk.counts("limitful.jobs.finished"); !maps.Equal(got, want) {
		t.Errorf("got %v, want %v", got, want)
	}
	if got := sdk.counts("limitful.jobs.rejected"); !maps.Equal(got, map[string]int{"component=checkout,reason=closed": 1}) {
		t.Errorf("got %v", got)
	}
}

func TestNilController(t *testing.T) {
	sdk := newTelemetry(t)
	o := sdk.observer("checkout")
	for name, c := range map[string]limitful.Controller{
		"nil": nil, "nil pointer": (*limitful.RateController)(nil), "nil function": controllerFunc(nil),
	} {
		if err := o.Do(t.Context(), c, nothing); !errors.Is(err, limitful.ErrInvalidConfig) {
			t.Errorf("%s: got %v", name, err)
		}
	}
	if n := len(sdk.spans.Started()); n != 0 {
		t.Errorf("%d spans", n)
	}
}

// A controller that panics never started the work, so no wait ended in work.
func TestPanicInTheController(t *testing.T) {
	sdk := newTelemetry(t)
	func() {
		defer func() {
			if recover() != "broken" {
				t.Error("the panic did not reach the caller")
			}
		}()
		_ = sdk.observer("checkout").Do(t.Context(), controllerFunc(func(context.Context, func(context.Context) error) error {
			panic("broken")
		}), nothing)
	}()
	span := sdk.onlySpan()
	if got := attributesOf(span); got != "component=checkout,outcome=panicked" || span.Status().Code != codes.Error {
		t.Errorf("attributes %s, status %v", got, span.Status())
	}
	if got := sdk.counts("limitful.queue_wait"); len(got) != 0 {
		t.Errorf("recorded waits %v", got)
	}
}
