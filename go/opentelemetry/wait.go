package opentelemetry

import (
	"context"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// Do is c.Do with a span, limitful.queue_wait, for the time until fn starts. The
// span is a child of the one in ctx. So are the spans that fn starts: its
// context is the one that c gives it and knows nothing of the wait.
//
// The wait of a job that starts is also recorded as a metric. The span of a job
// that never starts has the outcome attribute, rejected among its values, and
// for a refusal the reason. A refusal or a timeout marks the span as an error.
//
// The result is that of c.Do, unchanged. A nil c is an [*limitful.Error] of
// category [limitful.ErrInvalidConfig].
func (o *Observer) Do(ctx context.Context, c limitful.Controller, fn func(context.Context) error) error {
	if c == nil {
		return invalid("controller: must not be nil")
	}
	if ctx == nil || fn == nil || o.closed.Load() {
		return c.Do(ctx, fn)
	}
	w := o.beginWait(ctx)
	r := result{outcome: "panicked"} // unless c.Do returns
	defer func() { w.leave(r) }()
	err := c.Do(ctx, func(work context.Context) error {
		w.start()
		return fn(work)
	})
	r = classify(err)
	return err
}

// wait is the time of one job before its function starts.
type wait struct {
	observer *Observer
	ctx      context.Context // the caller's, which ties the metric to its trace
	span     trace.Span
	began    time.Time
	over     atomic.Bool
}

func (o *Observer) beginWait(ctx context.Context) *wait {
	_, span := o.tracer.Start(ctx, "limitful.queue_wait", trace.WithAttributes(o.component))
	return &wait{observer: o, ctx: ctx, span: span, began: time.Now()}
}

// start ends the wait because the work starts. The function may be called after
// the caller has left, or more than once: only the first end counts.
func (w *wait) start() {
	if w.over.CompareAndSwap(false, true) {
		w.observer.queueWait.Record(w.ctx, time.Since(w.began).Seconds(), w.observer.attributes(labels{}))
		w.span.End()
	}
}

// leave ends the wait, if nothing has, because the caller has its outcome.
func (w *wait) leave(r result) {
	if r.ran {
		w.start()
		return
	}
	if !w.over.CompareAndSwap(false, true) {
		return
	}
	w.span.SetAttributes(w.observer.list(labels{outcome: r.outcome, reason: r.reason})...)
	if r.outcome != "cancelled" {
		w.span.SetStatus(codes.Error, r.outcome)
	}
	w.span.End()
}
