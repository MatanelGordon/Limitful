package limitful

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
)

// Call is [Controller].Do for a function that returns a value. The value is
// the zero value whenever the error is not nil, even if fn produced one.
//
// Besides the errors of c.Do, it returns an [*Error] of category
// [ErrInvalidConfig] when c or fn is nil.
func Call[T any](ctx context.Context, c Controller, fn func(context.Context) (T, error)) (T, error) {
	if err := checkCall(c, fn == nil); err != nil {
		var none T
		return none, err
	}
	var r result[T]
	return r.of(c.Do(ctx, r.keep(fn)))
}

// CallWith is [Call] with options for this one job. Besides the errors of
// c.DoWith, it returns an [*Error] of category [ErrInvalidConfig] when c or fn
// is nil.
func CallWith[T any](ctx context.Context, c JobController, job JobOptions, fn func(context.Context) (T, error)) (T, error) {
	if err := checkCall(c, fn == nil); err != nil {
		var none T
		return none, err
	}
	var r result[T]
	return r.of(c.DoWith(ctx, job, r.keep(fn)))
}

// Wrap binds fn to c and returns a function of the same shape. Each call is one
// job of c, with the errors and the zero value of [Call].
//
// Do not wrap a function that already goes through c: with one slot, the outer
// job would wait for its own inner job.
func Wrap[I, O any](c Controller, fn func(context.Context, I) (O, error), options ...WrapOption[I]) func(context.Context, I) (O, error) {
	w := newWrapper(c, fn == nil, options)
	if w.problem == nil && w.shareBy != nil {
		return share(w, fn)
	}
	return func(ctx context.Context, input I) (O, error) {
		var r result[O]
		return r.of(w.do(ctx, input, r.keep(func(work context.Context) (O, error) { return fn(work, input) })))
	}
}

// WrapDo is [Wrap] for a function that returns only an error.
func WrapDo[I any](c Controller, fn func(context.Context, I) error, options ...WrapOption[I]) func(context.Context, I) error {
	w := newWrapper(c, fn == nil, options)
	if w.problem == nil && w.shareBy != nil {
		return shareDo(w, fn)
	}
	return func(ctx context.Context, input I) error {
		return w.do(ctx, input, func(work context.Context) error { return fn(work, input) })
	}
}

func checkCall(c Controller, noFunction bool) error {
	if isNil(c) {
		return invalid("controller", "must not be nil")
	}
	if noFunction {
		return invalid("fn", "must not be nil")
	}
	return nil
}

// result carries a value out of a job. The function may outlive the call, when
// the caller has left, so the value is read only after a success.
type result[T any] struct {
	value T
	kept  atomic.Bool
}

func (r *result[T]) keep(fn func(context.Context) (T, error)) func(context.Context) error {
	return func(ctx context.Context) error {
		value, err := fn(ctx)
		if err == nil {
			r.value = value
			r.kept.Store(true)
		}
		return err
	}
}

func (r *result[T]) of(err error) (T, error) {
	if err == nil && r.kept.Load() {
		return r.value, nil
	}
	if err == nil {
		err = &Error{
			Kind:  ErrContractViolation,
			Cause: errors.New("the controller reported success, but the function has not succeeded"),
		}
	}
	var none T
	return none, err
}

// WrapOption configures [Wrap] and [WrapDo] for functions that take an I.
type WrapOption[I any] interface {
	wrapOption(*wrapper[I])
}

type deduplicateBy[I any] struct{ key func(I) string }

func (o deduplicateBy[I]) wrapOption(w *wrapper[I]) {
	w.key = o.key
	if o.key == nil {
		w.problem = invalid("WithDeduplicateBy", "must not be nil")
	}
}

// WithDeduplicateBy refuses a call with [ErrAlreadyQueued] while another call
// of the same wrapper with the same key has not started yet, in the queue or
// outside it. Jobs that are running do not count, and the refused call never
// shares the other one's result.
//
// It needs a controller of this package. With any other Controller every call
// returns an [*Error] of category [ErrInvalidConfig]. A panic in key is an
// [ErrContractViolation].
func WithDeduplicateBy[I any](key func(I) string) WrapOption[I] { return deduplicateBy[I]{key} }

// dedupKey identifies a queued job for deduplication. The zero value is no key.
type dedupKey struct {
	wrapper uint64
	key     string
}

var lastWrapper atomic.Uint64

// wrapper is what Wrap and WrapDo bind once.
type wrapper[I any] struct {
	controller Controller
	number     uint64         // the wrapper's own namespace of keys
	key        func(I) string // of WithDeduplicateBy, or nil
	shareBy    func(I) string // of WithShareJobBy, or nil
	problem    error          // returned by every call
}

func newWrapper[I any](c Controller, noFunction bool, options []WrapOption[I]) *wrapper[I] {
	w := &wrapper[I]{controller: c, number: lastWrapper.Add(1), problem: checkCall(c, noFunction)}
	for i, o := range options {
		if o == nil {
			w.problem = invalid("options", "option %d is nil", i+1)
			continue
		}
		o.wrapOption(w)
	}
	if w.key != nil && w.shareBy != nil {
		w.problem = invalid("WithShareJobBy", "cannot be combined with WithDeduplicateBy")
	}
	return w
}

func (w *wrapper[I]) do(ctx context.Context, input I, fn func(context.Context) error) error {
	if w.problem != nil {
		return w.problem
	}
	if w.key == nil {
		return w.controller.Do(ctx, fn)
	}
	key := dedupKey{wrapper: w.number}
	if err := protect(func() error { key.key = w.key(input); return nil }); err != nil {
		return &Error{Kind: ErrContractViolation, Cause: fmt.Errorf("WithDeduplicateBy: %w", err)}
	}
	return submitTo(ctx, w.controller, submission{fn: fn, key: key})
}

// submitter is a controller of this package, which accepts more than a
// [JobController] does.
type submitter interface {
	submit(ctx context.Context, s submission) error
	// emit publishes an event as one of the controller's own. Never call it
	// while holding a lock.
	emit(e Event)
}

// ownController returns c as a controller of this package, or reports false. A
// [Named] view counts as the controller it is a view of.
func ownController(c Controller) (submitter, bool) {
	// Concrete types, because a user's type that embeds one of them also has
	// its methods, and going through those would bypass the user's own Do.
	switch c := c.(type) {
	case *RateController:
		return c, true
	case *ThroughputController:
		return c, true
	case *GroupGate:
		return c, true
	case *named:
		_, own := ownController(c.controller)
		return c, own
	}
	return nil, false
}

// submitTo submits to c with everything s carries, or fails.
func submitTo(ctx context.Context, c Controller, s submission) error {
	if own, ok := ownController(c); ok {
		return own.submit(ctx, s)
	}
	if c, ok := c.(JobController); ok && s.key == (dedupKey{}) {
		return c.DoWith(ctx, s.options, s.fn)
	}
	return foreignController("WithDeduplicateBy", c)
}

// foreignController refuses an option that only a controller of this package
// can honor. It names the controller behind any [Named] views.
func foreignController(option string, c Controller) error {
	for {
		view, ok := c.(*named)
		if !ok {
			return invalid(option, "needs a Limitful controller, and %T is not one", c)
		}
		c = view.controller
	}
}

// Named returns a view of c whose jobs carry name as [Event] TaskName, so that
// one collector can tell the operations that share a budget apart. The view
// shares c's limits, queue and shutdown. In nested views the outermost name
// counts. A controller of another package works as before but has no events to
// name.
func Named(c JobController, name string) JobController { return &named{controller: c, name: name} }

type named struct {
	controller JobController
	name       string
}

func (n *named) Do(ctx context.Context, fn func(context.Context) error) error {
	return n.submit(ctx, submission{fn: fn})
}

func (n *named) DoWith(ctx context.Context, job JobOptions, fn func(context.Context) error) error {
	return n.submit(ctx, submission{options: job, fn: fn})
}

func (n *named) submit(ctx context.Context, s submission) error {
	if err := checkCall(n.controller, s.fn == nil); err != nil {
		return err
	}
	if s.task == "" {
		s.task = n.name
	}
	return submitTo(ctx, n.controller, s)
}

func (n *named) emit(e Event) {
	if e.TaskName == "" {
		e.TaskName = n.name
	}
	if own, ok := ownController(n.controller); ok {
		own.emit(e)
	}
}
