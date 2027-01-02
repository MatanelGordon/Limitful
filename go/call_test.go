package limitful_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"testing"
	"testing/synctest"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// RC-012: a wrapped function keeps its inputs, its results and its failures.
func TestWrapKeepsTheFunctionsContract(t *testing.T) {
	c := newRate(t, 2)
	defer c.Close(limitful.Drain)
	parse := limitful.Wrap(c, func(_ context.Context, s string) (int, error) { return strconv.Atoi(s) })
	if n, err := parse(t.Context(), "42"); n != 42 || err != nil {
		t.Errorf("got %d, %v", n, err)
	}
	n, err := parse(t.Context(), "x")
	if task, ok := err.(*limitful.TaskError); n != 0 || !ok || !errors.Is(task, strconv.ErrSyntax) {
		t.Errorf("got %d, %v", n, err)
	}
	var saved string
	save := limitful.WrapDo(c, func(_ context.Context, s string) error { saved = s; return nil })
	wantNil(t, save(t.Context(), "row"))
	if saved != "row" {
		t.Errorf("saved %q", saved)
	}
}

// Call returns the value of a success and the zero value with any error.
func TestCall(t *testing.T) {
	c := newRate(t, 1)
	defer c.Close(limitful.Drain)
	value, err := limitful.Call(t.Context(), c, func(context.Context) (string, error) { return "ok", nil })
	if value != "ok" || err != nil {
		t.Errorf("got %q, %v", value, err)
	}
	declined := errors.New("declined")
	value, err = limitful.Call(t.Context(), c, func(context.Context) (string, error) { return "partial", declined })
	if value != "" || !errors.Is(err, declined) {
		t.Errorf("got %q, %v", value, err)
	}
	value, err = limitful.CallWith(t.Context(), c, limitful.JobOptions{ID: "j-1", Cost: new(2)},
		func(context.Context) (string, error) { return "no", nil })
	wantRefusal(t, err, limitful.ErrInvalidJobOptions, "")
	if value != "" || refusalOf(t, err).JobID != "j-1" {
		t.Errorf("got %q, %v", value, err)
	}
}

// QA-021: Call never touches the value of a function its caller left behind;
// the race detector watches this one.
func TestCallIgnoresAnAbandonedValue(t *testing.T) {
	c := newRate(t, 1)
	defer c.Close(limitful.Drain)
	for range 100 {
		ctx, cancel := context.WithCancel(t.Context())
		value, err := limitful.Call(ctx, c, func(context.Context) (int, error) { cancel(); return 42, nil })
		if value != 0 || !errors.Is(err, limitful.ErrCancelled) {
			t.Fatalf("got %d, %v", value, err)
		}
	}
}

// JO-005, JO-029: a queued duplicate is refused and never shares the first
// result. Its key is computed once, at submission.
// JO-030: the key comes from the key function, not from the job's ID.
// Only queued jobs count, and a caller outside a full queue counts as queued.
func TestDeduplicationRejectsQueuedDuplicates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1, limitful.WithMaxQueued(1), limitful.WithOverflow(limitful.UnboundedWait))
		defer c.Close(limitful.Drain)
		keys := 0
		byOrder := limitful.WithDeduplicateBy(func(order string) string { keys++; return order })
		entered, release := make(chan string), make(chan struct{})
		refund := limitful.WrapDo(c, func(_ context.Context, order string) error {
			entered <- order
			<-release
			return nil
		}, byOrder)
		start := func(ctx context.Context, order string) <-chan error {
			done := make(chan error, 1)
			go func() { done <- refund(ctx, order) }()
			synctest.Wait()
			return done
		}

		running := start(t.Context(), "a")
		<-entered
		queued := start(t.Context(), "a") // the first "a" runs, so this one queues
		ctx, cancel := context.WithCancel(t.Context())
		outside := start(ctx, "b")
		if s := c.Snapshot(); s.Queued != 1 || s.Waiting != 1 {
			t.Fatalf("queued %d, waiting %d", s.Queued, s.Waiting)
		}
		for _, order := range []string{"a", "b"} {
			wantRefusal(t, refund(t.Context(), order), limitful.ErrAlreadyQueued, "")
		}

		cancel() // a cancelled job gives its key back
		wantRefusal(t, <-outside, limitful.ErrCancelled, limitful.PreAdmission)
		again := start(t.Context(), "b")
		if len(again) != 0 {
			t.Errorf("the key was kept: %v", <-again)
		}
		if keys != 6 {
			t.Errorf("%d keys computed for 6 calls", keys)
		}

		release <- struct{}{}
		wantNil(t, <-running)
		for range 2 {
			<-entered
			release <- struct{}{}
		}
		wantNil(t, <-queued)
		wantNil(t, <-again)
	})
}

// JO-005: a key is free again as soon as its job starts or leaves the queue.
func TestDeduplicationKeyIsReleased(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1)
		defer c.Close(limitful.Drain)
		release := make(chan struct{})
		refresh := limitful.WrapDo(c, func(context.Context, string) error { <-release; return nil },
			limitful.WithDeduplicateBy(func(page string) string { return page }))
		start := func(ctx context.Context) <-chan error {
			done := make(chan error, 1)
			go func() { done <- refresh(ctx, "a") }()
			synctest.Wait()
			return done
		}
		first := start(t.Context())
		second := start(t.Context()) // queued
		release <- struct{}{}        // the first one returns and the second one starts
		wantNil(t, <-first)
		synctest.Wait()
		ctx, cancel := context.WithCancel(t.Context())
		third := start(ctx)
		if len(third) != 0 {
			t.Fatalf("a started job kept its key: %v", <-third)
		}
		cancel()
		wantRefusal(t, <-third, limitful.ErrCancelled, limitful.Queued)
		fourth := start(t.Context())
		if len(fourth) != 0 {
			t.Fatalf("a cancelled job kept its key: %v", <-fourth)
		}
		release <- struct{}{}
		wantNil(t, <-second)
		release <- struct{}{}
		wantNil(t, <-fourth)
	})
}

// JO-029: every wrapper has its own keys.
func TestDeduplicationIsPerWrapper(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1)
		defer c.Close(limitful.Drain)
		running := hold(t.Context(), c)
		one := limitful.WrapDo(c, func(context.Context, int) error { return nil },
			limitful.WithDeduplicateBy(strconv.Itoa))
		two := limitful.WrapDo(c, func(context.Context, int) error { return nil },
			limitful.WithDeduplicateBy(strconv.Itoa))
		outcomes := make(chan error, 2)
		go func() { outcomes <- one(t.Context(), 1) }()
		go func() { outcomes <- two(t.Context(), 1) }()
		synctest.Wait()
		if n := c.Snapshot().Queued; n != 2 {
			t.Errorf("%d queued", n)
		}
		running.finish(nil)
		wantNil(t, <-outcomes)
		wantNil(t, <-outcomes)
	})
}

// Named labels events, shares the budget, and works with everything.
func TestNamed(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var events recorder
		c := newRate(t, 1, limitful.WithObserver(events.observe))
		defer c.Close(limitful.Drain)
		charge := limitful.Named(c, "charge")
		wantNil(t, c.Do(t.Context(), nothing))
		wantNil(t, charge.Do(t.Context(), nothing))
		wantNil(t, charge.DoWith(t.Context(), limitful.JobOptions{ID: "c-1"}, nothing))
		wantNil(t, limitful.Named(charge, "refund").Do(t.Context(), nothing))
		_, err := limitful.Call(t.Context(), charge, func(context.Context) (int, error) { return 1, nil })
		wantNil(t, err)
		want := []string{"", "charge", "charge", "refund", "charge"}

		running := hold(t.Context(), charge)
		refund := limitful.WrapDo(charge, func(context.Context, int) error { return nil },
			limitful.WithDeduplicateBy(strconv.Itoa))
		first := make(chan error, 1)
		go func() { first <- refund(t.Context(), 7) }()
		synctest.Wait()
		wantRefusal(t, refund(t.Context(), 7), limitful.ErrAlreadyQueued, "")
		running.finish(nil)
		wantNil(t, <-first)
		wantNil(t, <-running.outcome)
		want = append(want, "charge", "charge", "charge")

		var names []string
		for _, e := range events.of(limitful.ItemComplete) {
			names = append(names, e.TaskName)
		}
		if !slices.Equal(names, want) {
			t.Errorf("got  %q\nwant %q", names, want)
		}
	})
}

// foreign is a controller from another package.
type foreign struct {
	calls int
	run   func(context.Context, func(context.Context) error) error
}

func (f *foreign) Do(ctx context.Context, fn func(context.Context) error) error {
	f.calls++
	if f.run != nil {
		return f.run(ctx, fn)
	}
	return fn(ctx)
}

func (f *foreign) DoWith(ctx context.Context, _ limitful.JobOptions, fn func(context.Context) error) error {
	return f.Do(ctx, fn)
}

// guarded is a user's controller around one of ours. Its own Do must be used.
type guarded struct {
	*limitful.RateController
	calls int
}

func (g *guarded) Do(ctx context.Context, fn func(context.Context) error) error {
	g.calls++
	return g.RateController.Do(ctx, fn)
}

// Any Controller can be wrapped and named. Deduplication needs the queue of a
// Limitful controller, so elsewhere every call says it is not supported.
func TestForeignControllers(t *testing.T) {
	double := func(_ context.Context, n int) (int, error) { return 2 * n, nil }
	gate := &foreign{}
	for _, c := range []limitful.Controller{gate, limitful.Named(gate, "double")} {
		if n, err := limitful.Wrap(c, double)(t.Context(), 4); n != 8 || err != nil {
			t.Errorf("got %d, %v", n, err)
		}
	}
	owner := newRate(t, 1)
	defer owner.Close(limitful.Drain)
	own := &guarded{RateController: owner}
	if n, err := limitful.Wrap(own, double)(t.Context(), 4); n != 8 || err != nil || own.calls != 1 {
		t.Errorf("got %d, %v after %d calls of Do", n, err, own.calls)
	}

	calls := gate.calls
	for _, c := range []limitful.Controller{gate, limitful.Named(gate, "double"), own} {
		_, err := limitful.Wrap(c, double, limitful.WithDeduplicateBy(strconv.Itoa))(t.Context(), 4)
		if !errors.Is(err, limitful.ErrInvalidConfig) {
			t.Errorf("%T: %v", c, err)
		}
	}
	if gate.calls != calls || own.calls != 1 {
		t.Error("a refused call ran anyway")
	}
}

// A controller that reports success without running the function is broken;
// Call must not hand out a value nobody computed.
func TestControllerThatSkipsTheFunction(t *testing.T) {
	lazy := &foreign{run: func(context.Context, func(context.Context) error) error { return nil }}
	n, err := limitful.Call(t.Context(), lazy, func(context.Context) (int, error) { return 1, nil })
	if n != 0 || !errors.Is(err, limitful.ErrContractViolation) {
		t.Errorf("got %d, %v", n, err)
	}
}

// Missing pieces and a panicking key function are errors on every call.
func TestInvalidWrappersReturnErrors(t *testing.T) {
	c := newRate(t, 1)
	defer c.Close(limitful.Drain)
	identity := func(_ context.Context, n int) (int, error) { return n, nil }
	var noFunction func(context.Context, int) (int, error)
	var noKey func(int) string
	var noController *limitful.RateController
	for name, call := range map[string]func(context.Context, int) (int, error){
		"function":   limitful.Wrap(c, noFunction),
		"key":        limitful.Wrap(c, identity, limitful.WithDeduplicateBy(noKey)),
		"option":     limitful.Wrap(c, identity, nil),
		"controller": limitful.Wrap(noController, identity),
		"view":       limitful.Wrap(limitful.Named(noController, "x"), identity),
	} {
		for range 2 {
			if n, err := call(t.Context(), 3); n != 0 || !errors.Is(err, limitful.ErrInvalidConfig) {
				t.Errorf("no %s: got %d, %v", name, n, err)
			}
		}
	}
	one := func(context.Context) (int, error) { return 1, nil }
	_, noCallFunction := limitful.Call[int](t.Context(), c, nil)
	_, noCallController := limitful.Call(t.Context(), nil, one)
	_, noCallWithFunction := limitful.CallWith[int](t.Context(), c, limitful.JobOptions{}, nil)
	for name, err := range map[string]error{
		"WrapDo function":   limitful.WrapDo[int](c, nil)(t.Context(), 1),
		"Call function":     noCallFunction,
		"Call controller":   noCallController,
		"CallWith function": noCallWithFunction,
	} {
		if !errors.Is(err, limitful.ErrInvalidConfig) {
			t.Errorf("no %s: %v", name, err)
		}
	}

	_, err := limitful.Wrap(c, identity, limitful.WithDeduplicateBy(func(int) string { panic("key") }))(t.Context(), 3)
	wantRefusal(t, err, limitful.ErrContractViolation, "")
	if p, ok := errors.AsType[*limitful.PanicError](err); !ok || p.Value != "key" {
		t.Errorf("got %v", err)
	}
}
