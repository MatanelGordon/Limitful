package limitful_test

import (
	"context"
	"errors"
	"iter"
	"maps"
	"runtime"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// counted yields 0 to n-1 and counts how many were read.
func counted(n int, read *atomic.Int64) iter.Seq[int] {
	return func(yield func(int) bool) {
		for i := range n {
			read.Add(1)
			if !yield(i) {
				return
			}
		}
	}
}

func double(_ context.Context, n int) (int, error) { return 2 * n, nil }

// Every input yields exactly one result: its value, or its own failure.
func TestMapAccountsForEveryInput(t *testing.T) {
	c := newRate(t, 3)
	defer c.Close(limitful.Drain)
	odd := errors.New("odd")
	half := func(_ context.Context, n int) (int, error) {
		if n%2 == 1 {
			return n, odd
		}
		return n / 2, nil
	}
	seen := map[int]bool{}
	for r := range limitful.Map(t.Context(), c, 3, counted(100, new(atomic.Int64)), half) {
		if seen[r.Input] {
			t.Errorf("input %d came twice", r.Input)
		}
		seen[r.Input] = true
		if r.Input%2 == 1 {
			if task, ok := r.Err.(*limitful.TaskError); !ok || task.Err != odd || r.Value != 0 {
				t.Errorf("input %d: got %d, %v", r.Input, r.Value, r.Err)
			}
		} else if r.Err != nil || r.Value != r.Input/2 {
			t.Errorf("input %d: got %d, %v", r.Input, r.Value, r.Err)
		}
	}
	if len(seen) != 100 {
		t.Errorf("%d results for 100 inputs", len(seen))
	}
}

// Results come in the order in which the calls complete.
func TestMapYieldsInCompletionOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 3)
		defer c.Close(limitful.Drain)
		gates := []chan struct{}{make(chan struct{}), make(chan struct{}), make(chan struct{})}
		wait := func(_ context.Context, n int) (int, error) { <-gates[n]; return n, nil }
		finish := []int{2, 0, 1}
		close(gates[finish[0]])
		var order []int
		for r := range limitful.Map(t.Context(), c, 3, slices.Values([]int{0, 1, 2}), wait) {
			order = append(order, r.Value)
			if len(order) < len(finish) {
				close(gates[finish[len(order)]])
			}
		}
		if !slices.Equal(order, finish) {
			t.Errorf("got %v, want %v", order, finish)
		}
	})
}

// At most the given number of calls is outstanding, even if the controller
// would take more, and a slow loop stops the reading of inputs.
func TestMapIsBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const workers, inputs = 3, 20
		c := newRate(t, 10)
		defer c.Close(limitful.Drain)
		var calls meter
		var read atomic.Int64
		fn := func(_ context.Context, n int) (int, error) {
			calls.during(runtime.Gosched)
			return n, nil
		}
		taken := int64(0)
		for range limitful.Map(t.Context(), c, workers, counted(inputs, &read), fn) {
			taken++
			synctest.Wait()
			// The result in hand has already freed its worker.
			if want := min(taken+workers, inputs); read.Load() != want {
				t.Errorf("%d inputs read after %d results, want %d", read.Load(), taken, want)
			}
		}
		if _, peak, runs := calls.read(); peak > workers || runs != inputs {
			t.Errorf("peak %d, runs %d", peak, runs)
		}
	})
}

// Every worker is used.
func TestMapRunsCallsTogether(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 10)
		defer c.Close(limitful.Drain)
		var calls meter
		release := make(chan struct{})
		fn := func(_ context.Context, n int) (int, error) {
			calls.during(func() { <-release })
			return n, nil
		}
		go func() {
			synctest.Wait()
			if running, _, _ := calls.read(); running != 4 {
				t.Errorf("%d calls running, want 4", running)
			}
			close(release)
		}()
		for r := range limitful.Map(t.Context(), c, 4, counted(9, new(atomic.Int64)), fn) {
			wantNil(t, r.Err)
		}
	})
}

// Breaking out cancels the running and the queued calls and waits for them.
// The bubble fails the test if a goroutine is left.
func TestMapBreakCancelsEveryOutstandingCall(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var events recorder
		c := newRate(t, 2, limitful.WithObserver(events.observe))
		defer c.Close(limitful.Drain)
		var read, ran atomic.Int64
		fn := func(ctx context.Context, n int) (int, error) {
			if ran.Add(1) == 1 {
				return n, nil
			}
			<-ctx.Done()
			return 0, ctx.Err()
		}
		for r := range limitful.Map(t.Context(), c, 4, counted(1000, &read), fn) {
			wantNil(t, r.Err)
			synctest.Wait()
			if s := c.Snapshot(); s.InFlight != 2 || s.Queued != 2 {
				t.Errorf("before the break: %d in flight, %d queued", s.InFlight, s.Queued)
			}
			break
		}
		if n := c.Snapshot().Queued; n != 0 {
			t.Errorf("%d jobs still queued after the loop", n)
		}
		if n := len(events.of(limitful.ItemComplete)); n != 5 {
			t.Errorf("%d outcomes when the loop had ended, want 5", n)
		}
		synctest.Wait()
		if read.Load() != 5 {
			t.Errorf("%d inputs read, want 5", read.Load())
		}
	})
}

// A function that ignores its context does not hold up the end of the loop.
func TestMapBreakDoesNotWaitForAStubbornFunction(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 2)
		release := make(chan struct{})
		fn := func(_ context.Context, n int) (int, error) {
			if n == 1 {
				<-release
			}
			return n, nil
		}
		for range limitful.Map(t.Context(), c, 2, slices.Values([]int{0, 1}), fn) {
			synctest.Wait()
			break
		}
		if n := c.Snapshot().InFlight; n != 1 {
			t.Errorf("%d in flight, want the stubborn one", n)
		}
		close(release)
		c.Close(limitful.Drain)
	})
}

// Leaving through runtime.Goexit, as t.FailNow does, cleans up like a break.
func TestMapLoopBodyExits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 5)
		defer c.Close(limitful.Drain)
		fn := func(ctx context.Context, n int) (int, error) {
			if n == 0 {
				return 0, nil
			}
			<-ctx.Done()
			return 0, ctx.Err()
		}
		done := make(chan struct{})
		go func() {
			defer close(done)
			for range limitful.Map(t.Context(), c, 5, counted(50, new(atomic.Int64)), fn) {
				runtime.Goexit()
			}
		}()
		<-done
		if n := c.Snapshot().Queued; n != 0 {
			t.Errorf("%d queued", n)
		}
	})
}

// A panic in the loop body cleans up like a break and reaches the caller.
func TestMapLoopBodyPanics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 2)
		defer c.Close(limitful.Drain)
		defer func() {
			if value := recover(); value != "body" {
				t.Errorf("recovered %v", value)
			}
			if n := c.Snapshot().Queued; n != 0 {
				t.Errorf("%d queued", n)
			}
		}()
		for range limitful.Map(t.Context(), c, 5, counted(50, new(atomic.Int64)), double) {
			panic("body")
		}
	})
}

// When the caller's context ends, nothing more runs, and every input that is
// left is still reported.
func TestMapContextEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 2)
		defer c.Close(limitful.Drain)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var ran atomic.Int64
		fn := func(ctx context.Context, n int) (int, error) {
			if ran.Add(1) == 1 {
				return n, nil
			}
			<-ctx.Done()
			return 0, ctx.Err()
		}
		succeeded, cancelled := 0, 0
		for r := range limitful.Map(ctx, c, 3, counted(40, new(atomic.Int64)), fn) {
			if r.Err == nil {
				succeeded++
				synctest.Wait()
				if ran.Load() != 3 {
					t.Errorf("%d functions ran before the end, want 3", ran.Load())
				}
				cancel()
				continue
			}
			if !errors.Is(r.Err, limitful.ErrCancelled) || !errors.Is(r.Err, context.Canceled) {
				t.Errorf("input %d: %v", r.Input, r.Err)
			}
			cancelled++
		}
		if succeeded != 1 || cancelled != 39 {
			t.Errorf("%d succeeded, %d cancelled", succeeded, cancelled)
		}
	})
}

// A refusal is the result of the refused input and does not stop the others.
func TestMapReportsRefusalsPerInput(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 1, limitful.WithMaxQueued(1))
		release := make(chan struct{})
		fn := func(_ context.Context, n int) (int, error) { <-release; return n, nil }
		refused, succeeded := 0, 0
		for r := range limitful.Map(t.Context(), c, 3, counted(3, new(atomic.Int64)), fn) {
			switch {
			case errors.Is(r.Err, limitful.ErrQueueFull):
				refused++
				close(release)
			case r.Err == nil:
				succeeded++
			default:
				t.Errorf("input %d: %v", r.Input, r.Err)
			}
		}
		if refused != 1 || succeeded != 2 {
			t.Errorf("%d refused, %d succeeded", refused, succeeded)
		}

		c.Close(limitful.Drain)
		closed := 0
		for r := range limitful.Map(t.Context(), c, 2, counted(5, new(atomic.Int64)), double) {
			if errors.Is(r.Err, limitful.ErrClosed) {
				closed++
			}
		}
		if closed != 5 {
			t.Errorf("%d of 5 inputs refused by a closed controller", closed)
		}
	})
}

// A sequence that fails ends the loop with an error after the results of the
// inputs it did produce.
func TestMapInputsPanic(t *testing.T) {
	for name, fail := range map[string]func(){
		"panic":  func() { panic("cursor lost") },
		"goexit": runtime.Goexit,
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := newRate(t, 2)
				defer c.Close(limitful.Drain)
				inputs := func(yield func(int) bool) {
					if yield(1) && yield(2) {
						fail()
					}
				}
				var results []limitful.MapResult[int, int]
				for r := range limitful.Map(t.Context(), c, 4, inputs, double) {
					results = append(results, r)
				}
				if len(results) != 3 || results[0].Err != nil || results[1].Err != nil {
					t.Fatalf("got %+v", results)
				}
				last := results[2]
				wantRefusal(t, last.Err, limitful.ErrContractViolation, "")
				p, ok := errors.AsType[*limitful.PanicError](last.Err)
				if last.Input != 0 || ok != (name == "panic") || ok && p.Value != "cursor lost" {
					t.Errorf("got %+v", last)
				}
			})
		})
	}
}

// A sequence that fails, or goes on, after the loop has ended harms nobody.
func TestMapInputsMisbehaveAfterBreak(t *testing.T) {
	for name, after := range map[string]func(yield func(int) bool){
		"panic":   func(func(int) bool) { panic("cleanup") },
		"goes on": func(yield func(int) bool) { yield(3) },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := newRate(t, 1)
				defer c.Close(limitful.Drain)
				inputs := func(yield func(int) bool) {
					for yield(1) {
					}
					after(yield)
				}
				for range limitful.Map(t.Context(), c, 2, inputs, double) {
					break
				}
			})
		})
	}
}

// The loop does not end while the sequence is in use. One that blocks is let
// go by its context, and what it returns then is not even submitted.
func TestMapInputsBlock(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var events recorder
		c := newRate(t, 2, limitful.WithObserver(events.observe))
		defer c.Close(limitful.Drain)
		reading, stop := context.WithCancel(t.Context())
		defer stop()
		released := false
		inputs := func(yield func(int) bool) {
			if !yield(1) {
				return
			}
			<-reading.Done()
			released = true
			yield(2)
		}
		for range limitful.Map(t.Context(), c, 2, inputs, double) {
			synctest.Wait() // inputs is blocked now
			go func() {
				synctest.Wait() // the loop has been left and waits for inputs
				stop()
			}()
			break
		}
		if !released {
			t.Error("the loop ended while inputs was still in use")
		}
		if n := len(events.of(limitful.ItemComplete)); n != 1 {
			t.Errorf("%d jobs, want the one before the break", n)
		}
	})
}

// An input that waits and watches the context given to Map ends with it.
func TestMapContextEndsWhileInputsWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := newRate(t, 2)
		defer c.Close(limitful.Drain)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		inputs := func(yield func(int) bool) {
			if yield(1) {
				<-ctx.Done()
			}
		}
		results := 0
		for r := range limitful.Map(ctx, c, 2, inputs, double) {
			wantNil(t, r.Err)
			results++
			synctest.Wait()
			cancel()
		}
		if results != 1 {
			t.Errorf("%d results, want 1", results)
		}
	})
}

// Nothing runs before the range, and each range starts again.
func TestMapIsLazyAndRepeatable(t *testing.T) {
	c := newRate(t, 2)
	defer c.Close(limitful.Drain)
	var read atomic.Int64
	results := limitful.Map(t.Context(), c, 2, counted(3, &read), double)
	if read.Load() != 0 {
		t.Error("inputs were read before the loop")
	}
	for range 2 {
		sum := 0
		for r := range results {
			sum += r.Value
		}
		if sum != 6 {
			t.Errorf("sum %d", sum)
		}
	}
	for r := range limitful.Map(t.Context(), c, 2, maps.Keys(map[int]bool{}), double) {
		t.Errorf("a result without an input: %+v", r)
	}
}

func TestMapInvalidArguments(t *testing.T) {
	c := newRate(t, 1)
	defer c.Close(limitful.Drain)
	inputs := slices.Values([]int{1, 2})
	for _, workers := range []int{0, -1} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("no panic for %d workers", workers)
				}
			}()
			limitful.Map(t.Context(), c, workers, inputs, double)
		}()
	}

	var noContext context.Context
	var noController *limitful.RateController
	var noFunction func(context.Context, int) (int, error)
	for name, results := range map[string]iter.Seq[limitful.MapResult[int, int]]{
		"context":    limitful.Map(noContext, c, 1, inputs, double),
		"controller": limitful.Map(t.Context(), noController, 1, inputs, double),
		"inputs":     limitful.Map(t.Context(), c, 1, nil, double),
		"function":   limitful.Map(t.Context(), c, 1, inputs, noFunction),
	} {
		got := slices.Collect(results)
		if len(got) != 1 || !errors.Is(got[0].Err, limitful.ErrInvalidConfig) {
			t.Errorf("no %s: %+v", name, got)
		}
	}
}

// A controller of another package may run the function on the goroutine that
// calls Do. Its panics must not end the process, nor its exits hang the loop.
func TestMapContainsForeignControllers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		fn := func(_ context.Context, n int) (int, error) {
			switch n {
			case 1:
				panic("inline")
			case 2:
				runtime.Goexit()
			}
			return n, nil
		}
		failed := 0
		for r := range limitful.Map(t.Context(), &foreign{}, 1, counted(4, new(atomic.Int64)), fn) {
			if _, ok := r.Err.(*limitful.TaskError); ok {
				failed++
			}
			if p, ok := errors.AsType[*limitful.PanicError](r.Err); ok != (r.Input == 1) || ok && p.Value != "inline" {
				t.Errorf("input %d: %v", r.Input, r.Err)
			}
		}
		if failed != 2 {
			t.Errorf("%d failures, want 2", failed)
		}
	})
}
