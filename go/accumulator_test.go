package limitful_test

import (
	"context"
	"errors"
	"reflect"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// AA-001, AA-003: a full batch is one call with all its items, and starts
// without waiting for the window.
// AA-002: each caller gets the outcome at its own position.
func TestFullBatchIsOneCall(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 3, time.Minute, hooks{})
		defer a.Close(limitful.Drain)
		receipts := enqueue(t, a, 1, 2)
		d.wantBatches(t)
		receipts = append(receipts, enqueue(t, a, 3)...)
		d.wantBatches(t, []int{1, 2, 3})
		wantOpen(t, receipts...)
		d.call(t, 0).succeed()
		wantValues(t, receipts, 10, 20, 30)
	})
}

// AA-002: callers that block in Submit get their own outcomes too.
func TestSubmitReturnsTheCallersOwnOutcome(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		a := build(t, tenfold, 4, time.Minute, hooks{})
		defer a.Close(limitful.Drain)
		var group sync.WaitGroup
		for i := range 8 {
			group.Go(func() {
				if value, err := a.Submit(t.Context(), i); err != nil || value != i*10 {
					t.Errorf("item %d: %d, %v", i, value, err)
				}
			})
		}
		group.Wait()
	})
}

// AA-004: a partial batch starts when the window ends.
// AA-005, AA-033: nothing counts down while idle. The first item after that
// gets the whole window.
func TestWindowStartsWithTheFirstItem(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 10, time.Minute, hooks{})
		defer a.Close(limitful.Drain)
		for round, item := range []int{1, 3} {
			pass(17 * time.Hour)
			first := enqueue(t, a, item)
			pass(40 * time.Second)
			second := enqueue(t, a, item+1)
			pass(20*time.Second - 1)
			if n := len(d.all()); n != round {
				t.Fatalf("round %d: %d batches before the window ended", round, n)
			}
			pass(1)
			call := d.call(t, round)
			if !slices.Equal(call.items, []int{item, item + 1}) {
				t.Errorf("round %d: batch %v", round, call.items)
			}
			call.succeed()
			wantValues(t, append(first, second...), item*10, item*10+10)
		}
	})
}

// A window belongs to the items in it: when all of them leave, the next item
// starts a new one.
func TestWindowEndsWithItsItems(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 10, time.Minute, hooks{})
		defer a.Close(limitful.CancelPending)
		ctx, cancel := context.WithCancel(t.Context())
		gone := enqueueWith(ctx, t, a, 1)
		pass(40 * time.Second)
		cancel()
		wantRefusals(t, limitful.ErrCancelled, limitful.Queued, gone)
		enqueue(t, a, 2)
		pass(time.Minute - 1)
		d.wantBatches(t)
		pass(1)
		d.wantBatches(t, []int{2})
		d.call(t, 0).succeed()
	})
}

// AA-006: batches of a backlog follow each other without a pause, the partial
// one at the end included.
// AA-017: none is larger than the limit.
func TestBacklogRunsWithoutPause(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 3, time.Minute, hooks{})
		defer a.Close(limitful.Drain)
		start := time.Now()
		receipts := enqueue(t, a, 1, 2, 3, 4, 5, 6, 7, 8)
		d.wantBatches(t, []int{1, 2, 3})
		d.call(t, 0).succeed()
		d.call(t, 1).succeed()
		d.call(t, 2).succeed()
		d.wantBatches(t, []int{1, 2, 3}, []int{4, 5, 6}, []int{7, 8})
		wantValues(t, receipts, 10, 20, 30, 40, 50, 60, 70, 80)
		if waited := time.Since(start); waited != 0 {
			t.Errorf("the backlog waited %v", waited)
		}
	})
}

// AA-007: with a free slot, a batch does not wait for the one before it.
func TestSlowBatchDoesNotDelayTheNext(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 2, time.Minute, hooks{}, limitful.WithMaxConcurrentBatches(2))
		defer a.Close(limitful.Drain)
		enqueue(t, a, 1, 2)
		pass(time.Hour)
		enqueue(t, a, 3)
		pass(time.Minute)
		d.wantBatches(t, []int{1, 2}, []int{3})
		enqueue(t, a, 4, 5) // both slots are taken
		d.wantBatches(t, []int{1, 2}, []int{3})
		d.call(t, 1).succeed()
		d.wantBatches(t, []int{1, 2}, []int{3}, []int{4, 5})
		d.call(t, 0).succeed()
		d.call(t, 2).succeed()
	})
}

// AA-008, AA-009: a wrong number of outcomes fails the whole batch.
func TestWrongNumberOfOutcomesFailsTheBatch(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 2, time.Minute, hooks{})
		defer a.Close(limitful.Drain)
		for i, returned := range []outcomes{nil, {{Value: 1}}, {{Value: 1}, {Value: 2}, {Value: 3}}} {
			receipts := enqueue(t, a, 1, 2)
			d.call(t, i).answer(returned, nil)
			wantRefusals(t, limitful.ErrContractViolation, "", receipts...)
		}
	})
}

// AA-023: in lenient mode a short reply is a prefix. A long one still fails.
func TestLenientAcceptsAPrefix(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 3, time.Minute, hooks{}, limitful.WithLenient(true))
		defer a.Close(limitful.Drain)
		receipts := enqueue(t, a, 1, 2, 3)
		d.call(t, 0).answer(outcomes{{Value: 7}}, nil)
		wantValues(t, receipts[:1], 7)
		wantRefusals(t, limitful.ErrContractViolation, "", receipts[1:]...)

		receipts = enqueue(t, a, 1, 2, 3)
		d.call(t, 1).answer(make(outcomes, 4), nil)
		wantRefusals(t, limitful.ErrContractViolation, "", receipts...)
	})
}

// AA-010: when the batch function fails, panics or calls runtime.Goexit, every
// item fails for that one reason and the slot is free again.
func TestFailingBatchFailsEveryItem(t *testing.T) {
	down := errors.New("database is down")
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 2, time.Minute, hooks{})
		defer a.Close(limitful.Drain)

		receipts := enqueue(t, a, 1, 2)
		d.call(t, 0).answer(outcomes{{Value: 1}, {Value: 2}}, down)
		wantFailures(t, down, receipts...)

		receipts = enqueue(t, a, 1, 2)
		d.call(t, 1).reply <- func() (outcomes, error) { panic("boom") }
		for _, r := range receipts {
			_, err := resultOf(t, r)
			if failure, ok := errors.AsType[*limitful.PanicError](err); !ok || failure.Value != "boom" {
				t.Errorf("got %v, want the panic", err)
			}
		}

		receipts = enqueue(t, a, 1, 2)
		d.call(t, 2).reply <- func() (outcomes, error) { runtime.Goexit(); return nil, nil }
		for _, r := range receipts {
			_, err := resultOf(t, r)
			if _, ok := err.(*limitful.TaskError); !ok || !strings.Contains(err.Error(), "Goexit") {
				t.Errorf("got %v, want a task error about Goexit", err)
			}
		}

		receipts = enqueue(t, a, 1, 2)
		d.call(t, 3).succeed()
		wantValues(t, receipts, 10, 20)
	})
}

// An outcome with an error fails only its own item, and its value is dropped.
func TestOneItemCanFail(t *testing.T) {
	refused := errors.New("duplicate row")
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 3, time.Minute, hooks{})
		defer a.Close(limitful.Drain)
		receipts := enqueue(t, a, 1, 2, 3)
		d.call(t, 0).answer(outcomes{{Value: 1}, {Value: 2, Err: refused}, {Value: 3}}, nil)
		wantValues(t, []receipt{receipts[0], receipts[2]}, 1, 3)
		wantFailures(t, refused, receipts[1])
	})
}

func parity(item int) string {
	if item%2 == 0 {
		return "even"
	}
	return "odd"
}

// AA-011: keyed outcomes find their items in any order, errors too.
// AA-022: a missing key fails the whole batch. So do unknown and surplus ones.
func TestKeyedOutcomes(t *testing.T) {
	failed := errors.New("no such user")
	violation := errors.New("violation")
	for _, test := range []struct {
		name     string
		items    []int
		returned outcomes
		want     []any // an int, an error, or violation
	}{
		{"reordered", []int{1, 2}, outcomes{{Key: "even", Value: 8}, {Key: "odd", Value: 9}}, []any{9, 8}},
		{"failed item", []int{1, 2}, outcomes{{Key: "even", Err: failed}, {Key: "odd", Value: 9}}, []any{9, failed}},
		{"equal keys share", []int{1, 3, 2}, outcomes{{Key: "odd", Value: 9}, {Key: "even", Value: 8}}, []any{9, 9, 8}},
		{"equal keys in order", []int{1, 2, 3}, outcomes{{Key: "odd", Value: 7}, {Key: "odd", Value: 9}, {Key: "even", Value: 8}}, []any{7, 8, 9}},
		{"missing", []int{1, 2}, outcomes{{Key: "odd", Value: 9}}, []any{violation, violation}},
		{"unknown", []int{1}, outcomes{{Key: "odd", Value: 9}, {Key: "even", Value: 8}}, []any{violation}},
		{"surplus", []int{1}, outcomes{{Key: "odd", Value: 9}, {Key: "odd", Value: 8}}, []any{violation}},
		{"no key", []int{1}, outcomes{{Value: 9}}, []any{violation}},
	} {
		t.Run(test.name, func(t *testing.T) {
			forBoth(t, func(t *testing.T, build builder) {
				batch := func(context.Context, []int) (outcomes, error) { return test.returned, nil }
				a := build(t, batch, len(test.items), time.Minute, hooks{InputKey: parity})
				defer a.Close(limitful.Drain)
				for i, r := range enqueue(t, a, test.items...) {
					switch want := test.want[i].(type) {
					case int:
						wantValues(t, []receipt{r}, want)
					case error:
						if want == violation {
							wantRefusals(t, limitful.ErrContractViolation, "", r)
						} else {
							wantFailures(t, want, r)
						}
					}
				}
			})
		})
	}
}

// A key function that panics fails its own item before admission.
func TestPanickingKeyRefusesTheItem(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 2, time.Minute, hooks{InputKey: func(int) string { panic("boom") }})
		defer a.Close(limitful.Drain)
		_, err := a.Enqueue(t.Context(), 1)
		wantRefusal(t, err, limitful.ErrContractViolation, "")
		if failure, ok := errors.AsType[*limitful.PanicError](err); !ok || failure.Value != "boom" {
			t.Errorf("the panic is missing from %v", err)
		}
	})
}

// The batch function owns its slice: what it does to it reaches nobody else.
func TestBatchFunctionOwnsItsInput(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var compensated []int
		batch := func(_ context.Context, items []int) (outcomes, error) {
			pass(time.Second)
			out := timesTen(items)
			clear(items)
			return out, nil
		}
		a := newPlain(t, batch, 2, time.Minute, hooks{
			Compensate: func(_ context.Context, c limitful.Compensation[int, int]) error {
				compensated = c.Items
				return nil
			},
		})
		ctx, cancel := context.WithCancel(t.Context())
		left := enqueueWith(ctx, t, a, 1)
		stayed := enqueue(t, a, 2)
		synctest.Wait()
		cancel()
		wantRefusals(t, limitful.ErrCancelled, limitful.Executing, left)
		a.Close(limitful.Drain)
		wantValues(t, stayed, 20)
		if !slices.Equal(compensated, []int{1}) {
			t.Errorf("compensated %v", compensated)
		}
	})
}

// AA-027, AA-028: a flush starts the partial batch at once and returns when
// its items have their outcomes.
// AA-033: afterwards the next item starts a whole window.
func TestFlush(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 10, time.Minute, hooks{})
		defer a.Close(limitful.Drain)
		receipts := enqueue(t, a, 1, 2)
		flushed := make(chan error, 1)
		go func() { flushed <- a.Flush(t.Context()) }()
		d.wantBatches(t, []int{1, 2})
		pass(time.Hour)
		if len(flushed) != 0 {
			t.Error("the flush did not wait for the batch")
		}
		later := enqueue(t, a, 3)
		d.call(t, 0).answer(nil, errors.New("failed"))
		wantNil(t, <-flushed) // the failure belongs to the items
		if !isClosed(receipts[0].Done()) || !isClosed(receipts[1].Done()) {
			t.Error("the flush returned before the outcomes")
		}
		d.call(t, 1).succeed()
		wantValues(t, later, 30)

		enqueue(t, a, 4)
		pass(time.Minute - 1)
		d.wantBatches(t, []int{1, 2}, []int{3})
		pass(1)
		d.wantBatches(t, []int{1, 2}, []int{3}, []int{4})
		d.call(t, 2).succeed()
	})
}

// AA-029: a flush of a long queue keeps to the limit.
func TestFlushKeepsToTheLimit(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 3, time.Minute, hooks{})
		defer a.Close(limitful.Drain)
		enqueue(t, a, 1, 2, 3, 4, 5, 6, 7)
		flushed := make(chan error, 1)
		go func() { flushed <- a.Flush(t.Context()) }()
		for i := range 3 {
			if len(flushed) != 0 {
				t.Errorf("flushed after %d batches", i)
			}
			d.call(t, i).succeed()
		}
		wantNil(t, <-flushed)
		d.wantBatches(t, []int{1, 2, 3}, []int{4, 5, 6}, []int{7})
	})
}

// AA-030: with nothing to flush, a flush succeeds and runs nothing.
func TestFlushOfNothing(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 3, time.Minute, hooks{})
		wantNil(t, a.Flush(t.Context()))
		a.Close(limitful.Drain)
		wantNil(t, a.Flush(t.Context()))
		d.wantBatches(t)
	})
}

// AA-031: concurrent flushes share one batch.
func TestConcurrentFlushesShareABatch(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 10, time.Minute, hooks{}, limitful.WithMaxConcurrentBatches(3))
		defer a.Close(limitful.Drain)
		enqueue(t, a, 1, 2)
		var group sync.WaitGroup
		for range 5 {
			group.Go(func() { wantNil(t, a.Flush(t.Context())) })
		}
		d.wantBatches(t, []int{1, 2})
		d.call(t, 0).succeed()
		group.Wait()
		d.wantBatches(t, []int{1, 2})
	})
}

// A flush covers what was submitted before it, and can be given up.
func TestFlushWaitsOnlyForEarlierItems(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		a := build(t, d.batch, 10, time.Minute, hooks{}, limitful.WithMaxConcurrentBatches(2))
		defer a.Close(limitful.Drain)
		enqueue(t, a, 1)
		ctx, cancel := context.WithCancel(t.Context())
		flushed, abandoned := make(chan error, 1), make(chan error, 1)
		go func() { flushed <- a.Flush(t.Context()) }()
		go func() { abandoned <- a.Flush(ctx) }()
		d.call(t, 0)
		cancel()
		err := <-abandoned
		wantRefusal(t, err, limitful.ErrCancelled, "")
		if !errors.Is(err, context.Canceled) {
			t.Errorf("the cause is missing from %v", err)
		}
		wantRefusal(t, a.Flush(ctx), limitful.ErrCancelled, "")
		later := enqueue(t, a, 2)
		d.call(t, 0).succeed()
		wantNil(t, <-flushed)
		wantOpen(t, later...)
		pass(time.Minute)
		d.call(t, 1).succeed()
	})
}

// Nil contexts are programming errors that Limitful names.
func TestAccumulatorRefusesNilContexts(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		a := build(t, tenfold, 3, time.Minute, hooks{})
		defer a.Close(limitful.Drain)
		var none context.Context
		_, submitted := a.Submit(none, 1)
		_, enqueued := a.Enqueue(none, 1)
		for _, err := range []error{submitted, enqueued, a.Flush(none)} {
			wantRefusal(t, err, limitful.ErrInvalidConfig, "")
		}
	})
}

func TestAccumulatorConfiguration(t *testing.T) {
	one := func(int) int { return 1 }
	plain := func(batch batchFunc, size int, interval time.Duration, h hooks, options ...limitful.AccumulatorOption) error {
		_, err := limitful.NewAsyncAccumulatorWith(batch, size, interval, h, options...)
		return err
	}
	weighted := func(batch batchFunc, limit int, weight func(int) int, interval time.Duration, overMax limitful.OverMaxPolicy, options ...limitful.WeightedOption) error {
		_, err := limitful.NewWeightedAsyncAccumulator(batch, limit, weight, interval, overMax, options...)
		return err
	}
	for name, err := range map[string]error{
		"batch":                   plain(nil, 1, 1, hooks{}),
		"maxBatchSize":            plain(tenfold, 0, 1, hooks{}),
		"interval":                plain(tenfold, 1, 0, hooks{}),
		"WithLenient":             plain(tenfold, 1, 1, hooks{InputKey: parity}, limitful.WithLenient(true)),
		"WithMaxWaiting":          plain(tenfold, 1, 1, hooks{}, limitful.WithMaxWaiting(3)),
		"WithOverflow":            plain(tenfold, 1, 1, hooks{}, limitful.WithOverflow(limitful.Wait)),
		"WithPreAdmissionTimeout": plain(tenfold, 1, 1, hooks{}, limitful.WithPreAdmissionTimeout(1)),
		"WithMaxQueued":           weighted(tenfold, 1, one, 1, limitful.OverMaxReject, limitful.WithMaxQueued(0)),
		"maxBatchWeight":          weighted(tenfold, 0, one, 1, limitful.OverMaxReject),
		"weight":                  weighted(tenfold, 1, nil, 1, limitful.OverMaxReject),
		"overMax":                 weighted(tenfold, 1, one, 1, limitful.OverMaxPolicy(7)),
	} {
		if !errors.Is(err, limitful.ErrInvalidConfig) || !strings.Contains(err.Error(), name+": ") {
			t.Errorf("%s: %v", name, err)
		}
	}
	wantNil(t, plain(tenfold, 1, 1, hooks{InputKey: parity}, limitful.WithLenient(false)))
}

// Passing WithSynchronization to an accumulator does not compile, because items
// cannot move between instances. The options that go with it elsewhere do.
func TestAccumulatorsTakeNoSynchronization(t *testing.T) {
	coordinated, observed := reflect.TypeFor[limitful.CoordinatedOption](), reflect.TypeFor[limitful.ObservedOption]()
	for _, accepted := range []reflect.Type{reflect.TypeFor[limitful.AccumulatorOption](), reflect.TypeFor[limitful.WeightedOption]()} {
		if coordinated.Implements(accepted) {
			t.Errorf("a CoordinatedOption is an %v", accepted.Name())
		}
		if !observed.Implements(accepted) {
			t.Errorf("an ObservedOption is no %v", accepted.Name())
		}
	}
}

// lostRaceClock hands its timers to the test and cannot stop them, like a
// timer whose function already runs when Stop is called.
type lostRaceClock struct{ timers []func() }

func (c *lostRaceClock) Now() time.Time { return time.Now() }
func (c *lostRaceClock) AfterFunc(_ time.Duration, fn func()) func() bool {
	c.timers = append(c.timers, fn)
	return func() bool { return false }
}

// The timer of a window that a full batch has ended does not end the next
// window.
func TestLateWindowTimerLeavesTheNextWindow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var d desk
		clock := &lostRaceClock{}
		a := newPlain(t, d.batch, 2, time.Minute, hooks{}, limitful.WithClock(clock))
		defer a.Close(limitful.Drain)
		enqueue(t, a, 1, 2)
		d.call(t, 0).succeed()
		next := enqueue(t, a, 3)
		clock.timers[0]() // the first window's timer, too late
		d.wantBatches(t, []int{1, 2})
		wantOpen(t, next...)
		clock.timers[1]()
		d.call(t, 1).succeed()
		wantValues(t, next, 30)
	})
}

// A compensation may flush: its own batch has given its outcomes already.
func TestFlushFromACompensation(t *testing.T) {
	forBoth(t, func(t *testing.T, build builder) {
		var d desk
		var a accumulator
		flushed := make(chan error, 1)
		undo := func(ctx context.Context, _ limitful.Compensation[int, int]) error {
			flushed <- a.Flush(ctx)
			return nil
		}
		a = build(t, d.batch, 2, time.Minute, hooks{Compensate: undo}, limitful.WithItemExecutionTimeout(time.Second))
		enqueue(t, a, 1, 2, 3)
		pass(time.Second)
		d.call(t, 0).succeed()
		if len(flushed) != 0 {
			t.Error("the flush did not wait for the next batch")
		}
		d.call(t, 1).succeed()
		wantNil(t, <-flushed)
		a.Close(limitful.Drain)
	})
}
