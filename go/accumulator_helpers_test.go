package limitful_test

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

type (
	outcomes  = []limitful.Outcome[int]
	receipt   = *limitful.Receipt[int]
	batchFunc = func(context.Context, []int) (outcomes, error)
	hooks     = limitful.BatchOptions[int, int]
)

// accumulator is what both accumulators have in common.
type accumulator interface {
	Submit(ctx context.Context, input int) (int, error)
	Enqueue(ctx context.Context, input int) (*limitful.Receipt[int], error)
	Flush(ctx context.Context) error
	Close(mode limitful.ShutdownMode)
	Done() <-chan struct{}
	Subscribe(buffer int) *limitful.Subscription
}

// builder creates an accumulator whose batches hold at most size items.
type builder func(t testing.TB, batch batchFunc, size int, interval time.Duration, h hooks, options ...limitful.BatchOption) accumulator

func newPlain(t testing.TB, batch batchFunc, size int, interval time.Duration, h hooks, options ...limitful.BatchOption) accumulator {
	t.Helper()
	var all []limitful.AccumulatorOption
	for _, o := range options {
		all = append(all, o)
	}
	a, err := limitful.NewAsyncAccumulatorWith(batch, size, interval, h, all...)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// newWeighted bounds the size through a weight of one for every item.
func newWeighted(t testing.TB, batch batchFunc, size int, interval time.Duration, h hooks, options ...limitful.BatchOption) accumulator {
	t.Helper()
	one := func(int) int { return 1 }
	return newWeightedBy(t, one, limitful.OverMaxReject, batch, size, interval, h, options...)
}

func newWeightedBy(t testing.TB, weight func(int) int, overMax limitful.OverMaxPolicy, batch batchFunc, maxWeight int, interval time.Duration, h hooks, options ...limitful.BatchOption) *limitful.WeightedAsyncAccumulator[int, int] {
	t.Helper()
	var all []limitful.WeightedOption
	for _, o := range options {
		all = append(all, o)
	}
	a, err := limitful.NewWeightedAsyncAccumulatorWith(batch, maxWeight, weight, interval, overMax, h, all...)
	if err != nil {
		t.Fatal(err)
	}
	return a
}

// forBoth runs a test against both accumulators, each in its own bubble.
//
// WAA-008, WAA-016: with a weight of one, everything the plain accumulator does
// holds for the weighted one.
func forBoth(t *testing.T, test func(t *testing.T, build builder)) {
	t.Helper()
	for name, build := range map[string]builder{"plain": newPlain, "weighted": newWeighted} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) { test(t, build) })
		})
	}
}

// pass lets d of virtual time go by and everything due in it happen.
func pass(d time.Duration) {
	<-time.After(d)
	synctest.Wait()
}

// tenfold is a batch function that answers every item with ten times itself.
func tenfold(_ context.Context, items []int) (outcomes, error) { return timesTen(items), nil }

func timesTen(items []int) outcomes {
	out := make(outcomes, len(items))
	for i, item := range items {
		out[i].Value = item * 10
	}
	return out
}

// batchCall is one call of a desk's batch function. It returns when the test
// answers, whatever happens to its context.
type batchCall struct {
	ctx   context.Context
	items []int

	reply chan func() (outcomes, error)
}

func (c *batchCall) answer(out outcomes, err error) {
	c.reply <- func() (outcomes, error) { return out, err }
	synctest.Wait()
}

// succeed answers every item with ten times itself.
func (c *batchCall) succeed() { c.answer(timesTen(c.items), nil) }

// desk records the calls of its batch function and lets the test answer them.
type desk struct {
	mu    sync.Mutex
	calls []*batchCall
}

func (d *desk) batch(ctx context.Context, items []int) (outcomes, error) {
	call := &batchCall{ctx: ctx, items: slices.Clone(items), reply: make(chan func() (outcomes, error), 1)}
	d.mu.Lock()
	d.calls = append(d.calls, call)
	d.mu.Unlock()
	return (<-call.reply)()
}

// all returns the calls made once nothing moves any more.
func (d *desk) all() []*batchCall {
	synctest.Wait()
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.calls)
}

// call returns call number i, counted from zero.
func (d *desk) call(t testing.TB, i int) *batchCall {
	t.Helper()
	calls := d.all()
	if len(calls) <= i {
		t.Fatalf("%d batches ran, want at least %d", len(calls), i+1)
	}
	return calls[i]
}

// wantBatches checks the items of every call so far.
func (d *desk) wantBatches(t testing.TB, want ...[]int) {
	t.Helper()
	var got [][]int
	for _, call := range d.all() {
		got = append(got, call.items)
	}
	if !slices.EqualFunc(got, want, slices.Equal[[]int]) {
		t.Errorf("batches %v, want %v", got, want)
	}
}

// enqueue admits every item and returns the receipts.
func enqueue(t testing.TB, a accumulator, items ...int) []receipt {
	t.Helper()
	receipts := make([]receipt, len(items))
	for i, item := range items {
		receipts[i] = enqueueWith(t.Context(), t, a, item)
	}
	return receipts
}

func enqueueWith(ctx context.Context, t testing.TB, a accumulator, item int) receipt {
	t.Helper()
	r, err := a.Enqueue(ctx, item)
	if err != nil {
		t.Fatalf("item %d: %v", item, err)
	}
	return r
}

// wantOpen checks that the items have no outcome yet.
func wantOpen(t testing.TB, receipts ...receipt) {
	t.Helper()
	synctest.Wait()
	for i, r := range receipts {
		if isClosed(r.Done()) {
			value, err := r.Result()
			t.Errorf("receipt %d has an outcome already: %d, %v", i, value, err)
		}
	}
}

// resultOf returns the outcome of a receipt that must have one by now.
func resultOf(t testing.TB, r receipt) (int, error) {
	t.Helper()
	synctest.Wait()
	if !isClosed(r.Done()) {
		t.Fatal("the item has no outcome yet")
	}
	return r.Result()
}

// wantValues checks that the items have succeeded with these values.
func wantValues(t testing.TB, receipts []receipt, want ...int) {
	t.Helper()
	if len(receipts) != len(want) {
		t.Fatalf("%d receipts for %d values", len(receipts), len(want))
	}
	for i, r := range receipts {
		if value, err := resultOf(t, r); err != nil || value != want[i] {
			t.Errorf("receipt %d: got %d, %v, want %d", i, value, err, want[i])
		}
	}
}

// wantFailures checks that every item failed with the function's error cause.
func wantFailures(t testing.TB, cause error, receipts ...receipt) {
	t.Helper()
	for i, r := range receipts {
		value, err := resultOf(t, r)
		if _, ok := err.(*limitful.TaskError); !ok || !errors.Is(err, cause) || value != 0 {
			t.Errorf("receipt %d: got %d, %T %v, want a task error with %v", i, value, err, err, cause)
		}
	}
}

// wantRefusals checks that Limitful decided every item's outcome.
func wantRefusals(t testing.TB, kind error, stage limitful.Stage, receipts ...receipt) {
	t.Helper()
	for _, r := range receipts {
		value, err := resultOf(t, r)
		if value != 0 {
			t.Errorf("value %d next to an error", value)
		}
		wantRefusal(t, err, kind, stage)
	}
}

// closingAny is closing for any owner.
func closingAny(c interface{ Close(limitful.ShutdownMode) }, mode limitful.ShutdownMode) <-chan struct{} {
	returned := make(chan struct{})
	go func() {
		c.Close(mode)
		close(returned)
	}()
	synctest.Wait()
	return returned
}
