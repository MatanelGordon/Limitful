package limitful_test

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
	"github.com/MatanelGordon/Limitful/go/limitfultest"
)

// poolTest runs one pool inside a synctest bubble. Every invocation blocks
// until releaseAll, unless the test supplies its own work function.
type poolTest struct {
	t      *testing.T
	pool   *limitful.ParallelWorkers
	clock  *limitfultest.ManualClock
	cancel context.CancelFunc
	result chan error

	desired atomic.Int64 // what the sampler of samplingPool returns
	samples atomic.Int64 // how often it was called

	mu      sync.Mutex
	gate    chan struct{}
	started int
	ctxs    []context.Context

	recorder
}

func newPoolTest(t *testing.T, work func(context.Context) error, maxWorkers int, options ...limitful.WorkerOption) *poolTest {
	t.Helper()
	p := &poolTest{
		t: t, clock: limitfultest.NewManualClock(time.Unix(1_000, 0)),
		gate: make(chan struct{}), result: make(chan error, 1),
	}
	if work == nil {
		work = p.hold
	}
	options = append([]limitful.WorkerOption{limitful.WithClock(p.clock), limitful.WithObserver(p.observe)}, options...)
	pool, err := limitful.NewParallelWorkers(work, maxWorkers, options...)
	if err != nil {
		t.Fatal(err)
	}
	p.pool = pool
	return p
}

// samplingPool returns a pool that samples p.desired.
func samplingPool(t *testing.T, desired, maxWorkers int, options ...limitful.WorkerOption) *poolTest {
	t.Helper()
	var p *poolTest
	sample := func(context.Context, limitful.WorkerSnapshot) (int, error) {
		p.samples.Add(1)
		return int(p.desired.Load()), nil
	}
	p = newPoolTest(t, nil, maxWorkers, append(options, limitful.WithSample(sample))...)
	p.desired.Store(int64(desired))
	return p
}

func (p *poolTest) hold(ctx context.Context) error {
	p.mu.Lock()
	gate := p.gate
	p.started++
	p.ctxs = append(p.ctxs, ctx)
	p.mu.Unlock()
	<-gate
	return nil
}

// run starts the pool and waits until nothing moves. The pool is stopped when
// the test ends.
func (p *poolTest) run() {
	ctx, cancel := context.WithCancel(p.t.Context())
	p.cancel = cancel
	go func() { p.result <- p.pool.Run(ctx) }()
	synctest.Wait()
}

// stop cancels Run, frees every invocation and returns Run's result.
func (p *poolTest) stop() error {
	p.cancel()
	synctest.Wait()
	p.releaseAll()
	return <-p.result
}

// releaseAll lets every current invocation return. Later ones block again.
func (p *poolTest) releaseAll() {
	p.mu.Lock()
	gate := p.gate
	p.gate = make(chan struct{})
	p.mu.Unlock()
	close(gate)
	synctest.Wait()
}

func (p *poolTest) advance(d time.Duration) {
	p.clock.Advance(d)
	synctest.Wait()
}

func (p *poolTest) wantWorkers(want int) {
	p.t.Helper()
	if got := p.pool.Snapshot().Workers; got != want {
		p.t.Errorf("%d workers, want %d", got, want)
	}
}

func (p *poolTest) invocations() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.started
}

func (p *poolTest) eventsOf(kinds ...limitful.EventKind) []limitful.Event {
	p.recorder.mu.Lock()
	defer p.recorder.mu.Unlock()
	return slices.DeleteFunc(slices.Clone(p.events), func(e limitful.Event) bool { return !slices.Contains(kinds, e.Kind) })
}

// PW-014: construction starts nothing; the first use is Run.
func TestWorkersStartWithRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newPoolTest(t, nil, 3)
		synctest.Wait()
		p.wantWorkers(0)
		if p.invocations() != 0 || len(p.events) != 0 {
			t.Errorf("%d invocations and events %v before Run", p.invocations(), p.events)
		}
		p.run()
		p.wantWorkers(3)
		p.advance(time.Hour) // without a sampler the count is fixed
		p.wantWorkers(3)
		if p.invocations() != 3 || p.clock.Pending() != 0 {
			t.Errorf("%d invocations, %d timers", p.invocations(), p.clock.Pending())
		}
		if err := p.stop(); !errors.Is(err, context.Canceled) {
			t.Errorf("Run returned %v", err)
		}
	})
}

// PW-010: an invocation that fails in any way is reported, and the same worker
// goes on at once, without a pause the caller did not ask for.
func TestFailedInvocationsDoNotStopTheWorker(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		broken, calls, held := errors.New("broken"), 0, make(chan struct{})
		p := newPoolTest(t, func(context.Context) error {
			switch calls++; calls {
			case 1:
				return broken
			case 2:
				panic("boom")
			case 3:
				runtime.Goexit()
			case 4:
				<-held
			}
			return nil
		}, 1)
		p.run()
		if calls != 4 {
			t.Fatalf("%d calls, want 4", calls)
		}
		failures, completions := p.eventsOf(limitful.Failed), p.eventsOf(limitful.WorkerComplete)
		if len(failures) != 3 || len(completions) != 3 {
			t.Fatalf("failures %+v, completions %+v", failures, completions)
		}
		for i, e := range failures {
			if _, ok := errors.AsType[*limitful.TaskError](e.Err); !ok || e.WorkerID == "" || e.WorkerID != failures[0].WorkerID {
				t.Errorf("failure %d: %+v", i, e)
			}
			if completions[i].Err != e.Err {
				t.Errorf("completion %d has error %v, want %v", i, completions[i].Err, e.Err)
			}
		}
		if !errors.Is(failures[0].Err, broken) {
			t.Errorf("first failure: %v", failures[0].Err)
		}
		if p, ok := errors.AsType[*limitful.PanicError](failures[1].Err); !ok || p.Value != "boom" {
			t.Errorf("second failure: %v", failures[1].Err)
		}
		if !strings.Contains(failures[2].Err.Error(), "Goexit") {
			t.Errorf("third failure: %v", failures[2].Err)
		}
		p.wantWorkers(1)
		p.cancel()
		close(held)
		if err := <-p.result; !errors.Is(err, context.Canceled) {
			t.Errorf("Run returned %v", err)
		}
	})
}

// PW-011, PW-012, OB-001, OB-004: every event fires once, with its payload.
func TestWorkerEvents(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := samplingPool(t, 2, 4)
		p.run()
		p.advance(300 * time.Millisecond)
		p.releaseAll() // two completions of 300 ms
		p.desired.Store(1)
		p.advance(700 * time.Millisecond)
		p.releaseAll() // two completions of 700 ms, one stop
		_ = p.stop()   // one completion, one stop

		starts := p.eventsOf(limitful.WorkerStart)
		stops := p.eventsOf(limitful.WorkerStop)
		if len(starts) != 2 || len(stops) != 2 {
			t.Fatalf("%d starts, %d stops", len(starts), len(stops))
		}
		if stops[0].WorkerID != starts[1].WorkerID || stops[0].Reason != "scaled-down" ||
			stops[1].WorkerID != starts[0].WorkerID || stops[1].Reason != "shutdown" {
			t.Errorf("starts %+v, stops %+v", starts, stops)
		}
		var durations []time.Duration
		for _, e := range p.eventsOf(limitful.WorkerComplete) {
			durations = append(durations, e.Duration/time.Millisecond)
		}
		if want := []time.Duration{300, 300, 700, 700, 0}; !slices.Equal(durations, want) {
			t.Errorf("durations %v, want %v ms", durations, want)
		}
		var counts [][3]int
		for _, e := range p.eventsOf(limitful.WorkerIncrement, limitful.WorkerAmountChange, limitful.Sample) {
			counts = append(counts, [3]int{e.Previous, e.Current, e.Desired})
		}
		want := [][3]int{
			{0, 1, 0}, {0, 1, 1}, // the first worker
			{0, 1, 2}, {0, 2, 0}, {1, 2, 2}, // a sample, and the worker it added
			{0, 2, 1}, {2, 1, 1}, // a sample, and the worker it retired
			{1, 0, 0}, // shutdown
		}
		if !slices.Equal(counts, want) {
			t.Errorf("counts %v, want %v", counts, want)
		}
		if id := p.events[0].ControllerID; id == "" || slices.ContainsFunc(p.events, func(e limitful.Event) bool {
			return e.ControllerID != id || e.OccurredAt.IsZero()
		}) {
			t.Error("an event lacks its owner or its time")
		}
	})
}

// PW-013: cancelling Run cancels every invocation at once, and Run returns
// after the last one has ended.
func TestCancellingRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newPoolTest(t, nil, 2)
		p.run()
		p.cancel()
		synctest.Wait()
		for _, ctx := range p.ctxs {
			if ctx.Err() == nil {
				t.Error("an invocation's context is still alive")
			}
		}
		select {
		case <-p.pool.Done():
			t.Error("done while invocations run")
		case err := <-p.result:
			t.Errorf("Run returned %v while invocations run", err)
		default:
		}
		p.wantWorkers(2)
		p.releaseAll()
		if err := <-p.result; !errors.Is(err, context.Canceled) {
			t.Errorf("Run returned %v", err)
		}
		<-p.pool.Done()
		p.pool.Close()
		for _, e := range p.eventsOf(limitful.WorkerStop, limitful.WorkerAmountChange)[2:] {
			if e.Desired != 0 || (e.Kind == limitful.WorkerStop && e.Reason != "shutdown") {
				t.Errorf("while stopping: %+v", e)
			}
		}
		p.wantWorkers(0)
		if p.invocations() != 2 {
			t.Error("a worker started another invocation after the cancellation")
		}
	})
}

// PW-013: Close lets running invocations finish, uncancelled, and starts none.
func TestCloseDuringRun(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := samplingPool(t, 2, 4)
		stream := p.pool.Subscribe(32)
		p.run()
		closed := make(chan struct{}, 2)
		for range 2 {
			go func() { p.pool.Close(); closed <- struct{}{} }()
		}
		synctest.Wait()
		p.advance(10 * time.Second)
		if len(p.result) != 0 || p.pool.Snapshot().Workers != 2 || p.samples.Load() != 1 {
			t.Errorf("after Close: %+v, %d samples", p.pool.Snapshot(), p.samples.Load())
		}
		if len(closed) != 0 {
			t.Error("Close returned while invocations run")
		}
		for _, ctx := range p.ctxs {
			if ctx.Err() != nil {
				t.Error("Close cancelled an invocation")
			}
		}
		p.releaseAll()
		if err := <-p.result; err != nil {
			t.Errorf("Run returned %v", err)
		}
		<-closed
		<-closed
		if p.invocations() != 2 {
			t.Errorf("%d invocations, want 2", p.invocations())
		}
		var last limitful.Event
		for e := range stream.Events {
			last = e
		}
		if last.Kind != limitful.WorkerAmountChange || last.Current != 0 {
			t.Errorf("last event %+v", last)
		}
	})
}

// Close wins over a resize: one that is waiting for a retiring worker ends, and
// one that is about to begin changes nothing.
func TestCloseDuringAResize(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := samplingPool(t, 2, 2)
		p.run()
		p.desired.Store(1)
		p.advance(time.Second)
		go p.pool.Close()
		synctest.Wait()
		p.releaseAll()
		if err := <-p.result; err != nil || p.invocations() != 2 {
			t.Errorf("Run returned %v after %d invocations", err, p.invocations())
		}
	})
	for _, desired := range []int{1, 3} {
		synctest.Test(t, func(t *testing.T) {
			var p *poolTest
			p = samplingPool(t, 2, 3, limitful.WithObserver(func(e limitful.Event) {
				if e.Kind == limitful.Sample && e.Desired == desired {
					go p.pool.Close()
					for p.pool.Snapshot().DesiredWorkers != 0 { // Close has begun
						runtime.Gosched()
					}
				}
			}))
			p.run()
			p.desired.Store(int64(desired))
			p.advance(time.Second)
			p.releaseAll()
			if err := <-p.result; err != nil || p.invocations() != 2 {
				t.Errorf("desired %d: Run returned %v after %d invocations", desired, err, p.invocations())
			}
		})
	}
}

// A cancellation while a resize waits stops the whole pool, also when the
// resize is the first to see a worker leave because of it. That worker's exit
// and the end of the resize are ready together and either may be picked, hence
// the repetitions.
func TestCancellingRunDuringAResize(t *testing.T) {
	for range 50 {
		synctest.Test(t, func(t *testing.T) {
			var p *poolTest
			var calls atomic.Int64
			gates := [...]chan struct{}{make(chan struct{}), make(chan struct{})}
			busy := make(chan struct{})
			first := sync.OnceFunc(func() { <-busy })
			p = newPoolTest(t, func(ctx context.Context) error {
				if n := calls.Add(1); n > 1 {
					<-gates[n-2]
					return nil
				}
				<-ctx.Done() // the oldest worker, which is not retired
				return nil
			}, 3, limitful.WithMaxScalingDelta(2), limitful.WithStartupSampling(limitful.SamplingDeferred),
				limitful.WithSample(func(_ context.Context, now limitful.WorkerSnapshot) (int, error) {
					return 4 - now.Workers, nil // 1 becomes 3, and 3 becomes 1
				}),
				limitful.WithObserver(func(e limitful.Event) {
					p.observe(e)
					if e.Kind == limitful.WorkerStop {
						first()
					}
				}))
			p.run()
			p.advance(time.Second)
			p.wantWorkers(3)
			p.advance(time.Second)
			close(gates[0])
			synctest.Wait() // the pool is announcing the first retired worker
			p.cancel()
			synctest.Wait() // the oldest worker has left, before the second retired one
			close(gates[1])
			synctest.Wait()
			close(busy)
			if err := <-p.result; !errors.Is(err, context.Canceled) {
				t.Errorf("Run returned %v", err)
			}
			var reasons []string
			for _, e := range p.eventsOf(limitful.WorkerStop) {
				reasons = append(reasons, e.Reason)
			}
			slices.Sort(reasons)
			if want := []string{"scaled-down", "scaled-down", "shutdown"}; !slices.Equal(reasons, want) {
				t.Errorf("workers stopped for %q, want %q", reasons, want)
			}
		})
	}
}

// A cancellation after Close still reaches the invocations Close waits for.
func TestCancellingRunAfterClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newPoolTest(t, func(ctx context.Context) error { <-ctx.Done(); return nil }, 2)
		p.run()
		go p.pool.Close()
		synctest.Wait()
		p.wantWorkers(2)
		p.cancel()
		if err := <-p.result; !errors.Is(err, context.Canceled) {
			t.Errorf("Run returned %v", err)
		}
	})
}

// A cancellation is not a failure: Run's caller already hears about it.
func TestCancelledInvocationsAreNotFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newPoolTest(t, func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }, 2)
		p.run()
		p.cancel()
		if err := <-p.result; !errors.Is(err, context.Canceled) {
			t.Errorf("Run returned %v", err)
		}
		if failures := p.eventsOf(limitful.Failed); len(failures) != 0 {
			t.Errorf("reported as failures: %+v", failures)
		}
		for _, e := range p.eventsOf(limitful.WorkerComplete) {
			if !errors.Is(e.Err, context.Canceled) {
				t.Errorf("completion without its error: %+v", e)
			}
		}
	})
}

func TestRunOutsideItsOneUse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := newPoolTest(t, nil, 1)
		p.run()
		if err := p.pool.Run(t.Context()); !errors.Is(err, limitful.ErrClosed) {
			t.Errorf("second Run during the first: %v", err)
		}
		p.wantWorkers(1)
		_ = p.stop()
		if err := p.pool.Run(t.Context()); !errors.Is(err, limitful.ErrClosed) {
			t.Errorf("second Run after the first: %v", err)
		}

		closed := newPoolTest(t, nil, 1)
		stream := closed.pool.Subscribe(1)
		closed.pool.Close()
		<-closed.pool.Done()
		if _, open := <-stream.Events; open {
			t.Error("a closed pool's stream is open")
		}
		if err := closed.pool.Run(t.Context()); err != nil {
			t.Errorf("Run after Close: %v", err)
		}

		cancelled, cancel := context.WithCancel(t.Context())
		cancel()
		unused := newPoolTest(t, nil, 1)
		if err := unused.pool.Run(cancelled); !errors.Is(err, context.Canceled) {
			t.Errorf("Run with a cancelled context: %v", err)
		}
		if n := closed.invocations() + unused.invocations(); n != 0 || len(unused.events) != 0 {
			t.Errorf("%d invocations, events %+v", n, unused.events)
		}
	})
}

// Stopping cancels a sample in progress without calling that a failure, and
// waits for it: Run leaves no goroutine behind.
func TestStoppingDuringASample(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		returnNow := make(chan struct{})
		var sampling context.Context
		p := newPoolTest(t, nil, 2,
			limitful.WithSample(func(ctx context.Context, _ limitful.WorkerSnapshot) (int, error) {
				sampling = ctx
				<-returnNow
				return 2, ctx.Err()
			}))
		p.run()
		go p.pool.Close()
		synctest.Wait()
		p.releaseAll()
		p.wantWorkers(0) // only the sample is left
		if sampling.Err() == nil || len(p.result) != 0 {
			t.Errorf("sampler context %v, %d results", sampling.Err(), len(p.result))
		}
		close(returnNow)
		if err := <-p.result; err != nil {
			t.Errorf("Run returned %v", err)
		}
		if bad := p.eventsOf(limitful.Failed, limitful.Sample); len(bad) != 0 {
			t.Errorf("the interrupted sample was reported: %+v", bad)
		}
	})
}

// PW-029: a pool needs a positive maximum, and no setting is ignored.
func TestInvalidWorkerConfig(t *testing.T) {
	work := func(context.Context) error { return nil }
	sample := limitful.WithSample(func(context.Context, limitful.WorkerSnapshot) (int, error) { return 1, nil })
	for name, test := range map[string]struct {
		work    func(context.Context) error
		max     int
		options []limitful.WorkerOption
		want    string
	}{
		"no work":             {nil, 1, nil, "work: "},
		"zero maximum":        {work, 0, nil, "maxWorkers: "},
		"negative maximum":    {work, -1, nil, "maxWorkers: "},
		"bad option":          {work, 1, []limitful.WorkerOption{limitful.WithMinWorkers(0)}, "WithMinWorkers: "},
		"minimum over max":    {work, 2, []limitful.WorkerOption{limitful.WithMinWorkers(3)}, "WithMinWorkers: "},
		"interval, no sample": {work, 2, []limitful.WorkerOption{limitful.WithSampleInterval(time.Second)}, "WithSampleInterval: "},
		"timeout, no sample":  {work, 2, []limitful.WorkerOption{limitful.WithSamplerTimeout(time.Second)}, "WithSamplerTimeout: "},
		"startup, no sample": {work, 2, []limitful.WorkerOption{limitful.WithStartupSampling(limitful.SamplingDeferred)},
			"WithStartupSampling: "},
		"delta, no sample": {work, 2, []limitful.WorkerOption{limitful.WithMaxScalingDelta(2)}, "WithMaxScalingDelta: "},
		"adaptive": {work, 2, []limitful.WorkerOption{sample, limitful.WithAdaptive(limitful.AdaptiveCapacityFunc(
			func(limitful.Observation) limitful.CapacityProposal { return limitful.CapacityProposal{} }))},
			"WithAdaptive: not supported by ParallelWorkers, which takes its number of workers from WithSample"},
		"classify": {work, 2, []limitful.WorkerOption{limitful.WithClassify(
			func(error) limitful.OutcomeClass { return limitful.Ignore })}, "WithClassify: not supported by ParallelWorkers, which takes its number of workers from WithSample"},
		"safety": {work, 2, []limitful.WorkerOption{limitful.WithSafety(
			func() (bool, bool) { return true, true })}, "WithSafety: not supported by ParallelWorkers, which takes its number of workers from WithSample"},
		"synchronization": {work, 2, []limitful.WorkerOption{limitful.WithSynchronization(unusedScope{})},
			"WithSynchronization: not supported by ParallelWorkers; call a synchronized controller inside work"},
	} {
		w, err := limitful.NewParallelWorkers(test.work, test.max, test.options...)
		if w != nil || !errors.Is(err, limitful.ErrInvalidConfig) || !strings.Contains(err.Error(), test.want) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := limitful.NewParallelWorkers(work, 4, limitful.WithMinWorkers(4)); err != nil {
		t.Errorf("equal bounds without a sampler: %v", err)
	}
}

// OB-003: an observer that panics changes nothing.
func TestPanickingObserverDoesNotStopThePool(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := samplingPool(t, 2, 2, limitful.WithObserver(func(limitful.Event) { panic("observer") }))
		p.run()
		p.releaseAll()
		p.wantWorkers(2)
		if n := p.invocations(); n != 4 {
			t.Errorf("%d invocations, want 4", n)
		}
		_ = p.stop()
	})
}

// An observer that ends the goroutine it runs on, as t.FailNow does, must not
// leave workers running that nobody can stop.
func TestObserverEndingRunsGoroutineStopsThePool(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := samplingPool(t, 2, 2, limitful.WithObserver(func(e limitful.Event) {
			if e.Kind == limitful.Sample || e.Kind == limitful.WorkerStop {
				runtime.Goexit()
			}
		}))
		p.run()
		p.releaseAll()
		<-p.pool.Done()
		p.wantWorkers(0)
	})
}

// OB-005: a held snapshot does not follow the pool.
func TestWorkerSnapshotIsDetached(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p := samplingPool(t, 3, 3)
		before := p.pool.Snapshot()
		p.run()
		held := p.pool.Snapshot()
		p.advance(time.Second)
		if before.Workers != 0 || held.Workers != 2 || p.pool.Snapshot().Workers != 3 {
			t.Errorf("before %+v, held %+v", before, held)
		}
		_ = p.stop()
	})
}
