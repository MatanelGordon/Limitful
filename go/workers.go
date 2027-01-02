package limitful

import (
	"context"
	"errors"
	"sync"
	"time"
)

// ParallelWorkers calls one function over and over on several workers at once.
// It takes no jobs: the function fetches its own input. Use a
// [RateController] to submit jobs one by one and get each result back.
//
// The number of workers is fixed, or follows [WithSample]. A worker that is
// scaled down finishes its current call first, and is never reused.
type ParallelWorkers struct {
	work           func(context.Context) error
	minWorkers     int
	maxWorkers     int
	maxDelta       int
	sampler        *sampleCall // nil when the count is fixed
	sampleInterval time.Duration
	startup        StartupSampling
	clock          Clock
	hub            *eventHub
	done           chan struct{}

	goroutines sync.WaitGroup // one per live worker
	ended      chan *worker   // workers whose loop is over; received by supervise

	mu      sync.Mutex // guards the fields below and every worker
	phase   poolPhase
	stop    context.CancelFunc // ends sampling; set while running
	workers []*worker          // every worker that is not dead, oldest first
	desired int
}

type poolPhase int

const (
	poolNew poolPhase = iota
	poolRunning
	poolStopping
	poolClosedUnused // closed before Run
)

// NewParallelWorkers returns a pool that runs work on at most maxWorkers
// workers. Nothing starts before [ParallelWorkers.Run].
//
// Without [WithSample] the pool always has maxWorkers workers. With it, the
// pool starts at [WithMinWorkers] and each sample moves it toward the sampled
// number.
//
// A worker calls work again as soon as it returns, also after an error or a
// panic, and there is no backoff. So work must set its own pace, also while
// its source is empty or failing.
//
// Every call must return by itself after a bounded time, even when there is no
// input: wait briefly for some, then return nil. Nothing tells a running call
// that its worker is no longer wanted. Until it returns, the worker stays, no
// new sample is taken, and [ParallelWorkers.Close] waits.
//
// A failed call is announced twice: by [WorkerComplete], which every call has,
// and by [Failed]. An observer that reports failures should act on Failed.
//
// The error matches [ErrInvalidConfig]. [WithSampleInterval],
// [WithSamplerTimeout], [WithStartupSampling] and [WithMaxScalingDelta] are
// refused without WithSample. Always refused are [WithAdaptive], [WithClassify]
// and [WithSafety], because only a sampler adjusts the number of workers, and
// [WithSynchronization], because workers belong to one process. To share a limit
// between processes, call a synchronized controller inside work.
func NewParallelWorkers(work func(context.Context) error, maxWorkers int, options ...WorkerOption) (*ParallelWorkers, error) {
	c, err := resolve(options, WorkerOption.workerOption)
	if err != nil {
		return nil, err
	}
	if err := checkWorkers(c, work, maxWorkers); err != nil {
		return nil, err
	}
	p := &ParallelWorkers{
		work:           work,
		minWorkers:     c.minWorkers,
		maxWorkers:     maxWorkers,
		maxDelta:       c.maxScalingDelta,
		sampleInterval: c.sampleInterval,
		startup:        c.startupSampling,
		clock:          c.clock,
		hub:            newEventHub(nextID("workers"), c.clock, c.observer),
		done:           make(chan struct{}),
		ended:          make(chan *worker),
	}
	if c.has("WithSample") {
		timeout := c.sampleInterval
		if c.has("WithSamplerTimeout") {
			timeout = c.samplerTimeout
		}
		p.sampler = &sampleCall{fn: c.sample, clock: c.clock, timeout: timeout}
	}
	return p, nil
}

func checkWorkers(c *config, work func(context.Context) error, maxWorkers int) error {
	if problem := notNil(work); problem != "" {
		return invalid("work", "%s", problem)
	}
	if problem := positive(maxWorkers); problem != "" {
		return invalid("maxWorkers", "%s", problem)
	}
	for _, name := range []string{"WithAdaptive", "WithClassify", "WithSafety"} {
		if c.has(name) {
			return invalid(name, "not supported by ParallelWorkers, which takes its number of workers from WithSample")
		}
	}
	if c.has("WithSynchronization") {
		return invalid("WithSynchronization", "not supported by ParallelWorkers; call a synchronized controller inside work")
	}
	if c.minWorkers > maxWorkers {
		return invalid("WithMinWorkers", "%d is more than maxWorkers, which is %d", c.minWorkers, maxWorkers)
	}
	if !c.has("WithSample") {
		for _, name := range []string{"WithSampleInterval", "WithSamplerTimeout", "WithStartupSampling", "WithMaxScalingDelta"} {
			if c.has(name) {
				return invalid(name, "has no effect without WithSample")
			}
		}
	}
	return nil
}

// Run starts the workers and blocks until every one of them has ended. When it
// returns, no goroutine of the pool is left.
//
// Cancelling ctx stops the pool: it cancels the context of every running call
// and of a running sampler at once. Run then returns ctx.Err() after the last
// of them has returned.
// [ParallelWorkers.Close] also stops the pool, but lets the running calls
// finish, and Run returns nil. If ctx ends while Close waits, the calls are
// cancelled after all and Run returns ctx.Err().
//
// Failures of the work function and of the sampler do not end Run. They are
// reported as [Failed] events only, so observe those.
//
// A pool runs once. Another Run returns [ErrClosed] at once. Run after Close
// starts nothing and returns nil, the same as when Close comes a moment later.
func (p *ParallelWorkers) Run(ctx context.Context) error {
	p.mu.Lock()
	if p.phase != poolNew {
		defer p.mu.Unlock()
		if p.phase == poolClosedUnused {
			return nil
		}
		return &Error{Kind: ErrClosed, Cause: errors.New("this pool has already run")}
	}
	p.phase = poolRunning
	sampling, stop := context.WithCancel(ctx)
	p.stop = stop
	p.mu.Unlock()

	p.supervise(ctx, sampling)
	return ctx.Err()
}

// Close stops the pool: no new call starts, and the running calls finish with
// their contexts intact. It returns when they have, so a call that waits for
// input without a time limit keeps Close waiting on an idle source. Cancelling
// Run's context cancels the calls after all. It does not help with a call, or
// a sampler, that ignores its context: Close waits for those in any case.
//
// A pool that has not run yet never will. Calling Close again waits for the
// same end.
//
// Do not call Close from the work function, the sampler or an observer: it
// would wait for its own caller. Call it on another goroutine instead.
func (p *ParallelWorkers) Close() {
	p.mu.Lock()
	if p.phase == poolNew {
		p.phase = poolClosedUnused
		p.hub.close()
		close(p.done)
	}
	p.drain()
	p.mu.Unlock()
	<-p.done
}

// Done returns a channel that is closed when the pool has stopped and its last
// event is delivered.
func (p *ParallelWorkers) Done() <-chan struct{} { return p.done }

// Snapshot returns the pool's state now. Workers counts every worker that has
// not ended, so a worker that is finishing its last call is included.
// DesiredWorkers is the last valid sample clamped to the bounds. Both are zero
// while the pool is not running.
func (p *ParallelWorkers) Snapshot() WorkerSnapshot {
	p.mu.Lock()
	defer p.mu.Unlock()
	return WorkerSnapshot{
		CapacitySnapshot: CapacitySnapshot{
			Nominal:   p.maxWorkers,
			Effective: p.maxWorkers,
			Minimum:   p.minWorkers,
			Maximum:   p.maxWorkers,
		},
		Workers:        len(p.workers),
		DesiredWorkers: p.desired,
	}
}

// Subscribe returns a stream of the pool's events that holds up to buffer
// undelivered ones. When it is full, new events are dropped and counted, so a
// slow receiver never delays a worker. The stream closes when the pool stops.
//
// Events about the worker count and the samples arrive in the order they
// happened. Events of different workers' calls may arrive in any order.
func (p *ParallelWorkers) Subscribe(buffer int) *Subscription { return p.hub.subscribe(buffer) }

// supervise owns the worker count until the pool stops. Every change of it is
// made and announced on this one goroutine, so those events are in order. ctx
// is the context of the work; sampling also ends at Close.
func (p *ParallelWorkers) supervise(ctx, sampling context.Context) {
	// Deferred because an observer may end this goroutine with Goexit.
	defer p.finish()
	if p.sampler == nil {
		p.grow(ctx, p.maxWorkers, p.maxWorkers)
		<-sampling.Done()
		return
	}
	p.grow(ctx, p.minWorkers, p.minWorkers)
	next := p.clock.Now()
	if p.startup == SamplingDeferred {
		next = next.Add(p.sampleInterval)
	}
	// One timer at a time: an instant that passes during a sample or a resize
	// is skipped, never caught up.
	for p.sleepUntil(sampling, next) {
		p.resize(ctx, sampling)
		late := p.clock.Now().Sub(next)
		next = next.Add((late/p.sampleInterval + 1) * p.sampleInterval)
	}
}

// sleepUntil reports false when ctx ended first.
func (p *ParallelWorkers) sleepUntil(ctx context.Context, at time.Time) bool {
	wait := at.Sub(p.clock.Now())
	if wait <= 0 {
		return ctx.Err() == nil
	}
	due := make(chan struct{})
	stop := p.clock.AfterFunc(wait, func() { close(due) })
	defer stop()
	select {
	case <-due:
		return ctx.Err() == nil
	case <-ctx.Done():
		return false
	}
}

// resize takes one sample, applies it, and returns when the count has settled
// or the pool is stopping.
func (p *ParallelWorkers) resize(ctx, sampling context.Context) {
	count, err := p.sampler.sample(sampling, p.Snapshot())
	if sampling.Err() != nil || errors.Is(err, errSampling) {
		return
	}
	if err != nil {
		p.hub.emit(Event{Kind: Failed, Reason: "sampler", Err: err})
		return
	}
	desired := clamp(count, p.minWorkers, p.maxWorkers)
	current := p.Snapshot().Workers
	p.hub.emit(Event{Kind: Sample, Current: current, Desired: desired})
	target := current + clamp(desired-current, -p.maxDelta, p.maxDelta)
	if target > current {
		p.grow(ctx, target, desired)
		return
	}
	for range p.shrink(target, desired) {
		select {
		case w := <-p.ended:
			p.removeWorker(w)
		case <-sampling.Done():
			return
		}
	}
}

// finish stops whatever still runs and waits for it.
func (p *ParallelWorkers) finish() {
	p.mu.Lock()
	p.drain()
	p.mu.Unlock()
	finished := false
	defer func() {
		if !finished {
			p.finish() // an observer ended this goroutine with Goexit: go on
		}
	}()
	for p.Snapshot().Workers > 0 {
		p.removeWorker(<-p.ended)
	}
	p.goroutines.Wait()
	if p.sampler != nil {
		p.sampler.wait()
	}
	finished = true
	p.hub.close()
	close(p.done)
}

// drain tells every worker of a running pool to stop after its current call.
// p.mu is held.
func (p *ParallelWorkers) drain() {
	if p.phase != poolRunning {
		return
	}
	p.phase = poolStopping
	p.desired = 0
	p.stop()
	for _, w := range p.workers {
		w.retire(stopShutdown)
	}
}

// grow starts workers until there are target, unless the pool is stopping.
func (p *ParallelWorkers) grow(ctx context.Context, target, desired int) {
	for ctx.Err() == nil && p.startWorker(ctx, target, desired) {
	}
}

// shrink retires the newest workers beyond target and returns their number.
func (p *ParallelWorkers) shrink(target, desired int) int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.phase != poolRunning {
		return 0
	}
	p.desired = desired
	retiring := p.workers[target:]
	for _, w := range retiring {
		w.retire(stopScaledDown)
	}
	return len(retiring)
}

func clamp(n, low, high int) int { return min(max(n, low), high) }
