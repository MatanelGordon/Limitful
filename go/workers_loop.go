package limitful

import (
	"context"
	"errors"
	"slices"
)

// worker is one recurring loop. The pool's mutex guards its state.
type worker struct {
	id     string
	state  workerState
	reason string // why it stops; set when it starts draining
}

type workerState int

const (
	workerStarting workerState = iota
	workerIdle
	workerWorking
	workerDraining
	workerDead
)

// workerTransitions lists the states each state may change to. Draining leads
// only to dead and dead leads nowhere, so no code can revive a worker.
var workerTransitions = [...][]workerState{
	workerStarting: {workerIdle, workerDraining},
	workerIdle:     {workerWorking, workerDraining},
	workerWorking:  {workerIdle, workerDraining},
	workerDraining: {workerDead},
	workerDead:     nil,
}

// Reasons of a [WorkerStop] event.
const (
	stopScaledDown = "scaled-down"
	stopShutdown   = "shutdown"
)

// become changes the state if the transition exists, and reports whether it
// did.
func (w *worker) become(next workerState) bool {
	if !slices.Contains(workerTransitions[w.state], next) {
		return false
	}
	w.state = next
	return true
}

// retire makes the worker stop after its current call. The first reason wins.
func (w *worker) retire(reason string) {
	if w.become(workerDraining) {
		w.reason = reason
	}
}

// startWorker adds one worker if the pool is running with fewer than target.
func (p *ParallelWorkers) startWorker(ctx context.Context, target, desired int) bool {
	w := &worker{id: nextID("worker")}
	p.mu.Lock()
	previous := len(p.workers)
	if p.phase != poolRunning || previous >= target {
		p.mu.Unlock()
		return false
	}
	p.desired = desired
	p.workers = append(p.workers, w)
	p.mu.Unlock()

	// Deferred because an observer may end this goroutine with Goexit.
	defer p.goroutines.Go(func() { p.loop(ctx, w) })
	p.hub.emit(Event{Kind: WorkerStart, WorkerID: w.id})
	p.hub.emit(Event{Kind: WorkerIncrement, Current: previous + 1})
	p.hub.emit(Event{Kind: WorkerAmountChange, Previous: previous, Current: previous + 1, Desired: desired})
	return true
}

func (p *ParallelWorkers) loop(ctx context.Context, w *worker) {
	ended := false
	defer func() {
		if !ended {
			// The work function or an observer called runtime.Goexit. Only
			// this goroutine ends, not the worker.
			p.goroutines.Go(func() { p.loop(ctx, w) })
		}
	}()
	for p.advance(w, workerIdle) && ctx.Err() == nil && p.advance(w, workerWorking) {
		p.invoke(ctx, w)
	}
	ended = true
	p.ended <- w
}

func (p *ParallelWorkers) advance(w *worker, next workerState) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return w.become(next)
}

// invoke calls the work function once and reports the outcome.
func (p *ParallelWorkers) invoke(ctx context.Context, w *worker) {
	started := p.clock.Now()
	err := errGoexit // replaced unless the work function ends this goroutine
	defer func() {
		if err != nil {
			err = &TaskError{Err: err}
		}
		p.hub.emit(Event{Kind: WorkerComplete, WorkerID: w.id, Duration: p.clock.Now().Sub(started), Err: err})
		if err != nil && !isCancellation(ctx, err) {
			p.hub.emit(Event{Kind: Failed, WorkerID: w.id, Err: err})
		}
	}()
	err = protect(func() error { return p.work(ctx) })
}

// isCancellation reports whether err only says that ctx has ended. Run returns
// that to its caller, so it is not a failure nobody hears about.
func isCancellation(ctx context.Context, err error) bool {
	return ctx.Err() != nil && (errors.Is(err, ctx.Err()) || errors.Is(err, context.Cause(ctx)))
}

// removeWorker takes a worker whose loop is over out of the pool.
func (p *ParallelWorkers) removeWorker(w *worker) {
	p.mu.Lock()
	if w.state != workerDraining {
		p.drain() // Run's context has ended, which stops the whole pool
	}
	w.become(workerDead)
	previous := len(p.workers)
	p.workers = slices.DeleteFunc(p.workers, func(other *worker) bool { return other == w })
	desired := p.desired
	p.mu.Unlock()

	p.hub.emit(Event{Kind: WorkerStop, WorkerID: w.id, Reason: w.reason})
	p.hub.emit(Event{Kind: WorkerAmountChange, Previous: previous, Current: previous - 1, Desired: desired})
}
