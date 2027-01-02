package limitful

import (
	"context"
	"errors"
)

// errGoexit is the failure of a function that left through runtime.Goexit,
// for example by calling t.FailNow.
var errGoexit = errors.New("function called runtime.Goexit")

// run is the goroutine of one started job. It calls the function even if the
// work context has already ended: the caller may have been told Executing, and
// may be waiting for the function.
func (e *engine) run(j *job) {
	defer e.obligations.Done()
	cancel := j.openWork()
	defer cancel(nil)
	err := errGoexit
	// Deferred, because runtime.Goexit skips everything else.
	defer func() { e.finish(j, err) }()
	if e.adaptation != nil {
		// Deferred on its own, because the classifier may call Goexit too.
		defer func() {
			outcome, _ := j.outcome(err)
			e.adaptation.finished(j.since, outcome)
		}()
	}
	if e.credits != nil && !e.hub.silent() {
		e.hub.emit(Event{
			Kind: CreditsSpent, JobID: j.id(), TaskName: j.task, Group: e.group, Size: j.cost, Current: j.left,
		})
	}
	if timeout := e.config.executionTimeout; timeout > 0 {
		stop := e.config.clock.AfterFunc(timeout, func() { cancel(ErrTimedOut) })
		defer stop()
	}
	err = protect(func() error { return j.fn(j.work) })
}

// outcome returns what the caller gets for a function that returned err, and
// whether err is discarded for it. The caller's cancellation wins over whatever
// the function returned, even when the function noticed it first.
func (j *job) outcome(err error) (outcome error, discarded bool) {
	switch {
	case j.ctx.Err() != nil:
		return &Error{Kind: ErrCancelled, Stage: Executing, Cause: causeOf(j.ctx)}, true
	case err == nil:
		return nil, false
	case errors.Is(context.Cause(j.work), ErrTimedOut):
		return &Error{Kind: ErrTimedOut, Stage: Execution, Cause: err}, false
	}
	return &TaskError{Err: err}, false
}

// finish gives back the capacity of a job whose function returned err, and
// settles the job unless its caller has already left.
func (e *engine) finish(j *job, err error) {
	outcome, discarded := j.outcome(err)
	var fx effects
	e.Lock()
	now := e.config.clock.Now()
	ran := now.Sub(j.since)
	e.running.remove(j)
	e.load.InFlight--
	if j.state == jobAbandoned {
		j.state, discarded = jobFinished, true
	} else {
		e.settle(j, jobFinished, outcome, now, &fx)
	}
	if j.permit != nil && j.permit.grant != nil {
		defer e.release(j) // the caller need not wait for it
	} else {
		e.gate.release(now, j.cost)
		e.pump(now, &fx)
	}
	e.Unlock()
	fx.apply()

	if discarded && err != nil && !errors.Is(err, j.work.Err()) && !errors.Is(err, context.Cause(j.work)) {
		e.hub.emit(Event{
			Kind: Failed, JobID: j.id(), TaskName: j.task, Group: e.group,
			Duration: ran, Stage: Executing, Err: &TaskError{Err: err},
		})
	}
}

// deliver announces the outcome of a settled job and then releases its caller.
func (j *job) deliver() {
	var stage Stage
	if refusal, ok := j.err.(*Error); ok { //nolint:errorlint // only the engine's own error, never a cause
		refusal.JobID = j.id()
		stage = refusal.Stage
	}
	if !j.engine.hub.silent() {
		j.engine.hub.emit(Event{
			Kind: ItemComplete, JobID: j.id(), TaskName: j.task, Group: j.engine.group,
			Duration: j.spent, Stage: stage, Err: j.err,
		})
	}
	close(j.done)
}

// silent reports whether nobody listens, so that no event has to be built.
func (h *eventHub) silent() bool {
	if h.observer != nil {
		return false
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	return len(h.subs) == 0
}
