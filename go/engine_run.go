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
	if timeout := e.config.executionTimeout; timeout > 0 {
		stop := e.clock.AfterFunc(timeout, func() { cancel(ErrTimedOut) })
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
	now := e.clock.Now()
	ran := now.Sub(j.since)
	e.running.remove(j)
	e.load.InFlight--
	if j.state == jobAbandoned {
		j.state, discarded = jobFinished, true
	} else {
		e.settle(j, jobFinished, outcome, now, &fx)
	}
	if j.permit != nil && j.permit.grant != nil {
		e.reserved++
		defer e.release(j, *j.permit.grant, e.desk.scope.Release) // the caller need not wait for it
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

// sign puts the job's ID on its refusal, if it has one.
func (j *job) sign() {
	if refusal, ok := j.err.(*Error); ok { //nolint:errorlint // only the engine's own error, never a cause
		refusal.JobID = j.id()
	}
}

// announce reports the outcome of a settled job. Its caller is released only
// afterwards.
func (j *job) announce() {
	e := j.engine
	if e.hub.silent() {
		return
	}
	var stage Stage
	if refusal, ok := j.err.(*Error); ok { //nolint:errorlint // only the engine's own error, never a cause
		stage = refusal.Stage
	}
	e.hub.emit(Event{
		Kind: ItemComplete, JobID: j.id(), TaskName: j.task, Group: e.group, Duration: j.spent, Stage: stage, Err: j.err,
	})
}

// announceSpent reports what the start of j took from a [creditGate].
func (j *job) announceSpent() {
	e := j.engine
	if e.credits == nil || e.hub.silent() {
		return
	}
	e.hub.emit(Event{
		Kind: CreditsSpent, JobID: j.id(), TaskName: j.task, Group: e.group, Size: j.cost, Current: j.left,
	})
}
