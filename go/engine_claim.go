package limitful

import (
	"context"
	"strconv"
	"time"
)

// permit is a job's request to its scope for permission to start.
type permit struct {
	ctx    context.Context
	cancel context.CancelFunc
	heard  uint64 // the desk's notifications when it was made
	// grant is what the scope wants back when the function has returned.
	grant *GrantedClaim
}

// check says whether a job of this cost may start now or, with a scope, whether
// the scope may be asked about it.
func (e *engine) check(now time.Time, cost int) eligibility {
	if e.desk == nil {
		return e.gate.check(now, cost)
	}
	if answer := e.desk.check(now, cost); !answer.ready {
		return answer
	}
	return e.gate.check(now, cost)
}

// hasRoom reports whether the queue takes in a job of this cost. With a scope
// every job has to go through the queue, so that one the scope is asked about at
// once must not find it full: a local job would have started instead. The gate
// bounds how many there are.
func (e *engine) hasRoom(now time.Time, cost int) bool {
	return e.queue.len < e.config.maxQueued ||
		e.desk != nil && e.queue.len == e.queue.claiming.len && e.check(now, cost).ready
}

// ask asks the scope about j, which next has just returned. The job keeps its
// room and its place in the queue, and already holds its slot of the gate.
func (e *engine) ask(j *job, now time.Time, fx *effects) {
	e.queue.setAside(j)
	e.queue.countStart()
	j.state = jobClaiming
	ctx, cancel := context.WithCancel(context.WithoutCancel(j.ctx))
	j.permit = &permit{ctx: ctx, cancel: cancel, heard: e.desk.heard}
	e.desk.asking++
	e.gate.take(now, j.cost)
	e.obligations.Add(1)
	fx.asked.add(j)
}

// claim is the goroutine that waits for the scope's answer about j. It and
// release do in deferred calls what nobody else would do, because the scope and
// the observers may call runtime.Goexit.
func (e *engine) claim(j *job) {
	defer e.obligations.Done()
	defer j.permit.cancel()
	request := e.desk.template
	request.ID, request.Cost = strconv.FormatUint(lastID.Add(1), 10), j.cost
	var decision ClaimDecision
	err := errGoexit
	defer func() { e.answer(j, decision, err) }()
	err = protect(func() (err error) {
		decision, err = e.desk.scope.Claim(j.permit.ctx, request)
		return err
	})
}

// answer acts on what the scope said about j.
func (e *engine) answer(j *job, decision ClaimDecision, err error) {
	var fx effects
	e.Lock()
	now := e.config.clock.Now()
	e.desk.asking--
	e.gate.release(now, j.cost)
	// A late timer must not let an expired job start.
	if j.state == jobClaiming && !j.expires.IsZero() && now.After(j.expires) {
		e.withdraw(j)
		e.settle(j, jobFinished, &Error{Kind: ErrTimedOut, Stage: QueueWait}, now, &fx)
	}
	late, alone := j.state != jobClaiming, false
	switch {
	case late:
		e.queue.uncountStart()
	case err != nil:
		// The engine's own limit is all that is left.
		alone = true
		if e.gate.check(now, j.cost).ready {
			e.withdraw(j)
			e.start(j, now, &fx)
		} else {
			e.putBack(j)
		}
	case decision.Granted != nil:
		e.desk.granted()
		j.permit.grant = decision.Granted
		e.withdraw(j)
		e.start(j, now, &fx)
	default:
		e.putBack(j)
		e.desk.deny(j, decision.RetryAfter, now)
	}
	e.pump(now, &fx)
	e.Unlock()
	if late && err == nil && decision.Granted != nil {
		defer e.giveBack(j, *decision.Granted, e.desk.scope.Withdraw)
	}
	fx.apply()
	if alone {
		e.desk.failed(j, err)
	}
}

// putBack returns a job to its place after it was asked about in vain.
func (e *engine) putBack(j *job) {
	j.state = jobQueued
	e.queue.putBack(j)
	e.queue.uncountStart()
}

// release returns the grant of a job whose function has returned, and then its
// slot: until the scope has the grant back, a claim for the next job would be
// denied.
func (e *engine) release(j *job) {
	defer func() {
		var fx effects
		e.Lock()
		now := e.config.clock.Now()
		e.gate.release(now, j.cost)
		e.pump(now, &fx)
		e.Unlock()
		fx.apply()
	}()
	e.giveBack(j, *j.permit.grant, e.desk.scope.Release)
}

// giveBack returns a grant through Release or Withdraw. It follows the values
// of the job's context but not its end.
func (e *engine) giveBack(j *job, grant GrantedClaim, back func(context.Context, GrantedClaim) error) {
	err := protect(func() error { return back(context.WithoutCancel(j.ctx), grant) })
	if err != nil {
		e.desk.failed(j, err)
	}
}
