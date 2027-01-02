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
	if answer := e.desk.check(now, cost); !answer.ready || e.sharesRate() {
		return answer
	}
	return e.gate.check(now, cost)
}

// sharesRate reports whether the scope meters a rate for e. The gate counts the
// credits too, but other instances spend from the same rate and its windows
// begin at other times. So the gate decides only when the scope has failed.
func (e *engine) sharesRate() bool { return e.desk != nil && e.credits != nil }

// hasRoom reports whether the queue takes in a job of this cost. With a scope
// every job has to go through the queue, so that one the scope is asked about at
// once must not find it full: a local job would have started instead. The gate
// bounds how many there are.
func (e *engine) hasRoom(now time.Time, cost int) bool {
	return e.queue.len < e.config.maxQueued ||
		e.desk != nil && e.queue.len == e.queue.claiming.len && !e.ceiling.full() && e.check(now, cost).ready
}

// ask asks the scope about j, which next has just returned. The job keeps its
// room and its place in the queue, and already holds its slot if the gate has any.
func (e *engine) ask(j *job, now time.Time, fx *effects) {
	e.queue.setAside(j)
	e.queue.countStart()
	j.state = jobClaiming
	ctx, cancel := context.WithCancel(context.WithoutCancel(j.ctx))
	j.permit = &permit{ctx: ctx, cancel: cancel, heard: e.desk.heard}
	e.desk.asking++
	e.desk.cost += j.cost
	e.reserved++
	if !e.sharesRate() {
		e.gate.take(now, j.cost)
	}
	e.obligations.Add(1)
	fx.asked.add(j)
}

// await is the goroutine that waits for the scope's answer about j. It and
// release do in deferred calls what nobody else would do, because the scope and
// the observers may call runtime.Goexit.
func (e *engine) await(j *job) {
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
	now := e.clock.Now()
	e.desk.asking--
	e.desk.cost -= j.cost
	// A late timer must not let an expired job start.
	if j.state == jobClaiming && !j.expires.IsZero() && now.After(j.expires) {
		e.withdraw(j)
		e.settle(j, jobFinished, &Error{Kind: ErrTimedOut, Stage: QueueWait}, now, &fx)
	}
	// Nor may a job whose caller has left but has not said so yet.
	if j.state == jobClaiming {
		if cause := j.ended(); cause != nil {
			e.withdraw(j)
			e.settle(j, jobFinished, &Error{Kind: ErrCancelled, Stage: Queued, Cause: cause}, now, &fx)
		}
	}
	late, alone := j.state != jobClaiming, false
	unused := late && err == nil && decision.Granted != nil
	if !unused {
		e.unreserve(now, j.cost)
	}
	switch {
	case late:
		e.queue.uncountStart()
	case err != nil:
		// The engine's own limit is all that is left.
		alone = true
		if own := e.gate.check(now, j.cost); own.ready && !e.ceiling.full() {
			e.withdraw(j)
			e.start(j, now, &fx)
		} else {
			e.putBack(j)
			if !own.at.IsZero() {
				e.desk.deny(j, own.at.Sub(now), now)
			}
		}
	case decision.Granted != nil:
		e.desk.granted()
		if e.desk.template.holdsSlot() {
			j.permit.grant = decision.Granted
		}
		e.withdraw(j)
		e.start(j, now, &fx)
	default:
		e.putBack(j)
		e.desk.deny(j, decision.RetryAfter, now)
	}
	e.pump(now, &fx)
	e.Unlock()
	if unused {
		defer e.release(j, *decision.Granted, e.desk.scope.Withdraw)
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

// unreserve frees what ask, or a finished job whose grant is still out, holds of
// the gate and of the ceiling. The lock is held.
func (e *engine) unreserve(now time.Time, cost int) {
	e.reserved--
	e.gate.release(now, cost)
}

// release returns a grant through Release or Withdraw, and then the slot of the
// gate that j had for it: until the scope has the grant back, a claim for the
// next job would be denied.
func (e *engine) release(j *job, grant GrantedClaim, back func(context.Context, GrantedClaim) error) {
	defer func() {
		var fx effects
		e.Lock()
		now := e.clock.Now()
		e.unreserve(now, j.cost)
		e.pump(now, &fx)
		e.Unlock()
		fx.apply()
	}()
	// With the values of the job's context, but not its end.
	err := protect(func() error { return back(context.WithoutCancel(j.ctx), grant) })
	if err != nil {
		e.desk.failed(j, err)
	}
}
