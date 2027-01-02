package limitful

import "time"

// shut begins the shutdown, or escalates a drain. It does not wait.
func (e *engine) shut(mode ShutdownMode) {
	var fx effects
	e.Lock()
	now := e.config.clock.Now()
	grace := e.config.gracefulShutdown
	if !e.closing {
		e.closing = true
		for j := e.waiting.first; j != nil; j = e.waiting.first {
			e.withdraw(j)
			e.settle(j, jobFinished, &Error{Kind: ErrClosed}, now, &fx)
		}
		if grace > 0 && e.queue.len+e.running.len > 0 {
			e.stopGrace = e.config.clock.AfterFunc(grace, e.endGrace)
		}
	}
	if mode == CancelPending {
		e.cancelQueued(now, &fx)
		if grace == 0 {
			e.stopRunning(now, &fx)
		}
	}
	e.Unlock()
	fx.apply()
}

// endGrace stops everything that is left when the graceful period is over.
func (e *engine) endGrace() {
	var fx effects
	e.Lock()
	now := e.config.clock.Now()
	e.cancelQueued(now, &fx)
	e.stopRunning(now, &fx)
	e.Unlock()
	fx.apply()
}

func (e *engine) cancelQueued(now time.Time, fx *effects) {
	cancel := func(j *job) {
		e.withdraw(j)
		e.settle(j, jobFinished, &Error{Kind: ErrCancelled, Stage: Queued, Cause: ErrClosed}, now, fx)
	}
	for j := e.queue.claiming.first; j != nil; j = e.queue.claiming.first {
		cancel(j)
	}
	for j := e.queue.oldest(); j != nil; j = e.queue.oldest() {
		cancel(j)
	}
	e.armWake(time.Time{}, now)
}

// stopRunning ends every work context and releases the callers. The jobs stay
// in flight until their functions return.
func (e *engine) stopRunning(now time.Time, fx *effects) {
	for j := e.running.first; j != nil; j = j.next {
		if j.state == jobRunning {
			e.settle(j, jobAbandoned, &Error{Kind: ErrCancelled, Stage: Executing, Cause: ErrClosed}, now, fx)
			fx.stopped.add(j)
		}
	}
}

// wait returns once every function has returned and every outcome is
// delivered. Call it after shut.
func (e *engine) wait() {
	e.obligations.Wait()
	e.Lock()
	defer e.Unlock()
	if e.stopGrace != nil {
		e.stopGrace()
	}
}
