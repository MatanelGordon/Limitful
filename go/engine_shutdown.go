package limitful

import "time"

// shut begins the shutdown of every engine, or escalates a drain. It does not
// wait.
func (d *domain) shut(mode ShutdownMode) {
	var fx effects
	d.Lock()
	grace := d.config.gracefulShutdown
	if !d.closing {
		d.closing = true
		for e := range d.engines {
			e.closeDoors(&fx)
		}
		if grace > 0 && d.load.Queued+d.load.InFlight > 0 {
			d.stopGrace = d.config.clock.AfterFunc(grace, d.endGrace)
		}
	}
	if mode == CancelPending {
		for e := range d.engines {
			now := e.config.clock.Now()
			e.cancelQueued(now, &fx)
			if grace == 0 {
				e.stopRunning(now, &fx)
			}
		}
	}
	d.Unlock()
	fx.apply()
}

// endGrace stops everything that is left when the graceful period is over.
func (d *domain) endGrace() {
	var fx effects
	d.Lock()
	for e := range d.engines {
		now := e.config.clock.Now()
		e.cancelQueued(now, &fx)
		e.stopRunning(now, &fx)
	}
	d.Unlock()
	fx.apply()
}

// closeDoors turns away the callers outside the queue and ends the sampling.
func (e *engine) closeDoors(fx *effects) {
	now := e.config.clock.Now()
	for j := e.waiting.first; j != nil; j = e.waiting.first {
		e.withdraw(j)
		e.settle(j, jobFinished, &Error{Kind: ErrClosed}, now, fx)
	}
	if e.sampler != nil {
		e.sampler.stop()
	}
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
	e.pump(now, fx)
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
func (d *domain) wait() {
	d.obligations.Wait()
	d.Lock()
	defer d.Unlock()
	if d.stopGrace != nil {
		d.stopGrace()
	}
}
