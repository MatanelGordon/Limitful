package limitful

import "time"

// armExpiry bounds the time j spends in its current state by timeout, if
// positive, and by the job's own deadline. Expired jobs never start.
func (e *engine) armExpiry(j *job, timeout time.Duration, now time.Time) {
	j.expires = j.deadline
	if timeout > 0 {
		if at := now.Add(timeout); j.expires.IsZero() || at.Before(j.expires) {
			j.expires = at
		}
	}
	if j.expires.IsZero() {
		return
	}
	state := j.state
	j.stopExpiry = e.config.clock.AfterFunc(j.expires.Sub(now), func() { e.expire(j, state) })
}

func (e *engine) disarmExpiry(j *job) {
	if j.stopExpiry != nil {
		j.stopExpiry()
		j.stopExpiry = nil
	}
}

// expire settles j if it is still in the state the timer was armed for.
func (e *engine) expire(j *job, state jobState) {
	var fx effects
	e.Lock()
	now := e.config.clock.Now()
	if j.state == state {
		// The time limit is inclusive, and capacity that comes back with time
		// may do so at this very moment.
		e.pump(now, &fx)
	}
	if j.state == state || state == jobQueued && j.state == jobClaiming {
		stage := QueueWait
		if state == jobWaiting {
			stage = PreAdmission
		}
		e.withdraw(j)
		e.settle(j, jobFinished, &Error{Kind: ErrTimedOut, Stage: stage}, now, &fx)
		e.pump(now, &fx)
	}
	e.Unlock()
	fx.apply()
}

// armWake keeps at most one wake-up armed for the whole queue: at the time the
// job at the front becomes eligible, or none for the zero time.
func (e *engine) armWake(at, now time.Time) {
	if at.Equal(e.wake) {
		return
	}
	if e.stopWake != nil {
		e.stopWake()
		e.stopWake = nil
	}
	e.wake = at
	if !at.IsZero() {
		e.stopWake = e.config.clock.AfterFunc(at.Sub(now), func() { e.wakeUp(at) })
	}
}

// wakeUp looks at the queue again, unless another wake-up replaced this one.
func (e *engine) wakeUp(at time.Time) {
	var fx effects
	e.Lock()
	if at.Equal(e.wake) {
		e.wake, e.stopWake = time.Time{}, nil
		e.pump(e.config.clock.Now(), &fx)
	}
	e.Unlock()
	fx.apply()
}
