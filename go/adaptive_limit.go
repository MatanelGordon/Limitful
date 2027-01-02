package limitful

import "time"

// How often a policy is asked, and how far its answers are followed. The
// shared design leaves these values open, so they are not options yet.
const (
	evaluateEvery = time.Second
	// raiseAfter is how many evaluations in a row must ask for more.
	raiseAfter = 10
	// overclockFor bounds the time above nominal, and cooldownFor is the time
	// that must pass before the next overclock.
	overclockFor = time.Minute
	cooldownFor  = time.Minute
)

// Reason codes of the controller itself. Policies add their own.
const (
	reasonCustom           = "custom" // the policy gave no reason
	reasonUnsafe           = "unsafe"
	reasonStale            = "stale"
	reasonSafetyFailed     = "safety-failed"
	reasonPolicyFailed     = "policy-failed"
	reasonClassifierFailed = "classifier-failed"
	reasonExpired          = "expired"
	reasonShutdown         = "shutdown"
	reasonCoolingDown      = "cooling-down"
	reasonNotSustained     = "not-sustained"
	reasonNoSuccess        = "no-success"
	reasonAboveCeiling     = "above-ceiling"
	reasonBelowMinimum     = "below-minimum"
)

// adaptiveLimit is the limit in force and the rules by which it moves: down at
// once, up only when that was asked for long enough, and above nominal only
// for a limited time. It has no lock, clock or timer.
type adaptiveLimit struct {
	minimum, nominal, ceiling int // minimum <= nominal <= ceiling

	effective int
	reason    string    // of the last move, or empty
	phaseEnds time.Time // of the current overclock, or of the cooldown after it
	loweredAt time.Time

	// The evaluations in a row that asked for more, and whether a job
	// succeeded meanwhile. Evaluations are counted instead of timed, so that a
	// clock that jumps cannot make one busy moment look sustained.
	asking    int
	succeeded bool
}

// capacityRequest is the outcome of one evaluation.
type capacityRequest struct {
	target int
	reason string
	// doubt is why nothing above nominal can be trusted now, or empty.
	doubt string
	// succeeded means that a job succeeded since the last evaluation.
	succeeded bool
}

func (l *adaptiveLimit) overclocked() bool { return l.effective > l.nominal }

// follow moves the limit toward the requested one as far as the rules allow.
// If it does not move although the request differs, follow returns why.
func (l *adaptiveLimit) follow(r capacityRequest, now time.Time) (refusal string) {
	l.boundTimes(now)
	highest, why := l.ceiling, reasonAboveCeiling
	switch inPhase := now.Before(l.phaseEnds); {
	case r.doubt != "":
		highest, why = l.nominal, r.doubt
	case l.overclocked() && !inPhase:
		highest, why = l.nominal, reasonExpired
	case !l.overclocked() && inPhase:
		highest, why = l.nominal, reasonCoolingDown
	}
	target := min(max(r.target, l.minimum), highest)
	reason := r.reason
	if r.target > highest || (r.doubt != "" && target == highest) {
		reason = why
	}
	switch {
	case target < l.effective:
		l.move(target, reason, now)
		return ""
	case target == l.effective:
		l.asking, l.succeeded = 0, false
		if r.target > highest {
			return why
		}
		if r.target < l.minimum {
			return reasonBelowMinimum
		}
		return ""
	}
	l.asking++
	l.succeeded = l.succeeded || r.succeeded
	if l.asking < raiseAfter {
		return reasonNotSustained
	}
	if target > l.nominal && !l.succeeded {
		return reasonNoSuccess
	}
	l.move(target, r.reason, now)
	return ""
}

// endOverclock returns an overclocked limit to nominal and restarts the count
// toward the next raise. It reports whether the limit moved.
func (l *adaptiveLimit) endOverclock(reason string, now time.Time) bool {
	l.asking, l.succeeded = 0, false
	if !l.overclocked() {
		return false
	}
	l.move(l.nominal, reason, now)
	return true
}

func (l *adaptiveLimit) move(target int, reason string, now time.Time) {
	wasOverclocked := l.overclocked()
	if target < l.effective {
		l.loweredAt = now
	}
	l.effective, l.reason = target, reason
	l.asking, l.succeeded = 0, false
	switch {
	case l.overclocked() && !wasOverclocked:
		l.phaseEnds = now.Add(overclockFor)
	case wasOverclocked && !l.overclocked():
		l.phaseEnds = now.Add(cooldownFor)
	}
}

// boundTimes keeps a clock that was set back from stretching a phase or from
// making every job look older than the last reduction.
func (l *adaptiveLimit) boundTimes(now time.Time) {
	longest := cooldownFor
	if l.overclocked() {
		longest = overclockFor
	}
	if latest := now.Add(longest); l.phaseEnds.After(latest) {
		l.phaseEnds = latest
	}
	if l.loweredAt.After(now) {
		l.loweredAt = now
	}
}
