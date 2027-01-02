package limitful

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"
)

// adaptiveOwner is a controller whose limit an [adaptation] moves. Its methods
// are called without any lock of the adaptation, and may take the owner's own.
type adaptiveOwner interface {
	// adaptiveLoad returns the demand now. Work that may already start must
	// not show up as queued.
	adaptiveLoad() adaptiveLoad
	// adaptiveResize makes the owner enforce adaptation.effective. The owner
	// must read that under its own lock: then the last of several concurrent
	// calls always applies the newest limit.
	adaptiveResize()
	// emit delivers an event to the owner's listeners.
	emit(Event)
}

// adaptiveLoad is the demand on an owner at one instant.
type adaptiveLoad struct {
	used   int  // capacity taken, in the units of the limit
	queued int  // jobs waiting to start, inside or outside the queue
	busy   bool // a job is waiting or has not returned
}

// adaptation runs the [AdaptiveCapacityPolicy] of one owner: it collects
// outcomes, asks the policy at each interval, applies what [adaptiveLimit]
// allows and emits the events.
//
// One timer drives it, and only while the owner has work or the limit has yet
// to settle. A second one ends an overclock, because a function of the caller
// may hold up the evaluations. The policy, the classifier and the safety
// function never run under a lock. An owner may hold its own lock when it calls
// a method, except for finished, stop and end, which run caller code.
type adaptation struct {
	policy   AdaptiveCapacityPolicy
	classify func(error) OutcomeClass
	safety   func() (safe, fresh bool)
	clock    Clock
	owner    adaptiveOwner
	advice   []ConfigWarning
	// retire, if set, is called without a lock before every evaluation. It may
	// abandon the adaptation because nobody needs the limit any more.
	retire func()

	evaluations sync.WaitGroup // grows only under mu and before closed

	mu     sync.Mutex // guards the fields below
	limit  adaptiveLimit
	window adaptiveWindow
	// active means that a timer is armed or an evaluation is running, and
	// touched that work arrived since the last evaluation began.
	active, touched bool
	stopTimer       func() bool
	stopExpiry      func() bool // set while overclocked
	patience        time.Time   // end of settling for an owner without work, or zero
	closed          bool
}

// adaptiveWindow is what happened since the last evaluation.
type adaptiveWindow struct {
	since      time.Time
	completed  int // without cancelled, [CallerError] and [Ignore] outcomes
	succeeded  int
	throttled  int
	overloaded int
	blind      bool // an outcome could not be classified
}

// checkAdaptive refuses options that do nothing without a policy, and a policy
// on a shared limit: instances that overclock on their own would multiply it.
func (c *config) checkAdaptive() error {
	if c.adaptive != nil && c.scope != nil {
		return invalid("WithAdaptive", "cannot be combined with WithSynchronization")
	}
	for _, name := range []string{"WithClassify", "WithSafety"} {
		if c.has(name) && c.adaptive == nil {
			return invalid(name, "needs WithAdaptive")
		}
	}
	return nil
}

// newAdaptation returns an adaptation of owner that follows plan. Nothing runs
// before begin, and the owner starts with the limit that effective returns.
func newAdaptation(plan *adaptivePlan, clock Clock, owner adaptiveOwner) *adaptation {
	return &adaptation{
		policy:   plan.config.adaptive,
		classify: plan.config.classify,
		safety:   plan.config.safety,
		clock:    clock,
		owner:    owner,
		advice:   plan.warnings,
		limit:    adaptiveLimit{minimum: 1, nominal: plan.nominal, ceiling: plan.ceiling, effective: plan.nominal},
	}
}

// warnings returns what the policy's check found.
func (a *adaptation) warnings() []ConfigWarning { return slices.Clone(a.advice) }

// effective returns the limit to enforce now.
func (a *adaptation) effective() int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.limit.effective
}

// snapshot describes the limit.
func (a *adaptation) snapshot() CapacitySnapshot {
	a.mu.Lock()
	defer a.mu.Unlock()
	return CapacitySnapshot{
		Nominal:   a.limit.nominal,
		Effective: a.limit.effective,
		Minimum:   a.limit.minimum,
		Maximum:   a.limit.ceiling,
		Reason:    a.limit.reason,
	}
}

// begin is called for every job that the owner takes in, under the owner's lock:
// an evaluation then sees the job or comes before this call. It starts the
// evaluations unless they are going on already.
func (a *adaptation) begin() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.touched = true
	a.patience = time.Time{}
	if a.active || a.closed {
		return
	}
	a.active = true
	a.window = adaptiveWindow{since: a.clock.Now()}
	a.arm()
}

func (a *adaptation) arm() { a.stopTimer = a.clock.AfterFunc(evaluateEvery, a.evaluate) }

// finished takes the outcome of a job that ran: nil, or the error its caller
// gets. startedAt is when it started. Call it without a lock, and deferred:
// the classifier is caller code and may even end the goroutine.
func (a *adaptation) finished(startedAt time.Time, err error) {
	if saysCancelled(err) {
		return
	}
	a.mu.Lock()
	closed := a.closed
	a.mu.Unlock()
	if closed {
		return
	}
	class, failure := TransientFailure, errGoexit
	defer func() { a.count(startedAt, class, failure) }()
	class, failure = a.classOf(err)
}

// saysCancelled reports whether a job was cancelled. The outermost decision by
// Limitful counts: a timeout also wraps a context error.
func saysCancelled(err error) bool {
	if refusal, ok := errors.AsType[*Error](err); ok {
		return errors.Is(refusal.Kind, ErrCancelled)
	}
	return errors.Is(err, context.Canceled)
}

func (a *adaptation) classOf(err error) (class OutcomeClass, failure error) {
	switch {
	case err == nil:
		return Success, nil
	case a.classify == nil:
		return TransientFailure, nil
	}
	failure = protect(func() error { class = a.classify(err); return nil })
	if failure == nil && (class < Success || class > Ignore) {
		failure = &Error{Kind: ErrContractViolation, Cause: fmt.Errorf("WithClassify: %d is not an OutcomeClass", class)}
	}
	return class, failure
}

// count adds one outcome to the window. A classifier that failed may have
// missed a refusal, so it ends an overclock at once.
func (a *adaptation) count(startedAt time.Time, class OutcomeClass, failure error) {
	a.mu.Lock()
	if failure != nil {
		a.window.blind = true
		previous := a.limit.effective
		a.limit.endOverclock(reasonClassifierFailed, a.clock.Now())
		change, moved := a.settle(previous)
		a.mu.Unlock()
		a.publish(moved, Event{Kind: Failed, Reason: "classifier", Err: failure}, change)
		return
	}
	defer a.mu.Unlock()
	// A job that started before the last reduction met the higher limit. Its
	// refusal has been answered and must not lower the limit again.
	answered := startedAt.Before(a.limit.loweredAt)
	switch class {
	case CallerError, Ignore:
		return
	case Success:
		a.window.succeeded++
	case Throttled:
		if !answered {
			a.window.throttled++
		}
	case Overloaded:
		if !answered {
			a.window.overloaded++
		}
	}
	a.window.completed++
}

// verdict is what the caller's functions said in one evaluation.
type verdict struct {
	window      adaptiveWindow
	safe, fresh bool
	safetyErr   error
	proposal    CapacityProposal
	policyErr   error
}

// evaluate is the timer's function.
func (a *adaptation) evaluate() {
	if a.retire != nil {
		a.retire()
	}
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return
	}
	a.evaluations.Add(1)
	a.touched = false
	a.mu.Unlock()
	defer a.evaluations.Done()

	// The steps below are deferred, and every failure is assumed until it did
	// not happen, because runtime.Goexit skips everything else. Even the owner
	// calls an observer when it starts jobs that are due.
	busy, seen := true, 0
	defer func() { a.rearm(busy, seen) }()
	load := a.owner.adaptiveLoad()
	window, o := a.observe(load)
	busy, seen = load.busy, o.Effective
	v := verdict{
		window: window, safe: true, fresh: true,
		proposal: CapacityProposal{Target: o.Nominal, Reason: reasonPolicyFailed},
	}
	defer func() { a.conclude(v) }()
	if a.safety != nil {
		v.safetyErr = errGoexit
		v.safetyErr = protect(func() error { v.safe, v.fresh = a.safety(); return nil })
		if v.safetyErr != nil {
			v.safe, v.fresh = false, false
		}
		o.Safe, o.Fresh = v.safe, v.fresh
	}
	v.policyErr = errGoexit
	v.policyErr = protect(func() error { v.proposal = a.policy.Propose(o); return nil })
}

// observe closes the window and describes it.
func (a *adaptation) observe(load adaptiveLoad) (adaptiveWindow, Observation) {
	a.mu.Lock()
	defer a.mu.Unlock()
	now := a.clock.Now()
	w := a.window
	a.window = adaptiveWindow{since: now}
	interval := now.Sub(w.since)
	return w, Observation{
		Nominal:     a.limit.nominal,
		Effective:   a.limit.effective,
		Minimum:     a.limit.minimum,
		Maximum:     a.limit.ceiling,
		Queued:      load.queued,
		Throttled:   w.throttled,
		Overloaded:  w.overloaded,
		Utilization: min(float64(load.used)/float64(a.limit.effective), 1),
		Throughput:  float64(w.completed) / interval.Seconds(),
		Interval:    interval,
		Safe:        true,
		Fresh:       true,
	}
}

// conclude applies a verdict and reports it.
func (a *adaptation) conclude(v verdict) {
	var events []Event
	if v.safetyErr != nil {
		events = append(events, Event{Kind: Failed, Reason: "safety", Err: v.safetyErr})
	}
	if v.policyErr != nil {
		events = append(events, Event{Kind: Failed, Reason: "policy", Err: v.policyErr})
	}
	if v.proposal.Reason == "" {
		v.proposal.Reason = reasonCustom
	}

	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		a.publish(false, events...)
		return
	}
	request := capacityRequest{
		target:    v.proposal.Target,
		reason:    v.proposal.Reason,
		doubt:     v.doubt(a.window.blind),
		succeeded: v.window.succeeded > 0,
	}
	previous := a.limit.effective
	refusal := a.limit.follow(request, a.clock.Now())
	change, moved := a.settle(previous)
	switch {
	case moved:
		events = append(events, change)
	case refusal != "":
		events = append(events, Event{Kind: CapacityRejected, Desired: request.target, Current: previous, Reason: refusal})
	}
	a.mu.Unlock()
	a.publish(moved, events...)
}

// doubt returns why the evidence does not allow a limit above nominal, or an
// empty string. An outcome may also have failed to classify since the window
// was closed.
func (v *verdict) doubt(blind bool) string {
	switch {
	case v.safetyErr != nil:
		return reasonSafetyFailed
	case !v.fresh:
		return reasonStale
	case !v.safe:
		return reasonUnsafe
	case v.window.blind || blind:
		return reasonClassifierFailed
	}
	return ""
}

// settle ends a step that may have moved the limit away from previous. It sets
// or stops the timer of an overclock and describes the move. The lock is held.
func (a *adaptation) settle(previous int) (change Event, moved bool) {
	switch overclocked := a.limit.overclocked(); {
	case overclocked && a.stopExpiry == nil:
		a.stopExpiry = a.clock.AfterFunc(overclockFor, a.expire)
	case !overclocked && a.stopExpiry != nil:
		a.stopExpiry()
		a.stopExpiry = nil
	}
	change = Event{Kind: CapacityChanged, Previous: previous, Current: a.limit.effective, Reason: a.limit.reason}
	return change, a.limit.effective != previous
}

// expire is the function of the overclock's timer. If the overclock ended just
// before, the cooldown makes sure that there is no new one yet.
func (a *adaptation) expire() {
	a.mu.Lock()
	if a.closed {
		a.mu.Unlock()
		return
	}
	a.evaluations.Add(1) // stop waits for the events below too
	defer a.evaluations.Done()
	previous := a.limit.effective
	a.limit.endOverclock(reasonExpired, a.clock.Now())
	change, moved := a.settle(previous)
	a.mu.Unlock()
	a.publish(moved, change)
}

// publish lets the owner enforce a limit that moved and emits the events. A
// change that did not happen is left out. No lock is held.
func (a *adaptation) publish(moved bool, events ...Event) {
	if moved {
		a.owner.adaptiveResize()
	}
	for _, e := range events {
		if moved || e.Kind != CapacityChanged {
			a.owner.emit(e)
		}
	}
}

// rearm schedules the next evaluation unless the owner was idle and the limit
// has settled. It has not if it moved since the policy saw it: the limit would
// then stay where a passing signal put it for as long as the owner is idle.
func (a *adaptation) rearm(busy bool, seen int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.closed {
		return
	}
	if busy || a.touched || a.limit.effective != seen || a.limit.asking > 0 || a.limit.overclocked() {
		a.arm()
		return
	}
	a.active = false
}

// stop ends the adaptation and any overclock, and returns once neither timer's
// function is running. Later calls of the other methods change nothing. Call it
// without a lock and before the hub closes, never from a function of the caller.
func (a *adaptation) stop() {
	defer a.evaluations.Wait()
	a.end()
}

// end is stop without the wait.
func (a *adaptation) end() {
	a.mu.Lock()
	a.close()
	previous := a.limit.effective
	a.limit.endOverclock(reasonShutdown, a.clock.Now())
	change, moved := a.settle(previous)
	a.mu.Unlock()
	a.publish(moved, change)
}

// close makes sure that no evaluation starts any more. The lock is held.
func (a *adaptation) close() {
	a.closed = true
	if a.stopTimer != nil {
		a.stopTimer()
	}
}

// abandon is end for an owner that is gone: nobody has to enforce its limit or
// hear of it.
func (a *adaptation) abandon() {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.close()
	if a.stopExpiry != nil {
		a.stopExpiry()
		a.stopExpiry = nil
	}
}

// settleFor is how long an owner without work is kept for the sake of a limit
// that still moves. A limit that was lowered usually needs twelve seconds to
// return.
const settleFor = 5 * time.Minute

// settling reports whether the limit of an owner without work still moves, for
// at most settleFor from the first time this is asked: a policy may also never
// settle, or block. A new job starts that over.
func (a *adaptation) settling(now time.Time) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.active && a.patience.IsZero() {
		a.patience = now.Add(settleFor)
	}
	return a.active && now.Before(a.patience)
}
