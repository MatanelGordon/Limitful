package limitful

import (
	"context"
	"errors"
	"sync/atomic"
	"time"
)

// RateController runs at most a fixed number of jobs at once and keeps the
// others in a bounded queue. It limits concurrency, not starts per second, and
// never retries. Create one with [NewRateController] and share it: it is safe
// for concurrent use.
type RateController struct {
	engine     *engine
	slots      *slots        // the engine's gate, guarded by its lock
	adaptation *adaptation   // nil without WithAdaptive
	shared     *coordination // nil without WithSynchronization
	hub        *eventHub
	closing    atomic.Bool
	done       chan struct{}
}

var _ JobController = (*RateController)(nil)

// NewRateController returns a controller that runs at most concurrency jobs at
// once. Nothing runs in the background before the first submission.
//
// [WithAdaptive] and [WithSample] may each lower the limit below concurrency.
// With both, the lower of their two numbers is in force.
//
// With [WithSynchronization], all controllers on the same scope run at most
// concurrency jobs together. Every start then waits for the scope's answer, and
// meanwhile its job counts as queued. While the scope is degraded, the
// controller goes on with its own part of the limit. If the scope fails
// altogether, for example because its provider was closed first, the controller
// goes on with its own limit and reports a [Failed] event for each such start.
//
// The error matches [ErrInvalidConfig] when concurrency is not positive, an
// option has an invalid value, options contradict each other, or the scope
// lacks a capability that the limit needs. A setup that works but makes no sense
// is reported by [RateController.Warnings].
func NewRateController(concurrency int, options ...RateOption) (*RateController, error) {
	if concurrency <= 0 {
		return nil, invalid("concurrency", "must be positive, got %d", concurrency)
	}
	c, err := resolve(options, RateOption.rateOption)
	if err != nil {
		return nil, err
	}
	if err := errors.Join(c.checkOverflow(), c.checkSampling(), c.checkAdaptive(), c.checkCoordination("RateController", rateNeeds)); err != nil {
		return nil, err
	}
	hub := newEventHub(nextID("rate"), c.clock, c.observer)
	gate := &slots{limit: concurrency}
	controller := &RateController{
		engine: newEngine(newDomain(c), gate, c, hub, ""),
		slots:  gate,
		hub:    hub,
		done:   make(chan struct{}),
	}
	if c.adaptive != nil {
		a, err := newAdaptation(c, concurrency, hub, controller)
		if err != nil {
			return nil, err
		}
		controller.adaptation, controller.engine.adaptation, gate.adaptation = a, a, a
	}
	if c.scope != nil {
		controller.shared = controller.engine.coordinate(c.scope, SynchronizationClaim{Limit: concurrency})
	}
	return controller, nil
}

// checkOverflow refuses waiting-room options that contradict the policy.
func (c *config) checkOverflow() error {
	switch {
	case c.overflow == Wait && !c.has("WithMaxWaiting"):
		return invalid("WithOverflow", "Wait needs WithMaxWaiting; UnboundedWait goes without a bound")
	case c.overflow != Wait && c.has("WithMaxWaiting"):
		return invalid("WithMaxWaiting", "needs WithOverflow(Wait), got %v", c.overflow)
	case c.overflow == Reject && c.has("WithPreAdmissionTimeout"):
		return invalid("WithPreAdmissionTimeout", "needs WithOverflow(Wait) or WithOverflow(UnboundedWait)")
	}
	return nil
}

// checkSampling refuses sampling settings that no sampler would use.
func (c *config) checkSampling() error {
	for _, name := range []string{"WithSampleInterval", "WithMaxScalingDelta"} {
		if c.has(name) && c.sample == nil {
			return invalid(name, "needs WithSample")
		}
	}
	return nil
}

// Do runs fn on its own goroutine once one of the controller's slots is free,
// and blocks until it has an outcome. The context passed to fn ends with ctx,
// with [WithExecutionTimeout], or when a shutdown stops running work.
//
// Do returns nil when fn does, and a [*TaskError] when fn fails or panics.
// Otherwise it returns an [*Error] of one of these categories:
//
//   - [ErrQueueFull] or [ErrWaitingRoomFull]: there is no room.
//   - [ErrTimedOut]: a configured timeout expired at the error's Stage.
//   - [ErrCancelled]: ctx ended, or a shutdown cancelled the job.
//   - [ErrClosed]: the controller is shutting down.
//   - [ErrInvalidConfig]: ctx or fn is nil.
//
// The stage of a timeout or cancellation says whether fn is used. At
// [PreAdmission], [QueueWait] and [Queued] it is never called. At [Execution]
// and [Executing] it is called exactly once. Do does not wait for it after a
// cancellation, so at Executing fn may still be running, or may not have been
// entered yet and then finds its context ended. Its slot stays taken until it
// returns.
func (c *RateController) Do(ctx context.Context, fn func(context.Context) error) error {
	return c.submit(ctx, submission{fn: fn})
}

// DoWith is [RateController.Do] with options for this one job. It can also
// return an [*Error] of category [ErrInvalidJobOptions], for any Cost, or
// [ErrDeadlineUnreachable], for a Deadline that has passed. A Deadline that
// passes later, while the job waits, is an [ErrTimedOut].
func (c *RateController) DoWith(ctx context.Context, job JobOptions, fn func(context.Context) error) error {
	return c.submit(ctx, submission{options: job, fn: fn})
}

func (c *RateController) submit(ctx context.Context, s submission) error {
	if c.adaptation != nil {
		c.adaptation.begin()
	}
	if c.shared != nil {
		c.shared.begin()
	}
	return c.engine.do(ctx, s)
}

func (c *RateController) emit(e Event) { c.hub.emit(e) }

// CanStartNow reports whether a job with these options would start at once. It
// reserves nothing: the answer may be stale when it arrives, and two callers
// may both hear yes. With [WithSynchronization] it knows only this controller's
// side, and the scope may still deny the job.
func (c *RateController) CanStartNow(job JobOptions) bool {
	_, ok := c.engine.canStart(job)
	return ok
}

// EstimatedStartAt returns the current time, as a computed estimate, when the
// job would start at once. Otherwise it reports false: a slot frees when
// running work finishes, which the controller cannot know. It always reports
// false with [WithSynchronization], because others may take the slot.
func (c *RateController) EstimatedStartAt(job JobOptions) (StartEstimate, bool) {
	now, ok := c.engine.canStart(job)
	if !ok || c.shared != nil {
		return StartEstimate{}, false
	}
	return StartEstimate{At: now, Kind: EstimateComputed}, true
}

// Warnings returns what the check of the [WithAdaptive] policy found at
// construction: settings that work but make no sense together. Limitful does
// not log them, so read them at startup.
func (c *RateController) Warnings() []ConfigWarning {
	if c.adaptation == nil {
		return nil
	}
	return c.adaptation.warnings()
}

// adaptiveLoad implements [adaptiveOwner].
func (c *RateController) adaptiveLoad() adaptiveLoad {
	c.engine.Lock()
	defer c.engine.Unlock()
	now := c.engine.snapshot()
	queued := now.Queued + now.Waiting
	return adaptiveLoad{used: c.slots.taken, queued: queued, busy: queued+now.InFlight > 0}
}

// adaptiveResize implements [adaptiveOwner]. The gate reads the new limit
// itself, so all that is left is to start the jobs that now fit.
func (c *RateController) adaptiveResize() {
	var fx effects
	c.engine.Lock()
	c.engine.pump(c.engine.config.clock.Now(), &fx)
	c.engine.Unlock()
	fx.apply()
}

// Snapshot returns the controller's state now.
func (c *RateController) Snapshot() RateSnapshot {
	c.engine.Lock()
	defer c.engine.Unlock()
	snapshot := RateSnapshot{QueueSnapshot: c.engine.snapshot()}
	if c.engine.sampler != nil {
		snapshot.WorkerSnapshot = c.engine.sampler.snapshot()
	} else {
		snapshot.WorkerSnapshot = c.slots.snapshot()
	}
	return snapshot
}

// Subscribe returns a stream of the controller's events that holds up to
// buffer undelivered ones. Further events are dropped and counted, so a slow
// receiver never delays a job. Stop the subscription when done.
func (c *RateController) Subscribe(buffer int) *Subscription { return c.hub.subscribe(buffer) }

// Close refuses new jobs and returns once every running function has returned.
// Callers waiting outside a full queue get [ErrClosed]. [Drain] first runs the
// queued jobs, without a time limit. [CancelPending] cancels them, and cancels
// the contexts of running jobs at once. [WithGracefulShutdownPeriod] gives
// running jobs time in both modes. When it is over, their contexts end and the
// jobs that a drain has not started are cancelled.
//
// Close may be called again: CancelPending cuts a drain in progress short, and
// every call returns when the one shutdown is over. Do not call it from a job
// of the same controller, or from its observer, sampler, policy, classifier or
// safety function: it waits for them.
func (c *RateController) Close(mode ShutdownMode) {
	// The steps are deferred, because shut and stop call the observer, which may
	// leave through runtime.Goexit.
	defer c.finish()
	c.engine.shut(mode)
}

// finish waits for the end of the shutdown and, in the first call, brings it
// about. It is not a sync.Once: a goroutine that waits for one counts as
// running in a testing/synctest bubble, so a test with two closers would hang.
func (c *RateController) finish() {
	if !c.closing.CompareAndSwap(false, true) {
		<-c.done
		return
	}
	defer func() {
		// Deferred, because the scope is caller code too.
		defer close(c.done)
		defer c.hub.close()
		c.engine.wait()
		if c.shared != nil {
			c.shared.end()
		}
	}()
	if c.adaptation != nil {
		c.adaptation.stop()
	}
}

// Done returns a channel that is closed when [RateController.Close] has
// finished.
func (c *RateController) Done() <-chan struct{} { return c.done }

// slots is the gate of a concurrency limit: a job holds one slot while its
// function runs.
type slots struct {
	limit      int         // without the policy
	adaptation *adaptation // holds the policy's limit, or nil
	taken      int
}

// inForce returns the lower of the two limits.
func (s *slots) inForce() int {
	if s.adaptation == nil {
		return s.limit
	}
	return min(s.limit, s.adaptation.effective())
}

func (s *slots) price(requested *int) (int, error) {
	if requested != nil {
		return 0, errors.New("a concurrency limit accepts no Cost: every job takes one slot")
	}
	return 1, nil
}

func (s *slots) check(time.Time, int) eligibility {
	return eligibility{ready: s.taken < s.inForce()}
}

func (s *slots) take(time.Time, int)    { s.taken++ }
func (s *slots) release(time.Time, int) { s.taken-- }

// snapshot describes a limit that no sampler adjusts.
func (s *slots) snapshot() WorkerSnapshot {
	snapshot := s.adapt(WorkerSnapshot{CapacitySnapshot: CapacitySnapshot{
		Nominal: s.limit, Effective: s.limit, Minimum: 1, Maximum: s.limit,
	}})
	snapshot.DesiredWorkers = snapshot.Workers
	return snapshot
}

// adapt completes a snapshot that knows nothing of the policy.
func (s *slots) adapt(snapshot WorkerSnapshot) WorkerSnapshot {
	if s.adaptation != nil {
		policy := s.adaptation.snapshot()
		snapshot.Nominal = policy.Nominal
		if policy.Effective < snapshot.Effective || snapshot.Reason == "" {
			snapshot.Reason = policy.Reason
		}
		snapshot.Effective = min(snapshot.Effective, policy.Effective)
	}
	snapshot.Workers = snapshot.Effective
	return snapshot
}
