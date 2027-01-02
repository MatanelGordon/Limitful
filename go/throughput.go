package limitful

import (
	"context"
	"errors"
	"sync/atomic"
	"time"
)

// ThroughputController limits when jobs may start: each start spends credits
// from a rate, and a job that finds too few left waits in a bounded queue. It
// does not limit how many jobs run at once, and never retries. Create one with
// [NewThroughputController] and share it: it is safe for concurrent use.
type ThroughputController struct {
	engine     *engine
	credits    *credits // the engine's gate, guarded by its lock
	limit      int
	adaptation *adaptation   // nil without WithAdaptive
	shared     *coordination // nil without WithSynchronization
	hub        *eventHub
	closing    atomic.Bool
	done       chan struct{}
}

var _ JobController = (*ThroughputController)(nil)

// ThroughputSnapshot is the state of a [ThroughputController] at one instant.
type ThroughputSnapshot struct {
	QueueSnapshot
	// CapacitySnapshot describes the rate in force, in credits per period.
	CapacitySnapshot
	// CreditsLeft is the highest cost that the strategy and the quota cover now.
	// A job may still have to wait for its distance to the last start. With
	// [WithSynchronization] it counts only the starts of this controller, like the
	// Current of a [CreditsSpent] event, so there may be less.
	CreditsLeft int
	// QuotaBalance is the balance of [WithQuota], or zero without a quota.
	QuotaBalance int
}

// NewThroughputController returns a controller that starts at most limit
// credits of work per period, counted the way strategy says. A job costs one
// credit unless its [JobOptions] Cost says otherwise. Windows and quota
// intervals are counted from now. Nothing runs in the background before the
// first submission.
//
// With [WithSynchronization], all controllers on the same scope start at most
// limit credits of work per period together, and the scope's clock counts the
// windows. Every start waits for the scope's answer, and meanwhile its job
// counts as queued. While the scope is degraded, the controller goes on with its
// own part of the rate. If the scope fails altogether, for example because its
// provider was closed first, the controller goes on with the whole rate for
// itself and reports a [Failed] event for each answer that it does not get.
//
// The error matches [ErrInvalidConfig] when limit or per is not positive, the
// strategy is missing, an option has an invalid value, options contradict each
// other, or the scope lacks a capability that the rate needs. A claim on a scope
// carries nothing but the rate, so [WithAdaptive], [WithQuota], [WithSmooth] and
// [WithMinimumStartSpacing] contradict [WithSynchronization]. A setup that works
// but makes no sense is reported by [ThroughputController.Warnings].
//
// [WithAdaptive] may lower the rate below limit. A job that costs more than a
// lowered rate allows then starts when its window is empty, so that it never
// holds up the queue for good.
func NewThroughputController(limit int, per time.Duration, strategy ThroughputStrategy, options ...ThroughputOption) (*ThroughputController, error) {
	c, err := resolve(options, ThroughputOption.throughputOption)
	if err != nil {
		return nil, err
	}
	if err := errors.Join(c.checkOverflow(), c.checkShared(), c.checkAdaptive(), c.checkCoordination("ThroughputController", throughputNeeds)); err != nil {
		return nil, err
	}
	now := c.clock.Now()
	gate, err := newThroughputGate(limit, per, strategy, c, now)
	if err != nil {
		return nil, err
	}
	hub := newEventHub(nextID("throughput"), c.clock, c.observer)
	controller := &ThroughputController{
		engine:  newEngine(newDomain(c), gate, c, hub, ""),
		credits: gate,
		limit:   limit,
		hub:     hub,
		done:    make(chan struct{}),
	}
	if c.adaptive != nil {
		a, err := newAdaptation(c, limit, hub, controller)
		if err != nil {
			return nil, err
		}
		controller.adaptation, controller.engine.adaptation = a, a
		gate.resize(now, a.effective())
	}
	if c.scope != nil {
		controller.shared = controller.engine.coordinate(c.scope, SynchronizationClaim{Limit: limit, Per: per, Strategy: strategy})
	}
	return controller, nil
}

// checkShared refuses throughput options that a [SynchronizationClaim] cannot
// carry, so that other instances would not follow them.
func (c *config) checkShared() error {
	name := ""
	switch {
	case c.scope == nil:
		return nil
	case c.smooth:
		name = "WithSmooth"
	case c.minimumStartSpacing > 0:
		name = "WithMinimumStartSpacing"
	case c.quota.kind != 0:
		name = "WithQuota"
	default:
		return nil
	}
	return invalid(name, "cannot be shared, so it does not work with WithSynchronization")
}

// Do runs fn on its own goroutine once the rate allows it to start, and blocks
// until it has an outcome. The start spends one credit, which neither a failure
// nor a cancellation gives back. The context passed to fn ends with ctx, with
// [WithExecutionTimeout], or when a shutdown stops running work.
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
// [PreAdmission], [QueueWait] and [Queued] it is never called, and the job has
// spent nothing. At [Execution] and [Executing] it is called exactly once. Do
// does not wait for it after a cancellation, so at Executing fn may still be
// running, or may not have been entered yet and then finds its context ended.
func (c *ThroughputController) Do(ctx context.Context, fn func(context.Context) error) error {
	return c.submit(ctx, submission{fn: fn})
}

// DoWith is [ThroughputController.Do] with options for this one job. A job that
// costs more than is left waits for its credits, and the jobs behind it wait
// too, however little they cost.
//
// It can also return an [*Error] of category [ErrInvalidJobOptions], for a Cost
// that is not positive or that could never be available at once, or
// [ErrDeadlineUnreachable], for a Deadline that the rate provably cannot meet.
// That proof leaves out the queue and the quota, because queued jobs may be
// cancelled and credits added. With [WithSynchronization] nothing is proved
// beyond a Deadline that has passed. A Deadline that passes while the job waits
// is an [ErrTimedOut].
func (c *ThroughputController) DoWith(ctx context.Context, job JobOptions, fn func(context.Context) error) error {
	return c.submit(ctx, submission{options: job, fn: fn})
}

func (c *ThroughputController) submit(ctx context.Context, s submission) error {
	if c.adaptation != nil {
		c.adaptation.begin()
	}
	if c.shared != nil {
		c.shared.begin()
	}
	return c.engine.do(ctx, s)
}

func (c *ThroughputController) emit(e Event) { c.hub.emit(e) }

// AdjustQuota adds delta credits to the balance of [WithQuota], or takes -delta
// away, and starts the queued jobs that this allows. It works until a shutdown
// is over, because a drain may need it.
//
// An addition stops at the capacity of a [RefillQuota] or [ResetQuota], and what
// does not fit is lost without an error. The Previous and Current of the
// [QuotaAdjusted] event tell how much was added; there is none if nothing was.
//
// The error matches [ErrInvalidConfig] when there is no quota, and also when the
// balance is smaller than what should be taken away. The second may happen to a
// correct program, because jobs spend the balance meanwhile. The error matches
// [ErrClosed] after the shutdown. In each case the balance is unchanged.
func (c *ThroughputController) AdjustQuota(delta int) error {
	select {
	case <-c.done:
		return &Error{Kind: ErrClosed}
	default:
	}
	quota := c.credits.quota
	if quota == nil {
		return invalid("AdjustQuota", "needs WithQuota")
	}
	var fx effects
	e := c.engine
	e.Lock()
	now := e.clock.Now()
	previous, current, err := c.credits.adjust(now, delta)
	if err == nil {
		e.pump(now, &fx)
	}
	e.Unlock()
	if err != nil {
		return invalid("AdjustQuota", "%w", err)
	}
	fx.apply()
	if previous != current {
		c.hub.emit(Event{Kind: QuotaAdjusted, Previous: previous, Current: current})
	}
	return nil
}

// Warnings returns what the check of the [WithAdaptive] policy found at
// construction: settings that work but make no sense together. Limitful does
// not log them, so read them at startup.
func (c *ThroughputController) Warnings() []ConfigWarning {
	if c.adaptation == nil {
		return nil
	}
	return c.adaptation.warnings()
}

// adaptiveLoad implements [adaptiveOwner]. It first starts what may start by
// now: an evaluation may come at the instant at which a window begins.
func (c *ThroughputController) adaptiveLoad() adaptiveLoad {
	var fx effects
	e := c.engine
	e.Lock()
	now := e.clock.Now()
	e.pump(now, &fx)
	front := 0
	if j := e.queue.next(); j != nil {
		front = j.cost
	}
	state := e.snapshot()
	queued := state.Queued + state.Waiting
	load := adaptiveLoad{used: c.credits.inUse(now, front), queued: queued, busy: queued+state.InFlight > 0}
	e.Unlock()
	fx.apply()
	return load
}

// adaptiveResize implements [adaptiveOwner].
func (c *ThroughputController) adaptiveResize() {
	var fx effects
	e := c.engine
	e.Lock()
	now := e.clock.Now()
	c.credits.resize(now, c.adaptation.effective())
	e.pump(now, &fx)
	e.Unlock()
	fx.apply()
}

// Snapshot returns the controller's state now.
func (c *ThroughputController) Snapshot() ThroughputSnapshot {
	c.engine.Lock()
	defer c.engine.Unlock()
	capacity := CapacitySnapshot{Nominal: c.limit, Effective: c.limit, Minimum: 1, Maximum: c.limit}
	if c.adaptation != nil {
		capacity = c.adaptation.snapshot()
	}
	snapshot := ThroughputSnapshot{
		QueueSnapshot:    c.engine.snapshot(),
		CapacitySnapshot: capacity,
		CreditsLeft:      c.credits.left(c.engine.clock.Now()),
	}
	if quota := c.credits.quota; quota != nil {
		snapshot.QuotaBalance = quota.stored // left has brought it up to date
	}
	return snapshot
}

// Subscribe returns a stream of the controller's events that holds up to
// buffer undelivered ones. Further events are dropped and counted, so a slow
// receiver never delays a job. Stop the subscription when done.
func (c *ThroughputController) Subscribe(buffer int) *Subscription { return c.hub.subscribe(buffer) }

// Close refuses new jobs and returns once every running function has returned.
// Callers waiting outside a full queue get [ErrClosed]. [Drain] first runs the
// queued jobs, no faster than the rate and the quota allow: with an empty
// [ManualQuota] it waits for [ThroughputController.AdjustQuota].
// [CancelPending] cancels them, and cancels the contexts of running jobs at
// once unless [WithGracefulShutdownPeriod] gives them time.
//
// Close may be called again: CancelPending cuts a drain in progress short, and
// every call returns when the one shutdown is over. Do not call it from a job
// of the same controller, or from its observer, policy, classifier or safety
// function: it waits for them.
func (c *ThroughputController) Close(mode ShutdownMode) {
	// The steps are deferred, because shut and stop call the observer, which may
	// leave through runtime.Goexit.
	defer c.finish()
	c.engine.shut(mode)
}

// finish waits for the end of the shutdown and, in the first call, brings it
// about. It is not a sync.Once, for the reason given at RateController.finish.
func (c *ThroughputController) finish() {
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

// Done returns a channel that is closed when [ThroughputController.Close] has
// finished.
func (c *ThroughputController) Done() <-chan struct{} { return c.done }
