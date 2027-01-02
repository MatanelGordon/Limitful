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
	engine  *engine
	credits *credits // the engine's gate, guarded by its lock
	limit   int
	hub     *eventHub
	closing atomic.Bool
	done    chan struct{}
}

var _ JobController = (*ThroughputController)(nil)

// ThroughputSnapshot is the state of a [ThroughputController] at one instant.
type ThroughputSnapshot struct {
	QueueSnapshot
	// CapacitySnapshot describes the rate in force, in credits per period.
	CapacitySnapshot
}

// NewThroughputController returns a controller that starts at most limit
// credits of work per period, counted the way strategy says. A job costs one
// credit unless its [JobOptions] Cost says otherwise. Windows and quota
// intervals are counted from now. Nothing runs in the background before the
// first submission.
//
// The error matches [ErrInvalidConfig] when limit or per is not positive, the
// strategy is missing, an option has an invalid value, or options contradict
// each other. [WithSmooth], [WithMinimumStartSpacing] and [WithQuota] cannot be
// combined with [WithSynchronization].
func NewThroughputController(limit int, per time.Duration, strategy ThroughputStrategy, options ...ThroughputOption) (*ThroughputController, error) {
	c, err := resolve(options, ThroughputOption.throughputOption)
	if err != nil {
		return nil, err
	}
	if err := errors.Join(c.checkOverflow(), c.checkShared()); err != nil {
		return nil, err
	}
	for _, name := range []string{"WithSynchronization", "WithAdaptive", "WithClassify", "WithSafety"} {
		if c.has(name) {
			return nil, invalid(name, "is not supported yet")
		}
	}
	gate, err := newThroughputGate(limit, per, strategy, c, c.clock.Now())
	if err != nil {
		return nil, err
	}
	hub := newEventHub(nextID("throughput"), c.clock, c.observer)
	return &ThroughputController{
		engine:  newEngine(newDomain(c), gate, c, hub, ""),
		credits: gate,
		limit:   limit,
		hub:     hub,
		done:    make(chan struct{}),
	}, nil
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
// cancelled and credits added. A Deadline that passes while the job waits is an
// [ErrTimedOut].
func (c *ThroughputController) DoWith(ctx context.Context, job JobOptions, fn func(context.Context) error) error {
	return c.submit(ctx, submission{options: job, fn: fn})
}

func (c *ThroughputController) submit(ctx context.Context, s submission) error {
	return c.engine.do(ctx, s)
}

func (c *ThroughputController) emit(e Event) { c.hub.emit(e) }

// AdjustQuota adds delta credits to the balance of [WithQuota], or takes -delta
// away, and starts the queued jobs that this allows. An addition stops at the
// capacity of a [RefillQuota] or [ResetQuota]. It works until a shutdown is
// over, because a drain may need it.
//
// The error matches [ErrInvalidConfig] when there is no quota or the balance is
// smaller than what should be taken away, and [ErrClosed] after the shutdown.
// The balance is then unchanged.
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
	now := e.config.clock.Now()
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

// Snapshot returns the controller's state now.
func (c *ThroughputController) Snapshot() ThroughputSnapshot {
	c.engine.Lock()
	defer c.engine.Unlock()
	return ThroughputSnapshot{
		QueueSnapshot:    c.engine.snapshot(),
		CapacitySnapshot: CapacitySnapshot{Nominal: c.limit, Effective: c.limit, Minimum: 1, Maximum: c.limit},
	}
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
// of the same controller or from its observer, which it waits for.
func (c *ThroughputController) Close(mode ShutdownMode) {
	c.engine.shut(mode)
	if c.closing.CompareAndSwap(false, true) {
		c.engine.wait()
		c.hub.close()
		close(c.done)
	}
	<-c.done
}

// Done returns a channel that is closed when [ThroughputController.Close] has
// finished.
func (c *ThroughputController) Done() <-chan struct{} { return c.done }
