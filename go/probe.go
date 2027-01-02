package limitful

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sync/atomic"
	"time"
)

// Probe measures a value periodically and keeps the last successful reading
// for any number of readers, who never wait for a measurement. Create one with
// [NewProbe] and call Close when done.
//
// Readings are shared: publish immutable values, or clone mutable data inside
// the read function before returning it.
type Probe[T any] struct {
	read            func(context.Context) (T, error)
	timeout         time.Duration
	freshFor        time.Duration
	historyCapacity int
	clock           Clock
	events          *eventHub
	scheduler       *probeScheduler
	task            *probeTask

	// state is replaced as a whole, only by the one running refresh.
	state atomic.Pointer[probeState[T]]
}

// probeState is one published state. It never changes.
type probeState[T any] struct {
	snapshot ProbeSnapshot[T] // without IsFresh, which depends on the time
	history  []ProbeSample[T]
	replaced chan struct{} // closed once a newer state is in place
}

// ProbeSnapshot is a [Probe] at one instant. It is a detached value.
type ProbeSnapshot[T any] struct {
	// Value is the last successful reading, or the zero value if HasValue is
	// false.
	Value T
	// HasValue reports whether any refresh has succeeded.
	HasValue bool
	// IsFresh reports whether Value was younger than the [WithFreshFor]
	// allowance when the snapshot was taken.
	IsFresh bool
	// LastSuccessfulAt is when Value arrived, or the zero time.
	LastSuccessfulAt time.Time
	// LastAttemptAt is when the last finished refresh began, or the zero time.
	LastAttemptAt time.Time
	// LastFailure is why the last finished refresh failed, or nil if it
	// succeeded. A failure of the read function is a [*TaskError]. A failure
	// after the refresh timeout is an [*Error] that matches [ErrTimedOut].
	LastFailure error
	// Generation counts the successful refreshes. Compare it to tell a new
	// reading from one already seen.
	Generation uint64
}

// ProbeSample is one successful reading in the history of a [Probe].
type ProbeSample[T any] struct {
	Value T
	// SampledAt is when Value arrived.
	SampledAt time.Time
	// Generation is the number of the successful refresh, from 1.
	Generation uint64
}

// NewProbe starts to measure with read, first at once and then each time every
// has passed since the last measurement ended. A probe never runs two reads at
// the same time; intervals that pass during a slow read are skipped.
//
// The context given to read ends after the refresh timeout, which is every
// unless [WithRefreshTimeout] is given, and when the probe closes. Its
// [context.Cause] is [ErrTimedOut] or [ErrClosed]. A read that fails or panics
// keeps the last successful reading.
//
// The probe waits for a read that ignores its context, without a limit: it
// starts no other read, publishes nothing, and keeps its place under
// [WithMaxConcurrentRefreshes] until that read returns. The [Failed] event at
// the timeout and the age of the reading show it. A reading that still arrives
// after the timeout counts.
//
// A reading counts as fresh for three intervals unless [WithFreshFor] is given.
//
// The error matches [ErrInvalidConfig] when an argument or an option is
// invalid, and [ErrClosed] when the [ProbeFactory] behind [WithScheduler] is
// closed. [WithClock] is invalid beside WithScheduler: the factory has the
// clock.
func NewProbe[T any](read func(context.Context) (T, error), every time.Duration, options ...ProbeOption) (*Probe[T], error) {
	if read == nil {
		return nil, invalid("read", "must not be nil")
	}
	if every <= 0 {
		return nil, invalid("every", "must be positive, got %v", every)
	}
	c, err := resolve(options, ProbeOption.probeOption)
	if err != nil {
		return nil, err
	}
	var scheduler *probeScheduler
	if c.scheduler == nil {
		scheduler = newProbeScheduler(c.clock, 0)
	} else {
		if c.has("WithClock") {
			return nil, invalid("WithClock", "give the clock to NewProbeFactory when probes share its scheduler")
		}
		scheduler = c.scheduler.probeScheduler()
	}
	p := &Probe[T]{
		read:            read,
		timeout:         every,
		freshFor:        defaultFreshFor(every),
		historyCapacity: c.historyCapacity,
		clock:           scheduler.clock,
		events:          newEventHub(nextID("probe"), scheduler.clock, c.observer),
		scheduler:       scheduler,
	}
	if c.has("WithRefreshTimeout") {
		p.timeout = c.refreshTimeout
	}
	if c.has("WithFreshFor") {
		p.freshFor = c.freshFor
	}
	p.state.Store(&probeState[T]{replaced: make(chan struct{})})
	p.task = newProbeTask(every, p.refresh, p.events)
	if err := scheduler.add(p.task); err != nil {
		return nil, err
	}
	return p, nil
}

// defaultFreshFor lets a reading outlast one refresh that fails quickly. One
// that fails only at its timeout uses up the whole allowance.
func defaultFreshFor(every time.Duration) time.Duration {
	if every > math.MaxInt64/3 {
		return math.MaxInt64
	}
	return 3 * every
}

// Current returns the last successful reading, however old it is, and whether
// there is one. Use Snapshot when its age or the last failure matters.
func (p *Probe[T]) Current() (T, bool) {
	s := &p.state.Load().snapshot
	return s.Value, s.HasValue
}

// Snapshot returns the last reading with its freshness and the last failure,
// all from the same instant.
func (p *Probe[T]) Snapshot() ProbeSnapshot[T] {
	s := p.state.Load().snapshot
	s.IsFresh = s.HasValue && p.clock.Now().Sub(s.LastSuccessfulAt) < p.freshFor
	return s
}

// History returns the last successful readings, oldest first. It holds one
// unless [WithHistoryCapacity] is given. The slice is a copy.
func (p *Probe[T]) History() []ProbeSample[T] {
	return slices.Clone(p.state.Load().history)
}

// Changed returns a channel that is closed when the next refresh is published,
// successful or not. Every reader that holds the channel is woken, and a slow
// reader never delays a refresh. Each channel signals once, so call Changed
// again for the next refresh.
//
// To miss nothing, call Changed before Snapshot, and only then wait:
//
//	for {
//		changed := probe.Changed()
//		use(probe.Snapshot())
//		select {
//		case <-changed:
//		case <-probe.Done():
//			return
//		}
//	}
//
// A refresh published between the two calls has then already closed the
// channel. In the other order it would go unnoticed until the one after it.
// Refreshes published while the reader is busy are merged into one signal.
// After Close nothing is published, so wait on Done as well.
func (p *Probe[T]) Changed() <-chan struct{} { return p.state.Load().replaced }

// Subscribe returns a new stream of the probe's events with room for buffer
// unread ones; more are dropped and counted. [Refreshed] reports every
// refresh, and [Failed] also each failed one. A refresh that runs out of time
// emits Failed at that moment, before its read has returned, and not again
// afterwards. Close ends the stream.
func (p *Probe[T]) Subscribe(buffer int) *Subscription { return p.events.subscribe(buffer) }

// Close stops the refreshes, cancels the context of a running read and returns
// when that read has ended. The result of that read is not published: the last
// reading and failure stay available. Calling Close again only waits. Do not
// call it from the read function or an observer: it would wait for itself.
func (p *Probe[T]) Close() {
	p.scheduler.stop(p.task)
	<-p.task.done
}

// Done returns a channel that is closed when the probe has closed, by Close or
// with its factory.
func (p *Probe[T]) Done() <-chan struct{} { return p.task.done }

// errReadGoexit stands for the result of a read that never returned one.
var errReadGoexit = errors.New("the function called runtime.Goexit")

// refresh runs one measurement to its end and publishes it.
func (p *Probe[T]) refresh() {
	startedAt := p.clock.Now()
	ctx, cancel := context.WithCancelCause(p.task.ctx)
	reported := make(chan struct{})
	stopTimeout := p.clock.AfterFunc(p.timeout, func() {
		cancel(ErrTimedOut)
		if errors.Is(context.Cause(ctx), ErrTimedOut) { // or else the refresh has ended
			defer close(reported)
			p.emitFailed(startedAt, &Error{Kind: ErrTimedOut, Stage: Execution})
		}
	})
	if p.task.ctx.Err() != nil { // closed since the scheduler started this refresh
		stopTimeout()
		cancel(nil)
		return
	}
	var value T
	err := errReadGoexit
	defer func() { // deferred for a read that ends its goroutine
		stopTimeout()
		cancel(nil) // from here on the timeout comes too late
		timedOut := errors.Is(context.Cause(ctx), ErrTimedOut)
		if timedOut {
			<-reported
		}
		p.finish(startedAt, value, err, timedOut)
	}()
	err = protect(func() (err error) {
		value, err = p.read(ctx)
		return err
	})
}

// finish publishes what read returned and then reports it. Once the probe is
// closing it only reports.
func (p *Probe[T]) finish(startedAt time.Time, value T, err error, timedOut bool) {
	now := p.clock.Now()
	closing := p.task.ctx.Err() != nil
	switch {
	case closing && err == nil:
		err = &Error{Kind: ErrCancelled, Stage: Executing, Cause: ErrClosed}
	case closing:
		err = &Error{Kind: ErrCancelled, Stage: Executing, Cause: fmt.Errorf("%w: %w", ErrClosed, err)}
	case err != nil && timedOut:
		err = &Error{Kind: ErrTimedOut, Stage: Execution, Cause: err}
	case err != nil:
		err = &TaskError{Err: err}
	}
	if !closing {
		p.publish(startedAt, now, value, err)
	}
	p.events.emit(Event{Kind: Refreshed, OccurredAt: now, Duration: now.Sub(startedAt), Err: err})
	if err != nil && !closing && !timedOut { // the timeout has reported itself
		p.emitFailed(startedAt, err)
	}
}

func (p *Probe[T]) emitFailed(startedAt time.Time, err error) {
	now := p.clock.Now()
	p.events.emit(Event{Kind: Failed, OccurredAt: now, Duration: now.Sub(startedAt), Reason: "refresh", Err: err})
}

// publish replaces the state in one step and wakes the readers of the old one.
func (p *Probe[T]) publish(startedAt, now time.Time, value T, err error) {
	old := p.state.Load()
	next := &probeState[T]{snapshot: old.snapshot, history: old.history, replaced: make(chan struct{})}
	next.snapshot.LastAttemptAt = startedAt
	next.snapshot.LastFailure = err
	if err == nil {
		next.snapshot.Value, next.snapshot.HasValue = value, true
		next.snapshot.LastSuccessfulAt = now
		next.snapshot.Generation++
		kept := old.history[max(0, len(old.history)+1-p.historyCapacity):]
		sample := ProbeSample[T]{Value: value, SampledAt: now, Generation: next.snapshot.Generation}
		next.history = slices.Concat(kept, []ProbeSample[T]{sample})
	}
	p.state.Store(next)
	close(old.replaced)
}
