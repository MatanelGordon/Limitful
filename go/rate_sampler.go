package limitful

import (
	"context"
	"fmt"
	"sync"
)

// sampler lets the caller's function move the limit of slots between one and
// the configured concurrency. It takes a sample at first use and then at every
// interval. One interval is also the time limit of a sample, so a sample that
// is still running at the next tick is cancelled and that tick is skipped.
type sampler struct {
	engine *engine
	slots  *slots
	fn     WorkerSampler
	first  sync.Once
	// retire, if set, is called without the lock before every sample. It may end
	// the sampling because nobody needs the limit any more.
	retire func()

	// Guarded by the engine's lock.
	maximum  int
	desired  int // what the last valid sample asked for, from one to maximum
	adjusted bool
	stopped  bool
	stopTick func() bool
	cancel   context.CancelCauseFunc // of the running sample, or nil
	overdue  bool                    // the running sample was cancelled by a tick
}

func newSampler(e *engine, s *slots) *sampler {
	return &sampler{engine: e, slots: s, fn: e.config.sample, maximum: s.limit, desired: s.limit}
}

// begin starts sampling with the controller's first job.
func (s *sampler) begin() { s.first.Do(s.tick) }

// tick arms the next tick and starts a sample, or cancels one that took too
// long. That one is reported here, because it may never return.
func (s *sampler) tick() {
	if s.retire != nil {
		s.retire()
	}
	e := s.engine
	e.Lock()
	if s.stopped {
		e.Unlock()
		return
	}
	s.stopTick = e.clock.AfterFunc(e.config.sampleInterval, s.tick)
	if s.cancel == nil {
		ctx, cancel := context.WithCancelCause(context.Background())
		s.cancel, s.overdue = cancel, false
		e.obligations.Add(1)
		go s.sample(ctx, s.snapshot())
		e.Unlock()
		return
	}
	if s.overdue {
		e.Unlock()
		return
	}
	s.overdue = true
	s.cancel(ErrTimedOut)
	e.obligations.Add(1)
	e.Unlock()
	defer e.obligations.Done()
	s.failed(&Error{Kind: ErrTimedOut})
}

// stop ends the sampling for good. The owner's shutdown waits for a sample that
// is still running. The engine's lock is held.
func (s *sampler) stop() {
	s.stopped = true
	if s.stopTick != nil {
		s.stopTick()
	}
	if s.cancel != nil {
		s.cancel(ErrClosed)
	}
}

func (s *sampler) sample(ctx context.Context, now WorkerSnapshot) {
	defer s.engine.obligations.Done()
	desired, err := 0, errGoexit
	// Deferred, because runtime.Goexit skips everything else.
	defer func() { s.apply(ctx, desired, err) }()
	err = protect(func() error {
		var err error
		desired, err = s.fn(ctx, now)
		return err
	})
}

// apply moves the limit toward desired by at most one scaling step. Anything
// but a valid sample that came in time keeps the limit. A sample outside the
// bounds asks for the nearest one, and only a negative number is invalid.
func (s *sampler) apply(ctx context.Context, desired int, err error) {
	if err == nil && desired < 0 {
		err = &Error{Kind: ErrContractViolation, Cause: fmt.Errorf("WithSample: must not return a negative number, got %d", desired)}
	}
	var fx effects
	e := s.engine
	e.Lock()
	inTime := ctx.Err() == nil
	s.cancel(nil)
	s.cancel = nil
	if !inTime || err != nil {
		e.Unlock()
		if inTime {
			s.failed(err)
		}
		return
	}
	desired = min(max(desired, 1), s.maximum)
	previous, delta := s.slots.inForce(), e.config.maxScalingDelta
	step := min(max(desired-s.slots.limit, -delta), delta)
	s.desired = desired
	s.slots.limit += step
	s.adjusted = s.adjusted || step != 0
	current := s.slots.inForce()
	queued := e.queue.len
	e.pump(e.clock.Now(), &fx)
	e.Unlock()
	fx.apply()
	e.hub.emit(Event{Kind: Sample, Group: e.group, Size: queued, Current: current, Desired: desired})
	if current != previous {
		e.hub.emit(Event{Kind: WorkerAmountChange, Group: e.group, Previous: previous, Current: current, Desired: desired})
	}
}

func (s *sampler) failed(err error) {
	s.engine.hub.emit(Event{Kind: Failed, Group: s.engine.group, Reason: "sampler", Err: err})
}

// snapshot describes the limit. The engine's lock is held.
func (s *sampler) snapshot() WorkerSnapshot {
	snapshot := WorkerSnapshot{
		CapacitySnapshot: CapacitySnapshot{
			Nominal: s.maximum, Effective: s.slots.limit, Minimum: 1, Maximum: s.maximum,
		},
		DesiredWorkers: s.desired,
	}
	if s.adjusted {
		snapshot.Reason = "sample"
	}
	return s.slots.adapt(snapshot)
}
