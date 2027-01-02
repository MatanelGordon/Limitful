package limitful

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

// gate is the capacity that an engine's jobs compete for. Every method except
// price is called under the engine's lock.
type gate interface {
	// price returns the cost of a job from its [JobOptions] Cost, or why the
	// request can never be met. It is called without the lock.
	price(requested *int) (int, error)
	// check says whether a job of this cost may start at now. It changes
	// nothing.
	check(now time.Time, cost int) eligibility
	// take spends the capacity of a job that check has just let through.
	take(now time.Time, cost int)
	// release is told that the function of a started job has returned. A gate
	// that counts starts ignores it.
	release(now time.Time, cost int)
}

// creditGate is a gate whose capacity comes back with time. Its engine also
// announces what each start spent and which jobs the rate holds back. Both
// methods are called under the engine's lock.
type creditGate interface {
	gate
	// earliest returns a time before which no job of this cost can start,
	// whatever becomes of the other jobs and the owner's settings, or zero if
	// there is none.
	earliest(now time.Time, cost int) time.Time
	// left returns the credits that can be spent at now.
	left(now time.Time) int
}

// eligibility is a gate's answer about one job.
type eligibility struct {
	// ready means the job may start now.
	ready bool
	// at is when a job that is not ready becomes eligible, or zero when that
	// depends on another job or on the owner.
	at time.Time
}

// domain is what the engines of one owner have in common: a lock, so that a
// start can take several kinds of capacity together, one order of arrival, so
// that their queues can be compared, and one shutdown. An engine on its own has
// a domain on its own.
//
// Engines may have different clocks. Never compare the times of two engines.
type domain struct {
	sync.Mutex
	config   *config // the owner's
	engines  map[*engine]struct{}
	arrivals uint64
	load     QueueSnapshot // of all engines together
	ceiling  *ceiling      // on their running jobs, or nil
	// reserved counts the jobs that are not running but hold a slot of a scope,
	// or may get one. The ceiling counts them too.
	reserved int

	closing   bool
	stopGrace func() bool

	// obligations counts everything Close waits for: one for each outcome or
	// other event that has not been delivered and one for each function that has
	// not returned.
	// It grows only under the lock and, once closing, only while it is not zero.
	obligations sync.WaitGroup
}

func newDomain(c *config) *domain {
	d := &domain{config: c, engines: make(map[*engine]struct{})}
	if c.globalConcurrency > 0 {
		d.ceiling = &ceiling{domain: d, limit: c.globalConcurrency}
	}
	return d
}

// engine is the bounded queue and the job life cycle behind every controller.
// What the jobs compete for is the gate's business.
//
// One lock guards all state. Caller code never runs under it, with the Clock
// as the one exception: its contract forbids calling back synchronously.
// Methods that change state collect what follows from the change in an
// [effects] value, which the caller applies after unlocking.
//
// Starting is split in two: front says which job should go or when it can, and
// startFront commits. Whatever else has to agree first belongs between them in
// pump. Engines under one ceiling compare the place of their next jobs there.
//
// With a synchronization scope, startFront only asks. The answer cannot be
// awaited under the lock, so the job is in a state of its own until it comes:
// jobClaiming keeps its room and its place in the queue, holds the engine's own
// capacity, and can be withdrawn. See ask and answer.
type engine struct {
	*domain
	gate    gate
	credits creditGate // the gate again if it is one, or nil
	hub     *eventHub
	group   string
	config  *config
	desk    *claimDesk // nil without a synchronization scope
	clock   Clock      // of config, or else the owner's

	adaptation *adaptation // hears of every job and how it ends, or nil

	queue   jobQueue
	waiting jobList // callers outside a full queue
	running jobList // jobs whose function has not returned
	keys    map[dedupKey]struct{}

	sampler *sampler // nil when nothing adjusts the gate

	wake     time.Time // when the one armed wake-up fires, or zero
	stopWake func() bool

	claim claim // on the domain's ceiling

	active bool // whether the engine holds jobs
	// activity, if set, hears under the lock when active changes.
	activity func(active bool)
}

// newEngine adds an engine to d, whose lock is held unless nobody else has it
// yet.
func newEngine(d *domain, g gate, c *config, hub *eventHub, group string) *engine {
	credits, _ := g.(creditGate)
	e := &engine{domain: d, gate: g, credits: credits, config: c, clock: c.clock, hub: hub, group: group}
	if e.clock == nil {
		e.clock = d.config.clock
	}
	if c.sample != nil {
		if s, ok := g.(*slots); ok {
			e.sampler = newSampler(e, s)
		}
	}
	d.engines[e] = struct{}{}
	return e
}

// empty reports whether e holds no job. The lock is held.
func (e *engine) empty() bool { return e.queue.len+e.waiting.len+e.running.len == 0 }

// retire takes an empty engine out of its domain for good. The lock is held.
func (e *engine) retire() {
	delete(e.engines, e)
	if e.sampler != nil {
		e.sampler.stop()
	}
	e.retireAdaptation()
}

// effects is what a state change leaves to be done without the lock.
type effects struct {
	started jobBatch // functions to run
	asked   jobBatch // jobs to ask the scope about
	delayed jobBatch // queued jobs that the rate holds back
	stopped jobBatch // work contexts to end
	settled jobBatch // outcomes to deliver
}

// apply starts the functions first: observers are caller code and may be slow.
// They may even end this goroutine through runtime.Goexit, as t.FailNow does,
// so the callers are released in a deferred call.
func (fx *effects) apply() {
	fx.started.each(func(j *job) { go j.engine.run(j) })
	fx.asked.each(func(j *job) { go j.engine.await(j) })
	fx.stopped.each((*job).stop)
	fx.settled.each((*job).sign)
	defer fx.settled.each(func(j *job) {
		close(j.done)
		j.engine.obligations.Done()
	})
	// The jobs that the next two events are about may be over by now, so Close
	// waits for the events themselves.
	defer fx.delayed.each(func(j *job) { j.engine.obligations.Done() })
	defer fx.started.each(func(j *job) {
		if j.engine.credits != nil {
			j.engine.obligations.Done()
		}
	})
	fx.started.each((*job).announceSpent)
	fx.delayed.each(func(j *job) {
		j.engine.hub.emit(Event{
			Kind: EligibilityDelayed, JobID: j.id(), TaskName: j.task, Group: j.engine.group, Duration: j.delay,
		})
	})
	fx.settled.each((*job).announce)
}

// check refuses a call that is a mistake in the caller's program.
func (s submission) check(ctx context.Context) error {
	if ctx == nil {
		return invalid("ctx", "must not be nil")
	}
	if s.fn == nil {
		return invalid("fn", "must not be nil")
	}
	return nil
}

// do runs one submission and returns its outcome.
func (e *engine) do(ctx context.Context, s submission) error {
	if err := s.check(ctx); err != nil {
		return err
	}
	if e.sampler != nil {
		e.sampler.begin()
	}
	j := e.submit(ctx, s)
	select {
	case <-j.done:
	case <-ctx.Done():
		e.cancel(j, causeOf(ctx))
		<-j.done
	}
	return j.err
}

// submit takes one submission in without waiting for it. The job's done
// channel announces its outcome, which may be a refusal.
func (e *engine) submit(ctx context.Context, s submission) *job {
	j := &job{
		engine:   e,
		ctx:      ctx,
		fn:       s.fn,
		givenID:  s.options.ID,
		number:   lastID.Add(1),
		task:     s.task,
		key:      s.key,
		band:     bandOf(s.options.Priority),
		deadline: s.options.Deadline,
		done:     make(chan struct{}),
	}
	if s.track != nil {
		j.deserted = s.track.deserted
	}
	s.track.set(j)
	if goesFirst(ctx) {
		j.band = frontBand
	}
	var refusal *Error
	cost, err := e.gate.price(s.options.Cost)
	j.cost = cost
	switch {
	case j.ended() != nil:
		refusal = &Error{Kind: ErrCancelled, Stage: Queued, Cause: j.ended()}
	case err != nil:
		refusal = &Error{Kind: ErrInvalidJobOptions, Cause: err}
	}
	fx, open := e.admit(j, refusal)
	if !open {
		j.sign()
		defer close(j.done)
		j.announce()
		return j
	}
	fx.apply()
	return j
}

// admit starts, queues, parks or refuses a new job. It reports false, and only
// settles the job, when the engine is closing.
func (e *engine) admit(j *job, refusal *Error) (fx effects, open bool) {
	e.Lock()
	defer e.Unlock()
	now := e.clock.Now()
	j.since = now
	if e.closing {
		j.state, j.err = jobFinished, &Error{Kind: ErrClosed}
		return fx, false
	}
	e.obligations.Add(1)
	if refusal == nil {
		refusal = e.refuse(j, now)
	}
	if refusal != nil {
		e.settle(j, jobFinished, refusal, now, &fx)
		return fx, true
	}
	e.setActive(true)
	if e.adaptation != nil {
		e.adaptation.begin()
	}
	if e.desk == nil && e.queue.len == 0 && !e.ceiling.full() && e.gate.check(now, j.cost).ready {
		e.start(j, now, &fx)
		return fx, true
	}
	if j.key != (dedupKey{}) {
		if e.keys == nil {
			e.keys = make(map[dedupKey]struct{})
		}
		e.keys[j.key] = struct{}{}
	}
	if e.hasRoom(now, j.cost) {
		e.enqueue(j, now)
		e.pump(now, &fx)
		return fx, true
	}
	j.state = jobWaiting
	e.waiting.add(j)
	e.load.Waiting++
	e.armExpiry(j, e.config.preAdmissionTimeout, now)
	return fx, true
}

// refuse returns why j cannot be taken in, or nil.
func (e *engine) refuse(j *job, now time.Time) *Error {
	if _, queued := e.keys[j.key]; queued {
		return &Error{Kind: ErrAlreadyQueued}
	}
	if !j.deadline.IsZero() && now.After(j.deadline) {
		return &Error{Kind: ErrDeadlineUnreachable}
	}
	if !j.deadline.IsZero() && e.credits != nil && e.desk == nil && e.credits.earliest(now, j.cost).After(j.deadline) {
		return &Error{Kind: ErrDeadlineUnreachable}
	}
	if e.hasRoom(now, j.cost) || e.config.overflow == UnboundedWait {
		return nil
	}
	if e.config.overflow == Reject {
		return &Error{Kind: ErrQueueFull}
	}
	if e.waiting.len >= e.config.maxWaiting {
		return &Error{Kind: ErrWaitingRoomFull}
	}
	return nil
}

func (e *engine) enqueue(j *job, now time.Time) {
	j.state, j.since = jobQueued, now
	e.arrivals++
	j.place = e.arrivals
	e.queue.add(j)
	e.load.Queued++
	e.load.QueuedCost += j.cost
	e.armExpiry(j, e.config.queueWaitTimeout, now)
}

// withdraw takes j, which must be waiting or queued, out of its list for good.
func (e *engine) withdraw(j *job) {
	if j.state == jobWaiting {
		e.waiting.remove(j)
		e.load.Waiting--
	} else {
		e.queue.remove(j)
		e.load.Queued--
		e.load.QueuedCost -= j.cost
	}
	if j.permit != nil {
		j.permit.cancel()
	}
	delete(e.keys, j.key)
	e.disarmExpiry(j)
}

// next returns the job that should start next if the gate lets it start now.
// Otherwise the time says when it will, if that is known.
func (e *engine) next(now time.Time, fx *effects) (*job, time.Time) {
	for {
		j := e.queue.next()
		if j == nil {
			return nil, time.Time{}
		}
		// A late timer must not let an expired job start.
		if !j.expires.IsZero() && now.After(j.expires) {
			e.withdraw(j)
			e.settle(j, jobFinished, &Error{Kind: ErrTimedOut, Stage: QueueWait}, now, fx)
			continue
		}
		// Nor a job whose caller has left but has not said so yet.
		if cause := j.ended(); cause != nil {
			e.withdraw(j)
			e.settle(j, jobFinished, &Error{Kind: ErrCancelled, Stage: Queued, Cause: cause}, now, fx)
			continue
		}
		answer := e.check(now, j.cost)
		if !answer.ready {
			// Without a time, a job only waits for the scope's answer to others.
			if e.credits != nil && !j.delayed && (e.desk == nil || !answer.at.IsZero()) {
				j.delayed = true
				if !answer.at.IsZero() {
					j.delay = answer.at.Sub(now)
				}
				e.obligations.Add(1) // for the announcement
				fx.delayed.add(j)
			}
			return nil, answer.at
		}
		return j, time.Time{}
	}
}

// start commits j, which is in no list, to running.
func (e *engine) start(j *job, now time.Time, fx *effects) {
	e.gate.take(now, j.cost)
	if e.credits != nil {
		j.left = e.credits.left(now)
		e.obligations.Add(1) // for the announcement of what it spent
	}
	j.state, j.since = jobRunning, now
	e.running.add(j)
	e.load.InFlight++
	e.obligations.Add(1)
	fx.started.add(j)
}

// front returns the job that should start next if the gate lets it start now.
// It also fills the room in the queue and, if the job has to wait for a known
// time, arms the wake-up.
func (e *engine) front(now time.Time, fx *effects) *job {
	for {
		j, at := e.next(now, fx)
		w := e.waiting.first
		if w == nil || e.queue.len >= e.config.maxQueued {
			e.armWake(at, now)
			return j
		}
		e.waiting.remove(w)
		e.load.Waiting--
		e.disarmExpiry(w)
		e.enqueue(w, now)
	}
}

// startFront starts j, which front has just returned, or asks the scope about
// it.
func (e *engine) startFront(j *job, now time.Time, fx *effects) {
	if e.desk != nil {
		e.ask(j, now, fx)
		return
	}
	e.withdraw(j)
	e.queue.countStart()
	e.start(j, now, fx)
}

// pump starts every queued job that may start. Every change that frees
// capacity, room or the front of the queue ends with it.
func (e *engine) pump(now time.Time, fx *effects) {
	j := e.front(now, fx)
	if e.ceiling != nil {
		e.ceiling.offer(e, j, fx)
	} else {
		for ; j != nil; j = e.front(now, fx) {
			e.startFront(j, now, fx)
		}
	}
	if e.empty() {
		e.setActive(false)
	}
}

func (e *engine) setActive(active bool) {
	if e.active != active {
		e.active = active
		if e.activity != nil {
			e.activity(active)
		}
	}
}

// settle gives j its outcome. Jobs are settled once: callers check the state.
func (e *engine) settle(j *job, state jobState, err error, now time.Time, fx *effects) {
	j.state, j.err, j.spent = state, err, now.Sub(j.since)
	fx.settled.add(j)
}

// cancel settles j because its caller has left. Running work keeps its
// capacity; its context has ended with the caller's.
func (e *engine) cancel(j *job, cause error) {
	var fx effects
	e.Lock()
	now := e.clock.Now()
	switch j.state {
	case jobWaiting:
		e.withdraw(j)
		e.settle(j, jobFinished, &Error{Kind: ErrCancelled, Stage: PreAdmission, Cause: cause}, now, &fx)
	case jobQueued, jobClaiming:
		e.withdraw(j)
		e.settle(j, jobFinished, &Error{Kind: ErrCancelled, Stage: Queued, Cause: cause}, now, &fx)
		e.pump(now, &fx)
	case jobRunning:
		e.settle(j, jobAbandoned, &Error{Kind: ErrCancelled, Stage: Executing, Cause: cause}, now, &fx)
	case jobNew, jobAbandoned, jobFinished: // someone else was first
	}
	e.Unlock()
	fx.apply()
}

// snapshot returns the saturation. The lock is held.
func (e *engine) snapshot() QueueSnapshot {
	return QueueSnapshot{
		InFlight:   e.running.len,
		Queued:     e.queue.len,
		Waiting:    e.waiting.len,
		QueuedCost: e.queue.cost,
	}
}

// canStart reports whether a job with these options would start at once, and
// the time of the answer.
func (e *engine) canStart(options JobOptions) (time.Time, bool) {
	cost, err := e.gate.price(options.Cost)
	if err != nil {
		return time.Time{}, false
	}
	e.Lock()
	defer e.Unlock()
	now := e.clock.Now()
	late := !options.Deadline.IsZero() && now.After(options.Deadline)
	return now, !e.closing && !late && e.queue.len == e.queue.claiming.len && !e.ceiling.full() && e.check(now, cost).ready
}

// causeOf returns the error of an ended context together with its cause.
func causeOf(ctx context.Context) error {
	err, cause := ctx.Err(), context.Cause(ctx)
	if cause == nil || errors.Is(err, cause) {
		return err
	}
	return fmt.Errorf("%w: %w", err, cause)
}
