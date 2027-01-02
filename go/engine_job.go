package limitful

import (
	"context"
	"strconv"
	"sync/atomic"
	"time"
)

// jobState is where a job is in its life. These are the only transitions:
//
//	jobNew       -> jobWaiting, jobQueued, jobRunning, jobFinished (refused)
//	jobWaiting   -> jobQueued, jobFinished (never admitted)
//	jobQueued    -> jobClaiming, jobRunning, jobFinished (never ran)
//	jobClaiming  -> jobQueued (denied), jobRunning, jobFinished (never ran)
//	jobRunning   -> jobFinished, jobAbandoned
//	jobAbandoned -> jobFinished
type jobState int

const (
	jobNew jobState = iota
	// jobWaiting is outside a full queue.
	jobWaiting
	// jobQueued is admitted and has not started.
	jobQueued
	// jobClaiming is queued, and a synchronization scope is asked whether it may
	// start. To everyone else it is a queued job.
	jobClaiming
	// jobRunning holds capacity; its caller waits for the function. From here on
	// the function is certain to be called, exactly once.
	jobRunning
	// jobAbandoned holds capacity until the function returns, but its caller
	// already has an outcome.
	jobAbandoned
	// jobFinished holds nothing.
	jobFinished
)

// submission is one call as a controller hands it to its engine.
type submission struct {
	options JobOptions
	fn      func(context.Context) error
	task    string
	key     dedupKey
	// track, if not nil, hears what becomes of the submission.
	track *jobTrack
}

// jobTrack follows a submission from outside. It holds the job once that has
// reached an engine. Until then the submission is on its way, or has been
// refused without an engine. Nil follows nothing.
type jobTrack struct {
	atomic.Pointer[job]
	refusal atomic.Pointer[Error]
	// deserted, if set, returns why nobody wants the work any more, or nil. It
	// is set before the submission and called under the engine's lock.
	deserted func() error
}

// set is called before the engine admits or refuses the job.
func (t *jobTrack) set(j *job) {
	if t != nil {
		t.Store(j)
	}
}

// refused is called before anybody hears of a refusal without an engine.
func (t *jobTrack) refused(refusal *Error) {
	if t != nil {
		t.refusal.Store(refusal)
	}
}

// job is one submission on its way through an engine.
type job struct {
	// Set at submission and read-only afterwards.
	engine   *engine
	ctx      context.Context
	fn       func(context.Context) error
	givenID  string
	number   uint64 // identifies a job without a given ID
	task     string
	key      dedupKey
	band     int
	cost     int
	deadline time.Time
	// deserted is jobTrack.deserted: the context of a shared job does not end
	// with the callers that wait for it.
	deserted func() error
	// done is closed once err is final and announced.
	done chan struct{}

	// Guarded by the engine's lock.
	state      jobState
	since      time.Time // when the job entered its state
	place      uint64    // position in submission order among queued jobs
	expires    time.Time // latest start from the current state, or zero
	stopExpiry func() bool
	prev, next *job // neighbours in the one list that holds the job

	// Set once under the lock, for the events of a creditGate.
	delayed bool
	delay   time.Duration // until the job was going to be eligible, or zero
	left    int           // credits after this job's start

	// permit is the latest request to a scope, or nil.
	permit *permit

	// work is the function's context. Only the goroutine that runs it uses it.
	work context.Context

	// Written once, by whoever settles the job, and read by anyone after done.
	err   error
	spent time.Duration // time in the last state

	// The work context is created and cancelled on different goroutines. Each
	// side writes its own field first and reads the other one second.
	cancel  atomic.Pointer[context.CancelCauseFunc]
	stopped atomic.Bool
}

// id returns the correlation ID. It is formatted only when something shows it.
func (j *job) id() string {
	if j.givenID != "" {
		return j.givenID
	}
	return "job-" + strconv.FormatUint(j.number, 10)
}

// ended returns why the job must not start any more because of who wants it,
// or nil. A caller whose context has ended may not have said so yet.
func (j *job) ended() error {
	if j.ctx.Err() != nil {
		return causeOf(j.ctx)
	}
	if j.deserted != nil {
		return j.deserted()
	}
	return nil
}

// openWork creates the context of the job's function. It follows the caller's
// context and ends early when stop or the returned function is called.
func (j *job) openWork() context.CancelCauseFunc {
	ctx := j.ctx
	if j.band == frontBand {
		// The mark is for this queue only, not for one that the function uses.
		ctx = context.WithValue(ctx, goesFirstKey{}, false)
	}
	work, cancel := context.WithCancelCause(ctx)
	j.work = work
	j.cancel.Store(&cancel)
	if j.stopped.Load() {
		cancel(ErrClosed)
	}
	return cancel
}

// stop ends the work context because the owner is shutting down.
func (j *job) stop() {
	j.stopped.Store(true)
	if cancel := j.cancel.Load(); cancel != nil {
		(*cancel)(ErrClosed)
	}
}

// goesFirstKey marks a context whose job is admitted ahead of all queued jobs
// without the mark.
type goesFirstKey struct{}

// goesFirst reports whether ctx carries the mark.
func goesFirst(ctx context.Context) bool {
	first, _ := ctx.Value(goesFirstKey{}).(bool)
	return first
}

// jobBatch collects jobs that a state change leaves to be handled outside the
// lock. The usual batch of one does not allocate.
type jobBatch struct {
	first *job
	rest  []*job
}

func (b *jobBatch) add(j *job) {
	if b.first == nil {
		b.first = j
		return
	}
	b.rest = append(b.rest, j)
}

func (b *jobBatch) each(do func(*job)) {
	if b.first == nil {
		return
	}
	do(b.first)
	for _, j := range b.rest {
		do(j)
	}
}
