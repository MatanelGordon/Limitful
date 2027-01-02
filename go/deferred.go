package limitful

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"
)

// RetrySnapshot describes a [DeferredRetryQueue] at one instant. It is a
// detached value.
type RetrySnapshot struct {
	// Attempts is the number of attempts started since the queue was created.
	Attempts int
	// Delayed is the number of jobs waiting for their next attempt.
	Delayed int
}

// DeferredRetryQueue runs functions in the background and retries the ones
// that fail, for callers that do not wait for the outcome. Create it with
// [NewDeferredRetryQueue] and call Close when done. It is safe for concurrent
// use.
//
// The queue lives in memory: unfinished jobs are lost when the process stops.
//
// It bounds the unfinished jobs, not how many of them run at once: every
// accepted job starts immediately on its own goroutine. To limit that, call a
// [Controller] inside the function. A refusal by a full controller is not
// retried by default, so give it room for every job that the queue may hold:
// [WithOverflow] with [Wait], and [WithMaxWaiting] of at least the queue's
// [WithMaxQueued]. Close the queue before the controller.
type DeferredRetryQueue struct {
	policy    *retryPolicy
	maxQueued int
	terminal  func(Event)
	events    *eventHub
	done      chan struct{}
	// unreported counts the accepted jobs whose terminal callback has not
	// returned. It grows only under mu and never once closing.
	unreported sync.WaitGroup

	mu         sync.Mutex
	unfinished map[*deferredJob]struct{}
	delayed    []*deferredJob // by due time, then in the order they failed
	stopTimer  func() bool    // the timer for delayed[0], or nil
	started    int
	closing    bool
	cancelling bool
}

type deferredJob struct {
	id       string
	fn       func(context.Context) error
	ctx      context.Context
	cancel   context.CancelCauseFunc
	attempts retryAttempts
	started  int // attempts begun
	due      time.Time
}

// NewDeferredRetryQueue creates an empty queue. By default a job gets three
// attempts, 100 ms apart, and 1024 jobs may be unfinished, including those that
// run and those that wait for another attempt.
//
// terminal receives exactly one [RetryFinished] event for every accepted job,
// after its last attempt, and is the only sure report of its outcome. Err is
// nil for success and otherwise one of the errors that [Retry] returns. It is
// called on a goroutine of the queue, possibly concurrently. The job has then
// given up its place, so the callback may submit a follow-up even at capacity,
// until Close is called. It must not call Close, which waits for it. A panic in
// it is contained and reported as a [Failed] event.
//
// A refused option returns [ErrInvalidConfig].
func NewDeferredRetryQueue(terminal func(Event), options ...DeferredRetryOption) (*DeferredRetryQueue, error) {
	c, err := resolve(options, DeferredRetryOption.deferredRetryOption)
	if err != nil {
		return nil, err
	}
	policy, err := newRetryPolicy(c)
	if err != nil {
		return nil, err
	}
	if terminal == nil {
		return nil, invalid("terminal", "must not be nil")
	}
	return &DeferredRetryQueue{
		policy:     policy,
		maxQueued:  c.maxQueued,
		terminal:   terminal,
		events:     newEventHub(nextID("deferred-retry"), c.clock, c.observer),
		done:       make(chan struct{}),
		unfinished: make(map[*deferredJob]struct{}),
	}, nil
}

// Submit accepts fn and returns without waiting for its first attempt. fn's
// context carries the values of ctx but not its cancellation or deadline, so
// that fn may outlive the request that submitted it. Only the queue cancels
// it, with cause [ErrClosed].
//
// The error is nil if the job is accepted, and otherwise of category
// [ErrQueueFull], [ErrClosed], [ErrCancelled] if ctx is already done, or
// [ErrInvalidConfig] if ctx or fn is nil. A job that is not accepted never runs.
func (q *DeferredRetryQueue) Submit(ctx context.Context, fn func(context.Context) error) error {
	return q.SubmitWith(ctx, JobOptions{}, fn)
}

// SubmitWith is [DeferredRetryQueue.Submit] with options for this one job. Only
// ID has a meaning here: it is the JobID of the job's events and errors. A
// Priority, Cost or Deadline is refused with [ErrInvalidJobOptions]. Give those
// to the controller that the job calls.
func (q *DeferredRetryQueue) SubmitWith(ctx context.Context, job JobOptions, fn func(context.Context) error) error {
	if ctx == nil {
		return invalid("ctx", "must not be nil")
	}
	if fn == nil {
		return invalid("fn", "must not be nil")
	}
	id := job.ID
	if id == "" {
		id = nextID("job")
	}
	var refusal *Error
	switch {
	case ctx.Err() != nil:
		refusal = &Error{Kind: ErrCancelled, Stage: Queued, JobID: id, Cause: causeOf(ctx)}
	case job.Priority != 0 || job.Cost != nil || !job.Deadline.IsZero():
		refusal = &Error{Kind: ErrInvalidJobOptions, JobID: id,
			Cause: errors.New("a deferred retry queue accepts only ID, not Priority, Cost or Deadline")}
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.closing {
		return &Error{Kind: ErrClosed, JobID: id}
	}
	if refusal != nil {
		return refusal
	}
	if len(q.unfinished) >= q.maxQueued {
		return &Error{Kind: ErrQueueFull, JobID: id}
	}
	go q.run(q.accept(ctx, id, fn)) //nolint:contextcheck // the job must outlive ctx
	return nil
}

// accept registers a job. q.mu is held.
func (q *DeferredRetryQueue) accept(ctx context.Context, id string, fn func(context.Context) error) *deferredJob {
	job := &deferredJob{id: id, fn: fn, attempts: retryAttempts{policy: q.policy}}
	job.ctx, job.cancel = context.WithCancelCause(context.WithoutCancel(ctx))
	q.unfinished[job] = struct{}{}
	q.unreported.Add(1)
	return job
}

// Snapshot returns the queue's current state.
func (q *DeferredRetryQueue) Snapshot() RetrySnapshot {
	q.mu.Lock()
	defer q.mu.Unlock()
	return RetrySnapshot{Attempts: q.started, Delayed: len(q.delayed)}
}

// Subscribe returns a stream of the queue's events that holds up to buffer
// unread ones and drops what does not fit. Outcomes that must not be lost
// belong in the terminal callback.
func (q *DeferredRetryQueue) Subscribe(buffer int) *Subscription { return q.events.subscribe(buffer) }

// Done returns a channel that is closed when Close has finished.
func (q *DeferredRetryQueue) Done() <-chan struct{} { return q.done }

// Close stops accepting jobs and returns when every accepted job has finished
// and its terminal callback has returned. [Drain] runs the remaining retries
// after their usual delays. [CancelPending] ends every waiting job and cancels
// the context of every running one, which is not retried; their outcome is
// [ErrCancelled] with [ErrClosed] as the cause, unless a running one still
// succeeds. A job whose first attempt has not begun never runs.
//
// Close may be called again. CancelPending cuts a drain short, and a later
// Drain changes nothing. Do not call Close from a job or from the terminal
// callback: it would wait for itself.
func (q *DeferredRetryQueue) Close(mode ShutdownMode) {
	q.mu.Lock()
	wasClosing := q.closing
	q.closing = true
	if mode == CancelPending && !q.cancelling {
		q.cancelling = true
		for job := range q.unfinished {
			job.cancel(ErrClosed)
		}
		for _, job := range q.delayed {
			go q.finish(job, job.attempts.cancelled(job.ctx))
		}
		q.delayed = nil
		q.resetTimer()
	}
	q.mu.Unlock()
	if !wasClosing {
		q.unreported.Wait()
		q.events.close()
		close(q.done)
	}
	<-q.done
}

// begin counts the job's next attempt, or reports false if a shutdown has
// cancelled the job in the meantime.
func (q *DeferredRetryQueue) begin(job *deferredJob) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.cancelling {
		return false
	}
	q.started++
	job.started++
	return true
}

// run makes one attempt and decides what comes next.
func (q *DeferredRetryQueue) run(job *deferredJob) {
	if !q.begin(job) {
		q.finish(job, job.attempts.cancelled(job.ctx))
		return
	}
	var wait time.Duration
	// This stands if one of the caller's functions ends the goroutine.
	end := error(&TaskError{Err: errGoexit})
	again := false
	defer func() {
		if again && q.delay(job, wait) {
			return
		}
		if again {
			end = job.attempts.cancelled(job.ctx)
		}
		q.finish(job, end)
	}()
	err := runAttempt(job.attempts.context(job.ctx), job.fn)
	if err == nil {
		end = nil
		return
	}
	wait, end = job.attempts.failed(job.ctx, err)
	again = end == nil
}

// delay schedules the job's next attempt. It reports false if the queue is
// cancelling its jobs, which leaves the job to the caller.
func (q *DeferredRetryQueue) delay(job *deferredJob, wait time.Duration) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.cancelling {
		return false
	}
	if wait <= 0 {
		go q.run(job)
		return true
	}
	job.due = q.policy.clock.Now().Add(wait)
	i, _ := slices.BinarySearchFunc(q.delayed, job.due, func(other *deferredJob, due time.Time) int {
		if other.due.After(due) {
			return 1
		}
		return -1 // equal times keep their order
	})
	q.delayed = slices.Insert(q.delayed, i, job)
	if i == 0 {
		q.resetTimer()
	}
	return true
}

// resetTimer sets the queue's only timer to the earliest due retry. q.mu is
// held.
func (q *DeferredRetryQueue) resetTimer() {
	if q.stopTimer != nil {
		q.stopTimer()
		q.stopTimer = nil
	}
	if len(q.delayed) > 0 {
		q.stopTimer = q.policy.clock.AfterFunc(q.delayed[0].due.Sub(q.policy.clock.Now()), q.startDue)
	}
}

// startDue begins every attempt that is due. A timer that fired while it was
// being replaced also gets here, and finds nothing due.
func (q *DeferredRetryQueue) startDue() {
	q.mu.Lock()
	defer q.mu.Unlock()
	now := q.policy.clock.Now()
	due := 0
	for due < len(q.delayed) && !q.delayed[due].due.After(now) {
		go q.run(q.delayed[due])
		due++
	}
	q.delayed = slices.Delete(q.delayed, 0, due)
	q.resetTimer()
}

// finish gives the job's place to another one, then reports the outcome.
func (q *DeferredRetryQueue) finish(job *deferredJob, err error) {
	// Deferred, because a callback may end this goroutine, as t.Fatal does.
	defer q.unreported.Done()
	job.cancel(nil)
	q.mu.Lock()
	delete(q.unfinished, job)
	q.mu.Unlock()
	e := Event{
		Kind:         RetryFinished,
		OccurredAt:   q.policy.clock.Now(),
		ControllerID: q.events.id,
		JobID:        job.id,
		Attempts:     job.started,
		Err:          err,
	}
	if panicked := protect(func() error { q.terminal(e); return nil }); panicked != nil {
		q.events.emit(Event{Kind: Failed, JobID: job.id, Reason: "terminal callback", Err: panicked})
	}
	q.events.emit(e)
}
