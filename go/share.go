package limitful

import (
	"context"
	"fmt"
	"slices"
	"sync"
)

type shareJobBy[I any] struct{ key func(I) string }

func (o shareJobBy[I]) wrapOption(w *wrapper[I]) {
	w.shareBy = o.key
	if o.key == nil {
		w.problem = invalid("WithShareJobBy", "must not be nil")
	}
}

// WithShareJobBy lets a call join the job of an earlier call of the same
// wrapper with the same key, as long as that job is queued or running. All of
// them get its one outcome, whether a value or an error. Every call that joins
// is announced as a [CallCoalesced] event with the ID of the shared job.
// Nothing is cached: once the job has its outcome, the next call starts a new
// one.
//
// Every caller receives the same value. If it is or contains a pointer, a map
// or a slice, all of them see the same memory, so treat it as read-only or
// return a copy.
//
// The job runs with the input and the context values of the call that started
// it. The key must therefore cover everything the result depends on, such as a
// tenant or a user taken from the context. Use it for reads, never for
// something each caller wants done, like a payment.
//
// A caller whose context ends leaves alone with [ErrCancelled], and the Stage
// says where the job was. The job goes on for the others, even without the
// caller that started it. It is cancelled when the last one leaves, and a call
// that comes after that starts a new job. The job's context carries no
// deadline, because the callers may have different ones.
//
// Once Close has begun, every new call gets [ErrClosed], even while a job with
// its key still runs. Calls that joined before that keep waiting for the job.
//
// WithShareJobBy needs a controller of this package. With any other
// Controller, or together with [WithDeduplicateBy], every call returns an
// [*Error] of category [ErrInvalidConfig]. A panic in key is an
// [ErrContractViolation]. The wrapped function must not make a call with its
// own key: it would wait for itself.
func WithShareJobBy[I any](key func(I) string) WrapOption[I] { return shareJobBy[I]{key} }

// share is [Wrap] for a wrapper with a valid WithShareJobBy.
func share[I, O any](w *wrapper[I], fn func(context.Context, I) (O, error)) func(context.Context, I) (O, error) {
	c, own := ownController(w.controller)
	if !own {
		return func(context.Context, I) (O, error) {
			var none O
			return none, foreignController("WithShareJobBy", w.controller)
		}
	}
	s := &sharing[O]{controller: c, jobs: make(map[string]*sharedJob[O])}
	return func(ctx context.Context, input I) (O, error) {
		work := func(ctx context.Context) (O, error) { return fn(ctx, input) }
		if ctx == nil || ctx.Err() != nil {
			return Call(ctx, w.controller, work) // refused like a call that shares nothing
		}
		var key string
		if err := protect(func() error { key = w.shareBy(input); return nil }); err != nil {
			var none O
			return none, &Error{Kind: ErrContractViolation, Cause: fmt.Errorf("WithShareJobBy: %w", err)}
		}
		return s.wait(ctx, s.attach(ctx, key, work))
	}
}

// shareDo is [WrapDo] for a wrapper with a valid WithShareJobBy.
func shareDo[I any](w *wrapper[I], fn func(context.Context, I) error) func(context.Context, I) error {
	shared := share(w, func(ctx context.Context, input I) (struct{}, error) { return struct{}{}, fn(ctx, input) })
	return func(ctx context.Context, input I) error {
		_, err := shared(ctx, input)
		return err
	}
}

// sharing holds the jobs that calls of one wrapper share.
type sharing[O any] struct {
	controller submitter

	// mu is taken before an engine's lock, never the other way round.
	mu   sync.Mutex
	jobs map[string]*sharedJob[O] // the latest job of each key
}

// sharedJob is one job and the calls that wait for it.
type sharedJob[O any] struct {
	key    string
	id     string
	cancel context.CancelCauseFunc
	track  jobTrack

	callers int // guarded by sharing.mu
	waiting waiters

	// done is closed once value and err are final.
	done  chan struct{}
	value O
	err   error
}

// waiters holds the contexts of the calls that wait for a shared job, so that
// the engine can ask whether anyone still does. Its lock is taken last.
type waiters struct {
	mu       sync.Mutex
	contexts []context.Context
	gone     error // set once all of them had ended; nobody joins after that
}

// join adds a caller, unless the job has been given up.
func (w *waiters) join(ctx context.Context) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.gone != nil {
		return false
	}
	if len(w.contexts) == cap(w.contexts) { // make room from those that left
		w.contexts = slices.DeleteFunc(w.contexts, func(c context.Context) bool { return c.Err() != nil })
	}
	w.contexts = append(w.contexts, ctx)
	return true
}

// deserted returns why nobody waits any more, or nil while somebody does.
func (w *waiters) deserted() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.gone != nil || len(w.contexts) == 0 {
		return w.gone
	}
	for _, ctx := range w.contexts {
		if ctx.Err() == nil {
			return nil
		}
	}
	w.gone = causeOf(w.contexts[len(w.contexts)-1])
	return w.gone
}

// attach returns the job for key with the caller counted in. It starts one
// unless there is one to join.
func (s *sharing[O]) attach(ctx context.Context, key string, fn func(context.Context) (O, error)) *sharedJob[O] {
	s.mu.Lock()
	if j := s.jobs[key]; j != nil {
		if _, unsettled := j.stage(); unsettled && !j.closing() && j.waiting.join(ctx) {
			j.callers++
			s.mu.Unlock()
			s.announceJoin(j)
			return j
		}
	}
	work, cancel := context.WithCancelCause(context.WithoutCancel(ctx))
	j := &sharedJob[O]{key: key, id: nextID("job"), cancel: cancel, callers: 1, done: make(chan struct{})}
	j.waiting.join(ctx)
	j.track.deserted = j.waiting.deserted
	s.jobs[key] = j
	s.mu.Unlock()
	go s.run(work, j, fn)
	return j
}

// announceJoin reports a caller that j has counted in, and counts it out again
// if the observer ends its goroutine.
func (s *sharing[O]) announceJoin(j *sharedJob[O]) {
	stays := false
	defer func() {
		if stays {
			return
		}
		if _, last, _ := s.leave(j); last {
			j.cancel(errGoexit)
		}
	}()
	s.controller.emit(Event{Kind: CallCoalesced, JobID: j.id})
	stays = true
}

// run submits the job on a goroutine of its own, because every caller may
// leave before the others.
func (s *sharing[O]) run(ctx context.Context, j *sharedJob[O], fn func(context.Context) (O, error)) {
	// The steps are deferred, because observers and the key function of a group
	// run here too, and may leave through runtime.Goexit.
	defer func() {
		s.mu.Lock()
		s.forget(j)
		s.mu.Unlock()
		close(j.done)
		j.cancel(nil)
	}()
	var r result[O]
	returned := false
	defer func() {
		if !returned {
			j.follow(ctx, &r)
		}
	}()
	j.value, j.err = r.of(s.controller.submit(ctx, submission{
		options: JobOptions{ID: j.id},
		fn:      r.keep(fn),
		track:   &j.track,
	}))
	returned = true
}

// follow brings in the outcome of j after an observer has ended the submission.
// The engine's job, if there is one, goes on regardless.
func (j *sharedJob[O]) follow(ctx context.Context, r *result[O]) {
	if refusal := j.track.refusal.Load(); refusal != nil {
		j.err = refusal
		return
	}
	t := j.track.Load()
	if t == nil {
		j.err = &TaskError{Err: errGoexit}
		return
	}
	defer func() { // cancel calls the observer too
		<-t.done
		j.value, j.err = r.of(t.err)
	}()
	select {
	case <-t.done:
	case <-ctx.Done():
		t.engine.cancel(t, causeOf(ctx))
	}
}

// forget makes j unavailable to later calls. The lock is held.
func (s *sharing[O]) forget(j *sharedJob[O]) {
	if s.jobs[j.key] == j { // and not already a newer one
		delete(s.jobs, j.key)
	}
}

// leave counts a caller of j out. It returns where the job is and whether nobody
// waits for it any more, or false if the outcome is on its way.
func (s *sharing[O]) leave(j *sharedJob[O]) (stage Stage, last, unsettled bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	stage, unsettled = j.stage()
	if !unsettled {
		return stage, false, false
	}
	j.callers--
	last = j.callers == 0
	if last {
		s.forget(j)
	}
	return stage, last, true
}

// wait returns the outcome of j, or a cancellation when ctx ends first.
func (s *sharing[O]) wait(ctx context.Context, j *sharedJob[O]) (O, error) {
	select {
	case <-j.done:
		return j.outcome(ctx)
	case <-ctx.Done():
	}
	var none O
	stage, last, unsettled := s.leave(j)
	if !unsettled { // the outcome is on its way
		return j.outcome(ctx)
	}
	if !last {
		return none, &Error{Kind: ErrCancelled, Stage: stage, JobID: j.id, Cause: causeOf(ctx)}
	}
	j.cancel(context.Cause(ctx))
	return j.outcome(ctx)
}

// outcome waits for the outcome of j and returns it as the caller with ctx
// should see it.
func (j *sharedJob[O]) outcome(ctx context.Context) (O, error) {
	<-j.done
	var none O
	if ctx.Err() == nil {
		return j.value, j.err
	}
	// The engine saw the end of the shared context. This caller's own reason may
	// be another, such as its deadline. A bare ErrClosed is a shutdown, which was
	// faster than this caller.
	if refusal, ok := j.err.(*Error); ok && refusal.Kind == ErrCancelled && refusal.Cause != ErrClosed { //nolint:errorlint // only the engine's own error, never a cause
		return none, &Error{Kind: ErrCancelled, Stage: refusal.Stage, JobID: refusal.JobID, Cause: causeOf(ctx)}
	}
	return j.value, j.err
}

// stage returns where the job is, and false once its outcome is settled. That
// is earlier than done: observers hear of the outcome in between, and a call
// that one of them makes must not wait for the job it is being told about.
func (j *sharedJob[O]) stage() (Stage, bool) {
	t := j.track.Load()
	if t == nil {
		return Queued, j.track.refusal.Load() == nil
	}
	t.engine.Lock()
	defer t.engine.Unlock()
	switch t.state {
	case jobNew, jobQueued, jobClaiming:
		return Queued, true
	case jobWaiting:
		return PreAdmission, true
	case jobRunning:
		return Executing, true
	case jobAbandoned, jobFinished:
	}
	return "", false
}

// closing reports whether the controller that has the job refuses new ones.
func (j *sharedJob[O]) closing() bool {
	t := j.track.Load()
	if t == nil {
		return false
	}
	t.engine.Lock()
	defer t.engine.Unlock()
	return t.engine.closing
}
