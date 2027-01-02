package redis

import (
	"context"
	"sync"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// lifecycle counts the operations of a synchronizer, so that Close can wait
// for them, and refuses new ones once Close has begun.
type lifecycle struct {
	mu         sync.Mutex
	closed     bool
	operations sync.WaitGroup
	closing    chan struct{} // closed when Close begins
	done       chan struct{} // closed when Close has finished
}

func newLifecycle() *lifecycle {
	return &lifecycle{closing: make(chan struct{}), done: make(chan struct{})}
}

// begin admits one operation. After true the caller must call end.
func (l *lifecycle) begin() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closed {
		return false
	}
	l.operations.Add(1)
	return true
}

func (l *lifecycle) end() { l.operations.Done() }

func (l *lifecycle) isClosed() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.closed
}

// shutdown calls begin at once and finish after every operation has ended.
// Later calls only wait for the first one.
func (l *lifecycle) shutdown(begin, finish func()) {
	l.mu.Lock()
	first := !l.closed
	l.closed = true
	l.mu.Unlock()
	if first {
		close(l.closing)
		begin()
		l.operations.Wait()
		finish()
		close(l.done)
	}
	<-l.done
}

// Done is closed when Close has finished.
func (l *lifecycle) Done() <-chan struct{} { return l.done }

// watchers are the functions registered with Notify.
type watchers struct {
	mu  sync.Mutex
	all map[*watcher]struct{}
}

type watcher struct{ changed func() }

func (w *watchers) add(changed func()) (stop func()) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.all == nil {
		w.all = make(map[*watcher]struct{})
	}
	added := &watcher{changed}
	w.all[added] = struct{}{}
	return func() {
		w.mu.Lock()
		defer w.mu.Unlock()
		delete(w.all, added)
	}
}

// signal calls every function, in no particular order, so that none of them
// always has the first chance at a freed slot. They may call back into the
// scope, and none is called once it has been removed.
func (w *watchers) signal() {
	w.mu.Lock()
	all := make([]*watcher, 0, len(w.all))
	for one := range w.all {
		all = append(all, one)
	}
	w.mu.Unlock()
	for _, one := range all {
		w.mu.Lock()
		_, registered := w.all[one]
		w.mu.Unlock()
		if registered {
			one.changed()
		}
	}
}

func (w *watchers) empty() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.all) == 0
}

// relay returns e as an event of another source.
func relay(e limitful.Event) limitful.Event {
	return limitful.Event{Kind: e.Kind, Reason: e.Reason, Current: e.Current}
}

var errClosed = &limitful.Error{Kind: limitful.ErrClosed}

// checkClaim refuses what no scope of this package can grant.
func checkClaim(name string, claim limitful.SynchronizationClaim) error {
	if name == "" {
		return invalid("scope name", "must not be empty")
	}
	if err := claim.Validate(); err != nil {
		return err
	}
	if claim.Divisor > 1 {
		return invalid("claim Divisor", "is chosen by the provider, got %d", claim.Divisor)
	}
	return nil
}

// claimLocally asks for this instance's part of a limit. The grant carries the
// claim as the caller made it.
func claimLocally(ctx context.Context, local *limitful.InMemoryScope, claim limitful.SynchronizationClaim, divisor int) (limitful.ClaimDecision, error) {
	divided := claim
	divided.Divisor = divisor
	decision, err := local.Claim(ctx, divided)
	if decision.Granted != nil {
		decision.Granted = &limitful.GrantedClaim{Claim: claim}
	}
	return decision, err
}
