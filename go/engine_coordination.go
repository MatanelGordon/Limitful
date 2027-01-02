package limitful

import (
	"math"
	"sync/atomic"
	"time"
)

// coordination connects the engines of one owner to a synchronization scope. The
// scope may take long to answer and may call back at any time, so nobody calls
// it under the lock.
type coordination struct {
	*domain
	scope SynchronizationScope
	hub   *eventHub
	begun atomic.Bool
	stop  func() // ends the scope's notifications

	// Guarded by the lock.
	looking bool // a goroutine looks at the scope's health
	stale   bool // the health may have changed since it did

	phase EventKind // the last announced; only the goroutine that looks uses it
}

// newCoordination connects the engines of d to scope. Each engine has to join,
// and one call of listen starts the scope's notifications.
func newCoordination(d *domain, scope SynchronizationScope, hub *eventHub) *coordination {
	return &coordination{domain: d, scope: scope, hub: hub, phase: Recovered}
}

// join makes every start of e need a claim on the scope. Each claim is template
// with its own ID and Cost. Unless e is new, the lock is held.
func (c *coordination) join(e *engine, template SynchronizationClaim) {
	e.desk = &claimDesk{coordination: c, template: template, most: math.MaxInt}
}

// listen must not run under the lock, and needs every engine to have joined that
// the domain has by now.
func (c *coordination) listen() { c.stop = c.scope.Notify(c.changed) }

// coordinate connects the one engine of a controller to scope.
func (e *engine) coordinate(scope SynchronizationScope, template SynchronizationClaim) *coordination {
	c := newCoordination(e.domain, scope, e.hub)
	c.join(e, template)
	c.listen()
	return c
}

// begin reports an outage that is older than the owner's first job. It is not a
// sync.Once: the other callers would wait for the observer, and one that submits
// a job itself would wait forever.
func (c *coordination) begin() {
	if !c.begun.Load() && c.begun.CompareAndSwap(false, true) {
		c.look()
	}
}

// end leaves the scope.
func (c *coordination) end() {
	c.guard(c.stop)
}

// guard calls a function of the scope that returns no error. A panic in it is an
// event.
func (c *coordination) guard(call func()) (ok bool) {
	err := protect(func() error { call(); return nil })
	if err != nil {
		c.hub.emit(Event{Kind: Failed, Reason: "synchronization", Err: err})
	}
	return err == nil
}

// changed hears that a denied claim may succeed now, or that the scope's health
// has changed.
func (c *coordination) changed() {
	// Deferred, because an observer may call runtime.Goexit.
	defer c.retry()
	c.look()
}

// retry lets every engine ask again about the jobs that were denied. It looks at
// every engine of the domain, so its cost grows with the number of groups.
func (c *coordination) retry() {
	var fx effects
	c.Lock()
	for e := range c.engines {
		e.desk.heard++
		e.desk.denied = denial{}
	}
	if c.ceiling != nil {
		// All must be in line for the room under the ceiling before any gets it.
		for e := range c.engines {
			c.ceiling.enter(e, e.front(e.clock.Now(), &fx))
		}
	}
	for e := range c.engines {
		e.pump(e.clock.Now(), &fx)
	}
	c.Unlock()
	fx.apply()
}

// look announces a change of the scope's health. One goroutine at a time does
// it, so that the events keep the order of the changes. Close waits for it, and
// once no job is left it is too late to announce anything.
func (c *coordination) look() {
	c.Lock()
	c.stale = true
	over := c.closing && c.load.Queued+c.load.InFlight == 0
	if c.looking || over {
		c.Unlock()
		return
	}
	c.looking = true
	c.obligations.Add(1)
	c.Unlock()
	defer c.obligations.Done()
	gone := true
	defer func() {
		if gone { // an observer called runtime.Goexit
			c.Lock()
			c.looking = false
			c.Unlock()
		}
	}()
	for c.mustLook() {
		var now ProviderSnapshot
		if !c.guard(func() { now = c.scope.Snapshot() }) {
			continue
		}
		phase := Recovered
		switch {
		case now.Reconciling:
			phase = Reconciling
		case now.Degraded:
			phase = Degraded
		}
		if phase != c.phase {
			c.phase = phase
			c.hub.emit(Event{Kind: phase, Current: max(now.LimitDivisor, 1)})
		}
	}
	gone = false
}

// mustLook reports whether the health may have changed again. If not, the next
// change is for someone else to look at.
func (c *coordination) mustLook() bool {
	c.Lock()
	defer c.Unlock()
	again := c.stale
	c.stale = false
	c.looking = again
	return again
}

// failed reports an error of the scope that no caller receives.
func (c *coordination) failed(j *job, err error) {
	c.hub.emit(Event{
		Kind: Failed, JobID: j.id(), TaskName: j.task, Group: j.engine.group, Reason: "synchronization", Err: err,
	})
}

// claimDesk is what one engine knows about its claims on a scope. The engine's
// lock guards it.
type claimDesk struct {
	*coordination
	template SynchronizationClaim

	// asking counts the claims that wait for an answer. After a denial only one
	// may, and every grant doubles that number. Without this bound, an engine
	// with many free slots would ask once for each of them whenever a single
	// shared one becomes free.
	asking, most int
	cost         int // of those claims together
	denied       denial
	heard        uint64 // notifications so far
}

// denial holds back the jobs that cost at least as much as the denied one. Its
// zero value holds back none.
type denial struct {
	cost  int
	until time.Time // zero means the next notification
}

// check says whether a claim for a job of this cost may be sent.
func (d *claimDesk) check(now time.Time, cost int) eligibility {
	// More credits than can be available at once are never granted at once.
	tooMuch := d.template.Per > 0 && d.cost+cost > d.template.maxCost()
	if d.asking >= d.most || d.asking > 0 && tooMuch {
		return eligibility{}
	}
	if d.denied.cost > 0 && cost >= d.denied.cost && (d.denied.until.IsZero() || now.Before(d.denied.until)) {
		return eligibility{at: d.denied.until}
	}
	return eligibility{ready: true}
}

// granted lets twice as many claims wait.
func (d *claimDesk) granted() {
	if d.most <= math.MaxInt/2 {
		d.most *= 2
	}
}

// deny holds back j and what costs as much, unless a notification that
// overtook the denial makes it worth asking again at once.
func (d *claimDesk) deny(j *job, retryAfter time.Duration, now time.Time) {
	d.most = 1
	if d.heard != j.permit.heard {
		return
	}
	d.denied = denial{cost: j.cost}
	if retryAfter > 0 {
		d.denied.until = now.Add(retryAfter)
	}
}

// checkCoordination refuses a scope that cannot give utility what it needs.
func (c *config) checkCoordination(utility string, needs Capabilities) error {
	if c.scope == nil {
		return nil
	}
	return checkScope(utility, c.scope, needs)
}
