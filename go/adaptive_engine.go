package limitful

import (
	"fmt"
	"time"
)

// adaptivePlan is a policy with its settings, checked for a limit of at most
// ceiling. It is read-only, so any number of groups can follow one plan.
type adaptivePlan struct {
	config           *config
	nominal, ceiling int
	warnings         []ConfigWarning
}

// planAdaptive checks the policy for a limit of at most ceiling, which calls
// caller code. It returns nil if there is none.
func (c *config) planAdaptive(ceiling int) (*adaptivePlan, error) {
	if c.adaptive == nil {
		return nil, nil //nolint:nilnil // no policy is the usual case
	}
	nominal := ceiling
	if p, ok := c.adaptive.(overclockPolicy); ok {
		if p.nominal <= 0 {
			return nil, invalid("DefaultOverclockPolicy", "nominal must be positive, got %d", p.nominal)
		}
		nominal = min(p.nominal, ceiling)
	}
	plan := &adaptivePlan{config: c, nominal: nominal, ceiling: ceiling}
	if err := protect(func() error { plan.warnings = c.adaptive.Check(ceiling); return nil }); err != nil {
		return nil, invalid("WithAdaptive", "Check failed: %w", err)
	}
	return plan, nil
}

// warningsOf returns the warnings of the plan, if any, about one group.
func (p *adaptivePlan) warningsOf(group string) []ConfigWarning {
	if p == nil {
		return nil
	}
	named := make([]ConfigWarning, len(p.warnings))
	for i, w := range p.warnings {
		named[i] = ConfigWarning{Setting: w.Setting, Message: fmt.Sprintf("%s: %s", group, w.Message)}
	}
	return named
}

// adapt lets plan, which may be nil, move the limit of e. Its lock is held
// unless nobody else has e yet.
func (e *engine) adapt(plan *adaptivePlan) {
	if plan == nil {
		return
	}
	a := newAdaptation(plan, e.clock, e)
	e.adaptation = a
	switch g := e.gate.(type) {
	case *slots:
		g.adaptation = a
	case *credits:
		g.resize(e.clock.Now(), a.effective())
	}
}

// emit implements [adaptiveOwner].
func (e *engine) emit(event Event) {
	event.Group = e.group
	e.hub.emit(event)
}

// adaptiveLoad implements [adaptiveOwner]. It first starts what a rate lets
// start by now: an evaluation may come at the instant at which a window begins.
func (e *engine) adaptiveLoad() adaptiveLoad {
	var fx effects
	e.Lock()
	used := 0
	switch g := e.gate.(type) {
	case *slots:
		used = g.taken
	case *credits:
		now := e.clock.Now()
		e.pump(now, &fx)
		front := 0
		if j := e.queue.next(); j != nil {
			front = j.cost
		}
		used = g.inUse(now, front)
	}
	state := e.snapshot()
	e.Unlock()
	fx.apply()
	queued := state.Queued + state.Waiting
	return adaptiveLoad{used: used, queued: queued, busy: queued+state.InFlight > 0}
}

// adaptiveResize implements [adaptiveOwner]. Slots read the new limit
// themselves, so for them it only starts the jobs that now fit.
func (e *engine) adaptiveResize() {
	var fx effects
	e.Lock()
	now := e.clock.Now()
	if g, ok := e.gate.(*credits); ok {
		g.resize(now, e.adaptation.effective())
	}
	e.pump(now, &fx)
	e.Unlock()
	fx.apply()
}

// retireAdaptation ends the adaptation of an engine without jobs that leaves
// its domain, whose lock is held. An evaluation that still runs is caller code
// and may block, so nobody waits for it but the shutdown of the domain.
func (e *engine) retireAdaptation() {
	a := e.adaptation
	if a == nil {
		return
	}
	a.abandon()
	e.obligations.Add(1)
	go func() {
		defer e.obligations.Done()
		a.evaluations.Wait()
	}()
}

// stopAdaptations ends the adaptation of every engine. Call it after shut,
// without the lock.
func (d *domain) stopAdaptations() {
	d.Lock()
	var all []*adaptation
	for e := range d.engines {
		if e.adaptation != nil {
			all = append(all, e.adaptation)
		}
	}
	d.Unlock()
	// Every call is deferred, because an observer may leave through
	// runtime.Goexit. All of them end before the first wait, so that a policy
	// that blocks does not leave the others at work.
	for _, a := range all {
		defer a.evaluations.Wait()
	}
	for _, a := range all {
		defer a.end()
	}
}

// restoredAt returns when the engine of a throughput limit, if nothing starts
// any more, allows as much as a new one. That starts at the nominal limit. A
// lowered one would fill a bucket more slowly and may rise at any time, so it
// does not count.
func (e *engine) restoredAt(now time.Time, spent *credits) time.Time {
	if e.adaptation != nil {
		defer spent.resize(now, spent.limit)
		spent.resize(now, e.adaptation.limit.nominal) // never changes
	}
	at, _ := spent.restoredAt(now) // always known without a ManualQuota
	return at
}
