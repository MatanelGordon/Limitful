package limitful

import (
	"fmt"
	"math/bits"
	"time"
)

// credits is the gate of a throughput limit: a job spends its cost when it
// starts and never gets it back. The strategy, the two kinds of spacing and the
// quota must all agree to a start. Whoever uses it provides the lock.
type credits struct {
	meter   meter
	limit   int // in force now
	ceiling int // the highest limit there will ever be
	most    int // the highest cost that can ever start
	smooth  pace
	spacing time.Duration
	spaced  time.Time // earliest next start under spacing
	quota   *balance  // or nil

	// seen and behind repair a clock that steps backwards: the step counts as
	// no time at all, and time goes on from there.
	seen   time.Time
	behind time.Duration
}

// newThroughputGate returns the gate of a rate. It reads only the smoothing,
// the spacing and the quota from c, which are already valid. Windows and quota
// intervals are counted from now.
//
// The error matches [ErrInvalidConfig] and names limit, per or strategy.
func newThroughputGate(limit int, per time.Duration, strategy ThroughputStrategy, c *config, now time.Time) (*credits, error) {
	switch {
	case limit <= 0:
		return nil, invalid("limit", "must be positive, got %d", limit)
	case per <= 0:
		return nil, invalid("per", "must be positive, got %v", per)
	case strategy.kind == 0:
		return nil, invalid("strategy", "must come from FixedWindow, SlidingWindow or TokenBucket")
	case strategy.kind == TokenBucketKind && strategy.capacity <= 0:
		return nil, invalid("strategy", "TokenBucket capacity must be positive, got %d", strategy.capacity)
	}
	g := &credits{
		meter: strategy.meter(limit, per, now), limit: limit, ceiling: limit,
		spacing: c.minimumStartSpacing, seen: now,
	}
	g.most = g.meter.most()
	if c.smooth {
		g.smooth = pace{limit: limit, per: per}
	}
	if c.quota.kind != 0 {
		g.quota = newBalance(c.quota, now)
		g.most = min(g.most, g.quota.most())
	}
	return g, nil
}

// clone returns an independent copy, to try starts on.
func (g *credits) clone() *credits {
	c := *g
	c.meter = g.meter.clone()
	if g.quota != nil {
		c.quota = g.quota.clone()
	}
	return &c
}

// steady returns now on a clock that never steps backwards.
func (g *credits) steady(now time.Time) time.Time {
	now = now.Add(g.behind)
	if step := g.seen.Sub(now); step > 0 {
		g.behind += step
		return g.seen
	}
	g.seen = now
	return now
}

func (g *credits) price(requested *int) (int, error) {
	switch {
	case requested == nil:
		return 1, nil
	case *requested <= 0:
		return 0, fmt.Errorf("a Cost must be positive, got %d", *requested)
	case *requested > g.most:
		return 0, fmt.Errorf("a Cost of %d could never start: at most %d credits are available at once", *requested, g.most)
	}
	return *requested, nil
}

// resize changes the limit from now on, to at most the one that the gate was
// made with. It neither adds nor takes back credits.
func (g *credits) resize(now time.Time, limit int) {
	now = g.steady(now)
	g.meter.resize(now, limit)
	g.smooth.resize(now, limit)
	g.limit = limit
}

func (g *credits) check(now time.Time, cost int) eligibility {
	at := g.soonest(now, cost)
	if g.quota != nil {
		covered, known := g.quota.fits(g.seen, cost)
		if !known {
			return eligibility{}
		}
		at = later(at, covered.Add(-g.behind))
	}
	if !at.After(now) {
		return eligibility{ready: true}
	}
	return eligibility{at: at}
}

// earliest returns a time before which no job of this cost can start, whatever
// happens to other jobs. A lowered limit does not count, because it may rise at
// any time, nor does the quota, because its owner may add to it.
func (g *credits) earliest(now time.Time, cost int) time.Time {
	if g.limit < g.ceiling {
		g = g.clone()
		g.resize(now, g.ceiling)
	}
	return g.soonest(now, cost)
}

// soonest returns when a job of this cost can start at the limit in force, if
// nothing else starts and the quota covers it.
func (g *credits) soonest(now time.Time, cost int) time.Time {
	at := later(g.meter.fits(g.steady(now), cost), later(g.smooth.next, g.spaced))
	return at.Add(-g.behind)
}

// inUse returns how much of the limit is in use, as a number of credits. It is
// all of it if the rate holds back the job at the front of the queue, which
// costs front. Without one, front is zero.
func (g *credits) inUse(now time.Time, front int) int {
	now = g.steady(now)
	if front > 0 && later(g.meter.fits(now, front), g.smooth.next).After(now) {
		return g.limit
	}
	return g.meter.use(now)
}

func (g *credits) take(now time.Time, cost int) {
	now = g.steady(now)
	g.meter.spend(now, cost)
	g.smooth.start(now, cost)
	g.spaced = now.Add(g.spacing)
	if g.quota != nil {
		g.quota.spend(now, cost)
	}
}

// release does nothing: the end of a job gives no credit back.
func (g *credits) release(time.Time, int) {}

// left returns the highest cost that the strategy and the quota cover now. A
// job may still have to wait for its distance to the last start.
func (g *credits) left(now time.Time) int {
	now = g.steady(now)
	left := g.meter.left(now)
	if g.quota != nil {
		g.quota.update(now)
		left = min(left, g.quota.stored)
	}
	return left
}

// restoredAt returns when the gate, if nothing starts any more, allows as much
// as a new one. It reports false if that never happens by itself, because a
// manual quota was used.
func (g *credits) restoredAt(now time.Time) (time.Time, bool) {
	at := g.soonest(now, g.meter.most())
	if g.quota == nil {
		return at, true
	}
	full, ok := g.quota.restored(g.seen)
	return later(at, full.Add(-g.behind)), ok
}

// adjust changes the balance of the quota, which must exist.
func (g *credits) adjust(now time.Time, delta int) (previous, current int, err error) {
	return g.quota.adjust(g.steady(now), delta)
}

func later(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}

// pace keeps the next start away for as long as the rate takes to earn what
// the last one cost. The zero value keeps nothing away.
type pace struct {
	limit int
	per   time.Duration
	next  time.Time
	// rounded is how much later next is than the exact time, in units of
	// 1/limit nanoseconds. A start at next takes it into account, so that
	// rounding does not add up.
	rounded uint64
}

// start moves the schedule on from the time the job really started: what a late
// start has missed is never made up for.
func (p *pace) start(now time.Time, cost int) {
	if p.limit == 0 {
		return
	}
	var early uint64
	if now.Equal(p.next) {
		early = p.rounded
	}
	if hi, lo := bits.Mul64(uint64(cost), uint64(p.per)); hi == 0 && lo <= early {
		p.rounded = early - lo // the next start falls into the same nanosecond
		return
	}
	wait, rounded := divideUp(cost, p.per, early, p.limit)
	p.next, p.rounded = now.Add(wait), rounded
}

// resize changes the limit. The credits that are still to be earned for the
// last start stay the same and are earned at the new rate.
func (p *pace) resize(now time.Time, limit int) {
	if p.limit == 0 {
		return
	}
	if wait := p.next.Sub(now); wait > 0 {
		wait, p.rounded = divideUp(p.limit, wait, p.rounded, limit)
		p.next = now.Add(wait)
	} else {
		p.rounded = 0
	}
	p.limit = limit
}
