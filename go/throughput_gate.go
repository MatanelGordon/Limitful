package limitful

import (
	"fmt"
	"time"
)

// credits is the gate of a throughput limit: a job spends its cost when it
// starts and never gets it back. The strategy, the two kinds of spacing and the
// quota must all agree to a start. Whoever uses it provides the lock.
//
// It works on a time of its own, which never steps backwards: see steady. Every
// time it returns is one of the caller's clock: see onClock.
type credits struct {
	meter   meter
	limit   int           // in force now
	ceiling int           // the highest limit there will ever be
	most    int           // the highest cost that can ever start
	smooth  time.Duration // the period of the limit, or zero without a smooth pace
	paced   time.Time     // earliest next start under the smooth pace
	spacing time.Duration
	spaced  time.Time // earliest next start under spacing
	quota   *balance  // or nil

	seen   time.Time     // the latest steady time
	behind time.Duration // by how much the clock has stepped back in total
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
		g.smooth = per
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

// steady returns now as the gate's own time, which never steps backwards. If the
// clock does, against its contract, the step counts as no time at all. So does
// the time between the last look at the clock and the step, because nobody can
// tell how much it was. Jobs may start that much later, but never too early.
func (g *credits) steady(now time.Time) time.Time {
	now = now.Add(g.behind)
	if step := g.seen.Sub(now); step > 0 {
		g.behind += step
		return g.seen
	}
	g.seen = now
	return now
}

// onClock returns at, a time of the gate, on the clock that has just read now. It
// counts from that reading. A time derived from an old reading would keep that
// one's wall clock, which is wrong once the system clock has been set.
func (g *credits) onClock(now, at time.Time) time.Time {
	return now.Add(max(0, at.Sub(g.steady(now))))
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
// made with. It neither adds nor takes back credits, and a smooth pace keeps the
// distance to the last start.
func (g *credits) resize(now time.Time, limit int) {
	g.meter.resize(g.steady(now), limit)
	g.limit = limit
}

func (g *credits) check(now time.Time, cost int) eligibility {
	steady := g.steady(now)
	at := g.soonest(steady, cost)
	if g.quota != nil {
		covered, known := g.quota.fits(steady, cost)
		if !known {
			return eligibility{}
		}
		at = later(at, covered)
	}
	if !at.After(steady) {
		return eligibility{ready: true}
	}
	return eligibility{at: g.onClock(now, at)}
}

// earliest returns a time before which no job of this cost can start, whatever
// happens to other jobs. A lowered limit does not count, because it may rise at
// any time, nor does the quota, because its owner may add to it.
func (g *credits) earliest(now time.Time, cost int) time.Time {
	if g.limit < g.ceiling {
		g = g.clone()
		g.resize(now, g.ceiling)
	}
	return g.onClock(now, g.soonest(g.steady(now), cost))
}

// soonest returns when a job of this cost can start at the limit in force, if
// nothing else starts and the quota covers it. Both times are the gate's own. Any
// time that is not after the given one means that it can start now.
func (g *credits) soonest(steady time.Time, cost int) time.Time {
	return later(g.meter.fits(steady, cost), later(g.paced, g.spaced))
}

// inUse returns how much of the limit is in use, as a number of credits. It is
// all of it if the rate holds back the job at the front of the queue, which
// costs front. Without one, front is zero.
func (g *credits) inUse(now time.Time, front int) int {
	now = g.steady(now)
	if front > 0 && later(g.meter.fits(now, front), g.paced).After(now) {
		return g.limit
	}
	return g.meter.use(now)
}

func (g *credits) take(now time.Time, cost int) {
	now = g.steady(now)
	g.meter.spend(now, cost)
	if g.smooth > 0 {
		// Counted from the real start: what a late one has missed is never made
		// up for.
		g.paced = now.Add(divideUp(cost, g.smooth, 0, g.limit))
	}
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
	steady := g.steady(now)
	at, known := g.soonest(steady, g.meter.most()), true
	if g.quota != nil {
		var full time.Time
		full, known = g.quota.restored(steady)
		at = later(at, full)
	}
	return g.onClock(now, at), known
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
