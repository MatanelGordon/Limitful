// Package limitfultest provides test doubles for Limitful, the way
// net/http/httptest does for net/http. It has no dependencies.
package limitfultest

import (
	"sync"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// ManualClock is a [limitful.Clock] that moves only when Advance or Set is
// called. It is safe for concurrent use.
type ManualClock struct {
	stepping sync.Mutex // held by the one Advance or Set in progress

	mu     sync.Mutex
	now    time.Time
	timers []*timer // in registration order
}

type timer struct {
	due time.Time
	fn  func()
}

var _ limitful.Clock = (*ManualClock)(nil)

// NewManualClock returns a clock that reads start.
func NewManualClock(start time.Time) *ManualClock { return &ManualClock{now: start} }

// Now returns the clock's current time.
func (c *ManualClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

// AfterFunc schedules fn to run during the Advance or Set that reaches d from
// now. A d of zero or less is due at the next Advance, including Advance(0). A
// nil fn panics.
func (c *ManualClock) AfterFunc(d time.Duration, fn func()) (stop func() bool) {
	if fn == nil {
		panic("limitfultest: ManualClock.AfterFunc: nil function")
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	t := &timer{due: c.now.Add(max(d, 0)), fn: fn}
	c.timers = append(c.timers, t)
	return func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.remove(t)
	}
}

// Advance moves the clock forward by d. It steps to each due instant in order
// and runs the functions due there on the calling goroutine, outside the
// clock's lock, in registration order. Functions scheduled while it runs also
// run if they fall due. Calling Advance or Set from such a function deadlocks.
// A negative d panics.
func (c *ManualClock) Advance(d time.Duration) {
	if d < 0 {
		panic("limitfultest: ManualClock.Advance: negative duration")
	}
	c.stepping.Lock()
	defer c.stepping.Unlock()
	c.stepTo(c.Now().Add(d))
}

// Set moves the clock forward to t, running due functions like Advance. It
// panics if t is before Now.
func (c *ManualClock) Set(t time.Time) {
	c.stepping.Lock()
	defer c.stepping.Unlock()
	if t.Before(c.Now()) {
		panic("limitfultest: ManualClock.Set: time moved backwards")
	}
	c.stepTo(t)
}

// Pending returns the number of scheduled functions that have neither run nor
// been stopped.
func (c *ManualClock) Pending() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.timers)
}

func (c *ManualClock) stepTo(target time.Time) {
	for {
		fn := c.nextDue(target)
		if fn == nil {
			return
		}
		fn()
	}
}

// nextDue removes and returns the earliest function due by target, moving the
// clock to its instant. Without one it moves the clock to target.
func (c *ManualClock) nextDue(target time.Time) func() {
	c.mu.Lock()
	defer c.mu.Unlock()
	var next *timer
	for _, t := range c.timers {
		if !t.due.After(target) && (next == nil || t.due.Before(next.due)) {
			next = t
		}
	}
	if next == nil {
		c.now = target
		return nil
	}
	c.remove(next)
	c.now = next.due
	return next.fn
}

// remove deletes t and reports whether it was still scheduled. c.mu is held.
func (c *ManualClock) remove(t *timer) bool {
	for i, scheduled := range c.timers {
		if scheduled == t {
			c.timers = append(c.timers[:i], c.timers[i+1:]...)
			return true
		}
	}
	return false
}
