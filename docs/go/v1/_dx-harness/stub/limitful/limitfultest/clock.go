// Package limitfultest provides test doubles for Limitful, in the manner of
// net/http/httptest. It is part of the core module and has no dependencies.
package limitfultest

import (
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// ManualClock is a limitful.Clock that moves only when Advance or Set is
// called (testing.md § Step time with ManualClock).
type ManualClock struct{}

// NewManualClock returns a clock reading start.
func NewManualClock(start time.Time) *ManualClock { panic("unimplemented") }

func (c *ManualClock) Now() time.Time { panic("unimplemented") }
func (c *ManualClock) AfterFunc(d time.Duration, fn func()) (stop func() bool) {
	panic("unimplemented")
}

// Advance steps to each due instant in order, firing callbacks outside the
// clock's lock, and ends at Now()+d.
func (c *ManualClock) Advance(d time.Duration) { panic("unimplemented") }

// Set moves to t, which must not be earlier than Now; it fires like Advance.
func (c *ManualClock) Set(t time.Time) { panic("unimplemented") }

// Pending reports how many wake-ups are scheduled and not yet fired or stopped.
func (c *ManualClock) Pending() int { panic("unimplemented") }

var _ limitful.Clock = (*ManualClock)(nil)
