package limitful

import "time"

// Clock is the source of time for every utility. Supply your own with
// [WithClock] to simulate or replay time; tests usually want
// limitfultest.ManualClock.
//
// A Clock must be safe for concurrent use. Limitful may call Now, AfterFunc and
// stop while it holds a lock that fn needs, so none of them may call fn or wait
// for a running one, and a Clock must not use the utility it serves.
type Clock interface {
	// Now returns the current time. It must never go backwards.
	Now() time.Time
	// AfterFunc calls fn once, d from now and after AfterFunc has returned. The
	// returned stop function reports whether it prevented the call.
	AfterFunc(d time.Duration, fn func()) (stop func() bool)
}

// systemClock reads the process clock. Inside a testing/synctest bubble that
// is the bubble's virtual clock.
type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }

func (systemClock) AfterFunc(d time.Duration, fn func()) func() bool {
	return time.AfterFunc(d, fn).Stop
}
