package limitful

import (
	"context"
	"errors"
	"runtime"
	"slices"
	"strconv"
	"testing"
	"time"
)

// A job cannot start at once under a full ceiling, although its own gate has
// room, and no answer about it may say so.
func TestNothingStartsAtOnceUnderAFullCeiling(t *testing.T) {
	e := engineFor(t, &slots{limit: 2})
	e.ceiling = &ceiling{domain: e.domain, limit: 1}
	if _, ok := e.canStart(JobOptions{}); !ok {
		t.Error("the first job could not start")
	}
	release := make(chan struct{})
	running := e.submit(t.Context(), submission{fn: func(context.Context) error { <-release; return nil }})
	if _, ok := e.canStart(JobOptions{}); ok {
		t.Error("another job could start at once")
	}
	close(release)
	<-running.done
}

// GRC-007: when the job that an engine has claimed the ceiling for has expired,
// its next one does not inherit the place: an older job of another engine goes
// first.
func TestExpiredClaimIsNotInherited(t *testing.T) {
	clock := &stoppedClock{now: time.Unix(0, 0)} // all timers are late
	c, err := NewDynamicGroupController(strconv.Itoa, ConcurrencyGroup(1, MaxQueued(9)), time.Hour, 9,
		WithClock(clock), WithGlobalConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan string, 9)
	release := make(chan struct{})
	submit := func(key int, name string, deadline time.Time) <-chan error {
		before := c.Snapshot()
		done := make(chan error, 1)
		go func() {
			done <- c.For(key).DoWith(context.Background(), JobOptions{Deadline: deadline}, func(context.Context) error {
				started <- name
				<-release
				return nil
			})
		}()
		for c.Snapshot().QueueSnapshot == before.QueueSnapshot {
			runtime.Gosched()
		}
		return done
	}
	submit(0, "running", time.Time{})
	expired := submit(1, "expired", clock.now.Add(time.Second))
	submit(2, "older", time.Time{})
	submit(1, "younger", time.Time{})
	clock.now = clock.now.Add(time.Minute)
	close(release)
	if err := <-expired; !errors.Is(err, ErrTimedOut) {
		t.Errorf("got %v", err)
	}
	c.Close(Drain)
	close(started)
	var got []string
	for name := range started {
		got = append(got, name)
	}
	if !slices.Equal(got, []string{"running", "older", "younger"}) {
		t.Errorf("started %v", got)
	}
}
