package limitful

import (
	"context"
	"errors"
	"runtime"
	"strconv"
	"testing"
	"time"
)

// Millions of keys leave no trace: the tables hold only the groups that exist.
func TestTablesStayBounded(t *testing.T) {
	const keys, limit = 50_000, 64
	now := time.Unix(0, 0)
	clock := &stoppedClock{now: now}
	c, err := NewDynamicGroupController(strconv.Itoa, ConcurrencyGroup(1, MaxQueued(1)), time.Second, limit,
		WithClock(clock), WithGlobalConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	for key := range keys {
		clock.now = clock.now.Add(time.Second / 50)
		if err := c.For(key).Do(t.Context(), func(context.Context) error { return nil }); err != nil {
			t.Fatal(err)
		}
		if groups, due, engines := len(c.groups.groups), len(c.groups.idle), len(c.owner.engines); groups != due || groups != engines || groups > limit {
			t.Fatalf("%d groups, %d in the eviction order, %d engines", groups, due, engines)
		}
	}
	s := c.Snapshot()
	if s.EvictedGroups+uint64(s.ActiveGroups) != keys || cap(c.groups.idle) > 2*limit || len(c.owner.ceiling.claims) != 0 {
		t.Errorf("unexpected end: %+v, room for %d", s, cap(c.groups.idle))
	}
	c.Close(Drain)
}

// A job looks at a few idle groups at most.
func TestOneJobDoesNotPayForAllIdleGroups(t *testing.T) {
	const limit = 100
	clock := &stoppedClock{now: time.Unix(0, 0)}
	c, err := NewDynamicGroupController(strconv.Itoa, ConcurrencyGroup(1, MaxQueued(1)), time.Second, limit, WithClock(clock))
	if err != nil {
		t.Fatal(err)
	}
	do := func(key int) {
		if err := c.For(key).Do(t.Context(), func(context.Context) error { return nil }); err != nil {
			t.Fatal(err)
		}
	}
	for key := range limit {
		do(key)
	}
	clock.now = clock.now.Add(time.Hour)
	do(0)
	if n := c.Snapshot().ActiveGroups; n < limit-sweepSteps || n == limit {
		t.Errorf("%d of %d groups left after one job", n, limit)
	}
	for range limit {
		do(0)
	}
	if n := c.Snapshot().ActiveGroups; n != 1 {
		t.Errorf("%d groups left, want the one in use", n)
	}
	c.Close(Drain)
}

// A group that is in use stays pinned between the moment a job finds it and the
// moment it enters the queue, however much time passes.
func TestFoundGroupCannotBeEvicted(t *testing.T) {
	clock := &stoppedClock{now: time.Unix(0, 0)}
	c, err := NewDynamicGroupController(strconv.Itoa, ConcurrencyGroup(1, MaxQueued(1)), time.Second, 1, WithClock(clock))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.For(1).Do(t.Context(), func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	found, _, _ := c.groups.acquire("1")
	clock.now = clock.now.Add(time.Hour)
	if g, _, evicted := c.groups.acquire("2"); g != nil || len(evicted) != 0 {
		t.Errorf("evicted %v, which a job had found", evicted)
	}
	found.pins.Add(-1)
	clock.now = clock.now.Add(time.Second)
	if _, isNew, evicted := c.groups.acquire("2"); !isNew || len(evicted) != 1 {
		t.Errorf("new group %v, evicted %v", isNew, evicted)
	} else {
		c.groups.announce(evicted)
	}
}

// A newcomer looks at a few groups at most, even if the table is full and the
// clocks of all groups have misled it about when they can go.
func TestNewcomerLooksAtFewGroups(t *testing.T) {
	const limit = 100
	owners, stuck := &stoppedClock{now: time.Unix(0, 0)}, &stoppedClock{now: time.Unix(0, 0)}
	c, err := NewDynamicGroupController(strconv.Itoa,
		ThroughputGroup(1, time.Minute, SlidingWindow(), MaxQueued(1), WithClock(stuck)),
		time.Second, limit, WithClock(owners))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(Drain)
	work := func(context.Context) error { return nil }
	for key := range limit {
		if err := c.For(key).Do(t.Context(), work); err != nil {
			t.Fatal(err)
		}
	}
	due := make(map[string]time.Time, limit)
	for key, g := range c.groups.groups {
		due[key] = g.due
	}
	owners.now = owners.now.Add(time.Minute) // the spent credits come back with the other clock
	if err := c.For(limit).Do(t.Context(), work); !errors.Is(err, ErrGroupCapacityReached) {
		t.Errorf("got %v although no group can go", err)
	}
	looked := 0
	for key, g := range c.groups.groups {
		if g.due != due[key] {
			looked++
		}
	}
	if looked == 0 || looked > sweepSteps {
		t.Errorf("looked at %d of %d groups", looked, limit)
	}
	stuck.now = owners.now
	if err := c.For(limit).Do(t.Context(), work); err != nil {
		t.Errorf("no room although a group can go: %v", err)
	}
}

// The idle time of a group begins when its last job expires, also if the end of
// a job in another group brings that to light.
func TestExpiryFoundByAnotherGroup(t *testing.T) {
	clock := &stoppedClock{now: time.Unix(0, 0)} // all timers are late
	c, err := NewDynamicGroupController(strconv.Itoa, ConcurrencyGroup(1, MaxQueued(1), WithQueueWaitTimeout(time.Second)),
		time.Minute, 2, WithClock(clock), WithGlobalConcurrency(1))
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(Drain)
	work := func(context.Context) error { return nil }
	started, release, ended := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		ended <- c.For(1).Do(context.Background(), func(context.Context) error { close(started); <-release; return nil })
	}()
	<-started
	expired := make(chan error, 1)
	go func() { expired <- c.For(2).Do(context.Background(), work) }()
	for c.Snapshot().Queued == 0 {
		runtime.Gosched()
	}
	clock.now = clock.now.Add(time.Hour)
	close(release)
	if err := <-ended; err != nil {
		t.Fatal(err)
	}
	if err := <-expired; !errors.Is(err, ErrTimedOut) {
		t.Fatal(err)
	}
	clock.now = clock.now.Add(time.Minute - 1)
	if err := c.For(3).Do(t.Context(), work); !errors.Is(err, ErrGroupCapacityReached) {
		t.Errorf("got %v before either group was idle for a minute", err)
	}
	clock.now = clock.now.Add(1)
	for key := 3; key < 5; key++ {
		if err := c.For(key).Do(t.Context(), work); err != nil {
			t.Errorf("no room for key %d: %v", key, err)
		}
	}
}

// A timer of a sampler that fires after all, when the controller has closed,
// evicts nothing.
func TestLateTickAfterClose(t *testing.T) {
	clock := &stoppedClock{now: time.Unix(0, 0)}
	sample := func(context.Context, WorkerSnapshot) (int, error) { return 1, nil }
	c, err := NewDynamicGroupController(strconv.Itoa, ConcurrencyGroup(1, MaxQueued(1), WithSample(sample)), time.Second, 1, WithClock(clock))
	if err != nil {
		t.Fatal(err)
	}
	if err := c.For(1).Do(t.Context(), func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	g := c.groups.groups["1"]
	c.Close(Drain)
	clock.now = clock.now.Add(time.Hour)
	g.engine.sampler.tick()
	if n := c.Snapshot().EvictedGroups; n != 0 {
		t.Errorf("%d groups evicted after Close", n)
	}
}

// A policy may serve many groups of many controllers. They read one copy of it
// and the clock of their own controller.
func TestPolicyIsNotCopied(t *testing.T) {
	policy := ConcurrencyGroup(1, MaxQueued(1))
	for _, year := range []int{2000, 3000} {
		clock := &stoppedClock{now: time.Date(year, 1, 1, 0, 0, 0, 0, time.UTC)}
		c, err := NewDynamicGroupControllerFunc(strconv.Itoa, func(string) GroupConfig { return policy }, time.Second, 9, WithClock(clock))
		if err != nil {
			t.Fatal(err)
		}
		if err := c.For(1).Do(t.Context(), func(context.Context) error { return nil }); err != nil {
			t.Fatal(err)
		}
		if e := c.groups.groups["1"].engine; e.config != policy.config || !e.clock.Now().Equal(clock.now) {
			t.Errorf("the group has a configuration of its own, or reads %v in the year %d", e.clock.Now(), year)
		}
		c.Close(Drain)
	}
}

// BenchmarkDynamicGroups shows that a job costs the same beside one idle group
// and beside ten thousand.
func BenchmarkDynamicGroups(b *testing.B) {
	for _, idle := range []int{1, 100, 10_000} {
		b.Run(strconv.Itoa(idle), func(b *testing.B) {
			c, err := NewDynamicGroupController(strconv.Itoa, ConcurrencyGroup(1, MaxQueued(1)), time.Hour, idle+1, WithGlobalConcurrency(4))
			if err != nil {
				b.Fatal(err)
			}
			work := func(context.Context) error { return nil }
			for key := range idle {
				if err := c.For(key).Do(b.Context(), work); err != nil {
					b.Fatal(err)
				}
			}
			ctx, gate := context.Background(), c.For(idle/2)
			b.ReportAllocs()
			for b.Loop() {
				if err := gate.Do(ctx, work); err != nil {
					b.Fatal(err)
				}
			}
			c.Close(Drain)
		})
	}
}
