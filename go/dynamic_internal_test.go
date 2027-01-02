package limitful

import (
	"context"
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
		if groups, due, engines := len(c.groups.groups), len(c.groups.byDue), len(c.owner.engines); groups != due || groups != engines || groups > limit {
			t.Fatalf("%d groups, %d in the eviction order, %d engines", groups, due, engines)
		}
	}
	s := c.Snapshot()
	if s.EvictedGroups+uint64(s.ActiveGroups) != keys || cap(c.groups.byDue) > 2*limit || len(c.owner.ceiling.claims) != 0 {
		t.Errorf("unexpected end: %+v, room for %d", s, cap(c.groups.byDue))
	}
	c.Close(Drain)
}

// A job looks at a few idle groups at most, unless it needs the room.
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
