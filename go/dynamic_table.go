package limitful

import (
	"container/heap"
	"sync/atomic"
	"time"
)

// dynamicGroup is the group of one key.
type dynamicGroup[K comparable] struct {
	key K
	// pins counts the calls that are using the group, from before they see it
	// until they return. It grows only under the lock.
	pins atomic.Int64

	// Written by the goroutine that creates the group, before it closes ready.
	ready  chan struct{}
	name   string
	engine *engine
	err    error // why there is no engine

	// Guarded by the lock.
	policy    GroupConfig
	idleSince time.Time // meaningful while the group has no work
	due       time.Time // no eviction before this time
}

// groupTable holds the groups of a [DynamicGroupController]. The owner's lock
// guards it.
//
// Nothing runs in the background. Each group carries a time before which it
// cannot be evicted, and the earliest one is looked at whenever the table is
// used. Work does not touch that time: a group that turns out to be in use, or
// to have been, gets a later one when its turn comes. So neither a job nor a
// start costs more when there are more groups.
type groupTable[K comparable] struct {
	owner      *groupOwner
	timeToLive time.Duration
	limit      int

	groups   map[K]*dynamicGroup[K]
	byDue    evictionOrder[K] // the groups that are ready
	kinds    map[groupKind]int
	capacity int // sum of the concurrency limits
	peak     int
	evicted  uint64
	refused  uint64
}

func newGroupTable[K comparable](owner *groupOwner, timeToLive time.Duration, limit int) *groupTable[K] {
	return &groupTable[K]{
		owner: owner, timeToLive: timeToLive, limit: limit,
		groups: make(map[K]*dynamicGroup[K]), kinds: make(map[groupKind]int),
	}
}

// acquire returns the group of key, pinned, or nil if there is no room for it or
// the owner is closing. A new group is only reserved: the caller must complete
// it. The caller must also announce the evicted groups, without the lock.
func (t *groupTable[K]) acquire(key K) (g *dynamicGroup[K], isNew bool, evicted []string) {
	t.owner.Lock()
	defer t.owner.Unlock()
	if t.owner.closing {
		return nil, false, nil
	}
	now := t.owner.config.clock.Now()
	g, known := t.groups[key]
	if known {
		// Before the sweep, which might otherwise choose this very group.
		g.pins.Add(1)
		g.idleSince = now
	}
	evicted = t.sweep(now, !known)
	if len(evicted) > 0 {
		t.owner.obligations.Add(1)
	}
	if known {
		return g, false, evicted
	}
	if len(t.groups) >= t.limit {
		t.refused++
		return nil, false, evicted
	}
	g = &dynamicGroup[K]{key: key, ready: make(chan struct{}), idleSince: now}
	g.pins.Add(1)
	t.groups[key] = g
	t.peak = max(t.peak, len(t.groups))
	return g, true, evicted
}

// announce reports groups that acquire evicted.
func (t *groupTable[K]) announce(evicted []string) {
	if len(evicted) == 0 {
		return
	}
	defer t.owner.obligations.Done()
	for _, name := range evicted {
		t.owner.hub.emit(Event{Kind: GroupEvicted, Group: name})
	}
}

// complete ends the creation of g. With an error, or when the owner has begun to
// close, the key has no group again.
func (t *groupTable[K]) complete(g *dynamicGroup[K], policy GroupConfig, gate gate, err error) {
	o := t.owner
	o.Lock()
	if o.closing && err == nil {
		err = &Error{Kind: ErrClosed}
	}
	if err != nil {
		g.err = err
		delete(t.groups, g.key)
		o.Unlock()
		close(g.ready)
		return
	}
	g.policy = policy
	g.engine = newEngine(o.domain, gate, policy.config, o.hub, g.name)
	g.engine.emptied = func() { g.idleSince = o.config.clock.Now() }
	g.due = o.config.clock.Now().Add(t.timeToLive)
	heap.Push(&t.byDue, g)
	t.count(g, 1)
	o.obligations.Add(1)
	o.Unlock()
	close(g.ready)
	defer o.obligations.Done()
	o.hub.emit(Event{Kind: GroupCreated, Group: g.name, Reason: string(policy.kind)})
}

func (t *groupTable[K]) count(g *dynamicGroup[K], change int) {
	t.kinds[g.policy.kind] += change
	if g.policy.kind == concurrencyGroup {
		t.capacity += change * g.policy.limit
	}
}

// sweepSteps bounds the work that one job does for idle groups of other keys.
// It is more than the one group a job can add, so the table still shrinks.
const sweepSteps = 8

// sweep evicts groups that have been idle long enough and returns their names.
// If room is needed and the table is full, it goes on until there is room or no
// group can be evicted.
func (t *groupTable[K]) sweep(now time.Time, needRoom bool) (evicted []string) {
	for step := 0; len(t.byDue) > 0; step++ {
		full := needRoom && len(t.groups) >= t.limit
		g := t.byDue[0]
		if g.due.After(now) || step >= sweepSteps && !full {
			break
		}
		if g.due = t.evictable(g, now); g.due.After(now) {
			heap.Fix(&t.byDue, 0)
			continue
		}
		heap.Pop(&t.byDue)
		delete(t.groups, g.key)
		g.engine.retire()
		t.count(g, -1)
		t.evicted++
		evicted = append(evicted, g.name)
	}
	return evicted
}

// evictable returns a time before which g cannot be evicted. If it is not after
// now, g can be evicted now.
func (t *groupTable[K]) evictable(g *dynamicGroup[K], now time.Time) time.Time {
	if g.pins.Load() > 0 || !g.engine.empty() {
		return now.Add(t.timeToLive)
	}
	due := g.idleSince.Add(t.timeToLive)
	if spent, ok := g.engine.gate.(*credits); ok {
		// A new group would hand out again what this one has just spent. The gate
		// answers on the group's clock, so only the difference counts here.
		theirs := g.engine.config.clock.Now()
		restored, _ := spent.restoredAt(theirs) // always known without a ManualQuota
		due = later(due, now.Add(restored.Sub(theirs)))
	}
	return due
}

// clear forgets every group after the shutdown.
func (t *groupTable[K]) clear() {
	t.owner.Lock()
	defer t.owner.Unlock()
	clear(t.groups)
	clear(t.kinds)
	t.byDue, t.capacity = nil, 0
}

// snapshot is called under the lock.
func (t *groupTable[K]) snapshot() DynamicSnapshot {
	s := DynamicSnapshot{
		QueueSnapshot:     t.owner.load,
		ActiveGroups:      len(t.groups),
		ConcurrencyGroups: t.kinds[concurrencyGroup],
		ThroughputGroups:  t.kinds[throughputGroup],
		PeakActiveGroups:  t.peak,
		EvictedGroups:     t.evicted,
		RefusedJobs:       t.refused,
		Bound:             BoundComputed,
		MaxInFlight:       t.capacity,
	}
	if limit := t.owner.config.globalConcurrency; limit > 0 {
		s.Bound, s.MaxInFlight = BoundConfigured, limit
	} else if s.ThroughputGroups > 0 {
		s.Bound, s.MaxInFlight = Unbounded, 0
	}
	return s
}

// evictionOrder is a heap of groups, the one that is due first at the front.
type evictionOrder[K comparable] []*dynamicGroup[K]

func (o evictionOrder[K]) Len() int           { return len(o) }
func (o evictionOrder[K]) Less(i, j int) bool { return o[i].due.Before(o[j].due) }
func (o evictionOrder[K]) Swap(i, j int)      { o[i], o[j] = o[j], o[i] }

func (o *evictionOrder[K]) Push(g any) {
	*o = append(*o, g.(*dynamicGroup[K])) //nolint:forcetypeassert // heap.Push gives back what it was given
}

func (o *evictionOrder[K]) Pop() any {
	last := len(*o) - 1
	g := (*o)[last]
	(*o)[last] = nil
	*o = (*o)[:last]
	return g
}
