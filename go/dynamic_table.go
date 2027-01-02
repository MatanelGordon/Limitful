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
	policy GroupConfig
	due    time.Time // no eviction before this time; only for a group in idle
	index  int       // in idle, or -1
}

// groupTable holds the groups of a [DynamicGroupController]. The owner's lock
// guards it.
//
// Groups without work are kept in the order in which they may be evicted, and a
// group with work is not among them. So whoever needs room finds it at the
// front, however many groups there are, or knows that there is none. Nothing
// runs in the background: the front is looked at whenever the table is used, and
// a group also looks at itself before each sample and before each evaluation of
// its [AdaptiveCapacityPolicy].
type groupTable[K comparable] struct {
	owner      *groupOwner
	timeToLive time.Duration
	limit      int

	groups   map[K]*dynamicGroup[K]
	idle     evictionOrder[K] // the groups that are ready and have no work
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
		if g.index >= 0 {
			g.due = later(g.due, now.Add(t.timeToLive))
			heap.Fix(&t.idle, g.index)
		}
	}
	evicted = t.sweep(now)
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
	g = &dynamicGroup[K]{key: key, ready: make(chan struct{}), index: -1}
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
	o.share(g.engine, g.name, SynchronizationClaim{Limit: policy.limit, Per: policy.per, Strategy: policy.strategy})
	g.engine.adapt(policy.plan)
	g.engine.activity = func(active bool) {
		if active {
			heap.Remove(&t.idle, g.index)
		} else {
			t.rest(g)
		}
	}
	if g.engine.sampler != nil {
		g.engine.sampler.retire = func() { t.retire(g) }
	}
	if g.engine.adaptation != nil {
		g.engine.adaptation.retire = func() { t.retire(g) }
	}
	t.rest(g)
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

// rest puts g, which has no work, among the idle groups.
func (t *groupTable[K]) rest(g *dynamicGroup[K]) {
	now := t.owner.config.clock.Now()
	g.due = later(now.Add(t.timeToLive), t.restored(g, now))
	heap.Push(&t.idle, g)
}

// restored returns when g, if nothing starts any more, allows as much as a new
// group. Earlier, a new group would hand out again what g has just spent.
func (t *groupTable[K]) restored(g *dynamicGroup[K], now time.Time) time.Time {
	spent, ok := g.engine.gate.(*credits)
	if !ok {
		return now
	}
	// The gate answers on the group's clock, so only the difference counts here.
	theirs := g.engine.clock.Now()
	return now.Add(g.engine.restoredAt(theirs, spent).Sub(theirs))
}

// sweepSteps bounds the work that one job does for the groups of other keys: it
// looks at no more than this many, whether the table is full or not. It is more
// than the one group a job can add, so the table still shrinks.
//
// A full table needs only the first of them, because a group at the front that
// is due can go. There are three exceptions, and each group that turns out to be
// one moves back in the order: a call has found the group and for a whole time
// to live not reached its queue, the group's own clock is slower than the
// owner's, or an [AdaptiveCapacityPolicy] still moves its limit. A newcomer that
// meets nothing else is refused, and the next one goes on from there.
const sweepSteps = 8

// sweep evicts groups that have been idle long enough and returns their names.
func (t *groupTable[K]) sweep(now time.Time) (evicted []string) {
	for range sweepSteps {
		if len(t.idle) == 0 || t.idle[0].due.After(now) {
			break
		}
		if g := t.idle[0]; t.evictable(g, now) {
			t.evict(g)
			evicted = append(evicted, g.name)
		}
	}
	return evicted
}

// evictable reports whether g, which is idle, can be evicted now. If not, it
// gives g a later turn.
func (t *groupTable[K]) evictable(g *dynamicGroup[K], now time.Time) bool {
	switch a := g.engine.adaptation; {
	case g.pins.Load() > 0:
		g.due = now.Add(t.timeToLive)
	case a != nil && a.settling(now):
		g.due = now.Add(evaluateEvery)
	default:
		g.due = later(g.due, t.restored(g, now))
	}
	heap.Fix(&t.idle, g.index)
	return !g.due.After(now)
}

func (t *groupTable[K]) evict(g *dynamicGroup[K]) {
	heap.Remove(&t.idle, g.index)
	delete(t.groups, g.key)
	g.engine.retire()
	t.count(g, -1)
	t.evicted++
}

// retire evicts g if it has been idle long enough. Its sampler and its
// adaptation call it, because they would otherwise work for a key that nobody
// uses any more until the next job of another key. It leaves the other groups
// alone: if an observer ends this goroutine, only the work for g ends with it.
func (t *groupTable[K]) retire(g *dynamicGroup[K]) {
	o := t.owner
	o.Lock()
	now := o.config.clock.Now()
	if o.closing || g.index < 0 || g.due.After(now) || !t.evictable(g, now) {
		o.Unlock()
		return
	}
	t.evict(g)
	o.obligations.Add(1)
	o.Unlock()
	t.announce([]string{g.name})
}

// clear forgets every group after the shutdown.
func (t *groupTable[K]) clear() {
	t.owner.Lock()
	defer t.owner.Unlock()
	clear(t.groups)
	clear(t.kinds)
	t.idle, t.capacity = nil, 0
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

func (o evictionOrder[K]) Swap(i, j int) {
	o[i], o[j] = o[j], o[i]
	o[i].index, o[j].index = i, j
}

func (o *evictionOrder[K]) Push(g any) {
	added := g.(*dynamicGroup[K]) //nolint:forcetypeassert // heap.Push gives back what it was given
	added.index = len(*o)
	*o = append(*o, added)
}

func (o *evictionOrder[K]) Pop() any {
	last := len(*o) - 1
	g := (*o)[last]
	(*o)[last] = nil
	*o = (*o)[:last]
	g.index = -1
	return g
}
