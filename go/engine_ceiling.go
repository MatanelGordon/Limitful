package limitful

import "container/heap"

// ceiling bounds the jobs that run in all engines of a domain together. A job
// needs room under it as well as the capacity of its own engine.
//
// An engine whose next job waits for nothing but the ceiling has a claim. Free
// room goes to the claim whose job was queued first, so an engine that is held
// back by its own limit never holds back the others. Nobody has a claim while
// there is room, which is why a job that finds room may take it.
type ceiling struct {
	domain *domain
	limit  int
	claims claims
}

// claim is an engine's place among those that wait for the ceiling.
type claim struct {
	place uint64 // of the job it is for, or zero for no claim
	index int    // in claims
}

// full reports whether the ceiling lets no further job start. Without a ceiling
// there is always room.
func (c *ceiling) full() bool { return c != nil && c.domain.load.InFlight+c.domain.reserved >= c.limit }

// offer takes j, which e's own gate would let start and which may be nil, and
// gives the room under the ceiling to whoever is first in line.
func (c *ceiling) offer(e *engine, j *job, fx *effects) {
	c.enter(e, j)
	for len(c.claims) > 0 && !c.full() {
		first := c.claims[0]
		now := first.clock.Now()
		next := first.front(now, fx)
		// The job the claim is for may have expired, and another one comes later.
		if next != nil && next.place == first.claim.place {
			first.startFront(next, now, fx)
			next = first.front(now, fx)
		}
		c.enter(first, next)
		if first.empty() { // its last job has expired
			first.setActive(false)
		}
	}
}

// enter makes j the job that e claims room for. Nil withdraws the claim.
func (c *ceiling) enter(e *engine, j *job) {
	claimed := e.claim.place != 0
	switch {
	case j != nil && claimed:
		e.claim.place = j.place
		heap.Fix(&c.claims, e.claim.index)
	case j != nil:
		e.claim.place = j.place
		heap.Push(&c.claims, e)
	case claimed:
		heap.Remove(&c.claims, e.claim.index)
		e.claim = claim{}
	}
}

// claims is a heap of engines, the longest waiting job first.
type claims []*engine

func (c claims) Len() int           { return len(c) }
func (c claims) Less(i, j int) bool { return c[i].claim.place < c[j].claim.place }

func (c claims) Swap(i, j int) {
	c[i], c[j] = c[j], c[i]
	c[i].claim.index, c[j].claim.index = i, j
}

func (c *claims) Push(e any) {
	added := e.(*engine) //nolint:forcetypeassert // heap.Push gives back what it was given
	added.claim.index = len(*c)
	*c = append(*c, added)
}

func (c *claims) Pop() any {
	last := len(*c) - 1
	e := (*c)[last]
	(*c)[last] = nil
	*c = (*c)[:last]
	return e
}
