package limitful

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
)

// GroupGate submits jobs to the group of one input. [GroupedRateController.For]
// and [DynamicGroupController.For] return it. It borrows its controller: it
// holds no capacity, has nothing to close, and looks its group up again for
// every job.
type GroupGate struct {
	owner *groupOwner
	route func(ctx context.Context, s submission) error
	// group names the group of the input, or returns "" when there is none.
	group func() string
}

var _ JobController = (*GroupGate)(nil)

// Do runs fn under the limits of the group, like [RateController.Do]. It also
// returns an [*Error] of one of these categories when the input leads to no
// group, and then never calls fn:
//
//   - [ErrUnmatchedGroup] or [ErrGroupMatcherFailed] from a
//     [GroupedRateController].
//   - [ErrGroupResolutionFailed] or [ErrGroupCapacityReached] from a
//     [DynamicGroupController].
func (g *GroupGate) Do(ctx context.Context, fn func(context.Context) error) error {
	return g.submit(ctx, submission{fn: fn})
}

// DoWith is [GroupGate.Do] with options for this one job. It can also return an
// [*Error] of category [ErrInvalidJobOptions], for a Cost that the group does
// not accept, or [ErrDeadlineUnreachable], for a Deadline that cannot be met.
func (g *GroupGate) DoWith(ctx context.Context, job JobOptions, fn func(context.Context) error) error {
	return g.submit(ctx, submission{options: job, fn: fn})
}

func (g *GroupGate) submit(ctx context.Context, s submission) error {
	if err := s.check(ctx); err != nil {
		return err
	}
	g.owner.begin()
	return g.route(ctx, s)
}

func (g *GroupGate) emit(e Event) {
	e.Group = g.group()
	g.owner.hub.emit(e)
}

// groupOwner is what both grouping controllers are made of: the domain of all
// their groups, one stream of events and one shutdown.
type groupOwner struct {
	*domain
	hub      *eventHub
	warnings []ConfigWarning
	stopped  atomic.Bool
	done     chan struct{}
	shared   *coordination // nil without WithSynchronization
}

func newGroupOwner(prefix string, c *config) *groupOwner {
	o := &groupOwner{
		domain: newDomain(c),
		hub:    newEventHub(nextID(prefix), c.clock, c.observer),
		done:   make(chan struct{}),
	}
	if c.scope != nil {
		o.shared = newCoordination(o.domain, c.scope, o.hub)
	}
	return o
}

// checkLimit warns about a group that can never use its whole limit.
func (o *groupOwner) checkLimit(group string, limit int) {
	if o.ceiling != nil && limit > o.ceiling.limit {
		o.warnings = append(o.warnings, ConfigWarning{
			Setting: "WithGlobalConcurrency",
			Message: fmt.Sprintf("%s may run %d jobs, but all groups together only %d", group, limit, o.ceiling.limit),
		})
	}
}

// refuse settles a job that has reached no group. Once the shutdown has begun,
// that is the reason.
func (o *groupOwner) refuse(s submission, group string, refusal *Error) error {
	o.Lock()
	closing := o.closing
	if !closing {
		o.obligations.Add(1)
	}
	o.Unlock()
	if closing {
		refusal = &Error{Kind: ErrClosed}
	} else {
		defer o.obligations.Done()
	}
	refusal.JobID = s.options.ID
	if refusal.JobID == "" {
		refusal.JobID = nextID("job")
	}
	s.track.refused(refusal)
	if errors.Is(refusal, ErrGroupCapacityReached) {
		o.hub.emit(Event{Kind: GroupCapacityReached, Group: group})
	}
	o.hub.emit(Event{
		Kind: ItemComplete, JobID: refusal.JobID, TaskName: s.task, Group: group,
		Stage: refusal.Stage, Err: refusal,
	})
	return refusal
}

// close shuts all groups down together and returns when that is over. It calls
// last when nothing is left, before the end is announced.
func (o *groupOwner) close(mode ShutdownMode, last func()) {
	// Deferred, because shut calls the observer, which may leave through
	// runtime.Goexit.
	defer o.finish(last)
	o.shut(mode)
}

func (o *groupOwner) finish(last func()) {
	if !o.stopped.CompareAndSwap(false, true) {
		<-o.done
		return
	}
	defer func() {
		// Deferred, because the scope is caller code.
		defer close(o.done)
		defer o.hub.close()
		o.wait()
		o.leave()
		last()
	}()
	o.stopAdaptations()
}
