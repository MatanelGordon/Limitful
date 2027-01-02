package limitful

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"
)

// DynamicGroupController gives every key its own limit and its own queue, for
// keys that are known only at run time, such as tenants, API keys or addresses.
// A key gets its group with its first job. A group that has been without work
// for the idle time to live is removed when the controller is next used, or
// instead of its next sample or evaluation if it has a [WithSample] function or
// a [WithAdaptive] policy. One with queued or running work never is.
//
// The limits of the groups add up. [WithGlobalConcurrency] bounds the jobs
// running in all groups together, as it does for a [GroupedRateController].
//
// Create one with [NewDynamicGroupController] or
// [NewDynamicGroupControllerFunc] and share it: it is safe for concurrent use.
type DynamicGroupController[I any, K comparable] struct {
	groupBy   func(I) K
	configure func(K) GroupConfig // nil when every key has the policy shared
	shared    GroupConfig
	owner     *groupOwner
	groups    *groupTable[K]
}

// NewDynamicGroupController returns a controller that applies the same policy,
// group, to every key that groupBy returns. At most maxActiveGroups keys have a
// group at once, and a group is kept for idleTimeToLive after its last work. Both
// are required and finite, because keys are often chosen by clients.
//
// groupBy runs for every job, on the goroutine that submits it, and may run
// concurrently. It must be fast and free of side effects.
//
// With [WithSynchronization], the limit or rate of each group and the limit of
// [WithGlobalConcurrency] count for all controllers on the same scope together,
// as described at [NewRateController] and [NewThroughputController]. A
// [ThroughputGroup] then refuses the options that [NewThroughputController]
// refuses with a scope, and no group can have [WithAdaptive].
//
// The name of a group in the scope is its key as [fmt.Sprint] writes it, so:
//
//   - Keys that are written alike share one limit. A String method that hides
//     the value, as one for secrets may, makes all keys one.
//   - The key "" shares with the ungrouped controllers on the same scope.
//   - A key must be written the same in every instance. A pointer is written as
//     an address, which means nothing to another process.
//   - The written key is part of the names of keys in a shared backend such as
//     Redis, so do not use a secret that is written in clear.
//
// A group returns with the normal limit of its policy, so one that [WithAdaptive]
// has lowered stays while the policy is raising it again, for up to five minutes
// more. After that, or if the policy leaves the limit low, the group goes like
// any other.
//
// The error matches [ErrInvalidConfig] and names the setting that is missing or
// invalid.
func NewDynamicGroupController[I any, K comparable](groupBy func(I) K, group GroupConfig, idleTimeToLive time.Duration, maxActiveGroups int, options ...DynamicOption) (*DynamicGroupController[I, K], error) {
	c, err := newDynamic(groupBy, idleTimeToLive, maxActiveGroups, options)
	if err != nil {
		return nil, err
	}
	c.shared = group
	if _, err := group.newGate(c.owner.config); err != nil {
		return nil, within("group", err)
	}
	if group.kind == concurrencyGroup {
		c.owner.checkLimit("every group", group.limit)
	}
	c.owner.listen()
	c.owner.warnings = append(c.owner.warnings, group.plan.warningsOf("every group")...)
	return c, nil
}

// NewDynamicGroupControllerFunc is [NewDynamicGroupController] for keys with
// different policies. configureGroup runs once for each group that is created,
// and again when a key returns after its group was removed. It runs on the
// goroutine that submits the key's first job, and other jobs of the key wait
// for it. It must be fast and must not use the controller.
//
// A result that is invalid makes those jobs fail with
// [ErrGroupResolutionFailed], caused by [ErrInvalidConfig].
func NewDynamicGroupControllerFunc[I any, K comparable](groupBy func(I) K, configureGroup func(K) GroupConfig, idleTimeToLive time.Duration, maxActiveGroups int, options ...DynamicOption) (*DynamicGroupController[I, K], error) {
	if configureGroup == nil {
		return nil, invalid("configureGroup", "must not be nil")
	}
	c, err := newDynamic(groupBy, idleTimeToLive, maxActiveGroups, options)
	if err != nil {
		return nil, err
	}
	c.configure = configureGroup
	c.owner.listen()
	return c, nil
}

func newDynamic[I any, K comparable](groupBy func(I) K, idleTimeToLive time.Duration, maxActiveGroups int, options []DynamicOption) (*DynamicGroupController[I, K], error) {
	c, err := resolve(options, DynamicOption.dynamicOption)
	if err != nil {
		return nil, err
	}
	var problems []error
	if groupBy == nil {
		problems = append(problems, invalid("groupBy", "must not be nil"))
	}
	if problem := positiveDuration(idleTimeToLive); problem != "" {
		problems = append(problems, invalid("idleTimeToLive", "%s", problem))
	}
	if problem := positive(maxActiveGroups); problem != "" {
		problems = append(problems, invalid("maxActiveGroups", "%s", problem))
	}
	problems = append(problems, c.checkCoordination("DynamicGroupController", groupedNeeds))
	if err := errors.Join(problems...); err != nil {
		return nil, err
	}
	owner := newGroupOwner("dynamic", c)
	return &DynamicGroupController[I, K]{
		groupBy: groupBy,
		owner:   owner,
		groups:  newGroupTable[K](owner, idleTimeToLive, maxActiveGroups),
	}, nil
}

// For returns a gate to the group of input's key. The key is computed and its
// group looked up anew for each job, when it is submitted.
func (c *DynamicGroupController[I, K]) For(input I) *GroupGate {
	return &GroupGate{
		owner: c.owner,
		route: func(ctx context.Context, s submission) error { return c.submit(ctx, input, s) },
		group: func() string {
			key, err := c.keyOf(input)
			if err != nil {
				return ""
			}
			return fmt.Sprint(key)
		},
	}
}

func (c *DynamicGroupController[I, K]) submit(ctx context.Context, input I, s submission) error {
	key, err := c.keyOf(input)
	if err != nil {
		return c.owner.refuse(s, "", &Error{Kind: ErrGroupResolutionFailed, Cause: err})
	}
	if ctx.Err() != nil { // it needs no group
		return c.owner.refuse(s, fmt.Sprint(key), &Error{Kind: ErrCancelled, Stage: Queued, Cause: causeOf(ctx)})
	}
	g, isNew, evicted := c.groups.acquire(key)
	if g == nil {
		c.groups.announce(evicted)
		return c.owner.refuse(s, fmt.Sprint(key), &Error{Kind: ErrGroupCapacityReached})
	}
	defer g.pins.Add(-1)
	c.prepare(g, isNew, evicted)
	select {
	case <-g.ready:
	case <-ctx.Done():
		return c.owner.refuse(s, fmt.Sprint(key), &Error{Kind: ErrCancelled, Stage: Queued, Cause: causeOf(ctx)})
	}
	if g.err != nil {
		return c.owner.refuse(s, g.name, &Error{Kind: ErrGroupResolutionFailed, Cause: g.err})
	}
	return g.engine.do(ctx, s)
}

// keyOf calls groupBy, which is caller code: no lock is held.
func (c *DynamicGroupController[I, K]) keyOf(input I) (key K, err error) {
	err = protect(func() error {
		key = c.groupBy(input)
		// An interface that holds a slice, map or function panics here instead of
		// in the table, under the lock. A NaN would never be found in it again.
		if same := key; same != key {
			return errors.New("groupBy returned a key that is not equal to itself")
		}
		return nil
	})
	return key, err
}

// prepare announces the evicted groups and then, if g is new, creates it.
func (c *DynamicGroupController[I, K]) prepare(g *dynamicGroup[K], isNew bool, evicted []string) {
	if isNew {
		// Deferred, because an observer may leave through runtime.Goexit, and the
		// key's other jobs wait for the group.
		defer c.create(g)
	}
	c.groups.announce(evicted)
}

// create makes the group that acquire has just reserved ready, or fails it. The
// policy is caller code and so is formatting the key: no lock is held.
func (c *DynamicGroupController[I, K]) create(g *dynamicGroup[K]) {
	var policy GroupConfig
	var gate gate
	err := errGoexit
	// Deferred, because runtime.Goexit skips everything else, and the key's
	// other jobs wait for the result.
	defer func() { c.groups.complete(g, policy, gate, err) }()
	err = protect(func() error {
		g.name = fmt.Sprint(g.key)
		policy = c.shared
		if c.configure != nil {
			policy = c.configure(g.key)
		}
		var err error
		if gate, err = policy.newGate(c.owner.config); err != nil {
			return within("configureGroup", err)
		}
		return nil
	})
}

// Snapshot returns the controller's state now. Its cost does not depend on the
// number of groups.
func (c *DynamicGroupController[I, K]) Snapshot() DynamicSnapshot {
	c.owner.Lock()
	defer c.owner.Unlock()
	return c.groups.snapshot()
}

// Warnings returns what the configuration says that cannot work as written, such
// as a limit above [WithGlobalConcurrency], and what the check of the
// [WithAdaptive] policy found. The controller runs all the same. The policies of
// [NewDynamicGroupControllerFunc] are not known here.
func (c *DynamicGroupController[I, K]) Warnings() []ConfigWarning {
	return slices.Clone(c.owner.warnings)
}

// Subscribe returns a stream of the events of all groups that holds up to
// buffer undelivered ones. Further events are dropped and counted, so a slow
// receiver never delays a job. Stop the subscription when done.
//
// Keys are often chosen by clients, so do not use an event's Group as a metric
// label.
func (c *DynamicGroupController[I, K]) Subscribe(buffer int) *Subscription {
	return c.owner.hub.subscribe(buffer)
}

// Close shuts all groups down together, as [RateController.Close] describes for
// one queue, and removes them. One [WithGracefulShutdownPeriod] counts for all of
// them.
func (c *DynamicGroupController[I, K]) Close(mode ShutdownMode) {
	c.owner.close(mode, c.groups.clear)
}

// Done returns a channel that is closed when [DynamicGroupController.Close] has
// finished.
func (c *DynamicGroupController[I, K]) Done() <-chan struct{} { return c.owner.done }

// ConcurrencyBound says how far the number of jobs running in all groups of a
// [DynamicGroupController] is bounded.
type ConcurrencyBound int

const (
	// BoundConfigured means that [WithGlobalConcurrency] is the bound.
	BoundConfigured ConcurrencyBound = iota
	// BoundComputed is the sum of the limits of the groups that exist now. It
	// grows with every new group.
	BoundComputed
	// Unbounded means that a [ThroughputGroup] exists and no ceiling is
	// configured: a throughput limit does not bound the jobs that run.
	Unbounded
)

// String returns the bound's stable lower-case name.
func (b ConcurrencyBound) String() string {
	switch b {
	case BoundConfigured:
		return "configured"
	case BoundComputed:
		return "computed"
	case Unbounded:
		return "unbounded"
	}
	return fmt.Sprintf("concurrency-bound(%d)", int(b))
}

// DynamicSnapshot is the state of a [DynamicGroupController] at one instant.
// The embedded values count the jobs of all groups together.
type DynamicSnapshot struct {
	QueueSnapshot
	// ActiveGroups is the number of groups now, idle ones included. It is the
	// sum of ConcurrencyGroups, ThroughputGroups and the groups whose policy is
	// being computed.
	ActiveGroups, ConcurrencyGroups, ThroughputGroups int
	// PeakActiveGroups is the largest number of groups there ever were at once.
	PeakActiveGroups int
	// EvictedGroups counts the groups removed because they were idle.
	EvictedGroups uint64
	// RefusedJobs counts the jobs refused with [ErrGroupCapacityReached].
	RefusedJobs uint64
	// Bound says what bounds the jobs running at once, and MaxInFlight is that
	// bound, or zero when there is none.
	Bound       ConcurrencyBound
	MaxInFlight int
}
