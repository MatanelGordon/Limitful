package limitful

import (
	"context"
	"errors"
	"fmt"
	"slices"
)

// Group is one static group of a [GroupedRateController]. Create it with
// [NewGroup]; the zero value is refused.
type Group[I any] struct {
	name        string
	concurrency int
	match       func(I) bool
	options     []GroupOption
}

// NewGroup describes a group that runs at most concurrency jobs at once and
// accepts the inputs for which match returns true. Every group has a queue of
// its own, bounded by [MaxQueued] or else by 1024. With [WithAdaptive] the group
// adapts on its own, below concurrency.
//
// match runs for every job, on the goroutine that submits it, and may run
// concurrently. It must be fast and free of side effects. A mistake in the
// arguments is reported by [NewGroupedRateController].
func NewGroup[I any](name string, concurrency int, match func(I) bool, options ...GroupOption) Group[I] {
	return Group[I]{name: name, concurrency: concurrency, match: match, options: options}
}

// engine adds the group to owner.
func (g Group[I]) engine(owner *groupOwner) (*engine, error) {
	c, err := resolve(g.options, GroupOption.groupOption)
	if err != nil {
		return nil, err
	}
	// The scope of the owner, which rules out what cannot be shared.
	c.scope = owner.config.scope
	var problems []error
	if g.concurrency <= 0 {
		problems = append(problems, invalid("concurrency", "must be positive, got %d", g.concurrency))
	}
	if g.match == nil {
		problems = append(problems, invalid("match", "must not be nil"))
	}
	if err := errors.Join(append(problems, c.checkOverflow(), c.checkSampling(), c.checkAdaptive())...); err != nil {
		return nil, err
	}
	plan, err := c.planAdaptive(g.concurrency)
	if err != nil {
		return nil, err
	}
	owner.warnings = append(owner.warnings, plan.warningsOf(fmt.Sprintf("group %q", g.name))...)
	c.clock = owner.config.clock
	e := newEngine(owner.domain, &slots{limit: g.concurrency}, c, owner.hub, g.name)
	e.adapt(plan)
	return e, nil
}

// GroupedRateController gives each of a fixed set of groups its own concurrency
// limit and its own queue. [WithGlobalConcurrency] also bounds the jobs running
// in all groups together: free room then goes to the job that was queued first
// among those whose group lets them start, so a full group never holds back
// another one. Create one with [NewGroupedRateController] and share it: it is
// safe for concurrent use.
type GroupedRateController[I any] struct {
	owner    *groupOwner
	groups   []staticGroup[I]
	fallback *engine // for inputs that match no group, or nil
}

type staticGroup[I any] struct {
	match  func(I) bool
	engine *engine
}

// NewGroupedRateController returns a controller for these groups, which cannot
// change afterwards. An input belongs to the first group, in the given order,
// whose match function accepts it.
//
// With [WithSynchronization], the limit of each group and that of
// [WithGlobalConcurrency] count for all controllers on the same scope together,
// as described at [NewRateController]. Groups of the same name share a limit, so
// every instance should define them alike.
//
// The error matches [ErrInvalidConfig] when there is no group, a group has an
// empty or duplicate name, an invalid concurrency or option, or no match
// function, [WithDefaultGroup] names no group, or the scope of
// [WithSynchronization] lacks a capability that the groups need.
func NewGroupedRateController[I any](groups []Group[I], options ...GroupedOption) (*GroupedRateController[I], error) {
	c, err := resolve(options, GroupedOption.groupedOption)
	if err != nil {
		return nil, err
	}
	if err := c.checkCoordination("GroupedRateController", groupedNeeds); err != nil {
		return nil, err
	}
	if len(groups) == 0 {
		return nil, invalid("groups", "must not be empty")
	}
	controller := &GroupedRateController[I]{owner: newGroupOwner("grouped", c)}
	names := make(map[string]bool, len(groups))
	for i, g := range groups {
		if g.name == "" {
			return nil, invalid("groups", "group %d has no name", i+1)
		}
		if names[g.name] {
			return nil, invalid("groups", "group %q is defined twice", g.name)
		}
		names[g.name] = true
		e, err := g.engine(controller.owner)
		if err != nil {
			return nil, within(fmt.Sprintf("group %q", g.name), err)
		}
		controller.owner.checkLimit(fmt.Sprintf("group %q", g.name), g.concurrency)
		controller.owner.share(e, g.name, SynchronizationClaim{Limit: g.concurrency})
		controller.groups = append(controller.groups, staticGroup[I]{match: g.match, engine: e})
		if g.name == c.defaultGroup {
			controller.fallback = e
		}
	}
	if c.has("WithDefaultGroup") && controller.fallback == nil {
		return nil, invalid("WithDefaultGroup", "there is no group %q", c.defaultGroup)
	}
	controller.owner.listen()
	return controller, nil
}

// For returns a gate to the group that input belongs to. The group is looked up
// anew for each job, when it is submitted.
func (c *GroupedRateController[I]) For(input I) *GroupGate {
	return &GroupGate{
		owner: c.owner,
		route: func(ctx context.Context, s submission) error {
			e, refusal := c.find(input)
			if refusal != nil {
				return c.owner.refuse(s, "", refusal)
			}
			return e.do(ctx, s)
		},
		group: func() string {
			e, refusal := c.find(input)
			if refusal != nil {
				return ""
			}
			return e.group
		},
	}
}

// find calls the match functions, which are caller code: no lock is held.
func (c *GroupedRateController[I]) find(input I) (*engine, *Error) {
	for _, g := range c.groups {
		matched := false
		if err := protect(func() error { matched = g.match(input); return nil }); err != nil {
			return nil, &Error{Kind: ErrGroupMatcherFailed, Cause: fmt.Errorf("group %q: %w", g.engine.group, err)}
		}
		if matched {
			return g.engine, nil
		}
	}
	if c.fallback == nil {
		return nil, &Error{Kind: ErrUnmatchedGroup}
	}
	return c.fallback, nil
}

// Snapshot returns the controller's state now. The embedded values count the
// jobs of all groups together.
func (c *GroupedRateController[I]) Snapshot() GroupedSnapshot {
	c.owner.Lock()
	defer c.owner.Unlock()
	snapshot := GroupedSnapshot{QueueSnapshot: c.owner.load, Groups: make(map[string]GroupSnapshot, len(c.groups))}
	for _, g := range c.groups {
		gate := g.engine.gate.(*slots) //nolint:forcetypeassert // a static group has no other
		snapshot.Groups[g.engine.group] = GroupSnapshot{QueueSnapshot: g.engine.snapshot(), Allocation: gate.inForce()}
	}
	return snapshot
}

// Warnings returns what the configuration says that cannot work as written, such
// as a group whose limit is above [WithGlobalConcurrency], and what the checks of
// the [WithAdaptive] policies found. The controller runs all the same.
func (c *GroupedRateController[I]) Warnings() []ConfigWarning { return slices.Clone(c.owner.warnings) }

// Subscribe returns a stream of the events of all groups that holds up to
// buffer undelivered ones. Further events are dropped and counted, so a slow
// receiver never delays a job. Stop the subscription when done.
func (c *GroupedRateController[I]) Subscribe(buffer int) *Subscription {
	return c.owner.hub.subscribe(buffer)
}

// Close shuts all groups down together, as [RateController.Close] describes for
// one queue. One [WithGracefulShutdownPeriod] counts for all of them.
func (c *GroupedRateController[I]) Close(mode ShutdownMode) { c.owner.close(mode, func() {}) }

// Done returns a channel that is closed when [GroupedRateController.Close] has
// finished.
func (c *GroupedRateController[I]) Done() <-chan struct{} { return c.owner.done }

// GroupSnapshot is the state of one static group at one instant.
type GroupSnapshot struct {
	QueueSnapshot
	// Allocation is the number of jobs the group may run at once now.
	Allocation int
}

// GroupedSnapshot is the state of a [GroupedRateController] at one instant.
type GroupedSnapshot struct {
	QueueSnapshot
	// Groups holds the state of each group by name. The map is the caller's own.
	Groups map[string]GroupSnapshot
}
