package limitful

import "errors"

// A grouping controller with a scope has one coordination for all its groups.
// Each group claims under its own name, and with the ceiling across all groups,
// so that the scope keeps both over every instance.

// share makes the starts of the group of e need a claim, if the owner has a
// scope. Unless e is new, the lock is held.
func (o *groupOwner) share(e *engine, group string, claim SynchronizationClaim) {
	if o.shared == nil {
		return
	}
	claim.Group = group
	if o.ceiling != nil {
		claim.GlobalConcurrency = o.ceiling.limit
	}
	o.shared.join(e, claim)
}

// listen starts the scope's notifications, once construction cannot fail.
func (o *groupOwner) listen() {
	if o.shared != nil {
		o.shared.listen()
	}
}

// begin reports an outage that is older than the first job.
func (o *groupOwner) begin() {
	if o.shared != nil {
		o.shared.begin()
	}
}

// leave ends the scope's notifications.
func (o *groupOwner) leave() {
	if o.shared != nil {
		o.shared.end()
	}
}

// checkShareable refuses a policy that cannot work under an owner with scope.
func (g GroupConfig) checkShareable(scope SynchronizationScope) error {
	shared := *g.config
	shared.scope = scope
	if err := errors.Join(shared.checkShared(), shared.checkAdaptive()); err != nil {
		return err
	}
	if g.kind != throughputGroup {
		return nil
	}
	return shared.checkCoordination("DynamicGroupController", throughputNeeds)
}
