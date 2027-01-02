package limitful

import "strings"

// Validate reports what is wrong with a claim that no scope could ever grant,
// as an [ErrInvalidConfig]. Scopes call it first, so that every provider
// refuses the same claims.
func (c SynchronizationClaim) Validate() error {
	switch {
	case c.ID == "":
		return invalid("claim ID", "must not be empty")
	case c.Limit <= 0:
		return invalid("claim Limit", "must be positive, got %d", c.Limit)
	case c.GlobalConcurrency < 0:
		return invalid("claim GlobalConcurrency", "must not be negative, got %d", c.GlobalConcurrency)
	case c.Cost <= 0:
		return invalid("claim Cost", "must be positive, got %d", c.Cost)
	case c.Divisor < 0:
		return invalid("claim Divisor", "must not be negative, got %d", c.Divisor)
	case c.Per < 0:
		return invalid("claim Per", "must not be negative, got %v", c.Per)
	}
	if c.Per == 0 {
		if c.Cost != 1 {
			return invalid("claim Cost", "must be one for a concurrency claim, got %d", c.Cost)
		}
		if c.Strategy != (ThroughputStrategy{}) {
			return invalid("claim Strategy", "needs Per")
		}
		return nil
	}
	if c.Strategy == (ThroughputStrategy{}) {
		return invalid("claim Strategy", "must come from FixedWindow, SlidingWindow or TokenBucket")
	}
	if most := c.maxCost(); c.Cost > most {
		return invalid("claim Cost", "must not exceed the %d credits that can be available at once, got %d", most, c.Cost)
	}
	return nil
}

// maxCost returns the credits a rate can have available at once.
func (c SynchronizationClaim) maxCost() int {
	if c.Strategy == FixedWindow() || c.Strategy == SlidingWindow() {
		return c.Limit
	}
	return c.Strategy.capacity
}

// What each utility needs from a scope besides membership and health, which
// every utility needs: without them it could not go on during an outage.
var (
	rateNeeds       = Capabilities{AtomicConcurrencyClaim: true, IdempotentIdentities: true, Leases: true}
	groupedNeeds    = Capabilities{AtomicGroupedClaim: true, IdempotentIdentities: true, Leases: true}
	throughputNeeds = Capabilities{
		AtomicThroughputReservation: true, AuthoritativeTime: true,
		IdempotentIdentities: true, ConfigurationEpoch: true,
	}
)

// checkScope refuses a scope that cannot give utility what it needs. It goes
// by what the scope declares, never by its name or type.
func checkScope(utility string, scope SynchronizationScope, needs Capabilities) error {
	if scope.Name() == "" {
		return invalid("WithSynchronization", "the scope needs a name")
	}
	has := scope.Capabilities()
	if has.Loose {
		needs = Capabilities{}
	}
	var missing []string
	for _, capability := range []struct {
		name          string
		needed, given bool
	}{
		{"Membership", true, has.Membership},
		{"HealthAndDegradation", true, has.HealthAndDegradation},
		{"AtomicConcurrencyClaim", needs.AtomicConcurrencyClaim, has.AtomicConcurrencyClaim},
		{"AtomicGroupedClaim", needs.AtomicGroupedClaim, has.AtomicGroupedClaim},
		{"AtomicThroughputReservation", needs.AtomicThroughputReservation, has.AtomicThroughputReservation},
		{"Leases", needs.Leases, has.Leases},
		{"IdempotentIdentities", needs.IdempotentIdentities, has.IdempotentIdentities},
		{"AuthoritativeTime", needs.AuthoritativeTime, has.AuthoritativeTime},
		{"ConfigurationEpoch", needs.ConfigurationEpoch, has.ConfigurationEpoch},
	} {
		if capability.needed && !capability.given {
			missing = append(missing, capability.name)
		}
	}
	if len(missing) > 0 {
		return invalid("WithSynchronization", "%s needs a scope with %s; %q (%s) does not declare it",
			utility, strings.Join(missing, ", "), scope.Name(), has.Mode)
	}
	return nil
}
