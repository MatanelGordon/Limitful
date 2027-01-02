package limitful

import (
	"errors"
	"strings"
	"testing"
	"time"
)

// declaredScope is a scope that declares the given capabilities.
type declaredScope struct {
	SynchronizationScope
	name string
	has  Capabilities
}

func (s declaredScope) Name() string               { return s.name }
func (s declaredScope) Capabilities() Capabilities { return s.has }

func everything() Capabilities {
	return Capabilities{
		Mode: "test", Membership: true, HealthAndDegradation: true,
		AtomicConcurrencyClaim: true, AtomicGroupedClaim: true, AtomicThroughputReservation: true,
		Leases: true, IdempotentIdentities: true, AuthoritativeTime: true, ConfigurationEpoch: true,
	}
}

// SP-003: a missing capability fails configuration, naming the utility and the capability.
// SP-005: a capability that holds only sometimes is not declared, which is the same as missing.
// SP-013: ThroughputController needs authoritative time.
// SP-014: GroupedRateController needs group and global limits in one claim.
// SP-020: every coordinated utility needs membership and health.
func TestScopeWithoutANeededCapabilityIsRefused(t *testing.T) {
	for _, tt := range []struct {
		utility string
		needs   Capabilities
		missing string
		remove  func(*Capabilities)
	}{
		{"RateController", rateNeeds, "AtomicConcurrencyClaim", func(c *Capabilities) { c.AtomicConcurrencyClaim = false }},
		{"RateController", rateNeeds, "Leases", func(c *Capabilities) { c.Leases = false }},
		{"RateController", rateNeeds, "IdempotentIdentities", func(c *Capabilities) { c.IdempotentIdentities = false }},
		{"RateController", rateNeeds, "Membership", func(c *Capabilities) { c.Membership = false }},
		{"ThroughputController", throughputNeeds, "HealthAndDegradation", func(c *Capabilities) { c.HealthAndDegradation = false }},
		{"ThroughputController", throughputNeeds, "AuthoritativeTime", func(c *Capabilities) { c.AuthoritativeTime = false }},
		{"ThroughputController", throughputNeeds, "ConfigurationEpoch", func(c *Capabilities) { c.ConfigurationEpoch = false }},
		{"ThroughputController", throughputNeeds, "AtomicThroughputReservation", func(c *Capabilities) { c.AtomicThroughputReservation = false }},
		{"GroupedRateController", groupedNeeds, "AtomicGroupedClaim", func(c *Capabilities) { c.AtomicGroupedClaim = false }},
	} {
		t.Run(tt.utility+" without "+tt.missing, func(t *testing.T) {
			has := everything()
			if err := checkScope(tt.utility, declaredScope{name: "orders", has: has}, tt.needs); err != nil {
				t.Fatalf("a scope that declares everything was refused: %v", err)
			}
			tt.remove(&has)
			err := checkScope(tt.utility, declaredScope{name: "orders", has: has}, tt.needs)
			if !errors.Is(err, ErrInvalidConfig) || !strings.Contains(err.Error(), tt.utility) ||
				!strings.Contains(err.Error(), tt.missing) {
				t.Errorf("got %v", err)
			}
		})
	}
}

// SP-004: only the declaration counts, not the name of the mode.
func TestLooseScopeNeedsOnlyMembershipAndHealth(t *testing.T) {
	loose := Capabilities{Loose: true, Membership: true, HealthAndDegradation: true}
	for _, needs := range []Capabilities{rateNeeds, throughputNeeds, groupedNeeds} {
		if err := checkScope("utility", declaredScope{name: "orders", has: loose}, needs); err != nil {
			t.Errorf("a loose scope was refused: %v", err)
		}
	}
	named := Capabilities{Mode: "loose", Membership: true, HealthAndDegradation: true}
	if err := checkScope("utility", declaredScope{name: "orders", has: named}, rateNeeds); err == nil {
		t.Error("the mode's name was taken for a capability")
	}
	loose.Membership = false
	if err := checkScope("utility", declaredScope{name: "orders", has: loose}, rateNeeds); err == nil {
		t.Error("a loose scope without membership was accepted")
	}
}

func TestScopeWithoutANameIsRefused(t *testing.T) {
	if err := checkScope("utility", declaredScope{has: everything()}, rateNeeds); !errors.Is(err, ErrInvalidConfig) {
		t.Errorf("got %v", err)
	}
}

func TestValidateRefusesClaimsThatCouldNeverBeGranted(t *testing.T) {
	slot := SynchronizationClaim{ID: "1", Limit: 2, Cost: 1}
	rate := SynchronizationClaim{ID: "1", Limit: 2, Cost: 2, Per: time.Second, Strategy: SlidingWindow()}
	bucket := rate
	bucket.Cost, bucket.Strategy = 5, TokenBucket(5)
	grouped := slot
	grouped.Group, grouped.GlobalConcurrency, grouped.Divisor = "a", 3, 4
	for name, claim := range map[string]SynchronizationClaim{"slot": slot, "rate": rate, "bucket": bucket, "grouped": grouped} {
		if err := claim.Validate(); err != nil {
			t.Errorf("%s: %v", name, err)
		}
	}
	for name, tt := range map[string]struct {
		claim  SynchronizationClaim
		change func(*SynchronizationClaim)
	}{
		"no ID":                   {slot, func(c *SynchronizationClaim) { c.ID = "" }},
		"no limit":                {slot, func(c *SynchronizationClaim) { c.Limit = 0 }},
		"negative ceiling":        {slot, func(c *SynchronizationClaim) { c.GlobalConcurrency = -1 }},
		"no cost":                 {slot, func(c *SynchronizationClaim) { c.Cost = 0 }},
		"two slots":               {slot, func(c *SynchronizationClaim) { c.Cost = 2 }},
		"negative divisor":        {slot, func(c *SynchronizationClaim) { c.Divisor = -1 }},
		"strategy without period": {slot, func(c *SynchronizationClaim) { c.Strategy = FixedWindow() }},
		"negative period":         {rate, func(c *SynchronizationClaim) { c.Per = -1 }},
		"period without strategy": {rate, func(c *SynchronizationClaim) { c.Strategy = ThroughputStrategy{} }},
		"cost above the limit":    {rate, func(c *SynchronizationClaim) { c.Cost = 3 }},
		"cost above the bucket":   {bucket, func(c *SynchronizationClaim) { c.Cost = 6 }},
	} {
		claim := tt.claim
		tt.change(&claim)
		if err := claim.Validate(); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("%s: got %v", name, err)
		}
	}
}

func TestEventSourceFeedsAndEndsSubscriptions(t *testing.T) {
	source := NewEventSource("backend", nil)
	source.Emit(Event{Kind: Degraded}) // nobody listens
	stream := source.Subscribe(1)
	source.Emit(Event{Kind: Degraded, Current: 2})
	source.Emit(Event{Kind: Recovered}) // does not fit
	source.Close()
	source.Close()
	got := <-stream.Events
	if got.Kind != Degraded || got.Current != 2 || got.ControllerID != "backend" || got.OccurredAt.IsZero() {
		t.Errorf("got %+v", got)
	}
	if _, open := <-stream.Events; open || stream.Dropped() != 1 {
		t.Errorf("open %v, dropped %d", open, stream.Dropped())
	}
	if _, open := <-source.Subscribe(1).Events; open {
		t.Error("a subscription after Close is open")
	}
}
