package limitful_test

import (
	"testing"

	limitful "github.com/MatanelGordon/Limitful/go"
)

// A synchronization provider outside this package learns from a claim's
// strategy everything it needs to enforce it.
func TestStrategyDescribesItself(t *testing.T) {
	for _, test := range []struct {
		strategy limitful.ThroughputStrategy
		kind     limitful.StrategyKind
		name     string
		capacity int
	}{
		{limitful.FixedWindow(), limitful.FixedWindowKind, "fixed-window", 0},
		{limitful.SlidingWindow(), limitful.SlidingWindowKind, "sliding-window", 0},
		{limitful.TokenBucket(7), limitful.TokenBucketKind, "token-bucket", 7},
		{limitful.ThroughputStrategy{}, 0, "unknown", 0},
	} {
		kind, capacity := test.strategy.Kind(), test.strategy.Capacity()
		if kind != test.kind || capacity != test.capacity || kind.String() != test.name {
			t.Errorf("got %d %q with capacity %d, want %d %q with capacity %d",
				kind, kind, capacity, test.kind, test.name, test.capacity)
		}
	}
}
