package providertest_test

import (
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
	"github.com/MatanelGordon/Limitful/go/limitfultest"
	"github.com/MatanelGordon/Limitful/go/limitfultest/providertest"
)

var start = time.Unix(1_000, 0)

func inMemory(t *testing.T, clock limitful.Clock) *limitful.InMemorySynchronization {
	t.Helper()
	p, err := limitful.NewInMemorySynchronization(limitful.WithClock(clock))
	if err != nil {
		t.Fatal(err)
	}
	return p
}

func TestInMemorySynchronization(t *testing.T) {
	providertest.Test(t, func(t *testing.T) providertest.Subject {
		clock, peerClock := limitfultest.NewManualClock(start), limitfultest.NewManualClock(start)
		p := inMemory(t, clock)
		return providertest.Subject{
			Provider: p,
			Advance:  clock.Advance,
			Join: func() limitful.SynchronizationProvider {
				peer, err := p.Join(limitful.WithClock(peerClock))
				if err != nil {
					t.Fatal(err)
				}
				return peer
			},
			// The peer's own clock stands still, so it sends no heartbeat.
			Crash: func(limitful.SynchronizationProvider) { clock.Advance(time.Minute) },
		}
	})
}

// On the system clock, which is virtual inside a bubble.
func TestInMemorySynchronizationInABubble(t *testing.T) {
	providertest.TestIn(t, synctest.Test, func(t *testing.T) providertest.Subject {
		p, err := limitful.NewInMemorySynchronization()
		if err != nil {
			t.Fatal(err)
		}
		return providertest.Subject{
			Provider: p,
			Advance: func(d time.Duration) {
				<-time.After(d)
				synctest.Wait()
			},
			Join: func() limitful.SynchronizationProvider {
				peer, err := p.Join()
				if err != nil {
					t.Fatal(err)
				}
				return peer
			},
		}
	})
}

// The contract can be kept from outside the module, by an accurate provider
// and by a loose one, also while the backend is lost.
// SP-024, SP-026: the loose one never asks the backend about a claim.
func TestProvidersBuiltOnTheModule(t *testing.T) {
	for name, loose := range map[string]bool{"accurate": false, "loose": true} {
		t.Run(name, func(t *testing.T) {
			providertest.Test(t, func(t *testing.T) providertest.Subject {
				clock := limitfultest.NewManualClock(start)
				b := &backend{clock: clock, store: inMemory(t, clock)}
				t.Cleanup(b.store.Close)
				return providertest.Subject{
					Provider: b.open(t, loose),
					Advance:  clock.Advance,
					Join:     func() limitful.SynchronizationProvider { return b.open(t, loose) },
					Outage:   func(down bool) { b.outage(t, down) },
				}
			})
		})
	}
}
