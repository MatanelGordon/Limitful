package providertest_test

import (
	"context"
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
		clock := limitfultest.NewManualClock(start)
		p := inMemory(t, clock)
		return providertest.Subject{
			Provider: p,
			Advance:  clock.Advance,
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
					// The backend notices and cleans up after it.
					Crash: func(peer limitful.SynchronizationProvider) {
						peer.(*instance).SynchronizationProvider.Close()
					},
					Outage: func(down bool) { b.outage(t, down) },
				}
			})
		})
	}
}

// SP-024: a loose provider asks its backend about no job, and an accurate one
// about every job.
func TestOnlyAnAccurateProviderCallsItsBackendForAJob(t *testing.T) {
	for name, tt := range map[string]struct {
		loose bool
		calls int64
	}{"accurate": {false, 2 * 5}, "loose": {true, 0}} {
		t.Run(name, func(t *testing.T) {
			clock := limitfultest.NewManualClock(start)
			b := &backend{clock: clock, store: inMemory(t, clock)}
			defer b.store.Close()
			provider := b.open(t, tt.loose)
			defer provider.Close()
			c, err := limitful.NewRateController(1, limitful.WithSynchronization(provider.Scope("orders")))
			if err != nil {
				t.Fatal(err)
			}
			for range 5 {
				if err := c.Do(t.Context(), func(context.Context) error { return nil }); err != nil {
					t.Fatal(err)
				}
			}
			c.Close(limitful.Drain)
			if got := b.calls.Load(); got != tt.calls {
				t.Errorf("%d calls, want %d", got, tt.calls)
			}
		})
	}
}
