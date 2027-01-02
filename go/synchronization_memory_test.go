package limitful_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
	"github.com/MatanelGordon/Limitful/go/limitfultest"
)

// The contract that every provider keeps is checked by limitfultest/providertest.
// The tests here cover what only the in-memory provider does.

var (
	syncStart   = time.Unix(1_000, 0)
	lastClaimID atomic.Uint64
)

func newSync(t *testing.T) (*limitful.InMemorySynchronization, *limitfultest.ManualClock) {
	t.Helper()
	clock := limitfultest.NewManualClock(syncStart)
	p, err := limitful.NewInMemorySynchronization(limitful.WithClock(clock))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p, clock
}

func joinSync(t *testing.T, p *limitful.InMemorySynchronization, clock limitful.Clock) *limitful.InMemorySynchronization {
	t.Helper()
	peer, err := p.Join(limitful.WithClock(clock))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(peer.Close)
	return peer
}

// slotClaim returns a new concurrency claim.
func slotClaim(limit int) limitful.SynchronizationClaim {
	return limitful.SynchronizationClaim{ID: strconv.FormatUint(lastClaimID.Add(1), 10), Limit: limit, Cost: 1}
}

// rateClaim returns a new claim on a sliding rate per minute.
func rateClaim(cost, limit int) limitful.SynchronizationClaim {
	claim := slotClaim(limit)
	claim.Cost, claim.Per, claim.Strategy = cost, time.Minute, limitful.SlidingWindow()
	return claim
}

// partOf is a scope of which every claim gets one of several parts.
type partOf struct {
	*limitful.InMemoryScope
	divisor int
}

func (s partOf) Claim(ctx context.Context, claim limitful.SynchronizationClaim) (limitful.ClaimDecision, error) {
	return s.ClaimPart(ctx, claim, s.divisor)
}

func partScope(p *limitful.InMemorySynchronization, name string, divisor int) partOf {
	return partOf{p.Scope(name).(*limitful.InMemoryScope), divisor}
}

func askScope(t *testing.T, scope limitful.SynchronizationScope, claim limitful.SynchronizationClaim) limitful.ClaimDecision {
	t.Helper()
	decision, err := scope.Claim(t.Context(), claim)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	return decision
}

func mustClaim(t *testing.T, scope limitful.SynchronizationScope, claim limitful.SynchronizationClaim) limitful.GrantedClaim {
	t.Helper()
	decision := askScope(t, scope, claim)
	if decision.Granted == nil {
		t.Fatalf("denied, retry after %v: %+v", decision.RetryAfter, claim)
	}
	return *decision.Granted
}

func mustDeny(t *testing.T, scope limitful.SynchronizationScope, claim limitful.SynchronizationClaim) time.Duration {
	t.Helper()
	decision := askScope(t, scope, claim)
	if decision.Granted != nil {
		t.Fatalf("granted: %+v", claim)
	}
	return decision.RetryAfter
}

func mustRelease(t *testing.T, scope limitful.SynchronizationScope, grant limitful.GrantedClaim) {
	t.Helper()
	if err := scope.Release(t.Context(), grant); err != nil {
		t.Fatal(err)
	}
}

func TestInMemorySynchronizationValidatesItsOptions(t *testing.T) {
	if _, err := limitful.NewInMemorySynchronization(limitful.WithClock(nil)); !errors.Is(err, limitful.ErrInvalidConfig) {
		t.Errorf("New: %v", err)
	}
	p, _ := newSync(t)
	if _, err := p.Join(limitful.WithClock(nil)); !errors.Is(err, limitful.ErrInvalidConfig) {
		t.Errorf("Join: %v", err)
	}
	p.Close()
	if _, err := p.Join(); !errors.Is(err, limitful.ErrClosed) {
		t.Errorf("Join after Close: %v", err)
	}
	scope := p.Scope("orders").(*limitful.InMemoryScope)
	if err := scope.Adopt(slotClaim(1), 1); !errors.Is(err, limitful.ErrClosed) {
		t.Errorf("Adopt after Close: %v", err)
	}
	if err := scope.Adopt(limitful.SynchronizationClaim{}, 1); !errors.Is(err, limitful.ErrInvalidConfig) {
		t.Errorf("Adopt of nothing: %v", err)
	}
	for _, divisor := range []int{0, -1} {
		if err := scope.Adopt(slotClaim(1), divisor); !errors.Is(err, limitful.ErrInvalidConfig) {
			t.Errorf("Adopt with divisor %d: %v", divisor, err)
		}
		if _, err := scope.ClaimPart(t.Context(), slotClaim(1), divisor); !errors.Is(err, limitful.ErrInvalidConfig) {
			t.Errorf("ClaimPart with divisor %d: %v", divisor, err)
		}
	}
	if !p.Snapshot().Degraded {
		t.Error("a closed provider shares nothing and has to say so")
	}
}

// SP-016: a claim is plain data. No function, input or client can cross.
func TestClaimCarriesOnlyPlainData(t *testing.T) {
	var check func(reflect.Type, string)
	check = func(typ reflect.Type, path string) {
		switch typ.Kind() {
		case reflect.Struct:
			for i := range typ.NumField() {
				check(typ.Field(i).Type, path+"."+typ.Field(i).Name)
			}
		case reflect.String, reflect.Int, reflect.Int64, reflect.Uint64:
		default:
			t.Errorf("%s is a %s", path, typ)
		}
	}
	check(reflect.TypeFor[limitful.GrantedClaim](), "GrantedClaim")
}

// SP-022: every instance renews its own membership and removes stale peers
// with their claims. SP-023: two that do it at once leave one result.
// An instance that was only slow counts its running jobs again.
func TestHungInstanceIsRemovedAndComesBack(t *testing.T) {
	p, clock := newSync(t)
	if clock.Pending() != 0 {
		t.Error("a single instance needs no heartbeat")
	}
	hungClock := limitfultest.NewManualClock(syncStart)
	other, hung := joinSync(t, p, clock), joinSync(t, p, hungClock)
	scope, hungScope := p.Scope("orders"), hung.Scope("orders")
	running := mustClaim(t, hungScope, slotClaim(2))
	ended := mustClaim(t, hungScope, slotClaim(2))
	mustDeny(t, scope, slotClaim(2))
	notified := 0
	defer scope.Notify(func() { notified++ })()

	clock.Advance(45 * time.Second)
	if live := p.Snapshot().LiveInstances; live != 3 {
		t.Fatalf("%d live instances before the limit, want 3", live)
	}
	clock.Advance(10 * time.Second)
	if p.Snapshot().LiveInstances != 2 || other.Snapshot() != p.Snapshot() {
		t.Fatalf("after the limit: %+v and %+v", p.Snapshot(), other.Snapshot())
	}
	if notified != 1 {
		t.Errorf("notified %d times, want once", notified)
	}
	mine := mustClaim(t, scope, slotClaim(2))

	mustRelease(t, hungScope, ended) // ends while nobody counts it
	hungClock.Advance(10 * time.Second)
	if live := p.Snapshot().LiveInstances; live != 3 {
		t.Fatalf("%d live instances after the return, want 3", live)
	}
	mustDeny(t, scope, slotClaim(2)) // its running job counts again
	mustRelease(t, hungScope, running)
	mustClaim(t, scope, slotClaim(2))
	mustRelease(t, scope, mine)
}

func TestReturningInstanceCountsItsJobsBeforeItGetsMore(t *testing.T) {
	p, clock := newSync(t)
	hung := joinSync(t, p, limitfultest.NewManualClock(syncStart))
	mustClaim(t, hung.Scope("orders"), slotClaim(1))
	clock.Advance(time.Minute)
	mustDeny(t, hung.Scope("orders"), slotClaim(1))
	if live := p.Snapshot().LiveInstances; live != 2 {
		t.Errorf("%d live instances, want 2", live)
	}
}

func TestHeartbeatsEndWithTheLastPeer(t *testing.T) {
	p, clock := newSync(t)
	joinSync(t, p, clock).Close()
	clock.Advance(time.Minute)
	if clock.Pending() != 0 {
		t.Errorf("%d timers left", clock.Pending())
	}
}

// SP-007, LC-007: closing one instance gives back its claims and no others.
func TestCloseReleasesOnlyItsOwnClaims(t *testing.T) {
	p, clock := newSync(t)
	peer := joinSync(t, p, clock)
	mustClaim(t, p.Scope("orders"), slotClaim(2))
	mustClaim(t, peer.Scope("orders"), slotClaim(2))
	peer.Close()
	mustClaim(t, p.Scope("orders"), slotClaim(2))
	mustDeny(t, p.Scope("orders"), slotClaim(2))
}

func TestPartOfAConcurrencyLimit(t *testing.T) {
	for _, tt := range []struct{ limit, divisor, want int }{
		{10, 1, 10}, {10, 3, 3}, {10, 10, 1}, {2, 5, 1},
	} {
		p, _ := newSync(t)
		scope := partScope(p, "orders", tt.divisor)
		for range tt.want {
			mustClaim(t, scope, slotClaim(tt.limit))
		}
		mustDeny(t, scope, slotClaim(tt.limit))
		grouped := slotClaim(100)
		grouped.Group, grouped.GlobalConcurrency = "a", tt.limit
		mustDeny(t, scope, grouped)
	}
}

// SP-019: a part of a rate is that part of its credits in every period, and
// less than one credit is paid for with time.
func TestPartOfARate(t *testing.T) {
	t.Run("rounds down", func(t *testing.T) {
		p, clock := newSync(t)
		scope := partScope(p, "search", 3)
		for range 3 {
			mustClaim(t, scope, rateClaim(1, 10))
		}
		if wait := mustDeny(t, scope, rateClaim(1, 10)); wait != time.Minute {
			t.Errorf("wait %v, want a minute", wait)
		}
		mustClaim(t, p.Scope("search"), rateClaim(1, 10)) // a smaller divisor allows more
		clock.Advance(time.Minute)
		mustClaim(t, scope, rateClaim(3, 10))
	})
	t.Run("starts a large job alone", func(t *testing.T) {
		p, clock := newSync(t)
		scope := partScope(p, "search", 4)
		first := mustClaim(t, scope, rateClaim(1, 10))
		mustDeny(t, scope, rateClaim(5, 10))
		if err := scope.Withdraw(t.Context(), first); err != nil {
			t.Fatal(err)
		}
		mustClaim(t, scope, rateClaim(5, 10)) // 20 of 10 credits: two minutes
		if wait := mustDeny(t, scope, rateClaim(1, 10)); wait != 2*time.Minute {
			t.Errorf("wait %v, want two minutes", wait)
		}
		clock.Advance(2 * time.Minute)
		mustClaim(t, scope, rateClaim(1, 10))
	})
}

// SP-006, SP-008: a claim that comes twice is counted once.
func TestRepeatedClaimCountsOnce(t *testing.T) {
	for name, claim := range map[string]func() limitful.SynchronizationClaim{
		"slots":   func() limitful.SynchronizationClaim { return slotClaim(2) },
		"credits": func() limitful.SynchronizationClaim { return rateClaim(1, 2) },
	} {
		t.Run(name, func(t *testing.T) {
			p, _ := newSync(t)
			scope, first := p.Scope("orders"), claim()
			mustClaim(t, scope, first)
			mustClaim(t, scope, first)
			mustClaim(t, scope, claim())
			mustDeny(t, scope, claim())
		})
	}
}

func TestAdoptedClaimsCountBeyondTheLimit(t *testing.T) {
	p, clock := newSync(t)
	scope := partScope(p, "orders", 2)
	var running []limitful.SynchronizationClaim
	for range 3 {
		claim := slotClaim(4)
		running = append(running, claim)
		for range 2 { // repeating changes nothing
			if err := scope.Adopt(claim, 2); err != nil {
				t.Fatal(err)
			}
		}
	}
	mustClaim(t, scope, running[0]) // is known as granted
	mustDeny(t, scope, slotClaim(4))
	for _, claim := range running[:2] {
		mustRelease(t, scope, limitful.GrantedClaim{Claim: claim})
	}
	mustClaim(t, scope, slotClaim(4))

	search := partScope(p, "search", 2)
	started := rateClaim(1, 4)
	for range 2 {
		if err := search.Adopt(started, 2); err != nil {
			t.Fatal(err)
		}
	}
	mustClaim(t, search, rateClaim(1, 4))
	mustDeny(t, search, rateClaim(1, 4))
	clock.Advance(time.Minute)
	mustClaim(t, search, rateClaim(2, 4))
}

// SP-012, SP-015: a newer configuration raises a limit, but never makes credit
// available at the moment it arrives.
func TestNewConfigurationOfARate(t *testing.T) {
	strategies := []limitful.ThroughputStrategy{limitful.FixedWindow(), limitful.SlidingWindow(), limitful.TokenBucket(2)}
	for _, from := range strategies {
		for _, to := range strategies {
			t.Run(fmt.Sprintf("%v to %v", from.Kind(), to.Kind()), func(t *testing.T) {
				p, clock := newSync(t)
				scope := p.Scope("search")
				old := rateClaim(2, 2)
				old.Strategy = from
				mustClaim(t, scope, old)
				raised := func(cost int) limitful.SynchronizationClaim {
					claim := rateClaim(cost, 4)
					claim.Strategy, claim.Epoch = to, 1
					if to.Capacity() > 0 {
						claim.Strategy = limitful.TokenBucket(4)
					}
					return claim
				}
				mustDeny(t, scope, raised(1))
				clock.Advance(time.Minute)
				mustClaim(t, scope, raised(4))
				mustDeny(t, scope, raised(1))
			})
		}
	}
	t.Run("lower", func(t *testing.T) {
		p, _ := newSync(t)
		mustClaim(t, p.Scope("search"), rateClaim(3, 9))
		lowered := rateClaim(1, 3)
		lowered.Epoch = 1
		mustDeny(t, p.Scope("search"), lowered)
	})
}

func TestNotifyTellsEveryWatcherInTurn(t *testing.T) {
	p, _ := newSync(t)
	scope := p.Scope("orders")
	var order []string
	watch := func(name string) func() {
		return scope.Notify(func() {
			order = append(order, name)
			scope.Snapshot() // no lock is held, so calling back is fine
		})
	}
	stopA, stopB := watch("a"), watch("b")
	defer stopB()
	mustRelease(t, scope, mustClaim(t, scope, slotClaim(1)))
	if len(order) != 0 {
		t.Errorf("notified %v although nobody was denied", order)
	}
	for range 2 {
		held := mustClaim(t, scope, slotClaim(1))
		mustDeny(t, scope, slotClaim(1))
		mustRelease(t, scope, held)
	}
	stopA()
	stopA()
	held := mustClaim(t, scope, slotClaim(1))
	mustDeny(t, scope, slotClaim(1))
	mustRelease(t, scope, held)
	if want := []string{"a", "b", "b", "a", "b"}; !reflect.DeepEqual(order, want) {
		t.Errorf("order %v, want %v", order, want)
	}
}

// SP-029: the limit holds at every moment while instances claim, release,
// join and leave. Run it under the race detector.
func TestLimitHoldsUnderConcurrentUse(t *testing.T) {
	const limit = 3
	p, err := limitful.NewInMemorySynchronization()
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var running, peak atomic.Int64
	var all sync.WaitGroup
	for range 4 {
		all.Go(func() {
			peer, err := p.Join()
			if err != nil {
				t.Error(err)
				return
			}
			defer peer.Close()
			scope := peer.Scope("orders")
			defer scope.Notify(func() { scope.Snapshot() })()
			for range 500 {
				decision, err := scope.Claim(t.Context(), slotClaim(limit))
				if err != nil {
					t.Error(err)
					return
				}
				if decision.Granted == nil {
					continue
				}
				now := running.Add(1)
				for top := peak.Load(); now > top && !peak.CompareAndSwap(top, now); top = peak.Load() {
				}
				running.Add(-1)
				if err := scope.Release(t.Context(), *decision.Granted); err != nil {
					t.Error(err)
				}
			}
		})
	}
	all.Wait()
	if got := peak.Load(); got < 1 || got > limit {
		t.Errorf("peak %d, want 1 to %d", got, limit)
	}
	if live := p.Snapshot().LiveInstances; live != 1 {
		t.Errorf("%d live instances, want 1", live)
	}
}

// Two controllers of one process share a limit by using the same scope. A
// controller does this when it is given the scope with WithSynchronization.
func ExampleInMemorySynchronization() {
	p, err := limitful.NewInMemorySynchronization()
	if err != nil {
		fmt.Println(err)
		return
	}
	defer p.Close()
	replica, err := p.Join()
	if err != nil {
		fmt.Println(err)
		return
	}
	defer replica.Close()
	fmt.Println(p.Snapshot().LiveInstances, p.Scope("payments").Capabilities().Mode)
	// Output: 2 in-memory
}

func TestWithdrawingALargeJobEndsItsWaitToo(t *testing.T) {
	p, _ := newSync(t)
	scope := partScope(p, "search", 4)
	large := mustClaim(t, scope, rateClaim(5, 10)) // costs two minutes
	if err := scope.Withdraw(t.Context(), large); err != nil {
		t.Fatal(err)
	}
	mustClaim(t, scope, rateClaim(1, 10))
}

// SP-015: a newer configuration without a ceiling does not turn an old one
// into a stricter limit than either of them.
func TestOldCeilingOutlivesAConfigurationWithoutOne(t *testing.T) {
	p, _ := newSync(t)
	scope := p.Scope("orders")
	newer := slotClaim(5)
	newer.Epoch = 2
	mustClaim(t, scope, newer)
	older := func() limitful.SynchronizationClaim {
		claim := slotClaim(5)
		claim.Epoch, claim.GlobalConcurrency = 1, 3
		return claim
	}
	mustClaim(t, scope, older())
	mustClaim(t, scope, older())
	mustDeny(t, scope, older())
}
