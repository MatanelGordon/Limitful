package limitful

import (
	"math/rand/v2"
	"strconv"
	"testing"
	"time"
)

// spentAt is one granted start in the history that the tests check.
type spentAt struct {
	at      time.Duration
	credits int
}

// The credits that start within any period, or within any interval for a
// bucket, never exceed the rule, and a denied job can start exactly when it
// was told.
func TestSharedRateNeverExceedsItsRule(t *testing.T) {
	const limit, per = 7, time.Second
	for name, strategy := range map[string]ThroughputStrategy{
		"fixed": FixedWindow(), "sliding": SlidingWindow(), "bucket": TokenBucket(5),
	} {
		for seed := range uint64(20) {
			random := rand.New(rand.NewPCG(seed, 1))
			origin := time.Unix(1_000, 0)
			rate := newSharedRate(SynchronizationClaim{Limit: limit, Per: per, Strategy: strategy}, origin)
			var history []spentAt
			now := origin
			for range 400 {
				now = now.Add(time.Duration(random.Int64N(int64(per / 3))))
				cost := 1 + random.IntN(5)
				if wait := rate.wait(cost, now); wait > 0 {
					if early := now.Add(wait - time.Microsecond); wait > time.Microsecond && rate.copy().wait(cost, early) == 0 {
						t.Fatalf("%s: told to wait %v, but could start earlier", name, wait)
					}
					now = now.Add(wait)
					if left := rate.wait(cost, now); left != 0 {
						t.Fatalf("%s: still %v to wait after the wait", name, left)
					}
				}
				spent := rate.spend(cost, now)
				if random.IntN(8) == 0 {
					rate.refund(spent, now)
					continue
				}
				history = append(history, spentAt{now.Sub(origin), cost})
			}
			checkHistory(t, name, strategy, history, limit, per)
		}
	}
}

func (r *sharedRate) copy() *sharedRate {
	other := *r
	other.spends = append([]spendGroup(nil), r.spends...)
	return &other
}

func checkHistory(t *testing.T, name string, strategy ThroughputStrategy, history []spentAt, limit int, per time.Duration) {
	t.Helper()
	for first := range history {
		sum := 0
		for _, s := range history[first:] {
			sum += s.credits
			elapsed := s.at - history[first].at
			allowed := float64(limit)
			switch strategy.Kind() {
			case TokenBucketKind:
				allowed = float64(strategy.Capacity()) + float64(elapsed)/float64(per)*float64(limit) + 1e-3
			case FixedWindowKind:
				if s.at/per != history[first].at/per {
					elapsed = per
				}
			}
			if strategy.Kind() != TokenBucketKind && elapsed >= per {
				break
			}
			if float64(sum) > allowed {
				t.Fatalf("%s: %d credits within %v, allowed %v", name, sum, elapsed, allowed)
			}
		}
	}
}

func TestSlidingWindowMemoryIsBounded(t *testing.T) {
	const limit = 100_000
	now := time.Unix(1_000, 0)
	rate := newSharedRate(SynchronizationClaim{Limit: limit, Per: time.Second, Strategy: SlidingWindow()}, now)
	first := now
	for range limit {
		if rate.wait(1, now) > 0 {
			t.Fatal("denied within the limit")
		}
		rate.spend(1, now)
		now = now.Add(5 * time.Microsecond)
	}
	if n := len(rate.spends); n > 2*maxSpends+1 {
		t.Errorf("%d groups remembered", n)
	}
	if wait := rate.wait(1, now); wait < first.Add(time.Second).Sub(now) {
		t.Errorf("wait %v is shorter than the window", wait)
	}
}

func TestRefundAfterTheCreditsCameBackChangesNothing(t *testing.T) {
	for _, strategy := range []ThroughputStrategy{FixedWindow(), SlidingWindow(), TokenBucket(2)} {
		now := time.Unix(1_000, 0)
		rate := newSharedRate(SynchronizationClaim{Limit: 2, Per: time.Second, Strategy: strategy}, now)
		old := rate.spend(2, now)
		now = now.Add(time.Second)
		if strategy.Kind() != TokenBucketKind {
			rate.spend(2, now)
		}
		rate.refund(old, now)
		want := 2.0
		if strategy.Kind() != TokenBucketKind {
			want = 0
		}
		if got := rate.available(); got != want {
			t.Errorf("%v: %v credits available, want %v", strategy.Kind(), got, want)
		}
	}
}

// Only the latest spends are remembered, so the memory for them is bounded.
func TestSpendLogForgetsTheOldest(t *testing.T) {
	var log spendLog
	key := func(n int) claimKey { return claimKey{id: strconv.Itoa(n)} }
	for n := range rememberedSpends {
		log.add(key(n), nil, rateSpend{})
	}
	log.remove(key(0))
	log.add(key(0), nil, rateSpend{}) // takes the place of the removed one
	if _, ok := log.get(key(0)); !ok {
		t.Error("the oldest place was cleared although its key is new")
	}
	log.add(key(-1), nil, rateSpend{}) // takes the place of 1
	if _, ok := log.get(key(1)); ok {
		t.Error("1 is still remembered")
	}
	if len(log.byKey) > rememberedSpends || len(log.ring) != rememberedSpends {
		t.Errorf("%d claims, %d places", len(log.byKey), len(log.ring))
	}
}

// Scopes and groups that hold nothing are forgotten, so that names made from
// tenants do not pile up, whatever the epoch. What still counts is kept.
func TestUnusedScopesAndGroupsAreForgotten(t *testing.T) {
	p, err := NewInMemorySynchronization()
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	ask := func(scope, group, id string) ClaimDecision {
		t.Helper()
		decision, err := p.Scope(scope).Claim(t.Context(), SynchronizationClaim{ID: id, Group: group, Limit: 1, Cost: 1, Epoch: 1})
		if err != nil {
			t.Fatal(err)
		}
		return decision
	}
	for round, other := range []func(n int) (scope, group string){
		func(n int) (string, string) { return "tenant " + strconv.Itoa(n), "" },
		func(n int) (string, string) { return "all", "tenant " + strconv.Itoa(n) },
	} {
		ask("busy", "", "first")
		ask("all", "busy", "first")
		for n := range 10 * firstSweep {
			scope, group := other(n)
			grant := ask(scope, group, "job")
			if grant.Granted == nil {
				t.Fatalf("denied in a fresh budget %q %q", scope, group)
			}
			_ = p.Scope(scope).Release(t.Context(), *grant.Granted)
		}
		if ask("busy", "", "again "+strconv.Itoa(round)).Granted != nil || ask("all", "busy", "again "+strconv.Itoa(round)).Granted != nil {
			t.Error("a busy budget was forgotten")
		}
	}
	if scopes, groups := len(p.shared.scopes), len(p.shared.scopes["all"].groups); scopes > 2*firstSweep || groups > 2*firstSweep {
		t.Errorf("%d scopes and %d groups are left", scopes, groups)
	}
}

func BenchmarkInMemoryClaim(b *testing.B) {
	p, err := NewInMemorySynchronization()
	if err != nil {
		b.Fatal(err)
	}
	defer p.Close()
	scope := p.Scope("orders")
	claim := SynchronizationClaim{ID: "1", Limit: 10, Cost: 1}
	b.ReportAllocs()
	for b.Loop() {
		decision, err := scope.Claim(b.Context(), claim)
		if err != nil || decision.Granted == nil {
			b.Fatal(decision, err)
		}
		_ = scope.Release(b.Context(), *decision.Granted)
	}
}

// A rate that still counts is kept too, until its credits have come back.
func TestSpentRateIsNotForgotten(t *testing.T) {
	now := time.Unix(1_000, 0)
	for _, strategy := range []ThroughputStrategy{FixedWindow(), SlidingWindow(), TokenBucket(2)} {
		scope := newSharedScope()
		claim := SynchronizationClaim{ID: "1", Limit: 2, Cost: 1, Per: time.Second, Strategy: strategy}
		if decision, _ := scope.claim(claimKey{id: "1"}, claim, 4, now); decision.Granted == nil {
			t.Fatal("denied")
		}
		// One start costs four of two credits, which takes two periods.
		for after, idle := range map[time.Duration]bool{0: false, time.Second: false, 2 * time.Second: true} {
			if got := scope.groups[""].rate.copy().idle(now.Add(after)); got != idle {
				t.Errorf("%v after %v: idle %v", strategy.Kind(), after, got)
			}
		}
		if scope.idle(now) || !scope.idle(now.Add(2*time.Second)) {
			t.Errorf("%v: the scope disagrees with its rate", strategy.Kind())
		}
	}
}
