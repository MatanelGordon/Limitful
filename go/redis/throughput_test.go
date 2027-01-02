package redis_test

import (
	"fmt"
	"math/rand/v2"
	"testing"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
	lfredis "github.com/MatanelGordon/Limitful/go/redis"
)

// The scripts decide like the in-memory provider, whose rules are the
// contract's: same grants, and the same waiting time up to rounding.
func TestRatesMatchTheInMemoryProvider(t *testing.T) {
	for name, strategy := range map[string]limitful.ThroughputStrategy{
		"fixed":   limitful.FixedWindow(),
		"sliding": limitful.SlidingWindow(),
		"bucket":  limitful.TokenBucket(7),
	} {
		for seed := range uint64(3) {
			t.Run(fmt.Sprint(name, "/", seed), func(t *testing.T) {
				inBubble(t, func(t *testing.T, r *fakeRedis) {
					compareWithMemory(t, r, strategy, rand.New(rand.NewPCG(seed, 1)))
				})
			})
		}
	}
}

func compareWithMemory(t *testing.T, r *fakeRedis, strategy limitful.ThroughputStrategy, random *rand.Rand) {
	memory, err := limitful.NewInMemorySynchronization()
	if err != nil {
		t.Fatal(err)
	}
	defer memory.Close()
	bucket := strategy.Kind() == limitful.TokenBucketKind
	here, model := r.accurate().Scope("search"), memory.Scope("search")
	limit, epoch := 5, uint64(0)
	var latest *limitful.GrantedClaim
	for step := range 100 {
		<-time.After(time.Duration(random.IntN(120)) * time.Millisecond)
		switch random.IntN(12) {
		case 0:
			// The bucket of the model forgets what would have overflowed.
			if latest == nil || bucket {
				continue
			}
			for _, scope := range []limitful.SynchronizationScope{here, model} {
				if err := scope.Withdraw(t.Context(), *latest); err != nil {
					t.Fatal(err)
				}
			}
			latest = nil
			continue
		case 1:
			if !bucket { // The model rounds to whole tokens at a change.
				epoch++
				limit = 3 + random.IntN(5)
			}
		}
		claim := rate(limit, time.Second, strategy)
		claim.Cost, claim.Epoch = 1+random.IntN(3), epoch
		got, want := decide(t, here, claim), decide(t, model, claim)
		if (got.Granted == nil) != (want.Granted == nil) || (got.RetryAfter-want.RetryAfter).Abs() > 2*time.Microsecond {
			t.Fatalf("step %d, claim %+v: got %+v, want %+v", step, claim, got, want)
		}
		latest = got.Granted
	}
}

// SP-013: the rate runs on the server's clock, so instances with wrong clocks
// share it exactly.
func TestRateUsesTheServersClock(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		next := func() limitful.SynchronizationClaim { return rate(4, time.Minute, limitful.FixedWindow()) }
		a := r.accurate().Scope("search")
		b := r.accurate(lfredis.WithClock(&skewedClock{by: 3 * time.Hour})).Scope("search")
		if got := len(take(t, a, 2, next)) + len(take(t, b, 99, next)); got != 4 {
			t.Errorf("%d starts, want 4", got)
		}
		denied := decide(t, b, next())
		if denied.Granted != nil || denied.RetryAfter != time.Minute {
			t.Errorf("got %+v, want a minute", denied)
		}
		pass(denied.RetryAfter)
		if got := len(take(t, a, 99, next)); got != 4 {
			t.Errorf("%d starts in the next window, want 4", got)
		}
	})
}

// A server clock that jumps must not stop all work, nor give a second budget
// for a small step back.
func TestServerClockMovesBack(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		next := func() limitful.SynchronizationClaim { return rate(2, time.Minute, limitful.SlidingWindow()) }
		scope := r.accurate().Scope("search")
		take(t, scope, 2, next)
		r.SetTime(time.Now().Add(-10 * time.Second))
		if decide(t, scope, next()).Granted != nil {
			t.Error("a small step back gave a new budget")
		}
		r.SetTime(time.Now().Add(-10 * time.Hour))
		if decide(t, scope, next()).Granted == nil {
			t.Error("a large step back stopped the rate")
		}
	})
}

// Tokens refill continuously, a refund gives back what was taken, and a pause
// never gives more than a full bucket.
func TestTokenBucket(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		next := func() limitful.SynchronizationClaim { return rate(2, time.Second, limitful.TokenBucket(4)) }
		scope := r.accurate().Scope("search")
		grants := take(t, scope, 99, next)
		if len(grants) != 4 {
			t.Errorf("burst of %d, want 4", len(grants))
		}
		denied := decide(t, scope, next())
		if off := (denied.RetryAfter - 500*time.Millisecond).Abs(); off > 2*time.Microsecond {
			t.Errorf("next token in %v, want 500ms", denied.RetryAfter)
		}
		pass(denied.RetryAfter)
		if got := len(take(t, scope, 99, next)); got != 1 {
			t.Errorf("%d starts, want 1", got)
		}
		if err := scope.Withdraw(t.Context(), grants[0]); err != nil {
			t.Fatal(err)
		}
		if got := len(take(t, scope, 99, next)); got != 1 {
			t.Errorf("%d starts after a refund, want 1", got)
		}
		pass(time.Minute)
		if got := len(take(t, scope, 99, next)); got != 4 {
			t.Errorf("burst of %d after a pause, want 4", got)
		}
	})
}

// SP-015: a newer configuration gives no credit at the moment it arrives, and
// an older one raises nothing.
func TestNewestRateConfigurationApplies(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		at := func(epoch uint64, limit int, strategy limitful.ThroughputStrategy) func() limitful.SynchronizationClaim {
			return func() limitful.SynchronizationClaim {
				claim := rate(limit, time.Minute, strategy)
				claim.Epoch = epoch
				return claim
			}
		}
		p := r.accurate()
		for name, strategy := range map[string]limitful.ThroughputStrategy{
			"fixed":   limitful.FixedWindow(),
			"sliding": limitful.SlidingWindow(),
			"bucket":  limitful.TokenBucket(3),
		} {
			for change, next := range map[string]func() limitful.SynchronizationClaim{
				"limit":    at(2, 9, strategy),
				"strategy": at(2, 9, limitful.TokenBucket(20)),
			} {
				scope := p.Scope(name + change)
				if got := len(take(t, scope, 99, at(1, 3, strategy))); got != 3 {
					t.Errorf("%s, %s: %d starts, want 3", name, change, got)
				}
				if got := len(take(t, scope, 99, next)); got != 0 {
					t.Errorf("%s, %s: the change gave %d starts", name, change, got)
				}
				if got := len(take(t, scope, 99, at(1, 99, strategy))); got != 0 {
					t.Errorf("%s, %s: an old epoch gave %d starts", name, change, got)
				}
			}
		}
	})
}

// SP-015: a newer rate is remembered for as long as anything spent counts,
// however long its instance has been gone.
func TestNewestRateOutlivesItsInstance(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		at := func(epoch uint64, limit int) func() limitful.SynchronizationClaim {
			return func() limitful.SynchronizationClaim {
				claim := rate(limit, time.Hour, limitful.SlidingWindow())
				claim.Epoch = epoch
				return claim
			}
		}
		old, newer := r.accurate(), r.accurate()
		take(t, newer.Scope("search"), 2, at(2, 2))
		newer.Close()
		pass(10 * time.Minute)
		if got := len(take(t, old.Scope("search"), 99, at(1, 9))); got != 0 {
			t.Errorf("an old epoch gave %d starts", got)
		}
		pass(time.Hour)
		if got := len(take(t, old.Scope("search"), 99, at(1, 9))); got != 9 {
			t.Errorf("%d starts once the newer rate was forgotten, want 9", got)
		}
	})
}

// A start of a rate under a ceiling takes a credit and a slot, or neither.
func TestRateWithACeiling(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		next := func() limitful.SynchronizationClaim {
			claim := rate(3, time.Hour, limitful.SlidingWindow())
			claim.GlobalConcurrency = 2
			return claim
		}
		scope := r.accurate().Scope("search")
		running := take(t, scope, 99, next)
		if len(running) != 2 {
			t.Fatalf("%d starts, want the ceiling of 2", len(running))
		}
		if denied := decide(t, scope, next()); denied.RetryAfter != 100*time.Millisecond {
			t.Errorf("a missing slot says %v", denied.RetryAfter)
		}
		pass(10 * time.Minute) // the slots outlive their first lease
		if decide(t, r.accurate().Scope("search"), next()).Granted != nil {
			t.Error("the ceiling is exceeded")
		}
		if err := scope.Withdraw(t.Context(), running[0]); err != nil {
			t.Fatal(err)
		}
		release(t, scope, running[1])
		if got := take(t, scope, 99, next); len(got) != 2 {
			t.Errorf("%d starts from one refund and one unused credit, want 2", len(got))
		}
		r.goDown()
		pass(time.Minute)
		r.comeBack()
		pass(5 * time.Second)
		if got := len(r.members(r.key("}:all-claims"))); got != 2 {
			t.Errorf("%d slots after an outage, want 2", got)
		}
	})
}

// The record of an outage counts starts by their age.
func TestStartsOfAnOutageCountByAge(t *testing.T) {
	for name, tt := range map[string]struct {
		strategy    limitful.ThroughputStrategy
		soon, later int // starts after 25 s and after a minute
	}{
		"sliding": {limitful.SlidingWindow(), 0, 3},
		"bucket":  {limitful.TokenBucket(3), 1, 2},
	} {
		t.Run(name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *fakeRedis) {
				next := func() limitful.SynchronizationClaim { return rate(3, time.Minute, tt.strategy) }
				r.goDown()
				scope := r.accurate().Scope("search")
				if got := len(take(t, scope, 99, next)); got != 3 {
					t.Errorf("%d starts, want 3", got)
				}
				pass(20 * time.Second)
				r.comeBack()
				pass(5 * time.Second)
				if scope.Snapshot().Degraded {
					t.Fatal("not recovered")
				}
				if got := len(take(t, scope, 99, next)); got != tt.soon {
					t.Errorf("%d starts after 25s, want %d", got, tt.soon)
				}
				pass(36 * time.Second)
				if got := len(take(t, scope, 99, next)); got != tt.later {
					t.Errorf("%d starts after a minute, want %d", got, tt.later)
				}
			})
		})
	}
}
