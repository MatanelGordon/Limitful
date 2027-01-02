package redis_test

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
	lfredis "github.com/MatanelGordon/Limitful/go/redis"
)

// RDS-022, SP-029: one script checks the count and adds the claim, so
// concurrent claims of two instances never exceed the limit.
// RDS-004: nothing is counted by incrementing.
func TestLimitHoldsAcrossInstances(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		const limit = 7
		scopes := []limitful.SynchronizationScope{r.accurate().Scope("payments"), r.accurate().Scope("payments")}
		synctest.Wait()
		r.heard()
		var granted atomic.Int64
		var all sync.WaitGroup
		for i := range 60 {
			claim := slot(limit)
			all.Go(func() {
				decision, err := scopes[i%2].Claim(t.Context(), claim)
				if err != nil {
					t.Error(err)
				}
				if decision.Granted != nil {
					granted.Add(1)
				} else if decision.RetryAfter != 100*time.Millisecond {
					t.Errorf("denied with RetryAfter %v", decision.RetryAfter)
				}
			})
		}
		all.Wait()
		if got := granted.Load(); got != limit {
			t.Errorf("%d granted, want %d", got, limit)
		}
		if got := len(r.members(r.key("}:claims:"))); got != limit {
			t.Errorf("%d members, want %d", got, limit)
		}
		for _, command := range r.heard() {
			if name, _, _ := strings.Cut(command, " "); strings.Contains(name, "INCR") || strings.Contains(name, "DECR") {
				t.Errorf("counted with %s", command)
			}
		}
	})
}

// RDS-003, RDS-023, SP-007: a release removes exactly one ID, and repeating it is
// harmless, also for an instance that reuses the ID of another.
func TestReleaseRemovesOnlyTheInstancesOwnClaim(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		here, there := r.accurate().Scope("payments"), r.accurate().Scope("payments")
		claim := slot(2)
		mine, theirs := decide(t, here, claim), decide(t, there, claim)
		if mine.Granted == nil || theirs.Granted == nil {
			t.Fatal("two instances cannot use one claim ID")
		}
		release(t, here, *mine.Granted, *mine.Granted)
		if got := r.members(r.key("}:claims:")); len(got) != 1 {
			t.Errorf("members: %v", got)
		}
		if got := take(t, here, 5, slots(2)); len(got) != 1 {
			t.Errorf("%d more granted, want 1", len(got))
		}
	})
}

// A slow job keeps its slot for as long as it runs: heartbeats extend it.
func TestLeaseOutlivesALongJob(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		here, there := r.accurate().Scope("payments"), r.accurate().Scope("payments")
		if decide(t, here, slot(1)).Granted == nil {
			t.Fatal("denied")
		}
		for range 10 {
			pass(time.Minute)
			if decide(t, there, slot(1)).Granted != nil {
				t.Fatal("the slot of a running job was given away")
			}
		}
	})
}

// RDS-024, SP-022: the claims of a crashed instance lapse.
func TestCrashedInstanceGivesUpItsClaims(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		live := r.accurate().Scope("payments")
		decide(t, live, slot(3))
		// What an instance leaves behind that never comes back.
		key := r.key("}:claims:")
		for i := range 2 {
			if _, err := r.ZAdd(key, float64(time.Now().Add(45*time.Second).UnixMicro()), fmt.Sprint("crashed|", i)); err != nil {
				t.Fatal(err)
			}
		}
		if decide(t, live, slot(3)).Granted != nil {
			t.Error("the limit is exceeded")
		}
		pass(46 * time.Second)
		if got := take(t, live, 5, slots(3)); len(got) != 2 {
			t.Errorf("%d granted after the crash was noticed, want 2", len(got))
		}
	})
}

// Keys disappear when nobody uses them, so a retired scope leaves nothing.
func TestUnusedKeysExpire(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		p := r.accurate()
		scope := p.Scope("payments")
		stop := scope.Notify(func() {})
		release(t, scope, take(t, scope, 1, slots(1))...)
		decide(t, scope, rate(5, time.Second, limitful.TokenBucket(5)))
		stop()
		stop()
		pass(time.Minute)
		if keys := r.Keys(); !slices.Equal(keys, []string{membersKey}) {
			t.Errorf("keys: %v", keys)
		}
	})
}

// RDS-026, SP-014: group limit and ceiling are checked and taken together.
// RDS-017: the keys of one script share their hash tag.
func TestGroupAndCeilingAreOneClaim(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		scope := r.accurate().Scope("payments")
		in := func(group string, limit int) func() limitful.SynchronizationClaim {
			return func() limitful.SynchronizationClaim {
				claim := slot(limit)
				claim.Group, claim.GlobalConcurrency = group, 3
				return claim
			}
		}
		gold := take(t, scope, 9, in("gold", 2))
		if len(gold) != 2 {
			t.Errorf("gold: %d granted, want its own limit of 2", len(gold))
		}
		if got := len(take(t, scope, 9, in("basic", 9))); got != 1 {
			t.Errorf("basic: %d granted, want the 1 left under the ceiling", got)
		}
		if got := len(r.members(r.key(":claims:basic"))); got != 1 {
			t.Errorf("a denied claim is in its group's set: %d members", got)
		}
		release(t, scope, gold[0])
		if got := len(take(t, scope, 9, in("basic", 9))); got != 1 {
			t.Errorf("basic: %d granted after a release, want 1", got)
		}
		tags := make(map[string]bool)
		for _, key := range r.Keys() {
			if _, rest, ok := strings.Cut(key, "{"); ok {
				tag, _, _ := strings.Cut(rest, "}")
				tags[tag] = true
			}
		}
		if len(tags) != 1 {
			t.Errorf("hash tags: %v", tags)
		}
	})
}

// LC-007: Close gives back what is held, before the membership ends.
func TestCloseGivesBackEveryClaim(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		p := r.accurate()
		scope := p.Scope("payments")
		take(t, scope, 3, slots(5))
		events := p.Subscribe(4)
		p.Close()
		<-p.Done()
		if got := r.members(r.key("}:claims:")); len(got) != 0 {
			t.Errorf("members after Close: %v", got)
		}
		if _, err := scope.Claim(t.Context(), slot(5)); !errors.Is(err, limitful.ErrClosed) {
			t.Errorf("claim after Close: %v", err)
		}
		if _, open := <-events.Events; open {
			t.Error("an event after an orderly Close")
		}
	})
}

// Applications with one scope for each tenant must not collect them forever.
func TestUnusedScopesAreForgotten(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		p := r.accurate(lfredis.WithHeartbeatEvery(20 * time.Second))
		held := p.Scope("held")
		take(t, held, 1, slots(1))
		for round := range 2 {
			for i := range 70 {
				scope := p.Scope(fmt.Sprint("tenant-", round, "-", i))
				release(t, scope, take(t, scope, 1, slots(1))...)
			}
			pass(46 * time.Second)
		}
		r.heard()
		pass(20 * time.Second)
		touched := 0
		for _, command := range r.heard() {
			if strings.HasPrefix(command, "EVALSHA") && strings.Contains(command, " touch ") {
				touched++
			}
		}
		if touched == 0 || touched > 100 {
			t.Errorf("%d scopes are still refreshed", touched)
		}
		if decide(t, held, slot(1)).Granted != nil {
			t.Error("a scope in use was forgotten")
		}
	})
}

// SP-031: synchronizers share the heartbeat and the membership of their
// healthcheck.
func TestSynchronizersShareOneHealthcheck(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		h := r.healthcheck()
		accurate, err := lfredis.NewRedisSynchronization(h)
		if err != nil {
			t.Fatal(err)
		}
		defer accurate.Close()
		loose, err := lfredis.NewLooseRedisSynchronization(h)
		if err != nil {
			t.Fatal(err)
		}
		defer loose.Close()
		synctest.Wait()
		r.heard()
		pass(10 * time.Second)
		if n := countEvals(r.heard()); n != 1 {
			t.Errorf("%d calls for one heartbeat", n)
		}
		if got := r.members(membersKey); len(got) != 1 {
			t.Errorf("members: %v", got)
		}
		loose.Close()
		if decide(t, accurate.Scope("payments"), slot(1)).Granted == nil {
			t.Error("closing one synchronizer stopped the other")
		}
		if a, l := accurate.Snapshot(), loose.Snapshot(); a.LiveInstances != 1 || l.LiveInstances != 1 || a.Degraded {
			t.Errorf("snapshots: %+v, %+v", a, l)
		}
	})
}

// SP-004: every capability that a utility can need is declared.
func TestAccurateDescribesItself(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		p := r.accurate()
		scope := p.Scope("payments")
		want := limitful.Capabilities{
			Mode: "redis", Membership: true, HealthAndDegradation: true,
			AtomicConcurrencyClaim: true, AtomicGroupedClaim: true, AtomicThroughputReservation: true,
			Leases: true, IdempotentIdentities: true, AuthoritativeTime: true, ConfigurationEpoch: true,
		}
		if p.Capabilities() != want || scope.Capabilities() != want || scope.Name() != "payments" {
			t.Errorf("%s: got %+v", scope.Name(), scope.Capabilities())
		}
	})
}

// SP-006, SP-008: repeating a claim returns the first answer, granted or
// denied.
// RDS-002: the repeated member is one member.
func TestRepeatedClaimGetsTheSameAnswer(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		scope := r.accurate().Scope("payments")
		claim, other := slot(1), slot(1)
		first := decide(t, scope, claim)
		if decide(t, scope, claim).Granted == nil || len(r.members(r.key("}:claims:"))) != 1 {
			t.Error("a repeated claim is not the same claim")
		}
		denied := decide(t, scope, other)
		release(t, scope, *first.Granted)
		if again := decide(t, scope, other); again != denied {
			t.Errorf("got %+v, first %+v", again, denied)
		}
	})
}

// SP-015: an outdated instance never raises a limit, a newer configuration
// applies at once, and in the end the one that is still used does.
func TestNewestSlotConfigurationApplies(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		at := func(epoch uint64, limit int) func() limitful.SynchronizationClaim {
			return func() limitful.SynchronizationClaim {
				claim := slot(limit)
				claim.Epoch = epoch
				return claim
			}
		}
		a, b := r.accurate(), r.accurate()
		if got := len(take(t, a.Scope("payments"), 2, at(1, 4))); got != 2 {
			t.Errorf("epoch 1: %d granted, want 2", got)
		}
		if got := len(take(t, b.Scope("payments"), 99, at(2, 3))); got != 1 {
			t.Errorf("epoch 2: %d more granted, want 1", got)
		}
		if got := len(take(t, a.Scope("payments"), 99, at(1, 4))); got != 0 {
			t.Errorf("epoch 1 raised the limit by %d", got)
		}
		pass(5 * time.Minute)
		if got := len(take(t, a.Scope("payments"), 99, at(1, 4))); got != 0 {
			t.Error("the newest configuration lapsed although its instance lives")
		}
		b.Close()
		pass(time.Minute)
		if got := len(take(t, a.Scope("payments"), 99, at(1, 4))); got != 2 {
			t.Errorf("%d more granted after the other instance left, want 2", got)
		}
	})
}
