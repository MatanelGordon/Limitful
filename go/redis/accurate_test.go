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

	"github.com/alicebob/miniredis/v2/server"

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

// Whoever waits for capacity hears of Close once its claims are gone, and
// before the events end.
func TestCloseNotifiesBeforeTheEventsEnd(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		for name, p := range map[string]limitful.SynchronizationProvider{"accurate": r.accurate(), "loose": r.loose()} {
			scope := p.Scope("payments")
			take(t, scope, 3, slots(3))
			events := p.Subscribe(4)
			calls := 0
			defer scope.Notify(func() {
				calls++
				if got := r.members(r.key("}:claims:")); len(got) != 0 {
					t.Errorf("%s: claims left: %v", name, got)
				}
				if !scope.Snapshot().Degraded {
					t.Errorf("%s: the scope seems healthy", name)
				}
				if _, err := scope.Claim(t.Context(), slot(3)); !errors.Is(err, limitful.ErrClosed) {
					t.Errorf("%s: got %v", name, err)
				}
				select {
				case e, open := <-events.Events:
					t.Errorf("%s: got %+v, %v", name, e, open)
				default:
				}
			})()
			p.Close()
			if _, open := <-events.Events; open || calls == 0 {
				t.Errorf("%s: %d calls, events open: %v", name, calls, open)
			}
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

// SP-006, SP-008: a request that reaches Redis twice takes one slot, or its
// credits once, and gives them back once.
// RDS-002, RDS-003: a repeated member is one member, and removing it again
// changes nothing.
func TestDoubledRequestCountsOnce(t *testing.T) {
	for name, next := range map[string]func() limitful.SynchronizationClaim{
		"slot":    slots(2),
		"fixed":   func() limitful.SynchronizationClaim { return rate(2, time.Hour, limitful.FixedWindow()) },
		"sliding": func() limitful.SynchronizationClaim { return rate(2, time.Hour, limitful.SlidingWindow()) },
		"bucket":  func() limitful.SynchronizationClaim { return rate(2, time.Hour, limitful.TokenBucket(2)) },
	} {
		t.Run(name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *fakeRedis) {
				scope := r.accurate().Scope("payments")
				first := take(t, scope, 1, next)[0]
				r.deliverAgain(" claim ")
				rest := take(t, scope, 9, next)
				if len(rest) != 1 {
					t.Fatalf("%d more granted, want 1", len(rest))
				}
				if err := scope.Withdraw(t.Context(), first); err != nil {
					t.Fatal(err)
				}
				r.deliverAgain("")
				if got := len(take(t, scope, 9, next)); got != 1 {
					t.Errorf("%d granted for the one given back, want 1", got)
				}
			})
		})
	}
}

// SP-008: a denial takes nothing, so its request may arrive again as well.
func TestDoubledDenialTakesNothing(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		scope := r.accurate().Scope("payments")
		held := take(t, scope, 2, slots(2))
		decide(t, scope, slot(2))
		r.deliverAgain(" claim ")
		release(t, scope, held...)
		if got := len(take(t, scope, 9, slots(2))); got != 2 {
			t.Errorf("%d granted, want 2", got)
		}
	})
}

// SP-015: an outdated instance never raises a limit, a newer configuration
// applies at once, and it is forgotten only when nobody uses it and no slot is
// held.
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
		held := take(t, a.Scope("payments"), 2, at(1, 4))
		if len(held) != 2 {
			t.Errorf("epoch 1: %d granted, want 2", len(held))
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
		more := take(t, a.Scope("payments"), 99, at(1, 4))
		if len(more) != 1 {
			t.Errorf("%d more granted beside 2 held claims, want the 1 that epoch 2 allows", len(more))
		}
		release(t, a.Scope("payments"), append(held, more...)...)
		pass(time.Minute)
		if got := len(take(t, a.Scope("payments"), 99, at(1, 4))); got != 4 {
			t.Errorf("%d granted once epoch 2 was forgotten, want 4", got)
		}
	})
}

// Instances of one epoch may disagree, as during a deployment. None gets more
// than its own configuration allows, and the one that stays gets all of it.
func TestConfigurationsOfOneEpoch(t *testing.T) {
	for name, next := range map[string]func(limit int) func() limitful.SynchronizationClaim{
		"slots": slots,
		"credits": func(limit int) func() limitful.SynchronizationClaim {
			return func() limitful.SynchronizationClaim { return rate(limit, time.Minute, limitful.SlidingWindow()) }
		},
	} {
		t.Run(name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *fakeRedis) {
				small, large := r.accurate(), r.accurate()
				take(t, large.Scope("payments"), 2, next(6))
				if got := len(take(t, small.Scope("payments"), 99, next(3))); got != 1 {
					t.Errorf("the small limit allowed %d more, want 1", got)
				}
				small.Close()
				pass(time.Minute)
				if got := len(take(t, large.Scope("payments"), 99, next(6))); got < 4 || got > 6 {
					t.Errorf("the large limit allowed %d more, want the rest", got)
				}
			})
		})
	}
}

// SP-015, D-198: however many groups there are, their number does not delay the
// renewal of what runs, and once there are many, idle ones cost nothing.
func TestManyGroupsDoNotOutlastTheLease(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		const groups, roundTrip = 2000, 25 * time.Millisecond // together more than a lease
		a, b := r.accurate(), r.accurate()
		scopeA, scopeB := a.Scope("payments"), b.Scope("payments")
		defer scopeA.Notify(func() {})() // a controller is connected
		grouped := func(name string) limitful.SynchronizationClaim {
			claim := slot(1)
			claim.Group = name
			return claim
		}
		if decide(t, scopeA, grouped("busy")).Granted == nil {
			t.Fatal("denied")
		}
		for i := range groups {
			release(t, scopeA, *decide(t, scopeA, grouped(fmt.Sprint("user-", i))).Granted)
		}
		touched := func(command string) bool {
			return strings.HasPrefix(command, "EVALSHA") && strings.Contains(command, " touch ")
		}
		r.Server().SetPreHook(func(peer *server.Peer, command string, args ...string) bool {
			if command == "EVALSHA" && strings.Contains(strings.Join(args, " "), " touch ") {
				time.Sleep(roundTrip)
			}
			return r.observe(peer, command, args...)
		})
		for second := range 200 {
			pass(time.Second)
			if decide(t, scopeB, grouped("busy")).Granted != nil {
				t.Fatalf("after %ds a second job of the group runs, limit 1", second+1)
			}
		}
		r.Server().SetPreHook(r.observe)
		pass(10 * time.Minute)
		r.heard()
		pass(time.Minute)
		// The second instance knows only one group, which it goes on refreshing.
		if n := len(slices.DeleteFunc(r.heard(), func(c string) bool { return !touched(c) })); n > 6 {
			t.Errorf("%d calls in a minute for groups that are long idle", n)
		}
	})
}
