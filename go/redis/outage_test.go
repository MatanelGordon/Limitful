package redis_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
	lfredis "github.com/MatanelGordon/Limitful/go/redis"
	"github.com/alicebob/miniredis/v2/server"
)

// A caller that leaves while Redis is thinking holds nothing afterwards.
func TestAbandonedClaimIsGivenBack(t *testing.T) {
	for name, claim := range map[string]func() limitful.SynchronizationClaim{
		"slot":    slots(1),
		"credits": func() limitful.SynchronizationClaim { return rate(1, time.Hour, limitful.SlidingWindow()) },
	} {
		t.Run(name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *fakeRedis) {
				scope := r.accurate().Scope("payments")
				synctest.Wait()
				r.hang()
				ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
				defer cancel()
				start := time.Now()
				decision, err := scope.Claim(ctx, claim())
				if !errors.Is(err, context.DeadlineExceeded) || decision.Granted != nil || time.Since(start) != 100*time.Millisecond {
					t.Errorf("got %+v, %v after %v", decision, err, time.Since(start))
				}
				r.resume()
				synctest.Wait()
				if decide(t, scope, claim()).Granted == nil {
					t.Error("the abandoned claim still counts")
				}
			})
		})
	}
}

// Redis may have granted the claim whose answer got lost. Every later step uses
// the same identity, so the limit stays whole in the end.
// SP-034: such a claim goes on under the local share and is reconciled once.
func TestOutageDuringAClaim(t *testing.T) {
	for name, breaks := range map[string]func(*fakeRedis){
		"executed late": (*fakeRedis).hang,
		"never arrived": (*fakeRedis).goDown,
	} {
		t.Run(name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *fakeRedis) {
				p := r.accurate()
				scope := p.Scope("payments")
				search := p.Scope("search")
				synctest.Wait()
				breaks(r)
				claim := slot(2)
				start := time.Now()
				decision := decide(t, scope, claim)
				if decision.Granted == nil || decision.Granted.Claim != claim {
					t.Fatalf("got %+v", decision)
				}
				if waited := time.Since(start); waited > 500*time.Millisecond {
					t.Errorf("admission took %v", waited)
				}
				if !scope.Snapshot().Degraded {
					t.Error("not degraded")
				}
				spent := rate(3, time.Hour, limitful.SlidingWindow())
				if decide(t, search, spent).Granted == nil {
					t.Fatal("credits denied")
				}
				r.resume()
				r.comeBack()
				pass(recovery)
				if scope.Snapshot().Degraded {
					t.Fatal("not recovered")
				}
				if got := len(r.members(r.key("}:claims:"))); got != 1 {
					t.Errorf("%d members, want 1", got)
				}
				if got := take(t, scope, 5, slots(2)); len(got) != 1 {
					t.Errorf("%d more granted, want 1", len(got))
				}
				credits := func() limitful.SynchronizationClaim { return rate(3, time.Hour, limitful.SlidingWindow()) }
				if got := take(t, search, 5, credits); len(got) != 2 {
					t.Errorf("%d more starts, want 2", len(got))
				}
				release(t, scope, *decision.Granted)
				if got := take(t, scope, 5, slots(2)); len(got) != 1 {
					t.Errorf("%d granted after the release, want 1", len(got))
				}
			})
		})
	}
}

// SP-018, SP-030, RDS-010, RDS-011: each instance goes on with its part, which
// includes what it already runs, and returns to the whole limit afterwards.
// RDS-014, SP-012: nobody gets more before every instance has reported.
// RDS-015: the sum never exceeds the limit while membership stands still.
func TestOutageLeavesEachInstanceItsPart(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		const limit = 8
		a, b := r.accurate().Scope("payments"), r.accurate().Scope("payments")
		pass(10 * time.Second)
		before := take(t, a, 1, slots(limit))
		r.goDown()
		pass(10 * time.Second)
		inA, inB := take(t, a, 99, slots(limit)), take(t, b, 99, slots(limit))
		if len(inA) != 3 || len(inB) != 4 {
			t.Errorf("parts of %d and %d, want 3 more and 4", len(inA), len(inB))
		}
		r.comeBack()
		for range 150 { // the whole recovery, in small steps
			inA = append(inA, take(t, a, 99, slots(limit))...)
			inB = append(inB, take(t, b, 99, slots(limit))...)
			if total := len(before) + len(inA) + len(inB); total > limit {
				t.Fatalf("%d in flight, limit %d", total, limit)
			}
			pass(100 * time.Millisecond)
		}
		if a.Snapshot().Degraded || b.Snapshot().Degraded {
			t.Fatal("not recovered")
		}
		release(t, b, inB...)
		if got := take(t, a, 99, slots(limit)); len(got) != 4 {
			t.Errorf("%d granted from the other's part, want 4", len(got))
		}
	})
}

// SP-012, SP-029, RDS-014: instances recover one after the other. What the later
// one starts in between counts for the earlier one, which has the whole limit
// again already.
func TestInstancesRecoverOneByOne(t *testing.T) {
	for name, next := range map[string]func() limitful.SynchronizationClaim{
		"slots":   slots(8),
		"credits": func() limitful.SynchronizationClaim { return rate(8, time.Hour, limitful.SlidingWindow()) },
	} {
		t.Run(name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *fakeRedis) {
				first, second := r.accurate(), r.accurate()
				a, b := first.Scope("payments"), second.Scope("payments")
				pass(10 * time.Second)
				r.goDown()
				running := take(t, a, 1, next) // notices the outage
				pass(900 * time.Millisecond)
				running = append(running, take(t, b, 1, next)...)
				r.comeBack()
				apart := false
				for range 1500 {
					pass(10 * time.Millisecond)
					if first.Snapshot().Degraded && second.Snapshot().Degraded {
						continue
					}
					apart = apart || first.Snapshot().Degraded || second.Snapshot().Degraded
					// Whoever has recovered may take everything, and the other one too.
					for _, scope := range []limitful.SynchronizationScope{a, b} {
						if !scope.Snapshot().Degraded {
							running = append(running, take(t, scope, 99, next)...)
						}
					}
					for _, scope := range []limitful.SynchronizationScope{a, b} {
						running = append(running, take(t, scope, 99, next)...)
					}
				}
				if len(running) != 8 {
					t.Errorf("%d started, want the limit of 8", len(running))
				}
				if !apart {
					t.Error("both recovered at once, so this test proves nothing")
				}
			})
		})
	}
}

// Work goes on while an instance reconciles: slots that become free are free at
// once.
func TestSlotsAreReusedWhileReconciling(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		scope := r.accurate().Scope("payments")
		r.goDown()
		pass(10 * time.Second)
		r.comeBack()
		rounds := 0
		for range 500 {
			pass(10 * time.Millisecond)
			if !scope.Snapshot().Reconciling {
				continue
			}
			rounds++
			grants := take(t, scope, 99, slots(3))
			if len(grants) != 3 {
				t.Fatalf("round %d: %d granted, want 3", rounds, len(grants))
			}
			release(t, scope, grants...)
		}
		if rounds < 10 {
			t.Errorf("%d rounds", rounds)
		}
	})
}

// A release during an outage reaches Redis with the recovery.
func TestReleaseDuringAnOutageIsNotLost(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		scope := r.accurate().Scope("payments")
		grants := take(t, scope, 2, slots(2))
		unused := rate(1, time.Hour, limitful.FixedWindow())
		if decide(t, scope, unused).Granted == nil {
			t.Fatal("credits denied")
		}
		r.goDown()
		release(t, scope, grants[0]) // finds out about the outage
		if !scope.Snapshot().Degraded {
			t.Error("a failed release is an outage too")
		}
		release(t, scope, grants[1])
		if err := scope.Withdraw(t.Context(), limitful.GrantedClaim{Claim: unused}); err != nil {
			t.Error(err)
		}
		r.comeBack()
		pass(recovery)
		if got := r.members(r.key("}:claims:")); len(got) != 0 {
			t.Errorf("members: %v", got)
		}
		if decide(t, scope, rate(1, time.Hour, limitful.FixedWindow())).Granted == nil {
			t.Error("the unused credit did not come back")
		}
	})
}

// A Redis that lost its data learns from the instances what is running.
func TestRestartedEmptyRedisLearnsWhatRuns(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		a, b := r.accurate().Scope("payments"), r.accurate().Scope("payments")
		take(t, a, 2, slots(3))
		r.goDown()
		pass(10 * time.Second)
		r.FlushAll()
		r.comeBack()
		pass(recovery)
		if got := take(t, b, 9, slots(3)); len(got) != 1 {
			t.Errorf("%d granted, want 1", len(got))
		}
	})
}

// SP-021: an instance that starts during an outage has no share to go by.
func TestStartDuringAnOutage(t *testing.T) {
	for name, tt := range map[string]struct {
		options []lfredis.HealthcheckOption
		want    int
	}{
		"whole limit": {nil, 9},
		"own default": {[]lfredis.HealthcheckOption{lfredis.WithStartupLocalShare(2)}, 2},
		"above limit": {[]lfredis.HealthcheckOption{lfredis.WithStartupLocalShare(20)}, 9},
	} {
		t.Run(name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *fakeRedis) {
				r.goDown()
				p := r.accurate(tt.options...)
				if got := len(take(t, p.Scope("payments"), 99, slots(9))); got != tt.want {
					t.Errorf("%d granted, want %d", got, tt.want)
				}
				if got := p.Snapshot(); !got.Degraded || got.LiveInstances != 0 {
					t.Errorf("got %+v", got)
				}
			})
		})
	}
}

// SP-019: during an outage a rate is divided, never copied into every instance.
func TestOutageDividesARate(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		next := func() limitful.SynchronizationClaim { return rate(6, time.Minute, limitful.SlidingWindow()) }
		a, b := r.accurate().Scope("search"), r.accurate().Scope("search")
		pass(10 * time.Second)
		r.goDown()
		pass(10 * time.Second)
		for _, scope := range []limitful.SynchronizationScope{a, b} {
			if got := len(take(t, scope, 99, next)); got != 3 {
				t.Errorf("%d starts, want 3", got)
			}
		}
		r.comeBack()
		pass(recovery)
		if got := len(take(t, a, 99, next)); got != 0 {
			t.Errorf("%d starts after the recovery: those of the outage were forgotten", got)
		}
		pass(time.Minute)
		if got := len(take(t, a, 99, next)); got != 6 {
			t.Errorf("%d starts a minute later, want 6", got)
		}
	})
}

// A lost Redis makes Close report and not hang.
func TestCloseDuringAnOutage(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		p := r.accurate()
		take(t, p.Scope("payments"), 1, slots(5))
		events := p.Subscribe(8)
		r.hang()
		start := time.Now()
		p.Close()
		if waited := time.Since(start); waited > 2*time.Second {
			t.Errorf("Close took %v", waited)
		}
		if got := received(events); !slices.Contains(got, limitful.Failed) {
			t.Errorf("events: %v", got)
		}
		r.resume()
	})
}

// A claim that waits for the first heartbeat ends with its context and with
// Close.
func TestWaitingForTheFirstHeartbeatCanEnd(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		r.hang()
		for name, p := range map[string]limitful.SynchronizationProvider{"accurate": r.accurate(), "loose": r.loose()} {
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
			if _, err := p.Scope("payments").Claim(ctx, slot(1)); !errors.Is(err, context.DeadlineExceeded) {
				t.Errorf("%s: got %v", name, err)
			}
			cancel()
			failed := make(chan error, 1)
			go func() {
				_, err := p.Scope("payments").Claim(t.Context(), slot(1))
				failed <- err
			}()
			synctest.Wait()
			p.Close()
			if err := <-failed; !errors.Is(err, limitful.ErrClosed) {
				t.Errorf("%s: got %v after Close", name, err)
			}
		}
		r.resume()
	})
}

// A healthcheck closed too early weakens the limits but stops nothing.
func TestClosedHealthcheckLeavesALocalLimit(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		h := r.healthcheck()
		p, err := lfredis.NewRedisSynchronization(h)
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		synctest.Wait()
		events := p.Subscribe(4)
		h.Close()
		wantEvents(t, events, limitful.Degraded)
		if got := len(take(t, p.Scope("payments"), 9, slots(2))); got != 2 {
			t.Errorf("%d granted, want 2", got)
		}
	})
}

// Starts are remembered during an outage only while they matter.
func TestLongOutageForgetsOldStarts(t *testing.T) {
	for name, next := range map[string]func() limitful.SynchronizationClaim{
		"window": func() limitful.SynchronizationClaim { return rate(300, time.Second, limitful.FixedWindow()) },
		"bucket": func() limitful.SynchronizationClaim { return rate(300, time.Second, limitful.TokenBucket(300)) },
	} {
		t.Run(name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *fakeRedis) {
				r.goDown()
				scope := r.accurate().Scope("search")
				for range 3 {
					if got := len(take(t, scope, 999, next)); got != 300 {
						t.Fatalf("%d starts, want 300", got)
					}
					pass(time.Second + time.Millisecond)
				}
				r.comeBack()
				r.heard()
				pass(recovery)
				if scope.Snapshot().Degraded {
					t.Fatal("not recovered")
				}
				for _, command := range r.heard() {
					if strings.HasPrefix(command, "EVAL") && strings.Contains(command, " record ") {
						t.Error("outdated starts were sent")
					}
				}
				if got := len(take(t, scope, 10, next)); got != 10 {
					t.Errorf("%d starts after the recovery, want 10", got)
				}
			})
		})
	}
}

// A Redis that answers heartbeats but breaks the other scripts is not healthy.
func TestUnexpectedAnswers(t *testing.T) {
	for name, tt := range map[string]struct {
		reply  func(*server.Peer)
		reason string
	}{
		"of another type": {func(p *server.Peer) { p.WriteBulk("yes") }, "unexpected reply of type string"},
		"refusal":         {func(p *server.Peer) { p.WriteError("NOPERM user bob cannot run this") }, "refused with NOPERM"},
		"strange refusal": {func(p *server.Peer) { p.WriteError("sorry, bob") }, "refused with an error"},
	} {
		t.Run(name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *fakeRedis) {
				p := r.accurate()
				synctest.Wait()
				events := p.Subscribe(8)
				r.answer(" claim ", tt.reply)
				if got := len(take(t, p.Scope("payments"), 9, slots(2))); got != 2 {
					t.Errorf("%d granted locally, want 2", got)
				}
				if e := <-events.Events; e.Kind != limitful.Degraded || e.Reason != tt.reason {
					t.Errorf("got %+v", e)
				}
			})
		})
	}
}

// A request can reach Redis long after its claim was decided locally, and
// even after that claim has ended. It must not keep capacity.
func TestLateCopyOfAClaimHoldsNothing(t *testing.T) {
	for name, tt := range map[string]struct {
		claim func() limitful.SynchronizationClaim
		end   func(limitful.SynchronizationScope, context.Context, limitful.GrantedClaim) error
	}{
		"released slot":     {slots(1), limitful.SynchronizationScope.Release},
		"withdrawn credits": {func() limitful.SynchronizationClaim { return rate(1, time.Hour, limitful.SlidingWindow()) }, limitful.SynchronizationScope.Withdraw},
	} {
		t.Run(name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *fakeRedis) {
				scope := r.accurate().Scope("payments")
				synctest.Wait()
				arrive := r.delay(" claim ")
				defer arrive()
				decision := decide(t, scope, tt.claim())
				if decision.Granted == nil {
					t.Fatal("denied")
				}
				if err := tt.end(scope, t.Context(), *decision.Granted); err != nil {
					t.Fatal(err)
				}
				pass(20 * time.Second)
				if scope.Snapshot().Degraded {
					t.Fatal("not recovered")
				}
				arrive()
				synctest.Wait()
				if decide(t, scope, tt.claim()).Granted != nil {
					t.Fatal("the late copy took nothing, so this test proves nothing")
				}
				pass(10 * time.Second) // one heartbeat
				if decide(t, scope, tt.claim()).Granted == nil {
					t.Error("the late copy still counts")
				}
				pass(time.Minute)
				r.heard()
				pass(10 * time.Second)
				for _, command := range r.heard() {
					if strings.Contains(command, " refund ") || strings.HasPrefix(command, "ZREM ") {
						t.Errorf("still removed long after: %s", command)
					}
				}
			})
		})
	}
}

// The news that claims were waiting for arrives while they still wait. A
// callback that claims must not hold up what it waits for.
func TestNotificationOfTheFirstHeartbeatMayClaim(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		r.hang()
		for name, p := range map[string]limitful.SynchronizationProvider{"accurate": r.accurate(), "loose": r.loose()} {
			scope := p.Scope("payments")
			granted := 0
			defer scope.Notify(func() {
				if decide(t, scope, slot(100)).Granted != nil {
					granted++
				}
			})()
			defer func() {
				if granted == 0 {
					t.Errorf("%s: no notification", name)
				}
			}()
		}
		r.resume()
		pass(time.Second)
		r.healthcheck() // one more instance
		pass(2 * time.Minute)
		r.goDown()
		pass(10 * time.Second)
		r.comeBack()
		pass(10 * time.Second)
	})
}

// A callback may use the scope and may stop itself, and a callback that was
// stopped is not called again.
func TestNotificationsMayCallBack(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		for name, p := range map[string]limitful.SynchronizationProvider{"accurate": r.accurate(), "loose": r.loose()} {
			scope := p.Scope("payments")
			held := take(t, scope, 1, slots(1))
			calls := 0
			var stop, stopOther func()
			stop = scope.Notify(func() {
				calls++
				stop()
				stopOther()
				if decide(t, scope, slot(1)).Granted == nil {
					t.Errorf("%s: nothing was free", name)
				}
			})
			stopOther = scope.Notify(func() {
				calls++
				stopOther()
				stop()
				if decide(t, scope, slot(1)).Granted == nil {
					t.Errorf("%s: nothing was free", name)
				}
			})
			if decide(t, scope, slot(1)).Granted != nil {
				t.Errorf("%s: the limit is exceeded", name)
			}
			release(t, scope, held...)
			pass(30 * time.Second)
			if calls != 1 {
				t.Errorf("%s: %d calls, want 1", name, calls)
			}
		}
	})
}

// RDS-014, SP-012: a Redis that restarts empty is filled again by every
// instance before anybody gets the whole limit, also by one whose slots were all
// busy and which therefore made no call while Redis was away.
func TestUnnoticedInstanceReportsBeforeTheLimitReturns(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		const limit = 2
		busy, other := r.accurate().Scope("payments"), r.accurate().Scope("payments")
		synctest.Wait()
		held := take(t, busy, limit, slots(limit))
		pass(11 * time.Second) // just after a heartbeat
		r.goDown()
		release(t, other, take(t, other, 1, slots(limit))...) // only this one finds out
		r.FlushAll()
		pass(time.Second)
		r.comeBack()
		for range 300 {
			pass(100 * time.Millisecond)
			if !other.Snapshot().Degraded {
				break
			}
		}
		if other.Snapshot().Degraded {
			t.Fatal("not recovered")
		}
		if got := take(t, other, 9, slots(limit)); len(got) != 0 {
			t.Errorf("limit %d, healthy Redis: %d jobs run at once", limit, len(held)+len(got))
		}
	})
}
