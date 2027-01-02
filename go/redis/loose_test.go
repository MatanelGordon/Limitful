package redis_test

import (
	"errors"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
	lfredis "github.com/MatanelGordon/Limitful/go/redis"
)

func countEvals(commands []string) int {
	n := 0
	for _, command := range commands {
		if strings.HasPrefix(command, "EVAL") {
			n++
		}
	}
	return n
}

// RDS-006, SP-029: each instance enforces its part of the limit, and together
// they never exceed it while membership stands still.
// SP-024, RDS-025: a claim makes no backend call.
func TestLooseInstancesDivideTheLimit(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		a := r.loose()
		synctest.Wait()
		b := r.loose(lfredis.WithResampleEvery(time.Minute))
		synctest.Wait()
		pass(time.Minute) // a samples again
		if got := a.Snapshot(); got.LimitDivisor != 2 {
			t.Fatalf("got %+v", got)
		}
		r.heard()
		total := 0
		for _, p := range []*lfredis.LooseRedisSynchronization{a, b} {
			scope := p.Scope("payments")
			grants := take(t, scope, 99, slots(9))
			total += len(grants)
			release(t, scope, grants[0])
			if got := len(take(t, scope, 99, slots(9))); got != 1 {
				t.Errorf("%d granted after one release, want 1", got)
			}
		}
		if total != 8 {
			t.Errorf("%d granted, want 8: the remainder of 9 by 2 stays unused", total)
		}
		if n := countEvals(r.heard()); n != 0 {
			t.Errorf("%d calls to Redis", n)
		}
	})
}

// SP-025: the number of instances is sampled on its own interval, and a
// claim uses the last sample.
func TestLooseResamplesOnItsOwnInterval(t *testing.T) {
	for name, tt := range map[string]struct {
		options []lfredis.LooseOption
		every   time.Duration
	}{
		"default":    {nil, time.Minute},
		"configured": {[]lfredis.LooseOption{lfredis.WithResampleEvery(30 * time.Second)}, 30 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *fakeRedis) {
				p := r.loose(tt.options...)
				scope := p.Scope("payments")
				synctest.Wait()
				r.healthcheck()
				pass(tt.every - time.Second)
				if got := scope.Snapshot(); got.LimitDivisor != 1 {
					t.Errorf("sampled early: %+v", got)
				}
				first := take(t, scope, 99, slots(4))
				if len(first) != 4 {
					t.Errorf("%d granted alone, want 4", len(first))
				}
				pass(time.Second)
				if got := scope.Snapshot(); got.LimitDivisor != 2 {
					t.Errorf("not sampled: %+v", got)
				}
				release(t, scope, first[:3]...)
				if got := len(take(t, scope, 99, slots(4))); got != 1 {
					t.Errorf("%d more granted of two instances' limit, want 1", got)
				}
			})
		})
	}
}

// SP-011: a loose instance keeps its last sample through an outage.
func TestLooseKeepsItsPartDuringAnOutage(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		r.healthcheck()
		synctest.Wait()
		p := r.loose()
		scope := p.Scope("payments")
		synctest.Wait()
		woken := make(chan struct{}, 99)
		defer scope.Notify(func() { woken <- struct{}{} })()
		events := p.Subscribe(8)
		running := take(t, scope, 99, slots(4))
		if len(running) != 2 {
			t.Fatalf("%d granted, want 2", len(running))
		}
		r.goDown()
		pass(time.Hour)
		if got := scope.Snapshot(); !got.Degraded || got.LimitDivisor != 2 {
			t.Errorf("got %+v", got)
		}
		if decide(t, scope, slot(4)).Granted != nil {
			t.Error("the outage raised the part")
		}
		release(t, scope, running...)
		if got := len(take(t, scope, 99, slots(4))); got != 2 {
			t.Errorf("%d granted during the outage, want 2", got)
		}
		r.comeBack()
		pass(recovery)
		if got := scope.Snapshot(); got.Degraded {
			t.Errorf("got %+v", got)
		}
		wantEvents(t, events, limitful.Degraded, limitful.Reconciling, limitful.Recovered)
		if len(woken) == 0 {
			t.Error("waiting claims were not woken")
		}
	})
}

// The first claim needs a number to divide by, so it waits for the first
// heartbeat. Without one the startup share applies.
func TestLooseStartsDuringAnOutage(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		r.goDown()
		p, err := lfredis.NewLooseRedisSynchronization(r.healthcheck(lfredis.WithStartupLocalShare(3)))
		if err != nil {
			t.Fatal(err)
		}
		defer p.Close()
		if got := len(take(t, p.Scope("payments"), 99, slots(10))); got != 3 {
			t.Errorf("%d granted, want 3", got)
		}
	})
}

func TestLooseDescribesItself(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		p := r.loose()
		if has := p.Capabilities(); !has.Loose || has.Mode != "redis-loose" || has != p.Scope("a").Capabilities() {
			t.Errorf("got %+v", has)
		}
		if got := p.Scope("a").Name(); got != "a" {
			t.Errorf("name %q", got)
		}
		p.Close()
		<-p.Done()
		if _, err := p.Scope("a").Claim(t.Context(), slot(1)); !errors.Is(err, limitful.ErrClosed) {
			t.Errorf("got %v", err)
		}
		if err := p.Scope("a").Withdraw(t.Context(), limitful.GrantedClaim{Claim: slot(1)}); err != nil {
			t.Errorf("got %v", err)
		}
	})
}

// SP-018, D-199: an instance that has not sampled since a newcomer arrived still
// divides by it when Redis is lost, because its healthcheck has counted it.
func TestLooseOutageCountsWhatTheHealthcheckKnows(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		const limit = 2
		a := r.loose()
		pass(time.Second) // a has sampled: alone
		b := r.loose()
		pass(12 * time.Second) // a's heartbeat has counted two, no resample yet
		r.goDown()
		pass(5 * time.Minute)
		if n := a.Snapshot().LimitDivisor; n != 2 {
			t.Errorf("divides by %d during the outage, want 2", n)
		}
		inA := take(t, a.Scope("payments"), 99, slots(limit))
		inB := take(t, b.Scope("payments"), 99, slots(limit))
		if got := len(inA) + len(inB); got > limit {
			t.Errorf("limit %d, outage: %d + %d = %d jobs run at once", limit, len(inA), len(inB), got)
		}
		r.comeBack()
		pass(recovery)
	})
}
