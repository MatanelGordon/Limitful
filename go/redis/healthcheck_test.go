package redis_test

import (
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
	lfredis "github.com/MatanelGordon/Limitful/go/redis"
	goredis "github.com/redis/go-redis/v9"
)

const membersKey = "limitful:members:orders"

// RDS-001: membership is a sorted set and the count is its cardinality.
// RDS-005: an instance removes only its own ID.
// RDS-009: a clean shutdown removes the process's own member.
func TestInstancesJoinAndLeave(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		first := r.healthcheck(lfredis.WithInstanceID("a"))
		synctest.Wait()
		second := r.healthcheck(lfredis.WithInstanceID("b"))
		synctest.Wait()
		if got := second.Snapshot(); got.LiveInstances != 2 || got.LimitDivisor != 2 || got.Degraded {
			t.Errorf("got %+v", got)
		}
		if got := r.members(membersKey); len(got) != 2 {
			t.Errorf("members: %v", got)
		}
		second.Close()
		<-second.Done()
		if got := r.members(membersKey); len(got) != 1 || !strings.HasPrefix(got[0], "a-") {
			t.Errorf("members after one left: %v", got)
		}
		pass(10 * time.Second)
		if got := first.Snapshot(); got.LiveInstances != 1 {
			t.Errorf("got %+v", got)
		}
	})
}

// RDS-002: repeated heartbeats keep one member.
// RDS-007: every heartbeat refreshes the score, on the configured interval.
// RDS-020: the score is the server's time, whatever the local clock says.
func TestHeartbeatRefreshesOneScoreInServerTime(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		wrong := &skewedClock{by: 72 * time.Hour}
		r.healthcheck(lfredis.WithHeartbeatEvery(3*time.Second), lfredis.WithClock(wrong))
		synctest.Wait()
		score := func() time.Time {
			members := r.members(membersKey)
			if len(members) != 1 {
				t.Fatalf("members: %v", members)
			}
			at, err := r.ZScore(membersKey, members[0])
			if err != nil {
				t.Fatal(err)
			}
			return time.UnixMicro(int64(at))
		}
		for range 3 {
			if got := time.Since(score()); got != 0 {
				t.Errorf("the score is %v old", got)
			}
			pass(3*time.Second - time.Millisecond)
			if got := time.Since(score()); got != 3*time.Second-time.Millisecond {
				t.Errorf("refreshed too early: the score is %v old", got)
			}
			pass(time.Millisecond)
		}
	})
}

// skewedClock is a system clock that is set wrong.
type skewedClock struct{ by time.Duration }

func (c *skewedClock) Now() time.Time { return time.Now().Add(c.by) }
func (c *skewedClock) AfterFunc(d time.Duration, fn func()) func() bool {
	return time.AfterFunc(d, fn).Stop
}

// RDS-008, SP-022: any live instance removes the ones that went silent.
// SP-023: two instances that clean up at once agree.
func TestSilentInstancesAreRemovedByTheOthers(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		a, b := r.healthcheck(), r.healthcheck()
		synctest.Wait()
		if _, err := r.ZAdd(membersKey, float64(time.Now().UnixMicro()), "crashed"); err != nil {
			t.Fatal(err)
		}
		pass(40 * time.Second)
		if got := a.Snapshot().LiveInstances; got != 3 {
			t.Errorf("removed too early: %d live", got)
		}
		pass(10 * time.Second)
		for _, h := range []*lfredis.RedisHealthcheck{a, b} {
			if got := h.Snapshot().LiveInstances; got != 2 {
				t.Errorf("%d live, want 2", got)
			}
		}
		if slices.Contains(r.members(membersKey), "crashed") {
			t.Error("the crashed instance is still a member")
		}
	})
}

// SP-010: health transitions are observable without backend-specific fields.
// RDS-014: recovery reconciles before limits grow.
func TestOutageAndRecoveryAreReported(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		h := r.healthcheck()
		synctest.Wait()
		events := h.Subscribe(16)
		r.goDown()
		pass(10 * time.Second)
		got := h.Snapshot()
		if !got.Degraded || got.Reconciling || got.LiveInstances != 1 {
			t.Errorf("during the outage: %+v", got)
		}
		first := <-events.Events
		if first.Kind != limitful.Degraded || first.Reason != "connection failed" || first.Current != 1 || first.ControllerID != "orders" {
			t.Errorf("got %+v", first)
		}
		pass(time.Minute)
		wantEvents(t, events) // one event for each change, not for each attempt

		r.comeBack()
		for range 20 { // the client has a pause between two dials of its own
			if pass(100 * time.Millisecond); h.Snapshot().Reconciling {
				break
			}
		}
		if got := h.Snapshot(); !got.Degraded || !got.Reconciling {
			t.Errorf("while reconciling: %+v", got)
		}
		wantEvents(t, events, limitful.Reconciling)
		pass(recovery)
		if got := h.Snapshot(); got.Degraded || got.Reconciling || got.LiveInstances != 1 {
			t.Errorf("after the recovery: %+v", got)
		}
		wantEvents(t, events, limitful.Recovered)
	})
}

// RDS-012, RDS-013: while limits are local the known number may only rise.
func TestMembershipIsFrozenDuringAnOutage(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		h, peer := r.healthcheck(), r.healthcheck()
		synctest.Wait()
		pass(10 * time.Second)
		if got := h.Snapshot().LiveInstances; got != 2 {
			t.Fatalf("%d live, want 2", got)
		}
		r.goDown()
		pass(10 * time.Second)
		peer.Close()
		r.comeBack()
		r.Del(membersKey)
		pass(time.Second)
		if got := h.Snapshot(); !got.Reconciling || got.LimitDivisor != 2 {
			t.Errorf("the share grew before the recovery: %+v", got)
		}
		pass(recovery)
		if got := h.Snapshot(); got.Degraded || got.LiveInstances != 1 {
			t.Errorf("after the recovery: %+v", got)
		}
	})
}

// SP-032, SP-033: a call that outlasts the timeout means an outage, and the
// timeout is configurable.
func TestSlowAnswerIsAnOutage(t *testing.T) {
	for name, tt := range map[string]struct {
		options []lfredis.HealthcheckOption
		timeout time.Duration
	}{
		"default":    {nil, 500 * time.Millisecond},
		"configured": {[]lfredis.HealthcheckOption{lfredis.WithBackendTimeout(2 * time.Second)}, 2 * time.Second},
	} {
		t.Run(name, func(t *testing.T) {
			inBubble(t, func(t *testing.T, r *fakeRedis) {
				r.hang()
				h := r.healthcheck(tt.options...)
				events := h.Subscribe(4)
				pass(tt.timeout - time.Millisecond)
				if h.Snapshot().Degraded {
					t.Error("degraded before the timeout")
				}
				pass(time.Millisecond)
				if !h.Snapshot().Degraded {
					t.Error("not degraded after the timeout")
				}
				if e := <-events.Events; e.Reason != "timeout" {
					t.Errorf("got %+v", e)
				}
				r.resume()
			})
		})
	}
}

func TestNoErrorTextOfTheClientIsPassedOn(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		r.SetError("WRONGPASS invalid password hunter2 for user admin")
		h := r.healthcheck()
		events := h.Subscribe(4)
		synctest.Wait()
		e := <-events.Events
		if e.Reason != "refused with WRONGPASS" {
			t.Errorf("reason %q", e.Reason)
		}
		h.Close()
		e = <-events.Events
		if e.Kind != limitful.Failed || e.Err == nil {
			t.Fatalf("closing without Redis reported %+v", e)
		}
		if text := e.Err.Error(); strings.Contains(text, "hunter2") || strings.Contains(text, "admin") {
			t.Errorf("the error carries the server's text: %s", text)
		}
		r.SetError("")
	})
}

// A farewell must not be overtaken by a heartbeat that was still on its way.
func TestCloseDuringAHeartbeatLeavesForGood(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		h := r.healthcheck()
		synctest.Wait()
		r.hang()
		pass(10 * time.Second)
		closed := make(chan struct{})
		go func() { h.Close(); close(closed) }()
		synctest.Wait()
		r.resume()
		<-closed
		if got := r.members(membersKey); len(got) != 0 {
			t.Errorf("members after Close: %v", got)
		}
	})
}

// RDS-016: every key carries the prefix.
// RDS-017: the membership key, which is used alone, has no hash tag.
func TestKeyPrefixStartsEveryKey(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		p := r.accurate(lfredis.WithKeyPrefix("billing:limits"))
		decide(t, p.Scope("a{b}"), slot(1))
		grouped := slot(1)
		grouped.Group, grouped.GlobalConcurrency = "gold", 2
		decide(t, p.Scope("a{b}"), grouped)
		decide(t, p.Scope("search"), rate(1, time.Second, limitful.SlidingWindow()))
		keys := r.Keys()
		if len(keys) < 6 {
			t.Errorf("keys: %v", keys)
		}
		for _, key := range keys {
			if !strings.HasPrefix(key, "billing:limits:") {
				t.Errorf("no prefix: %s", key)
			}
			tagged := strings.Contains(key, "{")
			if member := strings.Contains(key, ":members:"); member == tagged {
				t.Errorf("wrong tag: %s", key)
			}
			if tagged && strings.Count(key, "{") != 1 {
				t.Errorf("ambiguous tag: %s", key)
			}
		}
	})
}

func TestHealthcheckRefusesInvalidSettings(t *testing.T) {
	r := startRedis(t)
	client := r.client().Client
	var nothing *goredis.Client
	ring := goredis.NewRing(&goredis.RingOptions{})
	t.Cleanup(func() {
		if err := ring.Close(); err != nil {
			t.Error(err)
		}
	})
	for name, tt := range map[string]struct {
		domain  string
		client  goredis.UniversalClient
		options []lfredis.HealthcheckOption
		names   string
	}{
		"no client":          {"orders", nil, nil, "client"},
		"nil client":         {"orders", nothing, nil, "client"},
		"ring":               {"orders", ring, nil, "Ring"},
		"no domain":          {"", client, nil, "domain"},
		"nil option":         {"orders", client, []lfredis.HealthcheckOption{nil}, "option 1"},
		"empty instance":     {"orders", client, []lfredis.HealthcheckOption{lfredis.WithInstanceID("")}, "WithInstanceID"},
		"empty prefix":       {"orders", client, []lfredis.HealthcheckOption{lfredis.WithKeyPrefix("")}, "WithKeyPrefix"},
		"prefix with braces": {"orders", client, []lfredis.HealthcheckOption{lfredis.WithKeyPrefix("a{b}")}, "WithKeyPrefix"},
		"no heartbeat":       {"orders", client, []lfredis.HealthcheckOption{lfredis.WithHeartbeatEvery(0)}, "WithHeartbeatEvery"},
		"no timeout":         {"orders", client, []lfredis.HealthcheckOption{lfredis.WithBackendTimeout(time.Microsecond)}, "WithBackendTimeout"},
		"stale too soon":     {"orders", client, []lfredis.HealthcheckOption{lfredis.WithStaleAfter(20 * time.Second)}, "WithStaleAfter"},
		"stale at zero":      {"orders", client, []lfredis.HealthcheckOption{lfredis.WithStaleAfter(0)}, "WithStaleAfter"},
		"unknown policy":     {"orders", client, []lfredis.HealthcheckOption{lfredis.WithOutageMembership(7)}, "WithOutageMembership"},
		"no startup share":   {"orders", client, []lfredis.HealthcheckOption{lfredis.WithStartupLocalShare(0)}, "WithStartupLocalShare"},
		"nil clock":          {"orders", client, []lfredis.HealthcheckOption{lfredis.WithClock(nil)}, "WithClock"},
	} {
		h, err := lfredis.NewRedisHealthcheck(tt.client, tt.domain, tt.options...)
		if h != nil {
			h.Close()
		}
		wantInvalid(t, name, err, tt.names)
	}
	_, err := lfredis.NewRedisSynchronization(nil)
	wantInvalid(t, "accurate without healthcheck", err, "healthcheck")
	_, err = lfredis.NewLooseRedisSynchronization(nil)
	wantInvalid(t, "loose without healthcheck", err, "healthcheck")
	h := r.healthcheck(lfredis.WithStaleAfter(0), lfredis.WithStaleAfter(time.Minute)) // the last one wins
	_, err = lfredis.NewLooseRedisSynchronization(h, lfredis.WithResampleEvery(0))
	wantInvalid(t, "no sampling", err, "WithResampleEvery")
	_, err = lfredis.NewRedisSynchronization(h, nil)
	wantInvalid(t, "nil accurate option", err, "option 1")
}

// SP-009: membership is per domain, so instances of another domain do not
// divide this one's limits.
func TestDomainsShareNoMembership(t *testing.T) {
	inBubble(t, func(t *testing.T, r *fakeRedis) {
		var loose []*lfredis.LooseRedisSynchronization
		for _, domain := range []string{"orders", "orders", "billing"} {
			h, err := lfredis.NewRedisHealthcheck(r.client().Client, domain)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(h.Close)
			p, err := lfredis.NewLooseRedisSynchronization(h)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(p.Close)
			loose = append(loose, p)
		}
		pass(time.Minute)
		for i, want := range []int{2, 2, 1} {
			if got := loose[i].Snapshot().LiveInstances; got != want {
				t.Errorf("instance %d counts %d live instances, want %d", i, got, want)
			}
		}
	})
}
