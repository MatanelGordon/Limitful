//go:build integration

// These tests need real servers, one of them in cluster mode. Run them with
//
//	docker run -d --rm -p 127.0.0.1:6379:6379 redis:7.4-alpine
//	docker run -d --rm -p 127.0.0.1:6380:6380 --name cluster redis:7.4-alpine \
//	  redis-server --port 6380 --cluster-enabled yes --cluster-announce-ip 127.0.0.1
//	docker exec cluster redis-cli -p 6380 cluster addslotsrange 0 16383
//	LIMITFUL_TEST_REDIS=127.0.0.1:6379 LIMITFUL_TEST_REDIS_CLUSTER=127.0.0.1:6380 \
//	  go test -tags integration -run Integration ./...
package redis_test

import (
	"crypto/rand"
	"errors"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
	lfredis "github.com/MatanelGordon/Limitful/go/redis"
	goredis "github.com/redis/go-redis/v9"
)

func address(t *testing.T, variable string) string {
	t.Helper()
	value := os.Getenv(variable)
	if value == "" {
		t.Fatalf("%s must be the address of a Redis server", variable)
	}
	return value
}

func realClient(t *testing.T) *goredis.Client {
	t.Helper()
	client := goredis.NewClient(&goredis.Options{Addr: address(t, "LIMITFUL_TEST_REDIS")})
	t.Cleanup(func() {
		if err := client.Close(); err != nil && !errors.Is(err, goredis.ErrClosed) {
			t.Error(err)
		}
	})
	if err := client.Ping(t.Context()).Err(); err != nil {
		t.Fatal(err)
	}
	return client
}

// hasty notices a lost server and a dead peer within a second.
func hasty(t *testing.T, client goredis.UniversalClient, prefix string) *lfredis.RedisSynchronization {
	t.Helper()
	return realInstance(t, client, lfredis.WithKeyPrefix(prefix), lfredis.WithHeartbeatEvery(100*time.Millisecond),
		lfredis.WithBackendTimeout(300*time.Millisecond), lfredis.WithStaleAfter(time.Second))
}

// patient does not take a busy machine for a lost server. If it ever goes on
// locally, the test says nothing about the scripts and fails.
func patient(t *testing.T, client goredis.UniversalClient, prefix string) *lfredis.RedisSynchronization {
	t.Helper()
	p := realInstance(t, client, lfredis.WithKeyPrefix(prefix), lfredis.WithBackendTimeout(20*time.Second))
	events := p.Subscribe(64)
	t.Cleanup(func() {
		select {
		case e := <-events.Events:
			t.Errorf("the server was lost during the test: %s", e.Reason)
		default:
		}
	})
	return p
}

func realInstance(t *testing.T, client goredis.UniversalClient, options ...lfredis.HealthcheckOption) *lfredis.RedisSynchronization {
	t.Helper()
	h, err := lfredis.NewRedisHealthcheck(client, "orders", options...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(h.Close)
	p, err := lfredis.NewRedisSynchronization(h)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

// eventually waits for a state that the server's own time brings about.
func eventually(t *testing.T, what string, reached func() bool) {
	t.Helper()
	deadline := time.After(20 * time.Second)
	for !reached() {
		select {
		case <-time.After(20 * time.Millisecond):
		case <-deadline:
			t.Fatalf("never happened: %s", what)
		}
	}
}

// RDS-022, SP-029
func TestIntegrationLimitHoldsUnderContention(t *testing.T) {
	const limit, jobs = 5, 400
	prefix := rand.Text()
	var inFlight, peak, finished atomic.Int64
	var all sync.WaitGroup
	for range 4 {
		scope := patient(t, realClient(t), prefix).Scope("payments")
		for range 10 {
			all.Go(func() {
				for finished.Add(1) <= jobs {
					claim := slot(limit)
					decision, err := scope.Claim(t.Context(), claim)
					if err != nil {
						t.Error(err)
						return
					}
					if decision.Granted == nil {
						continue
					}
					now := inFlight.Add(1)
					for seen := peak.Load(); now > seen && !peak.CompareAndSwap(seen, now); seen = peak.Load() {
						continue
					}
					inFlight.Add(-1)
					if err := scope.Release(t.Context(), *decision.Granted); err != nil {
						t.Error(err)
					}
				}
			})
		}
	}
	all.Wait()
	if got := peak.Load(); got == 0 || got > limit {
		t.Errorf("peak of %d in flight, limit %d", got, limit)
	}
}

func TestIntegrationRates(t *testing.T) {
	client := realClient(t)
	prefix := rand.Text()
	a, b := patient(t, client, prefix), patient(t, client, prefix)
	for name, strategy := range map[string]limitful.ThroughputStrategy{
		"fixed":   limitful.FixedWindow(),
		"sliding": limitful.SlidingWindow(),
		"bucket":  limitful.TokenBucket(3),
	} {
		t.Run(name, func(t *testing.T) {
			next := func() limitful.SynchronizationClaim { return rate(3, 2*time.Second, strategy) }
			first := take(t, a.Scope(name), 2, next)
			if got := len(first) + len(take(t, b.Scope(name), 9, next)); got != 3 {
				t.Errorf("%d starts, want 3", got)
			}
			if err := a.Scope(name).Withdraw(t.Context(), first[0]); err != nil {
				t.Fatal(err)
			}
			if got := len(take(t, b.Scope(name), 9, next)); got != 1 {
				t.Errorf("%d starts after a refund, want 1", got)
			}
			denied := decide(t, a.Scope(name), next())
			if denied.Granted != nil || denied.RetryAfter <= 0 || denied.RetryAfter > 2*time.Second {
				t.Fatalf("got %+v", denied)
			}
			<-time.After(denied.RetryAfter + time.Millisecond) // two clocks measure it
			if decide(t, a.Scope(name), next()).Granted == nil {
				t.Error("denied after the announced time")
			}
		})
	}
}

// RDS-008, RDS-024: a process that dies without leaving loses its claims.
func TestIntegrationCrash(t *testing.T) {
	prefix, doomed := rand.Text(), realClient(t)
	live, dead := hasty(t, realClient(t), prefix), hasty(t, doomed, prefix)
	take(t, dead.Scope("payments"), 2, slots(3))
	if got := len(take(t, live.Scope("payments"), 9, slots(3))); got != 1 {
		t.Fatalf("%d granted, want 1", got)
	}
	if err := doomed.Close(); err != nil {
		t.Fatal(err)
	}
	got := 0
	eventually(t, "the dead instance's slots come back", func() bool {
		got += len(take(t, live.Scope("payments"), 9, slots(3)))
		return got == 2
	})
	eventually(t, "the next heartbeat misses it", func() bool { return live.Snapshot().LiveInstances == 1 })
}

// SP-030, SP-032, SP-034: a server that hangs while claims arrive.
func TestIntegrationHangingServer(t *testing.T) {
	const limit = 6
	prefix, client := rand.Text(), realClient(t)
	a, b := hasty(t, client, prefix), hasty(t, realClient(t), prefix)
	eventually(t, "both are known", func() bool {
		return a.Snapshot().LiveInstances == 2 && b.Snapshot().LiveInstances == 2
	})
	if err := client.ClientPause(t.Context(), time.Second).Err(); err != nil {
		t.Fatal(err)
	}
	inA, inB := take(t, a.Scope("payments"), 99, slots(limit)), take(t, b.Scope("payments"), 99, slots(limit))
	if len(inA) != limit/2 || len(inB) != limit/2 {
		t.Errorf("%d and %d granted, want half of %d each", len(inA), len(inB), limit)
	}
	eventually(t, "recovery", func() bool {
		if more := len(take(t, a.Scope("payments"), 99, slots(limit))); more > 0 {
			t.Errorf("%d granted above the limit", more)
		}
		return !a.Snapshot().Degraded && !b.Snapshot().Degraded
	})
	release(t, b.Scope("payments"), inB...)
	got := 0
	eventually(t, "the whole limit applies again", func() bool {
		got += len(take(t, a.Scope("payments"), 99, slots(limit)))
		return got == limit/2
	})
}

// RDS-016, RDS-017: a cluster refuses a script whose keys have different slots.
func TestIntegrationCluster(t *testing.T) {
	client := goredis.NewClusterClient(&goredis.ClusterOptions{Addrs: []string{address(t, "LIMITFUL_TEST_REDIS_CLUSTER")}})
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Error(err)
		}
	})
	if info, err := client.ClusterInfo(t.Context()).Result(); err != nil || !strings.Contains(info, "cluster_state:ok") {
		t.Fatalf("not a working cluster: %v, %s", err, info)
	}
	p := patient(t, client, rand.Text())
	grouped := slot(1)
	grouped.Group, grouped.GlobalConcurrency = "gold", 2
	metered := rate(1, time.Minute, limitful.SlidingWindow())
	metered.GlobalConcurrency = 1
	for name, claim := range map[string]limitful.SynchronizationClaim{"plain": slot(1), "grouped": grouped, "metered": metered} {
		scope := p.Scope(name)
		granted := decide(t, scope, claim)
		claim.ID += " again"
		if granted.Granted == nil || decide(t, scope, claim).Granted != nil {
			t.Errorf("%s: the limit of 1 does not hold", name)
			continue
		}
		if err := scope.Withdraw(t.Context(), *granted.Granted); err != nil {
			t.Error(err)
		}
		claim.ID += " and again"
		if decide(t, scope, claim).Granted == nil {
			t.Errorf("%s: nothing came back", name)
		}
	}
}

// SP-024, SP-029, SP-030, LC-007: controllers of two processes, through an
// outage and until they are closed.
func TestIntegrationControllers(t *testing.T) {
	const limit = 6
	for name, open := range map[string]func(*lfredis.RedisHealthcheck) (limitful.SynchronizationProvider, error){
		"accurate": func(h *lfredis.RedisHealthcheck) (limitful.SynchronizationProvider, error) {
			return lfredis.NewRedisSynchronization(h)
		},
		"loose": func(h *lfredis.RedisHealthcheck) (limitful.SynchronizationProvider, error) {
			return lfredis.NewLooseRedisSynchronization(h, lfredis.WithResampleEvery(time.Millisecond))
		},
	} {
		t.Run(name, func(t *testing.T) {
			prefix := rand.Text()
			var total gauge
			var replicas []*replica
			var client *goredis.Client
			var providers []limitful.SynchronizationProvider
			for range 2 {
				client = realClient(t)
				h, err := lfredis.NewRedisHealthcheck(client, "orders", lfredis.WithKeyPrefix(prefix),
					lfredis.WithHeartbeatEvery(100*time.Millisecond), lfredis.WithStaleAfter(30*time.Second))
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(h.Close)
				p, err := open(h)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(p.Close)
				providers = append(providers, p)
			}
			eventually(t, "both are known", func() bool {
				return providers[0].Snapshot().LiveInstances == 2 && providers[1].Snapshot().LiveInstances == 2
			})
			for _, p := range providers {
				replicas = append(replicas, serve(t, p, limit, &total, brief))
			}
			goOn := func(starts int) {
				t.Helper()
				for _, one := range replicas {
					one.gauge.restart()
					seen := 0
					eventually(t, "work goes on", func() bool {
						_, more := one.gauge.restart()
						seen += more
						return seen >= starts
					})
				}
			}
			within := func(when string) {
				t.Helper()
				if peak, _ := total.restart(); peak > limit {
					t.Errorf("%s: peak of %d, limit %d", when, peak, limit)
				}
			}
			goOn(100)
			within("healthy")
			if err := client.ClientPause(t.Context(), 3*time.Second).Err(); err != nil {
				t.Fatal(err)
			}
			eventually(t, "the outage is noticed", func() bool {
				return replicas[0].provider.Snapshot().Degraded && replicas[1].provider.Snapshot().Degraded
			})
			goOn(60) // until the jobs of before have ended
			total.restart()
			eventually(t, "recovery", func() bool {
				return !replicas[0].provider.Snapshot().Degraded && !replicas[1].provider.Snapshot().Degraded
			})
			goOn(100)
			within("since the outage")
			for _, one := range replicas {
				one.stop()
				one.Close(limitful.Drain)
				one.provider.Close()
			}
			keys, err := client.Keys(t.Context(), prefix+":*claims*").Result()
			if err != nil || len(keys) > 0 {
				t.Errorf("left behind: %v, %v", keys, err)
			}
		})
	}
}
