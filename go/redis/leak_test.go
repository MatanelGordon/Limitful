package redis_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
	"github.com/MatanelGordon/Limitful/go/limitfultest"
	lfredis "github.com/MatanelGordon/Limitful/go/redis"
)

// follow reads a subscription on its own goroutine, which stays behind unless
// the owner ends the stream.
func follow(s *limitful.Subscription) {
	go func() {
		for range s.Events {
		}
	}()
}

// RDS-001, LC-007: closing the controllers, the synchronizer and then the
// healthcheck leaves no goroutine, which inBubble checks, and no timer, which
// the injected clock counts. So it does while Redis is away.
func TestClosedRedisUtilitiesLeaveNothing(t *testing.T) {
	synchronizers := map[string]func(*lfredis.RedisHealthcheck) (limitful.SynchronizationProvider, error){
		"accurate": func(h *lfredis.RedisHealthcheck) (limitful.SynchronizationProvider, error) {
			return lfredis.NewRedisSynchronization(h)
		},
		"loose": func(h *lfredis.RedisHealthcheck) (limitful.SynchronizationProvider, error) {
			return lfredis.NewLooseRedisSynchronization(h)
		},
	}
	for name, synchronizer := range synchronizers {
		for state, lost := range map[string]bool{"healthy": false, "outage": true} {
			t.Run(name+" "+state, func(t *testing.T) {
				inBubble(t, func(t *testing.T, r *fakeRedis) {
					clock := limitfultest.NewManualClock(time.Unix(0, 0))
					h := r.healthcheck(lfredis.WithClock(clock))
					p, err := synchronizer(h)
					if err != nil {
						t.Fatal(err)
					}
					rate, err := limitful.NewRateController(1, limitful.WithClock(clock),
						limitful.WithSynchronization(p.Scope("slots")), limitful.WithQueueWaitTimeout(time.Hour))
					if err != nil {
						t.Fatal(err)
					}
					throughput, err := limitful.NewThroughputController(1, time.Hour, limitful.SlidingWindow(),
						limitful.WithClock(clock), limitful.WithSynchronization(p.Scope("rate")))
					if err != nil {
						t.Fatal(err)
					}
					follow(h.Subscribe(1))
					follow(p.(interface {
						Subscribe(int) *limitful.Subscription
					}).Subscribe(1))
					synctest.Wait()
					if lost {
						r.goDown()
						clock.Advance(10 * time.Second) // the next heartbeat
						pass(time.Second)
						if !h.Snapshot().Degraded {
							t.Fatal("the outage went unnoticed")
						}
					}
					held := make(chan struct{})
					done := make(chan struct{}, 4)
					for _, c := range []limitful.Controller{rate, throughput} {
						for range 2 { // one runs, one waits for the shared limit
							go func() {
								_ = c.Do(t.Context(), func(context.Context) error { <-held; return nil })
								done <- struct{}{}
							}()
							pass(time.Millisecond)
						}
					}
					if n := clock.Pending(); n < 2 { // the heartbeat and a queue wait
						t.Fatalf("%d timers armed, so the test shows too little", n)
					}
					closed := make(chan struct{})
					go func() {
						rate.Close(limitful.CancelPending)
						throughput.Close(limitful.CancelPending)
						close(closed)
					}()
					pass(time.Millisecond)
					close(held)
					<-closed
					for range 4 {
						<-done
					}
					p.(interface{ Close() }).Close()
					h.Close()
					synctest.Wait()
					if n := clock.Pending(); n != 0 {
						t.Errorf("%d timers left after Close", n)
					}
				})
			})
		}
	}
}
