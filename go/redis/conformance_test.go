package redis_test

import (
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
	"github.com/MatanelGordon/Limitful/go/limitfultest/providertest"
	lfredis "github.com/MatanelGordon/Limitful/go/redis"
)

// instance is a synchronizer with a client and a healthcheck of its own, as in
// a process of its own.
type instance struct {
	limitful.SynchronizationProvider
	healthcheck *lfredis.RedisHealthcheck
	client      *link
}

// Close ends the process, and returns when the others have noticed.
func (i *instance) Close() {
	select {
	case <-i.Done():
		return
	default:
	}
	i.SynchronizationProvider.Close()
	i.healthcheck.Close()
	pass(10 * time.Second)
}

func startInstance(t *testing.T, r *fakeRedis, loose bool) *instance {
	t.Helper()
	i := &instance{client: r.client()}
	var err error
	if i.healthcheck, err = lfredis.NewRedisHealthcheck(i.client.Client, "orders",
		// A recovery takes a heartbeat interval: it has to fit into the suite's period.
		lfredis.WithHeartbeatEvery(time.Second)); err != nil {
		t.Fatal(err)
	}
	if loose {
		i.SynchronizationProvider, err = lfredis.NewLooseRedisSynchronization(i.healthcheck, lfredis.WithResampleEvery(time.Second))
	} else {
		i.SynchronizationProvider, err = lfredis.NewRedisSynchronization(i.healthcheck)
	}
	if err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	return i
}

// Both synchronizers keep the contract of every provider.
func TestConformance(t *testing.T) {
	for name, loose := range map[string]bool{"accurate": false, "loose": true} {
		t.Run(name, func(t *testing.T) {
			providertest.TestIn(t, synctest.Test, func(t *testing.T) providertest.Subject {
				r := startRedis(t)
				return providertest.Subject{
					Provider: startInstance(t, r, loose),
					Advance:  pass,
					Join: func() limitful.SynchronizationProvider {
						peer := startInstance(t, r, loose)
						pass(10 * time.Second)
						return peer
					},
					Crash: func(peer limitful.SynchronizationProvider) {
						peer.(*instance).client.setDown(true)
						pass(time.Minute)
					},
					Outage: func(down bool) {
						if down {
							r.goDown()
							pass(10 * time.Second)
						} else {
							r.comeBack()
							pass(3500 * time.Millisecond) // less than the period of the suite
						}
					},
				}
			})
		})
	}
}

// SP-017: neither the synchronizers, their scopes nor the healthcheck hand out
// the client they were given, or offer a command of their own.
func TestNothingGivesBackTheClient(t *testing.T) {
	for _, of := range []reflect.Type{
		reflect.TypeFor[*lfredis.RedisHealthcheck](),
		reflect.TypeFor[*lfredis.RedisSynchronization](),
		reflect.TypeFor[*lfredis.LooseRedisSynchronization](),
	} {
		for method := range of.Methods() {
			for out := range method.Type.Outs() {
				if out.Kind() == reflect.Pointer {
					out = out.Elem()
				}
				if strings.Contains(out.PkgPath(), "go-redis") {
					t.Errorf("%v.%s returns %v", of, method.Name, out)
				}
			}
		}
		for _, field := range reflect.VisibleFields(of.Elem()) {
			if field.IsExported() && strings.Contains(field.Type.String(), "redis.") {
				t.Errorf("%v exports %s %v", of, field.Name, field.Type)
			}
		}
	}
}
