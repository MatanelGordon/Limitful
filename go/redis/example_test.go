package redis_test

import (
	"context"
	"fmt"
	"net"
	"time"

	limitful "github.com/MatanelGordon/Limitful/go"
	lfredis "github.com/MatanelGordon/Limitful/go/redis"
	"github.com/alicebob/miniredis/v2"
	goredis "github.com/redis/go-redis/v9"
)

// connect stands for goredis.NewClient(&goredis.Options{Addr: "redis:6379"}).
func connect() *goredis.Client {
	server := miniredis.NewMiniRedis()
	return goredis.NewClient(&goredis.Options{
		Addr:   "127.0.0.1:6379",
		Dialer: func(context.Context, string, string) (net.Conn, error) { return server.Dial() },
	})
}

// Every process that runs this shares one limit of two payments. Pass the
// scope to a controller with [limitful.WithSynchronization]; here it is asked
// directly.
func ExampleRedisSynchronization() {
	client := connect()
	defer func() {
		if err := client.Close(); err != nil {
			fmt.Println(err)
		}
	}()
	healthcheck, err := lfredis.NewRedisHealthcheck(client, "checkout", lfredis.WithBackendTimeout(5*time.Second))
	if err != nil {
		fmt.Println(err)
		return
	}
	defer healthcheck.Close()
	provider, err := lfredis.NewRedisSynchronization(healthcheck)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer provider.Close()

	payments := provider.Scope("payments")
	for _, id := range []string{"a", "b", "c"} {
		decision, err := payments.Claim(context.Background(), limitful.SynchronizationClaim{ID: id, Limit: 2, Cost: 1})
		if err != nil {
			fmt.Println(err)
			return
		}
		fmt.Println(id, decision.Granted != nil)
	}
	// Output:
	// a true
	// b true
	// c false
}

// A loose synchronizer asks Redis nothing for a single job. It can share the
// healthcheck of an accurate one.
func ExampleLooseRedisSynchronization() {
	client := connect()
	defer func() {
		if err := client.Close(); err != nil {
			fmt.Println(err)
		}
	}()
	healthcheck, err := lfredis.NewRedisHealthcheck(client, "analytics", lfredis.WithBackendTimeout(5*time.Second))
	if err != nil {
		fmt.Println(err)
		return
	}
	defer healthcheck.Close()
	provider, err := lfredis.NewLooseRedisSynchronization(healthcheck, lfredis.WithResampleEvery(30*time.Second))
	if err != nil {
		fmt.Println(err)
		return
	}
	defer provider.Close()

	decision, err := provider.Scope("events").Claim(context.Background(), limitful.SynchronizationClaim{
		ID: "a", Limit: 100, Per: time.Minute, Strategy: limitful.SlidingWindow(), Cost: 1,
	})
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(decision.Granted != nil, "of", provider.Snapshot().LiveInstances, "instance")
	// Output: true of 1 instance
}
