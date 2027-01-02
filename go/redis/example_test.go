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

// Every process that runs this shares one limit of eight payments at once.
func ExampleRedisSynchronization() {
	client := connect()
	defer func() {
		if err := client.Close(); err != nil {
			fmt.Println(err)
		}
	}()

	healthcheck, err := lfredis.NewRedisHealthcheck(client, "checkout")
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
	payments, err := limitful.NewRateController(8, limitful.WithMaxQueued(100),
		limitful.WithSynchronization(provider.Scope("payments")))
	if err != nil {
		fmt.Println(err)
		return
	}
	defer payments.Close(limitful.Drain)

	err = payments.Do(context.Background(), func(context.Context) error {
		fmt.Println("paid")
		return nil
	})
	if err != nil {
		fmt.Println(err)
	}
	// Output: paid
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

	healthcheck, err := lfredis.NewRedisHealthcheck(client, "analytics")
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
	events, err := limitful.NewRateController(200, limitful.WithSynchronization(provider.Scope("events")))
	if err != nil {
		fmt.Println(err)
		return
	}
	defer events.Close(limitful.Drain)

	err = events.Do(context.Background(), func(context.Context) error {
		fmt.Println("sent")
		return nil
	})
	if err != nil {
		fmt.Println(err)
	}
	// Output: sent
}
