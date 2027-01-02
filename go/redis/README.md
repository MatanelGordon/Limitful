# Limitful for Redis

Shares one limit between all processes of an application. Pass a scope of it to a
[Limitful](../README.md) controller in each of them. It works with a
[go-redis](https://github.com/redis/go-redis) v9 client, also for Redis Cluster.

No version is published yet. From the first release on:

```sh
go get github.com/MatanelGordon/Limitful/go/redis
```

```go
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
```

`lfredis` is this package, and `client` is your go-redis client. All processes that use
the scope `payments` in the domain `checkout` now run at most 8 payments together.

- `RedisSynchronization` asks Redis for every start, so the limit is exact.
  `LooseRedisSynchronization` divides the limit by the number of live processes and asks
  Redis nothing for a single job. The sum can exceed the limit briefly when processes
  come or go.
- Losing Redis stops nothing. Each process goes on with its part of the limit and
  reports `Degraded`, later `Reconciling` and `Recovered`.
- The rate, throughput and grouping controllers take a scope. Workers and accumulators
  refuse one.
- Close the controllers first, then the synchronizer, the healthcheck, and your client
  last. The module never closes the client.

The [package documentation](doc.go) says what Redis needs, [example_test.go](example_test.go)
has whole programs, and the
[guide](https://github.com/MatanelGordon/Limitful/blob/master/docs/go/v1/redis-synchronization.md)
has recipes and defaults.
