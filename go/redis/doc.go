// Package redis shares the limits of Limitful between processes through Redis.
//
// A [RedisHealthcheck] is one process's membership among its peers. Build a
// synchronizer on it and pass one of its scopes to a controller:
//
//   - [RedisSynchronization] asks Redis for every start, so the limit holds
//     exactly across instances while Redis is healthy.
//   - [LooseRedisSynchronization] divides each limit by the number of live
//     instances and sends Redis nothing but heartbeats. The sum can exceed the
//     limit briefly when instances come or go.
//
// [limitful.RateController], [limitful.ThroughputController],
// [limitful.GroupedRateController] and [limitful.DynamicGroupController] take a
// scope. Workers and accumulators refuse one.
//
// Losing Redis never stops a job. Every instance then goes on with its own
// part of each limit: the limit divided by the last known number of instances.
//
// The application owns the client. This package never closes it, and no error
// or event contains the client's own error text, which could hold an address
// or a credential. It needs Redis 5 or a compatible server, and works with
// Redis Cluster.
package redis
