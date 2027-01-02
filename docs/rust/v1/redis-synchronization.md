# Redis synchronization

> **Not in Rust v1.** `limitful-redis` ships in v1.1 with the
> synchronization provider ([RS-022](./decisions.md#rs-022-what-ships-in-rust-v1)). This page keeps its design for then.

The `limitful-redis` crate coordinates limits across instances through Redis:
`RedisHealthcheck` (membership and heartbeats), `RedisSynchronization`
(accurate: an atomic claim per item), and `LooseRedisSynchronization` (loose:
`limit ÷ live instances`, no per-item call). You own the Redis client; the
crate borrows a connection through a small adapter. Semantics:
[Redis synchronization spec](../../subsystems/redis-synchronization.md).

```toml
[dependencies]
limitful = "0.1"
limitful-redis = "0.1"   # redis-rs adapter by default; features = ["fred"] for fred
redis = { version = "1", features = ["tokio-comp", "connection-manager"] }
```

## Quick start

```rust
use limitful::{RateController, Shutdown};
use limitful_redis::{RedisHealthcheck, RedisSynchronization};
use redis::aio::ConnectionManagerConfig;
use std::time::Duration;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let client = redis::Client::open("redis://127.0.0.1/")?; // parses the URL; no I/O
    // Lazy: connects on first use, so Redis being down at startup is an outage, not a crash.
    let connection = client.get_connection_manager_lazy(ConnectionManagerConfig::new())?;

    // Three required options, each named: spawn() returns ConfigError::Missing without one.
    let health = RedisHealthcheck::builder(connection.clone())
        .key_prefix("billing:limitful")
        .heartbeat_every(Duration::from_secs(10))
        .stale_after(Duration::from_secs(45)) // a peer silent this long is removed
        .spawn()?;
    let sync = RedisSynchronization::builder(connection, &health).build()?;
    let vendor = RateController::builder(50)
        .max_queued(1_000)
        .synchronization(sync.scope("vendor-api"))
        .build()?;

    // Keep the outcome; clean up first, on success and failure alike.
    let ping = vendor
        .run(reqwest::get("https://vendor.example.com/ping"))
        .await;

    // Ordered shutdown: finish work, release claims, then leave membership.
    vendor.close(Shutdown::Drain);
    vendor.closed().await;
    sync.close();
    sync.closed().await;
    health.close();
    health.closed().await;

    println!("vendor answered {}", ping?.status());
    Ok(())
}
```

`client.get_connection_manager().await?` would connect eagerly and fail right
here when Redis is down — before Limitful is involved, so the outage rules
below could not help. With `fred`, call `client.connect()` (returns at once and
reconnects in the background) rather than `client.init().await`.

## How it behaves

- **One `RedisHealthcheck` per process**, shared by its synchronizers. Each
  scope keeps one sorted set: member = instance id, score = Redis server time
  of its last heartbeat. Any healthy instance prunes stale peers and their
  claims; there is no leader ([D-201](../../decisions.md#d-201-redis-membership-and-heartbeats-live-in-one-sorted-set)).
- **Accurate** (`RedisSynchronization`): one Lua script per item checks the
  claim set against the limit and adds the item's claim id; release removes
  it. Grouped controllers check the group and global sets in one script.
  Throughput reads Redis `TIME`, never local clocks.
- **Loose** (`LooseRedisSynchronization`): each instance enforces its share
  locally and re-reads the member count about once a minute.
- Every Redis call times out after **500 ms** by default; a timeout means
  "Redis is down": controllers continue on the last finite share until the
  healthcheck reconnects and reconciles
  ([D-083](../../decisions.md#d-083-a-redis-outage-fails-open-to-local-continuation),
  [D-208](../../decisions.md#d-208-backend-calls-time-out-after-500-ms-and-a-timeout-means-the-backend-is-down)).
- **Cluster-safe:** keys touched together share a hash tag derived from the
  prefix and scope; everything else slots naturally
  ([D-087](../../decisions.md#d-087-cluster-compliance-requires-deliberate-selective-slotting-and-a-user-prefix)).
- No queue, input, or function ever goes to Redis. This is coordination, not a
  distributed job queue.

## Recipes

### Accurate for payments, loose for analytics, one healthcheck

```rust
use limitful::{
    ConfigError, RateController, Shutdown, Start, ThroughputController, ThroughputStrategy,
};
use limitful_redis::{LooseRedisSynchronization, RedisHealthcheck, RedisSynchronization};
use std::time::Duration;

/// Everything that talks to Redis, kept together so it can be shut down in order.
pub struct Coordination {
    pub health: RedisHealthcheck,
    pub accurate: RedisSynchronization,
    pub loose: LooseRedisSynchronization,
}

pub struct Limits {
    pub payments: RateController,
    pub analytics: ThroughputController,
}

pub fn limits(
    connection: redis::aio::ConnectionManager,
    instance: &str,
) -> Result<(Coordination, Limits), ConfigError> {
    let health = RedisHealthcheck::builder(connection.clone())
        .key_prefix("shop:limitful")
        .heartbeat_every(Duration::from_secs(10))
        .stale_after(Duration::from_secs(45))
        .instance_id(instance) // default: generated per process incarnation
        .spawn()?;
    let accurate = RedisSynchronization::builder(connection, &health)
        .backend_timeout(Duration::from_millis(350))
        .build()?;
    let loose = LooseRedisSynchronization::builder(&health)
        .resample_every(Duration::from_secs(60))
        .build()?;

    let limits = Limits {
        payments: RateController::builder(80)
            .max_queued(2_000)
            .synchronization(accurate.scope("payments"))
            .build()?,
        analytics: ThroughputController::builder(
            20_000,
            Duration::from_secs(60),
            ThroughputStrategy::token_bucket(2_000, Start::Full),
        )
        .max_queued(20_000)
        .synchronization(loose.scope("analytics")) // no Redis round trip per event
        .build()?,
    };
    let coordination = Coordination {
        health,
        accurate,
        loose,
    };
    Ok((coordination, limits))
}

/// Controllers first, then the synchronizers (releasing claims), then membership.
pub async fn shut_down(coordination: Coordination, limits: Limits) {
    limits.payments.close(Shutdown::Drain);
    limits.analytics.close(Shutdown::CancelPending);
    tokio::join!(limits.payments.closed(), limits.analytics.closed());
    coordination.accurate.close();
    coordination.loose.close();
    tokio::join!(coordination.accurate.closed(), coordination.loose.closed());
    coordination.health.close();
    coordination.health.closed().await;
}
```

Return every coordination handle you create: the scopes keep the synchronizers
alive, but only a handle can `close()` them, and the order above — controllers,
synchronizers, healthcheck — is what keeps the global limit honest
([Cancellation and deadlines](#cancellation-and-deadlines) bounds the wait).

### A global throughput limit for a partner API

```rust
use limitful::{ConfigError, ThroughputController, ThroughputStrategy};
use limitful_redis::RedisSynchronization;
use std::time::Duration;

pub fn partner_pace(sync: &RedisSynchronization) -> Result<ThroughputController, ConfigError> {
    // 1,000 requests per second in total, however many replicas run. Pacing uses Redis TIME.
    ThroughputController::builder(
        1_000,
        Duration::from_secs(1),
        ThroughputStrategy::SlidingWindow,
    )
    .max_queued(10_000)
    .synchronization(sync.scope("partner-api"))
    .build()
}
```

### Starting during an outage

```rust
use limitful_redis::{RedisHealthcheck, RedisSynchronization};
use redis::aio::ConnectionManagerConfig;
use std::time::Duration;

/// Call inside the tokio runtime. Nothing here waits for Redis.
pub fn coordination(redis_url: &str) -> anyhow::Result<(RedisHealthcheck, RedisSynchronization)> {
    let connection = redis::Client::open(redis_url)?
        .get_connection_manager_lazy(ConnectionManagerConfig::new())?;
    let health = RedisHealthcheck::builder(connection.clone())
        .key_prefix("billing:limitful")
        .heartbeat_every(Duration::from_secs(10))
        .stale_after(Duration::from_secs(45))
        .spawn()?; // the first heartbeat fails if Redis is down: that is an outage, reported as degraded
    // Every scope of this synchronizer is a vendor concurrency limit of about 40,
    // so one cautious startup share fits them all.
    let sync = RedisSynchronization::builder(connection, &health)
        .startup_local_share(2) // born during an outage: 2 in flight per scope, not the full 40
        .build()?;
    Ok((health, sync))
}
```

Without `startup_local_share`, an instance that starts while Redis is down
uses its utility's own configured limit
([D-199](../../decisions.md#d-199-losing-the-synchronization-backend-never-stops-the-application)).
The share is one number per synchronizer, in the units of each scope that
applies it — in-flight jobs for a rate scope, credits per period for a
throughput scope — and never more than that utility's own limit. When scopes
differ by orders of magnitude (80 payments in flight, 20,000 analytics events
a minute), build one synchronizer per scale; they share the healthcheck, so a
second one costs nothing on the wire. `outage_membership` keeps its only
defined policy, `OutageMembership::Frozen` (the default: shares never grow
while blind); the enum is `#[non_exhaustive]` for D-084's future policies.
The guarantee covers Limitful's own Redis calls: `.spawn()` and `.build()`
never contact Redis. A client you connect eagerly
(`get_connection_manager().await`, fred's `init().await`) can still fail
first — create it lazily, as above.

### Keep raw API keys out of Redis and telemetry

```rust
use limitful::{ConfigError, DynamicGroupController, GroupPolicy, Start, ThroughputStrategy};
use limitful_redis::RedisSynchronization;
use std::{collections::HashMap, fmt, sync::Arc, time::Duration};

/// An internal, opaque account id. It is the group key, so it is all that
/// events, snapshots, and Redis keys ever show.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct AccountId(pub u64);

impl fmt::Display for AccountId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "acct-{}", self.0)
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Plan {
    pub per_second: u32,
    pub burst: u32,
}

const FREE_TIER: Plan = Plan {
    per_second: 5,
    burst: 10,
};

/// Plans are keyed by account, never by API key.
pub fn per_account(
    sync: RedisSynchronization,
    plans: Arc<HashMap<AccountId, Plan>>,
) -> Result<DynamicGroupController<AccountId>, ConfigError> {
    DynamicGroupController::builder(move |account: &AccountId| {
        let plan = plans.get(account).copied().unwrap_or(FREE_TIER);
        GroupPolicy::throughput(
            plan.per_second,
            Duration::from_secs(1),
            ThroughputStrategy::token_bucket(plan.burst, Start::Full),
        ) // a new account starts with its full burst
        .max_queued(500)
        .synchronization(sync.scope(format!("account:{account}")))
    })
    .idle_time_to_live(Duration::from_secs(600))
    .max_active_groups(20_000)
    .global_concurrency(500)
    .build()
}

pub enum Reply {
    Hits(Hits),
    Unauthorized,
    Busy,
    Failed,
}

/// The request path: the raw key is authenticated and resolved before it reaches Limitful.
pub async fn search(
    limits: &DynamicGroupController<AccountId>,
    keys: &KeyStore,
    api: &SearchApi,
    raw_key: &str,
    query: &str,
) -> Reply {
    // An unknown key never creates a group, a Redis scope, or an event.
    let Some(account) = keys.account_for(raw_key).await else {
        return Reply::Unauthorized;
    };
    match limits.run(account, api.search(query)).await {
        Ok(hits) => Reply::Hits(hits),
        Err(error) if error.is_rejection() => Reply::Busy,
        Err(error) => {
            eprintln!("search failed for {account}: {error}"); // the opaque id, never raw_key
            Reply::Failed
        }
    }
}

// --- application types assumed by this example ---
/// Looks up the account that owns a key (for example by a keyed hash of the key in your database).
pub struct KeyStore;
pub struct SearchApi;
pub struct Hits;
#[derive(Debug, thiserror::Error)]
#[error("search backend error")]
pub struct SearchError;
impl KeyStore {
    async fn account_for(&self, raw_key: &str) -> Option<AccountId> {
        todo!()
    }
}
impl SearchApi {
    async fn search(&self, query: &str) -> Result<Hits, SearchError> {
        todo!()
    }
}
```

Hashing only the Redis scope is not enough: the **group key** is what
`ControllerEvent`s (`group`), `GroupCreated`, snapshots, and any log of the key
print through its `Display`. Resolve the raw key to an opaque id first, key
plans and scopes on that id, and never log or emit the raw key. In axum, do the
resolution in authentication middleware and read `AccountId` from the request
extensions.

### Bring your own Redis client: implement `RedisAdapter`

Limitful ships adapters for `redis::aio::ConnectionManager` (default
`redis-rs` feature) and `fred::clients::Client` (`fred` feature). Any other
client is one `dyn`-compatible method: run one of Limitful's fixed scripts, or
`TIME`, and hand back the raw reply.

```rust
use limitful::BoxFuture;
use limitful_redis::{AdapterError, RedisAdapter, RedisOperation, RedisReply};

/// Limitful's Redis calls over an existing deadpool-redis pool.
pub struct PoolAdapter(pub deadpool_redis::Pool);

impl RedisAdapter for PoolAdapter {
    fn execute<'a>(
        &'a self,
        operation: RedisOperation<'a>,
    ) -> BoxFuture<'a, Result<RedisReply, AdapterError>> {
        Box::pin(async move {
            let mut connection = self.0.get().await?;
            let command = match operation {
                // EVAL with the source is always correct; EVALSHA `script.sha1()` with a
                // NOSCRIPT fallback saves bandwidth.
                RedisOperation::Script { script, keys, args } => {
                    let mut eval = redis::cmd("EVAL");
                    eval.arg(script.source())
                        .arg(keys.len())
                        .arg(keys)
                        .arg(args);
                    eval
                }
                RedisOperation::Time => redis::cmd("TIME"),
                _ => return Err("operation not supported by this adapter".into()),
            };
            let value: redis::Value = command.query_async(&mut connection).await?;
            to_reply(value)
        })
    }
}

fn to_reply(value: redis::Value) -> Result<RedisReply, AdapterError> {
    Ok(match value {
        redis::Value::Nil => RedisReply::Nil,
        redis::Value::Int(n) => RedisReply::Integer(n),
        redis::Value::BulkString(bytes) => RedisReply::Data(bytes),
        redis::Value::SimpleString(status) => RedisReply::Status(status),
        redis::Value::Okay => RedisReply::Status("OK".to_owned()),
        redis::Value::Array(items) => {
            RedisReply::Array(items.into_iter().map(to_reply).collect::<Result<_, _>>()?)
        }
        other => return Err(format!("unexpected Redis reply: {other:?}").into()),
    })
}
```

| Contract item | Type |
| --- | --- |
| Method | `fn execute<'a>(&'a self, RedisOperation<'a>) -> BoxFuture<'a, Result<RedisReply, AdapterError>>` |
| `RedisOperation` (`#[non_exhaustive]`) | `Script { script: &LimitfulScript, keys: &[String], args: &[Vec<u8>] }`, `Time` |
| `RedisReply` (`#[non_exhaustive]`) | `Nil`, `Integer(i64)`, `Data(Vec<u8>)`, `Status(String)`, `Array(Vec<RedisReply>)` |
| `AdapterError` | `Box<dyn std::error::Error + Send + Sync>`; any error is "Redis is down" |
| Cancellation | Limitful drops the future at `backend_timeout`; the adapter must tolerate that (multiplexed connections, as deadpool-redis hands out, do) |
| Sharing | `impl RedisAdapter for Arc<A>`, so one adapter can serve the healthcheck and both synchronizers |

## Options and defaults

| Option | Builder | Type | Default | Meaning |
| --- | --- | --- | --- | --- |
| adapter | `RedisHealthcheck::builder(adapter)`, `RedisSynchronization::builder(adapter, &health)` | `impl RedisAdapter` | **required**, positional | `redis::aio::ConnectionManager` (default `redis-rs` feature), `fred::clients::Client` (`fred` feature), `Arc<A>`, or [your own](#bring-your-own-redis-client-implement-redisadapter) |
| healthcheck | `RedisSynchronization::builder(.., &health)`, `LooseRedisSynchronization::builder(&health)` | `&RedisHealthcheck` | **required** | Borrowed: closing a synchronizer never closes it |
| `key_prefix` | healthcheck | `impl Into<String>` | `Undecided` — **required**: `spawn()` returns `ConfigError::Missing` | Namespace for every Limitful key; shares or isolates services |
| `heartbeat_every` | healthcheck | `Duration` | no value decided ([D-086](../../decisions.md#d-086-liveness-is-a-distributed-self-cleaning-protocol)) — **required** | Liveness refresh |
| `stale_after` | healthcheck | `Duration` | `Undecided` — **required**; must exceed `heartbeat_every` (`ConfigError::Invalid`) | When a silent peer is pruned |
| `instance_id` | healthcheck | `impl Into<String>` | generated per process start | Restart-safe incarnation id |
| `backend_timeout` | healthcheck and both synchronizers | `Duration` | 500 ms | Any slower call means Redis is down; the provider drops the adapter's future |
| `resample_every` | loose synchronizer | `Duration` | about 1 minute ([D-083](../../decisions.md#d-083-a-redis-outage-fails-open-to-local-continuation)) | Member-count refresh |
| `outage_membership` | both synchronizers | `OutageMembership` (`#[non_exhaustive]`) | `Frozen` — the only defined policy, so setting it changes nothing today ([D-084](../../decisions.md#d-084-membership-during-an-outage-is-configurable-frozen-is-defined)) | Membership while blind |
| `startup_local_share` | both synchronizers | `usize` | the utility's own limit | Share for an instance born during an outage, in each scope's own units, capped by that utility's limit |
| `clock` | healthcheck and both synchronizers | `impl Clock` | `TokioClock` | Heartbeats and staleness (Redis `TIME` is authoritative across machines) |
| `subscribe(listener)` | on the built handles | `Fn(&SynchronizationEvent)` | none | Healthcheck: `MembershipChanged`, `PeerEvicted`. Synchronizers: `Degraded`, `Recovered`. Listeners run synchronously when the event commits, sometimes on a job's admission path: keep them cheap |

## Errors and outcomes

```rust
use limitful::ConfigError;
use limitful_redis::RedisHealthcheck;
use std::time::Duration;

pub fn health(
    connection: redis::aio::ConnectionManager,
    settings: &Settings,
) -> Result<RedisHealthcheck, String> {
    let mut builder = RedisHealthcheck::builder(connection)
        .heartbeat_every(settings.heartbeat_every)
        .stale_after(settings.stale_after);
    if let Some(prefix) = &settings.key_prefix {
        builder = builder.key_prefix(prefix.clone());
    }
    builder.spawn().map_err(|error| match error {
        ConfigError::Missing { option } => format!("{option} is required"), // e.g. no key_prefix
        ConfigError::Invalid {
            option: "stale_after",
            reason,
        } => format!("stale_after: {reason}"), // must exceed heartbeat_every
        other => other.to_string(),
    })
}

// --- application types assumed by this example ---
/// Read from your configuration file.
pub struct Settings {
    pub key_prefix: Option<String>,
    pub heartbeat_every: Duration,
    pub stale_after: Duration,
}
```

Redis errors never reach job callers: they degrade coordination, which is
visible in health and events. `.spawn()` and `.build()` never contact Redis;
the first heartbeat does, so an unreachable Redis at startup is an outage, not
a startup failure — provided the client itself was created lazily
([Starting during an outage](#starting-during-an-outage)).

## Cancellation and deadlines

The adapter call for a claim is bounded by `backend_timeout`; a claim whose
answer is unknown keeps its claim id and is reconciled after recovery, so
retrying it cannot double-count. A cancelled or expired queued job never sends
a claim.

Shutdown releases claims only after the work that holds them has ended.
`CancelPending` removes queued jobs. Running jobs keep their claims until they
return, or until `graceful_shutdown_period` ends and they are dropped; with no
period they are dropped at once
([D-248](../../decisions.md#d-248-running-work-gets-a-graceful-shutdown-period-before-it-is-stopped)).
Releasing claims or leaving membership while they run would let another
instance start in their place — the global limit would be exceeded by exactly
the jobs still running here. Work a dropped job had already handed elsewhere is
outside the limit.

```rust
use limitful::{RateController, Shutdown};
use limitful_redis::{RedisHealthcheck, RedisSynchronization};
use std::time::Duration;

#[derive(Debug, thiserror::Error)]
#[error("jobs were still running after {0:?}; claims and membership were kept")]
pub struct StillRunning(pub Duration);

/// Releases claims and membership only once every job has ended.
pub async fn shutdown(
    limits: &[RateController],
    sync: &RedisSynchronization,
    health: &RedisHealthcheck,
    grace: Duration,
) -> Result<(), StillRunning> {
    for limit in limits {
        limit.close(Shutdown::CancelPending); // queued jobs end now; running jobs get their period
    }
    let finished = futures::future::join_all(limits.iter().map(RateController::closed));
    if tokio::time::timeout(grace, finished).await.is_err() {
        // `sync` and `health` stay open: heartbeats continue and every claim stays held.
        return Err(StillRunning(grace));
    }
    sync.close(); // nothing runs any more: releasing the remaining claims is safe
    sync.closed().await;
    health.close(); // leave membership last
    health.closed().await;
    Ok(())
}
```

The caller still owns `sync` and `health` when this returns `Err`, and has two
safe choices: keep waiting (`limit.closed().await` again — heartbeats are
still running), or exit the process **without** calling `close()`. Exiting
ends the running work with the process; its claims and membership entry stay
in Redis until peers prune this instance after `stale_after`, so the cluster
briefly runs *below* its limit, never above it. Dropping handles without
`close()` releases nothing
([RS-008](./decisions.md#rs-008-how-do-lifecycle-and-shutdown-work-without-async-drop)).

## Composition

Synchronization composes under any controller through its scope; the
controller's queue, timeouts, and retry ordering are unchanged. See
[synchronization-provider.md](./synchronization-provider.md#composition) for
grouped claims and [dynamic-group-controller.md](./dynamic-group-controller.md)
for per-key scopes.

```rust
use limitful::{Error, RateController, Retry};
use std::time::Duration;

pub async fn call_partner(
    limit: &RateController,
    partner: &Partner,
) -> Result<(), Error<PartnerError>> {
    // Each attempt takes a fresh global claim; the backoff holds none, here or in Redis.
    Retry::with_delay(Duration::from_millis(250))
        .run(|| limit.run(partner.call()))
        .await
}

// --- application types assumed by this example ---
pub struct Partner;
#[derive(Debug, thiserror::Error)]
#[error("partner error")]
pub struct PartnerError;
impl Partner {
    async fn call(&self) -> Result<(), PartnerError> {
        todo!()
    }
}
```

## Observability

The healthcheck reports peers; each synchronizer reports its scopes.

```rust
use limitful::{Subscription, sync::SynchronizationEvent};
use limitful_redis::{RedisHealthcheck, RedisSynchronization};

pub fn watch(health: &RedisHealthcheck, sync: &RedisSynchronization) -> [Subscription; 2] {
    let snapshot = health.snapshot();
    println!(
        "instance {} sees {} members ({:?})",
        snapshot.instance_id, snapshot.members, snapshot.health
    );
    let peers = health.subscribe(|event| match event {
        SynchronizationEvent::MembershipChanged { members, .. } => {
            metrics::gauge!("limitful_members").set(*members as f64)
        }
        SynchronizationEvent::PeerEvicted { instance, .. } => {
            eprintln!("pruned silent peer {instance}")
        }
        _ => {}
    });
    let scopes = sync.subscribe(|event| match event {
        SynchronizationEvent::Degraded { scope, .. } => {
            eprintln!("redis coordination degraded for {scope}")
        }
        SynchronizationEvent::Recovered { scope, .. } => {
            println!("redis coordination recovered for {scope}")
        }
        _ => {}
    });
    [peers, scopes] // keep both: dropping a Subscription unsubscribes
}
```

## Testing

```rust
use limitful::sync::SynchronizationEvent;
use limitful_redis::{RedisHealthcheck, testing::FakeRedis};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[tokio::test(start_paused = true)]
async fn a_crashed_peer_is_pruned_only_after_stale_after() -> anyhow::Result<()> {
    let redis = FakeRedis::new(); // runs Limitful's scripts in memory on tokio's (paused) clock
    let heartbeat = Duration::from_secs(1);
    let stale_after = Duration::from_secs(3);
    let a = RedisHealthcheck::builder(redis.clone())
        .key_prefix("t")
        .heartbeat_every(heartbeat)
        .stale_after(stale_after)
        .instance_id("a")
        .spawn()?;
    let _b = RedisHealthcheck::builder(redis.clone())
        .key_prefix("t")
        .heartbeat_every(heartbeat)
        .stale_after(stale_after)
        .instance_id("b")
        .spawn()?;

    let evicted = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&evicted);
    let _events = a.subscribe(move |event| {
        if let SynchronizationEvent::PeerEvicted { instance, .. } = event {
            seen.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(instance.clone());
        }
    });

    // Both heartbeat at t = 0 s and t = 1 s.
    tokio::time::sleep(Duration::from_millis(1_500)).await;
    assert_eq!(a.snapshot().members, 2);

    // A crash, not a shutdown: b's tasks run on, but nothing it sends arrives, and
    // there is no graceful leave. (`b.close()` would leave gracefully at once.)
    redis.simulate_crash("b");

    // b's last heartbeat was at t = 1 s, so it is not stale before t = 4 s.
    tokio::time::sleep(Duration::from_millis(2_400)).await; // t = 3.9 s
    assert_eq!(a.snapshot().members, 2);
    assert!(
        evicted
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty()
    );

    // a's first heartbeat after t = 4 s prunes b and announces it.
    tokio::time::sleep(Duration::from_millis(1_200)).await; // t = 5.1 s
    assert_eq!(a.snapshot().members, 1);
    assert_eq!(
        *evicted
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner),
        ["b"]
    );
    Ok(())
}
```

`FakeRedis::set_available(false)` simulates an outage for every instance
([synchronization-provider.md § Testing](./synchronization-provider.md#testing));
`simulate_crash(instance)` silences one instance without the graceful leave
that `close()` performs.

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Rust | Decision |
| --- | --- | --- | --- | --- |
| Package | `@limitful/redis` | `Limitful.Redis` | `limitful-redis` crate | [RS-014](./decisions.md#rs-014-how-are-adapters-packaged) |
| Adapter | `RedisAdapter.execute(operation, { signal })` | Script-only adapter (D-233) | `RedisAdapter::execute(RedisOperation) -> BoxFuture<Result<RedisReply, AdapterError>>`; impls for `ConnectionManager`, `fred`, `Arc<A>` | [RS-014](./decisions.md#rs-014-how-are-adapters-packaged) |
| Startup during an outage | Adapter-dependent | — | Create the client lazily (`get_connection_manager_lazy`, fred `connect()`) | — |
| Healthcheck ownership | Optional internal healthcheck | Shared | Always explicit, shared by reference | [RS-008](./decisions.md#rs-008-how-do-lifecycle-and-shutdown-work-without-async-drop) |
| Outage options | `outage: { membership, startupLocalShare }` | — | `outage_membership(..)`, `startup_local_share(..)` | [RS-004](./decisions.md#rs-004-how-are-utilities-constructed-and-validated) |
| Option names | `heartbeatEvery`, `staleAfter`, `backendTimeout`, `resampleEvery` | — | `heartbeat_every`, `stale_after`, `backend_timeout`, `resample_every` | — |
| Required healthcheck options | Required object fields | — | Named builder methods; `spawn()` returns `ConfigError::Missing { option }` without one | [RS-004](./decisions.md#rs-004-how-are-utilities-constructed-and-validated) |
