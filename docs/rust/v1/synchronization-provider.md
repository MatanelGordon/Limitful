# SynchronizationProvider

> **Not in Rust v1.** Cross-instance coordination ships in v1.1 ([RS-022](./decisions.md#rs-022-what-ships-in-rust-v1)).
> This page keeps its design; the builders' `synchronization` option comes with it.

One limit shared by several processes. A controller asks its synchronization
provider for **permission** before each start; queues, futures, and inputs
stay in the process that received them. By default there is no provider at
all ([D-207](../../decisions.md#d-207-no-synchronization-by-default)).
Semantics: [SynchronizationProvider spec](../../utilities/synchronization-provider.md).

## Quick start

```rust
use limitful::{ConfigError, RateController};
use limitful_redis::RedisSynchronization;

// 50 calls in flight to the vendor across every instance that shares "vendor-api".
pub fn vendor_limit(sync: &RedisSynchronization) -> Result<RateController, ConfigError> {
    RateController::builder(50)
        .max_queued(1_000)
        .synchronization(sync.scope("vendor-api"))
        .build()
}
```

Creating the Redis provider is on [redis-synchronization.md](./redis-synchronization.md).

## How it behaves

- A **scope** names one shared limit. Several controllers can use one provider
  with different scopes; sharing a provider never merges scopes.
- **Accurate** providers (`RedisSynchronization`) claim every item atomically
  in the backend; the limit is exact while the backend is healthy, at the cost
  of a round trip per item and per release. **Loose** providers
  (`LooseRedisSynchronization`) enforce `limit ÷ live instances` locally with no
  per-item call; totals may briefly overshoot while membership changes
  ([D-204](../../decisions.md#d-204-every-backend-has-an-accurate-and-a-loose-synchronizer)).
- A provider **declares** capabilities per scope; a controller **requires**
  some. `build()` fails with `ConfigError::MissingCapability` instead of
  silently weakening the limit ([D-150](../../decisions.md#d-150-providers-declare-capabilities-and-insufficient-providers-fail-configuration)).
  Choosing a **loose** provider is itself the explicit acceptance of an
  approximate share, so it only needs `Membership` and
  `HealthAndDegradation`; the atomic capabilities are asked of accurate
  providers ([capabilities](#capabilities)).
- Only permission crosses the boundary: a `ClaimRequest` carries a claim id
  and a `ClaimKind` (one slot, a group slot plus the global ceiling, or
  throughput credits under a configuration epoch) — never your future, input,
  or payload.
- Counting is set-based: each claim has a stable `ClaimId` (scope, instance
  incarnation, controller, job, reservation) added and removed idempotently;
  never increment/decrement (INV-11).
- **Losing the backend never stops the application.** A backend call that
  takes longer than its timeout (500 ms by default) marks the backend down;
  controllers continue on a finite local share, reported as degraded, until
  recovery reconciles state ([D-199](../../decisions.md#d-199-losing-the-synchronization-backend-never-stops-the-application),
  [D-208](../../decisions.md#d-208-backend-calls-time-out-after-500-ms-and-a-timeout-means-the-backend-is-down)).
- **The provider owns that timeout.** A provider bounds its own backend calls
  and answers `Err(SyncError::TimedOut)` when one is too slow — a custom
  provider with `tokio::time::timeout`, Limitful's Redis providers by dropping
  the adapter's future at `backend_timeout`. Controllers await `claim` and
  `release` as they are and never add a second timer.
- **Releases go through the scope's releaser.** `Drop` cannot await, so when a
  running job ends — it returns, hits its execution timeout, is cancelled, or
  is dropped at shutdown — its guard hands the `Claim` to a releaser task owned by
  the scope, which calls `release` and repeats it after an outage. The local
  slot is free at once; the backend learns a moment later. If the process
  dies first, the claim's lease (`Leases`; for Redis, `stale_after` pruning)
  removes it. The releaser's backlog is bounded by the claims the scope can
  hold.
- Controllers **borrow** their scope: closing a controller releases its claims
  but never closes the provider.

## Recipes

### Several controllers, one provider

```rust
use limitful::{ConfigError, RateController, ThroughputController, ThroughputStrategy};
use limitful_redis::RedisSynchronization;
use std::time::Duration;

pub struct Payments {
    pub charges: RateController,
    pub refunds: ThroughputController,
}

pub fn payments(sync: &RedisSynchronization) -> Result<Payments, ConfigError> {
    Ok(Payments {
        charges: RateController::builder(40)
            .max_queued(1_000)
            .synchronization(sync.scope("payments:charge"))
            .build()?,
        refunds: ThroughputController::builder(
            500,
            Duration::from_secs(60),
            ThroughputStrategy::SlidingWindow,
        )
        .max_queued(5_000)
        .synchronization(sync.scope("payments:refund"))
        .build()?,
    })
}
```

### Per-tenant scopes without leaking identifiers

```rust
use limitful::{ConfigError, DynamicGroupController, GroupPolicy};
use limitful_redis::RedisSynchronization;
use std::{fmt, time::Duration};

/// The tenant's internal, opaque id (a database UUID) — never a name, a domain,
/// or an API key. It is the group key, so it is all that events, snapshots, and
/// Redis keys ever show.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TenantId(pub u128);

impl fmt::Display for TenantId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:032x}", self.0)
    }
}

pub fn tenants(
    sync: RedisSynchronization,
) -> Result<DynamicGroupController<TenantId>, ConfigError> {
    DynamicGroupController::builder(move |tenant: &TenantId| {
        GroupPolicy::rate(8)
            .max_queued(200)
            .synchronization(sync.scope(format!("tenant:{tenant}"))) // already opaque: no hashing needed
    })
    .idle_time_to_live(Duration::from_secs(600))
    .max_active_groups(10_000)
    .global_concurrency(500)
    .build()
}
```

Resolve whatever arrives on the request — a subdomain, a header, an API key —
to this id **before** calling `run` or `group`, after authenticating it. Hashing
only the scope name is not enough: the group key itself is what
`ControllerEvent`s (`group`), `GroupCreated`, and snapshots print through its
`Display`. [redis-synchronization.md](./redis-synchronization.md#keep-raw-api-keys-out-of-redis-and-telemetry)
shows the request path for API keys.

Whether one scope per dynamic key is affordable at 10,000 keys is an
[open item](../../utilities/dynamic-group-controller-draft.md#open-items).

### Write your own provider

An accurate concurrency limit in PostgreSQL. Three things make it correct, and
each is visible in the code: every claimer **locks its scope's row** before
counting, so two transactions can never both take the last free slot (a
uniqueness constraint alone does not enforce a ceiling); a **repeated claim
id** returns its original grant; and claims belong to an **instance row** that
heartbeats renew and silent peers lose, so a crashed process's claims expire
with it.

```rust
use limitful::sync::{
    Capabilities, Capability, Claim, ClaimDecision, ClaimKind, ClaimRequest, ProviderHealth,
    SyncError, SynchronizationMode,
};
use limitful::{BoxFuture, CancellationToken, SynchronizationProvider, SynchronizationScope};
use std::error::Error;
use std::ops::{Deref, DerefMut};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;
use tokio_postgres::Client;

type BoxError = Box<dyn Error + Send + Sync>;

const BACKEND_TIMEOUT: Duration = Duration::from_millis(500); // D-208: slower means "down"
const HEARTBEAT_EVERY: Duration = Duration::from_secs(5);
const STALE_AFTER_SECS: f64 = 20.0; // a peer silent this long is pruned, with its claims

// CREATE TABLE limitful_scopes    (scope text PRIMARY KEY);
// CREATE TABLE limitful_instances (instance text PRIMARY KEY, seen_at timestamptz NOT NULL);
// CREATE TABLE limitful_claims    (scope    text NOT NULL REFERENCES limitful_scopes,
//                                  claim_id text NOT NULL,
//                                  instance text NOT NULL REFERENCES limitful_instances ON DELETE CASCADE,
//                                  PRIMARY KEY (scope, claim_id));

/// An accurate provider for `RateController` scopes, backed by PostgreSQL.
pub struct PgClaims {
    pool: Pool,
    instance: String, // unique per process start, for example "<host>-<pid>-<uuid>"
    last_health: Mutex<ProviderHealth>,
}

impl PgClaims {
    /// Joins membership and heartbeats until `leave` is cancelled. Cancel it only
    /// after every controller using this provider has closed.
    pub fn start(pool: Pool, instance: String, leave: CancellationToken) -> Arc<Self> {
        let unknown = ProviderHealth::Degraded {
            last_known_members: None,
        };
        let provider = Arc::new(Self {
            pool,
            instance,
            last_health: Mutex::new(unknown),
        });
        tokio::spawn(heartbeats(Arc::clone(&provider), leave));
        provider
    }

    /// One heartbeat: refresh our row, prune silent peers (their claims cascade), count members.
    async fn beat(&self) -> Result<usize, BoxError> {
        let db = self.pool.get().await?;
        // Database time is the one clock every instance agrees on.
        db.execute(
            "INSERT INTO limitful_instances (instance, seen_at) VALUES ($1, now())
             ON CONFLICT (instance) DO UPDATE SET seen_at = now()",
            &[&self.instance],
        )
        .await?;
        db.execute(
            "DELETE FROM limitful_instances WHERE seen_at < now() - make_interval(secs => $1)",
            &[&STALE_AFTER_SECS],
        )
        .await?;
        let members: i64 = db
            .query_one("SELECT count(*) FROM limitful_instances", &[])
            .await?
            .get(0);
        Ok(usize::try_from(members)?)
    }

    /// Check and insert while holding the scope row's lock.
    async fn try_claim(&self, scope: &str, claim_id: &str, limit: usize) -> Result<bool, BoxError> {
        let mut db = self.pool.get().await?;
        let tx = db.transaction().await?;
        tx.execute(
            "INSERT INTO limitful_scopes (scope) VALUES ($1) ON CONFLICT DO NOTHING",
            &[&scope],
        )
        .await?;
        tx.execute(
            "SELECT 1 FROM limitful_scopes WHERE scope = $1 FOR UPDATE",
            &[&scope],
        )
        .await?;
        // An earlier attempt whose answer was lost (a timeout) keeps its original grant.
        let repeated = tx
            .query_opt(
                "SELECT 1 FROM limitful_claims WHERE scope = $1 AND claim_id = $2",
                &[&scope, &claim_id],
            )
            .await?;
        let granted = if repeated.is_some() {
            true
        } else {
            // A fresh statement under the lock sees every committed claim.
            let live: i64 = tx
                .query_one(
                    "SELECT count(*) FROM limitful_claims WHERE scope = $1",
                    &[&scope],
                )
                .await?
                .get(0);
            let has_room = live < i64::try_from(limit)?;
            if has_room {
                tx.execute(
                    "INSERT INTO limitful_claims (scope, claim_id, instance) VALUES ($1, $2, $3)",
                    &[&scope, &claim_id, &self.instance],
                )
                .await?;
            }
            has_room
        };
        tx.commit().await?;
        Ok(granted)
    }

    async fn delete_claim(&self, scope: &str, claim_id: &str) -> Result<(), BoxError> {
        let db = self.pool.get().await?;
        // Deleting an absent row is harmless, so a repeated release is too.
        db.execute(
            "DELETE FROM limitful_claims WHERE scope = $1 AND claim_id = $2",
            &[&scope, &claim_id],
        )
        .await?;
        Ok(())
    }

    async fn leave(&self) -> Result<(), BoxError> {
        let db = self.pool.get().await?;
        db.execute(
            "DELETE FROM limitful_instances WHERE instance = $1",
            &[&self.instance],
        )
        .await?; // claims cascade
        Ok(())
    }
}

async fn heartbeats(provider: Arc<PgClaims>, leave: CancellationToken) {
    let mut every = tokio::time::interval(HEARTBEAT_EVERY);
    while leave.run_until_cancelled(every.tick()).await.is_some() {
        let health = match tokio::time::timeout(BACKEND_TIMEOUT, provider.beat()).await {
            Ok(Ok(members)) => ProviderHealth::Healthy { members },
            // Failed, or slower than the backend timeout: controllers continue on their local share.
            Ok(Err(_)) | Err(_) => ProviderHealth::Degraded {
                last_known_members: provider.health().last_known_members(),
            },
        };
        *provider
            .last_health
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = health;
    }
    if let Err(error) = provider.leave().await {
        eprintln!(
            "could not leave membership ({error}); peers prune this instance after {STALE_AFTER_SECS} s"
        );
    }
}

impl SynchronizationProvider for PgClaims {
    fn mode(&self) -> SynchronizationMode {
        SynchronizationMode::Accurate
    }

    fn capabilities(&self, _scope: &str) -> Capabilities {
        // Declare only what the code above does; partial support is no support. No grouped
        // claims, throughput reservations, or configuration epoch: build() rejects a
        // ThroughputController on this provider.
        Capabilities::from([
            Capability::AtomicConcurrencyClaim,
            Capability::IdempotentIdentities,
            Capability::Leases, // a claim lives exactly as long as its instance's heartbeats
            Capability::Membership,
            Capability::HealthAndDegradation,
        ])
    }

    fn claim<'a>(
        &'a self,
        scope: &'a str,
        request: ClaimRequest,
    ) -> BoxFuture<'a, Result<ClaimDecision, SyncError>> {
        Box::pin(async move {
            let ClaimKind::Concurrency { limit } = request.kind else {
                return Err(SyncError::Unavailable(
                    "only concurrency claims are declared".into(),
                ));
            };
            match tokio::time::timeout(
                BACKEND_TIMEOUT,
                self.try_claim(scope, request.claim_id.as_str(), limit),
            )
            .await
            {
                Ok(Ok(true)) => Ok(ClaimDecision::Granted(Claim::new(request.claim_id))),
                Ok(Ok(false)) => Ok(ClaimDecision::Denied { retry_at: None }),
                Ok(Err(error)) => Err(SyncError::Unavailable(error)),
                // Uncertain: the insert may have committed. Limitful keeps this claim id,
                // runs the job on the local share, and repeats the claim after recovery.
                Err(_) => Err(SyncError::TimedOut),
            }
        })
    }

    // Called by the scope's releaser task, possibly late, possibly twice: idempotent.
    fn release<'a>(&'a self, scope: &'a str, claim: Claim) -> BoxFuture<'a, Result<(), SyncError>> {
        Box::pin(async move {
            match tokio::time::timeout(
                BACKEND_TIMEOUT,
                self.delete_claim(scope, claim.claim_id.as_str()),
            )
            .await
            {
                Ok(result) => result.map_err(SyncError::Unavailable),
                Err(_) => Err(SyncError::TimedOut), // repeated after recovery
            }
        })
    }

    fn health(&self) -> ProviderHealth {
        self.last_health
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

/// One provider, many scopes: each scope is one shared limit.
pub fn orders_scope(provider: &Arc<PgClaims>) -> SynchronizationScope {
    SynchronizationScope::new(provider.clone(), "orders-db")
}

// --- application types assumed by this example ---
/// Your connection pool (deadpool-postgres, bb8, ...): one `Client` per checkout.
pub struct Pool;
pub struct Pooled(Client);
impl Pool {
    async fn get(&self) -> Result<Pooled, BoxError> {
        todo!()
    }
}
impl Deref for Pooled {
    type Target = Client;
    fn deref(&self) -> &Client {
        &self.0
    }
}
impl DerefMut for Pooled {
    fn deref_mut(&mut self) -> &mut Client {
        &mut self.0
    }
}
```

The trait returns `BoxFuture` because it is used as `dyn SynchronizationProvider`
and stable Rust has no `async fn` in `dyn` traits; one allocation per backend
round trip is negligible ([RS-009](./decisions.md#rs-009-which-runtime-edition-and-minimum-rust-version)).
Shutdown order is the application's: close every controller and await
`closed()`, then cancel `leave` (see
[redis-synchronization.md](./redis-synchronization.md#cancellation-and-deadlines)
for why releasing early is unsafe).

### What you implement, and what Limitful's providers add

| Method | Where it lives | Who calls it |
| --- | --- | --- |
| `mode()`, `capabilities(scope) -> Capabilities` | Trait, required | `build()` of every coordinated utility, against that scope |
| `claim(scope, request)` | Trait, required, returns `BoxFuture<'_, Result<ClaimDecision, SyncError>>` | The controller, in the admitting task, once per item |
| `release(scope, claim)` | Trait, required, returns `BoxFuture<'_, Result<(), SyncError>>` | The scope's **releaser task** — not the job's task. A release may arrive late, from another task than its claim, more than once, or never (the process died): make it idempotent and let leases cover "never" |
| `health() -> ProviderHealth` | Trait, required; synchronous and non-blocking | The controller, before each claim and in `snapshot()` |
| `ProviderHealth::last_known_members()` | Inherent | Your own code, to carry the member count into `Degraded`, as above |
| `SynchronizationScope::new(Arc<dyn SynchronizationProvider>, name)` | Inherent on `SynchronizationScope` | You, for your own provider |
| `scope.name()`, `scope.capabilities()` | Inherent on `SynchronizationScope` | Diagnostics: the scope's name and what its provider declares for it |
| `scope(name)` | Inherent on `RedisSynchronization`, `LooseRedisSynchronization`, `InMemorySynchronization` | You; shorthand for `SynchronizationScope::new(Arc::new(provider.clone()), name)` |
| `subscribe(listener)`, `close()`, `closed()` | Inherent on Limitful's providers | You; a custom provider reports and shuts down however it likes (above: the heartbeat task and `leave`) |

`ClaimDecision::Denied { retry_at }` is never an error to the caller: the job
keeps its place in the local queue, and its deadline and queue-wait timeout
keep running. Limitful asks again at `retry_at` when the provider knows it
(throughput: the next eligible instant from backend time); with `None` it asks
again after a local release in the same scope or a capped backoff, whose
values are `Undecided`.

`subscribe` cannot be a trait method: it is generic over the listener, and the
trait must stay `dyn`-compatible.

### In-process sharing for tests and single-node deployments

```rust
use limitful::{ConfigError, InMemorySynchronization, RateController};

pub fn two_views_of_one_limit() -> Result<(RateController, RateController), ConfigError> {
    let shared = InMemorySynchronization::new();
    let api = RateController::builder(10)
        .max_queued(100)
        .synchronization(shared.scope("search"))
        .build()?;
    let jobs = RateController::builder(10)
        .max_queued(100)
        .synchronization(shared.scope("search"))
        .build()?;
    Ok((api, jobs)) // together they never exceed 10 in flight
}
```

`InMemorySynchronization` is the base loose providers build on; you rarely
need it directly — a single shared `RateController` handle is simpler.

## Options and defaults

| Item | Type | Default | Meaning |
| --- | --- | --- | --- |
| `synchronization(scope)` on a controller | `SynchronizationScope` | none (in-process limit) | Opt in per utility; never process-wide |
| `provider.scope(name)` | `impl Into<String>` | — | Caller-chosen namespace for one shared limit |
| Required capabilities | — | per utility ([below](#capabilities)) | Checked at `build()`, per scope |
| Backend call timeout | `Duration` | 500 ms ([D-208](../../decisions.md#d-208-backend-calls-time-out-after-500-ms-and-a-timeout-means-the-backend-is-down)) | Owned by the provider (Redis: `backend_timeout`); a slower call returns `SyncError::TimedOut` and counts as an outage. Controllers add no timer of their own |
| Outage behavior | — | continue on the finite local share; failing closed is not offered | [D-199](../../decisions.md#d-199-losing-the-synchronization-backend-never-stops-the-application) |
| Startup during an outage | `usize` on the provider | the utility's own configured limit | `startup_local_share` |
| Release delivery | — | the scope's releaser task; leases are the backstop | See [How it behaves](#how-it-behaves) |
| `subscribe(listener)` on a provider | `Fn(&SynchronizationEvent)` | none | Listeners run synchronously when the event commits — `Degraded` can commit on a job's admission path — so keep them cheap |
| Division remainders across instances | — | `Undecided` ([open item](../../utilities/rate-controller.md#open-items)) | — |

## Capabilities

Names are the TypeScript contract names in `PascalCase`. Three neutral
capabilities are spelled differently on purpose, and match TypeScript:
the neutral **healthcheck** is `Membership`, **atomic claim** is split by what
is claimed, and the **health/degradation signal** is `HealthAndDegradation`.

| Neutral capability | TypeScript | Rust `Capability::` | `ClaimKind` it covers |
| --- | --- | --- | --- |
| Healthcheck | `membership` | `Membership` | — |
| Atomic claim, one limit | `atomic-concurrency-claim` | `AtomicConcurrencyClaim` | `Concurrency { limit }` |
| Atomic claim, group + global ceiling | `atomic-grouped-claim` | `AtomicGroupedClaim` | `Grouped { group, group_limit, global_limit }` |
| Atomic reservation | `atomic-throughput-reservation` | `AtomicThroughputReservation` | `Throughput { cost, limit, per, strategy, epoch }` |
| Leases and TTL | `leases` | `Leases` | — |
| Idempotent identity sets | `idempotent-identities` | `IdempotentIdentities` | — |
| Authoritative coordination time | `authoritative-time` | `AuthoritativeTime` | — |
| Configuration epoch | `configuration-epoch` | `ConfigurationEpoch` | `Throughput { epoch, .. }` |
| Health and degradation signal | `health-and-degradation` | `HealthAndDegradation` | — |

What `build()` requires from the scope
([neutral matrix](../../utilities/synchronization-provider.md#requirement-matrix)):

| Utility | Accurate provider (`SynchronizationMode::Accurate`) | Loose provider |
| --- | --- | --- |
| `RateController` | `AtomicConcurrencyClaim`, `IdempotentIdentities`, `Leases`, `Membership`, `HealthAndDegradation` | `Membership`, `HealthAndDegradation` |
| `ThroughputController` | `AtomicThroughputReservation`, `AuthoritativeTime`, `IdempotentIdentities`, `ConfigurationEpoch`, `Membership`, `HealthAndDegradation` | `Membership`, `HealthAndDegradation` |
| `DynamicGroupController` | Each child's requirement above, checked against the child's own scope when the key is first used | `Membership`, `HealthAndDegradation`, per child scope |

`Capabilities` is a small `Copy` set (a bitset): `Capabilities::from([..])`,
`contains`, `with`, `iter`, and `missing(required)` for messages. Checking it
at `build()` allocates nothing.

## Errors and outcomes

```rust
use limitful::sync::Capability;
use limitful::{
    ConfigError, SynchronizationProvider, SynchronizationScope, ThroughputController,
    ThroughputStrategy,
};
use std::{sync::Arc, time::Duration};

/// `orders_db` is an accurate provider that declares concurrency claims only,
/// like the PostgreSQL provider above.
pub fn export_pace(
    orders_db: Arc<dyn SynchronizationProvider>,
) -> Result<ThroughputController, String> {
    ThroughputController::builder(200, Duration::from_secs(1), ThroughputStrategy::SlidingWindow)
        .max_queued(2_000)
        .synchronization(SynchronizationScope::new(orders_db, "exports"))
        .build()
        .map_err(|error| match error {
            // Exact global pacing needs atomic reservations and backend time; an accurate
            // provider is never allowed to approximate them with local guesses.
            ConfigError::MissingCapability {
                capability: capability @ (Capability::AtomicThroughputReservation | Capability::AuthoritativeTime),
                utility,
            } => format!(
                "{utility} needs {capability:?} from this provider: use RedisSynchronization, \
                 or choose LooseRedisSynchronization to accept an approximate per-instance share"
            ),
            other => other.to_string(),
        })
}
```

`MissingCapability` comes from **accurate** providers only. A loose provider
never fails for missing atomic claims or authoritative time: choosing it is
the explicit decision to approximate.

Backend failures never become job errors. A job admitted on the local share
during an outage succeeds or fails on its own merits; the degradation is
reported through health, snapshots, and events.

## Cancellation and deadlines

A queued job that is cancelled or times out never claims. A running job
gives its claim back when it finishes, or when it is dropped (no further
polls): at its execution timeout, on caller cancellation, at shutdown, or with
its `run` future. In every case the job's guard hands
the `Claim` to the scope's releaser task, because `Drop` cannot await: the
local slot is free immediately, and the backend release follows from that
task. A claim future dropped mid-flight (the caller dropped `run` during
admission) is handled like an uncertain claim: its `ClaimId` goes to the
releaser, which releases it idempotently. A claim whose result was uncertain
(`SyncError::TimedOut`) keeps its `ClaimId`, runs on the local share, and is
reconciled idempotently after recovery. If the process dies, leases expire the
claims it still held.

```rust
use limitful::{CancellationToken, Error, JobOptions, RateController, StartDeadline};
use std::time::Duration;

pub async fn coordinated(
    limit: &RateController,
    vendor: &Vendor,
    gone: CancellationToken,
) -> Result<(), Error<VendorError>> {
    // Waiting for a global slot counts against the start deadline like any queue wait.
    let options = JobOptions::new()
        .deadline(StartDeadline::within(Duration::from_secs(2)))
        .cancellation(gone);
    limit.run_with(options, vendor.call()).await
}

// --- application types assumed by this example ---
pub struct Vendor;
#[derive(Debug, thiserror::Error)]
#[error("vendor error")]
pub struct VendorError;
impl Vendor {
    async fn call(&self) -> Result<(), VendorError> {
        todo!()
    }
}
```

## Composition

```rust
use limitful::{ConfigError, DynamicGroupController, GroupPolicy};
use limitful_redis::RedisSynchronization;
use std::{fmt, time::Duration};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Class {
    Interactive,
    Batch,
}

/// The group's name in events and scope names: a stable label.
impl fmt::Display for Class {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Class::Interactive => "interactive",
            Class::Batch => "batch",
        })
    }
}

// Each class claims against its own scope, so its limit holds across instances.
pub fn classes(sync: RedisSynchronization) -> Result<DynamicGroupController<Class>, ConfigError> {
    DynamicGroupController::builder(move |class: &Class| {
        let (concurrency, max_queued) = match class {
            Class::Interactive => (30, 300),
            Class::Batch => (10, 3_000),
        };
        GroupPolicy::rate(concurrency)
            .max_queued(max_queued)
            .synchronization(sync.scope(format!("db-{class}")))
    })
    .idle_time_to_live(Duration::from_secs(60 * 60))
    .max_active_groups(2)
    .global_concurrency(35)
    .build()
}
```

Each class is coordinated through its own scope. Rust has no grouped
controller, so no single atomic claim covers a class and a global ceiling
together ([D-245](../../decisions.md#d-245-rust-v1-ships-a-smaller-set-of-utilities)); `AtomicGroupedClaim` stays in the capability set for
providers shared with other languages. Queue order stays local: a synchronizer
coordinates permission, not queue order across processes.

## Observability

Each handle reports what it owns: a **synchronizer** emits `Degraded` and
`Recovered` for its scopes; the **healthcheck** emits `MembershipChanged` and
`PeerEvicted`. `InMemorySynchronization` has no backend and no peers, so it
emits neither.

```rust
use limitful::{
    RateController,
    sync::{SyncHealth, SynchronizationEvent},
};
use limitful_redis::{RedisHealthcheck, RedisSynchronization};

pub fn watch(
    sync: &RedisSynchronization,
    health: &RedisHealthcheck,
    limit: &RateController,
) -> (limitful::Subscription, limitful::Subscription) {
    if let Some(SyncHealth::Degraded { local_share }) = limit.snapshot().synchronization {
        eprintln!("coordination degraded: enforcing a local share of {local_share}");
    }
    let scopes = sync.subscribe(|event| match event {
        SynchronizationEvent::Degraded {
            scope, local_share, ..
        } => eprintln!("{scope}: degraded, local share {local_share}"),
        SynchronizationEvent::Recovered { scope, members, .. } => {
            println!("{scope}: recovered with {members} members")
        }
        _ => {}
    });
    let peers = health.subscribe(|event| {
        if let SynchronizationEvent::PeerEvicted { instance, .. } = event {
            println!("evicted dead peer {instance}");
        }
    });
    (scopes, peers) // dropping a Subscription unsubscribes
}
```

A snapshot never labels degraded local enforcement as an exact global
guarantee.

## Testing

```rust
use limitful::{RateController, sync::SyncHealth};
use limitful_redis::{RedisHealthcheck, RedisSynchronization, testing::FakeRedis};
use std::{convert::Infallible, time::Duration};

#[tokio::test(start_paused = true)]
async fn an_outage_degrades_but_never_stops_admission() -> anyhow::Result<()> {
    let redis = FakeRedis::new();
    let health = RedisHealthcheck::builder(redis.clone())
        .key_prefix("test:limitful")
        .heartbeat_every(Duration::from_secs(1))
        .stale_after(Duration::from_secs(3))
        .spawn()?;
    let sync = RedisSynchronization::builder(redis.clone(), &health).build()?;
    let limit = RateController::builder(4)
        .max_queued(10)
        .synchronization(sync.scope("vendor"))
        .build()?;

    limit.run(async { Ok::<_, Infallible>(()) }).await?; // healthy: claimed in (fake) Redis

    redis.set_available(false); // every call now fails at once, as a refused connection would
    tokio::time::sleep(Duration::from_secs(2)).await; // virtual: the next heartbeat fails -> degraded
    limit.run(async { Ok::<_, Infallible>(()) }).await?; // still admitted, on the local share
    assert!(matches!(
        limit.snapshot().synchronization,
        Some(SyncHealth::Degraded { .. })
    ));
    Ok(())
}
```

`FakeRedis` is the adapter seam the spec prescribes: it runs the same scripts
in memory, driven by the injected clock. `set_available(false)` fails every
call immediately; a backend that *hangs* instead is covered by the provider's
500 ms timeout, which turns the slow call into the same outage.

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Rust | Decision |
| --- | --- | --- | --- | --- |
| Contract | Structural interface | `SynchronizationProvider` | `dyn`-compatible trait returning `BoxFuture` | [RS-009](./decisions.md#rs-009-which-runtime-edition-and-minimum-rust-version) |
| Scope | `provider.scope(name)` | Bound at creation | `provider.scope(name)` → `SynchronizationScope` | — |
| Capability mismatch | Throws at creation | Throws at creation | `ConfigError::MissingCapability` from `build()` | [RS-004](./decisions.md#rs-004-how-are-utilities-constructed-and-validated) |
| Custom providers | Implement interface | Implement interface | `impl SynchronizationProvider`; wrap with `SynchronizationScope::new` | [RS-018](./decisions.md#rs-018-is-the-shared-controller-contract-a-rust-trait) |
| Capabilities | `ReadonlySet` of kebab-case names on the scope | — | `capabilities(scope) -> Capabilities`, a `Copy` bitset of the same names in `PascalCase` | [above](#capabilities) |
| Claim request | `SynchronizationClaim` | — | `ClaimRequest { claim_id, kind: ClaimKind }` | — |
| Cancelling a backend call | `signal: AbortSignal` | `CancellationToken` | The provider bounds its own calls (Redis: drops the adapter's future at `backend_timeout`); controllers never time out `claim`/`release` | [RS-007](./decisions.md#rs-007-how-does-rust-cancellation-map-onto-d-182) |
| Releasing after a dropped job | `finally` in the wrapper | `finally` / `DisposeAsync` | The job's guard hands the `Claim` to the scope's releaser task; leases cover a dead process | — |
| Provider health | `snapshot()` | — | `health() -> ProviderHealth`; controllers report `SyncHealth` | — |
| Packaging | `@limitful/redis` | `Limitful.Redis` | `limitful-redis` crate | [RS-014](./decisions.md#rs-014-how-are-adapters-packaged) |
