# Probe

> **Not in Rust v1.** `Probe` ships after v1 ([RS-022](./decisions.md#rs-022-what-ships-in-rust-v1)). This page keeps its
> design for when it does; nothing here is part of the v1 crate.

A `Probe<T>` refreshes one value on an interval — downstream health, replica
lag, a vendor's remaining quota — and keeps the latest **successful** value
with its freshness, so hot paths read a cached value instead of calling a slow
or failing dependency. In Rust it publishes through `tokio::sync::watch`
([RS-013](./decisions.md#rs-013-how-does-probe-publish-its-value)).
Semantics: [Probe spec](../../utilities/probe.md).

## Quick start

```rust
use limitful::Probe;
use std::time::Duration;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let client = reqwest::Client::new();
    let health = Probe::builder(
        move || {
            let client = client.clone();
            async move {
                client
                    .get("https://payments.internal/health")
                    .send()
                    .await?
                    .error_for_status()
                    .map(|_| true)
            }
        },
        Duration::from_secs(5), // refresh every 5 s; the first refresh starts now
    )
    .fresh_for(Duration::from_secs(12)) // one missed refresh is tolerated; required until the spec picks a margin
    .spawn()?; // keep the handle: dropping the last one closes the probe

    // A real service reads this on every request; right after start-up it is usually still empty.

    match health.current() {
        Some(healthy) => println!("payments healthy: {healthy}"),
        None => println!("no successful reading yet"), // never an invented default
    }
    Ok(())
}
```

## How it behaves

- `.spawn()` starts one refresh task; the first refresh begins immediately.
  Each next refresh is scheduled after the previous one **finishes**, so a slow
  read never overlaps itself; missed ticks coalesce into one
  ([D-169](../../decisions.md#d-169-probe-refreshes-serially-and-coalesces-missed-intervals)).
- A failed refresh keeps the last good value and records the failure, with
  your read's error as its cause (`ProbeFailureKind::Failed(cause)`, also
  `ProbeFailure::source()`)
  ([D-168](../../decisions.md#d-168-probe-retains-the-latest-successful-value-with-freshness-metadata)).
  `current()` returns that value even while the source is down. Anything that
  *decides* from the value — a sampler, an adaptive safety signal, a feature
  gate — should read `snapshot().fresh_value()`, which is `None` once the value
  is stale.
- Each read gets a timeout equal to `every` unless `refresh_timeout` is set; a
  timed-out read is dropped (no further polls) and recorded as a failure of kind
  `TimedOut`. The name is `refresh_timeout`, as in Go and Python: the README's
  "never a bare `timeout`" rule is about a controller's three admission stages,
  and a probe read is none of them.
- Readers see a whole old snapshot or a whole new one, never a mix.
  `is_fresh` is computed when the snapshot is taken: `probe.snapshot()` takes
  one now, and the probe republishes to `watch()` receivers when the value goes
  stale, so a watcher sees that transition too.
- A forced `refresh()` never runs beside an active read. If a read is running,
  the forced request — together with any other forced request or due tick that
  arrives meanwhile — coalesces into **one following read**, and `refresh()`
  resolves with that read's outcome, so the caller always gets a value read
  after it asked (the TypeScript [scheduling rule](../../typescript/v1/probe.md#scheduling)).
- The probe reports data; it never decides what stale means for you.
- `.spawn()` returns a cheap `Clone` handle. When the last handle drops, the
  probe closes, exactly as if `close()` were called
  ([RS-008](./decisions.md#rs-008-how-do-lifecycle-and-shutdown-work-without-async-drop)):
  keep it in your application state, and never capture a probe's own handle in
  its read function.

## Recipes

### Gate an expensive feature on a fresh health reading

```rust
use limitful::Probe;
use std::time::Duration;

pub async fn recommendations(
    search_health: &Probe<Health>,
    user: u64,
    engine: &Engine,
) -> Vec<String> {
    let snapshot = search_health.snapshot();
    match snapshot.fresh_value() {
        Some(health) if health.error_rate < 0.05 => match engine.personalized(user).await {
            Ok(items) => items,
            Err(error) => {
                eprintln!("personalized recommendations failed ({error}); serving popular");
                engine.popular().await
            }
        },
        Some(_) => engine.popular().await, // fresh and unhealthy
        None => engine.popular().await,    // stale or never read: your fallback
    }
}

pub fn search_health(engine: Engine) -> Result<Probe<Health>, limitful::ConfigError> {
    Probe::builder(
        move || {
            let engine = engine.clone();
            async move { engine.health().await }
        },
        Duration::from_secs(5),
    )
    .fresh_for(Duration::from_secs(15)) // tolerate two failed refreshes before going stale
    .refresh_timeout(Duration::from_secs(2))
    .spawn()
}

// --- application types assumed by this example ---
#[derive(Clone)]
pub struct Engine;
#[derive(Clone)]
pub struct Health {
    pub error_rate: f64,
}
#[derive(Debug, thiserror::Error)]
#[error("engine unreachable")]
pub struct EngineError;
impl Engine {
    async fn health(&self) -> Result<Health, EngineError> {
        todo!()
    }
    async fn personalized(&self, user: u64) -> Result<Vec<String>, EngineError> {
        todo!()
    }
    async fn popular(&self) -> Vec<String> {
        todo!()
    }
}
```

### React to changes with `watch`

```rust
use limitful::{Probe, ProbeSnapshot};
use std::time::Duration;
use tokio::sync::watch;

/// Pages when the quota is low or the probe stops producing fresh readings —
/// once per change of condition, not on every republish.
pub async fn alert_on_quota(mut updates: watch::Receiver<ProbeSnapshot<u64>>, pager: Pager) {
    // `changed()` reports only values published after this receiver last looked.
    // Mark the current one unseen, so a quota that is already low alerts at once.
    updates.mark_changed();
    let mut last_alert: Option<String> = None;
    while updates.changed().await.is_ok() {
        // Clone out of the borrow *before* awaiting: a live `watch::Ref` holds a
        // read lock, and the probe cannot publish its next reading until it is dropped.
        let snapshot: ProbeSnapshot<u64> = updates.borrow_and_update().clone();
        let alert = match (snapshot.fresh_value(), &snapshot.last_failure) {
            (Some(remaining), _) if *remaining < 1_000 => {
                Some(format!("vendor quota low: {remaining}"))
            }
            (Some(_), _) => None, // a fresh, healthy reading clears the alert even after a blip
            (None, Some(failure)) => Some(format!("quota probe failing: {failure}")),
            (None, None) => None, // no reading yet
        };
        if alert == last_alert {
            continue; // republished, but nothing new to say
        }
        if let Some(text) = &alert {
            if let Err(error) = pager.notify(text).await {
                eprintln!("could not page ({error}): {text}");
            }
        }
        last_alert = alert;
    }
    // The loop holds a receiver, not a `Probe` handle, so it never keeps the probe
    // alive: `changed()` fails once the probe has closed — `close()`, or the last
    // handle dropping.
}

pub fn vendor_quota(vendor: Vendor) -> Result<Probe<u64>, limitful::ConfigError> {
    Probe::builder(
        move || {
            let vendor = vendor.clone();
            async move { vendor.remaining_quota().await }
        },
        Duration::from_secs(30),
    )
    .name("vendor-quota")
    .fresh_for(Duration::from_secs(75))
    .spawn()
}

pub async fn run(vendor: Vendor, pager: Pager) -> Result<(), limitful::ConfigError> {
    let quota = vendor_quota(vendor)?;
    let alerts = tokio::spawn(alert_on_quota(quota.watch(), pager));
    // ... serve traffic; `quota` lives in application state until shutdown ...
    quota.close();
    if let Err(error) = alerts.await {
        eprintln!("alert loop panicked: {error}");
    }
    Ok(())
}

// --- application types assumed by this example ---
#[derive(Clone)]
pub struct Vendor;
#[derive(Debug, thiserror::Error)]
#[error("vendor unreachable")]
pub struct VendorError;
impl Vendor {
    async fn remaining_quota(&self) -> Result<u64, VendorError> {
        todo!()
    }
}
pub struct Pager;
#[derive(Debug, thiserror::Error)]
#[error("pager unavailable")]
pub struct PagerError;
impl Pager {
    async fn notify(&self, message: &str) -> Result<(), PagerError> {
        todo!()
    }
}
```

`watch` keeps the latest value only — exactly the probe's contract — so a slow
reader skips intermediate readings but never sees a stale one as new. Three
`watch` rules matter here: `changed()` skips the value that was current when
the receiver was created (hence `mark_changed()`); a reader that holds
`borrow()` across an `.await` stalls the writer — always clone first; and the
probe republishes on every refresh and when a value goes stale, so compare
with what you last acted on instead of acting on every wake-up.

### Many probes, one scheduler and a refresh cap

```rust
use limitful::{Probe, ProbeScheduler};
use std::time::Duration;

pub struct Dependencies {
    pub scheduler: ProbeScheduler,
    pub postgres: Probe<Duration>,
    pub redis: Probe<Duration>,
}

pub fn dependencies(pg: Pg, redis: Redis) -> Result<Dependencies, limitful::ConfigError> {
    // One timer for all probes, and at most 2 refreshes hitting the network at once.
    let scheduler = ProbeScheduler::builder()
        .max_concurrent_refreshes(2)
        .spawn()?;
    let postgres = Probe::builder(
        move || {
            let pg = pg.clone();
            async move { pg.ping().await }
        },
        Duration::from_secs(5),
    )
    .name("postgres")
    .fresh_for(Duration::from_secs(12))
    .scheduler(&scheduler)
    .spawn()?;
    let redis = Probe::builder(
        move || {
            let redis = redis.clone();
            async move { redis.ping().await }
        },
        Duration::from_secs(2),
    )
    .name("redis")
    .fresh_for(Duration::from_secs(5))
    .scheduler(&scheduler)
    .spawn()?;
    Ok(Dependencies {
        scheduler,
        postgres,
        redis,
    })
}

// --- application types assumed by this example ---
#[derive(Clone)]
pub struct Pg;
#[derive(Clone)]
pub struct Redis;
#[derive(Debug, thiserror::Error)]
#[error("ping failed")]
pub struct PingError;
impl Pg {
    async fn ping(&self) -> Result<Duration, PingError> {
        todo!()
    }
}
impl Redis {
    async fn ping(&self) -> Result<Duration, PingError> {
        todo!()
    }
}
```

`ProbeScheduler` is the TypeScript name for the shared due-time scheduler
(C#'s `ProbeFactory`). It computes the next due probe; it never builds a
common tick grid.

## Options and defaults

| Option | Type | Default | Meaning |
| --- | --- | --- | --- |
| `read` | `Fn() -> Fut` (`builder` argument) | **required** | `Fut: Future<Output = Result<T, E>> + Send`, `E: Error + Send + Sync` |
| `every` | `Duration` (`builder` argument) | **required** | Delay after each refresh completes |
| `fresh_for` | `Duration` | spec: "slightly longer than `every`", exact margin `Undecided` — **required at `.spawn()`** (`ConfigError::Missing`) until decided ([RS-004](./decisions.md#rs-004-how-are-utilities-constructed-and-validated)) | Freshness window for `is_fresh` / `fresh_value()` |
| `refresh_timeout` | `Duration` | `every` (spec) | Per-read timeout; the read is dropped on expiry. Same name in Go and Python |
| `scheduler` | `&ProbeScheduler` | a private scheduler | Shared due-time scheduling |
| `clock` | `impl Clock` | `TokioClock` | Interval and freshness time |
| `name` | `impl Into<Arc<str>>` | generated | Identity in events (`probe_id`) |
| `on_event` | `Fn(&ProbeEvent)` | none | Listener from the first refresh; `probe.subscribe(..)` adds one later. Runs synchronously on the refresh path: keep it cheap |
| History (`historyCapacity`) | — | not exposed in v1 (TypeScript does not expose it either) | The probe keeps exactly the latest successful value — the spec's default capacity of 1. A bounded `history_capacity(n)` option ships together with a `history()` read, never alone ([RS-013](./decisions.md#rs-013-how-does-probe-publish-its-value)) |
| `ProbeScheduler::max_concurrent_refreshes` | `usize` | unlimited ([D-177](../../decisions.md#d-177-probefactory-shares-due-time-scheduling-across-probes)) | Cross-probe refresh cap |
| `ProbeScheduler::clock` | `impl Clock` | `TokioClock` | The shared scheduler's due-time clock; a probe attached to a scheduler uses it for its intervals |

## Errors and outcomes

Reads never fail the caller: `current()` is an `Option`, and failures live in
the snapshot. `refresh()` forces a read and returns its own outcome.

```rust
use limitful::{Probe, probe::ProbeFailureKind};

pub async fn force_refresh(lag: &Probe<u64>) -> String {
    match lag.refresh().await {
        Ok(value) => format!("lag now {value}"),
        Err(failure) => match &failure.kind {
            ProbeFailureKind::TimedOut => "lag read timed out; keeping the last value".to_owned(),
            // The read's own error, kept as the cause (also `failure.source()`).
            ProbeFailureKind::Failed(cause) => format!("lag read failed: {cause}"),
            _ => failure.to_string(),
        },
    }
}
```

A forced refresh while a read is running does not join that read: it waits for
it, then shares **one** following read with every other request that arrived
meanwhile, and returns that read's outcome. Two reads never overlap.

## Cancellation and deadlines

```rust
use limitful::Probe;
use std::time::Duration;

pub async fn shutdown(probes: Vec<Probe<bool>>) {
    for probe in &probes {
        probe.close(); // stops scheduling; an in-flight read is dropped
    }
    for probe in &probes {
        let _ = tokio::time::timeout(Duration::from_secs(1), probe.closed()).await;
    }
}
```

A probe holds no caller work, so closing it drops an in-flight read (the
read's own cleanup runs on drop). After `close`, `current()` keeps returning
the last value.

## Composition

```rust
use limitful::{ConfigError, DefaultOverclockPolicy, Probe, RateController, Safety};
use std::time::Duration;

// A probe feeds a controller through a synchronous read: no I/O in the admission path.
pub fn api_limit(downstream_saturation: Probe<f64>) -> Result<RateController, ConfigError> {
    let saturation = downstream_saturation.clone();
    let overclock = DefaultOverclockPolicy::builder(48)
        .nominal(32)
        .enter_after(Duration::from_secs(30))
        .exit_after(Duration::from_secs(10))
        .cooldown(Duration::from_secs(120))
        .safety(move || match saturation.snapshot().fresh_value() {
            Some(pressure) => Safety::Fresh {
                pressure: *pressure,
            },
            None => Safety::Stale, // stale safety data returns the controller to nominal
        })
        .build()?;
    RateController::builder(48)
        .max_queued(1_000)
        .adaptive(overclock)
        .build()
}
```

Probes also feed `RateController::concurrency_sampler`.

## Observability

```rust
use limitful::{Probe, ProbeEvent};

pub fn log_probe(probe: &Probe<bool>) -> limitful::Subscription {
    // Same as every utility: `on_event` on the builder, `subscribe` on a live handle.
    probe.subscribe(|event| match event {
        ProbeEvent::Refreshed {
            probe_id,
            duration,
            generation,
            ..
        } => println!("{probe_id} #{generation} in {duration:?}"),
        ProbeEvent::RefreshFailed {
            probe_id, failure, ..
        } => eprintln!("{probe_id} failed: {failure}"),
        ProbeEvent::BecameStale { probe_id, .. } => eprintln!("{probe_id} is stale"),
        _ => {}
    })
}
```

`snapshot()` exposes `value`, `last_successful_at`, `last_attempt_at`,
`last_failure`, `is_fresh`, and `generation` (the count of successful
refreshes). Every `ProbeEvent` carries `probe_id` (the builder `name`) and
`occurred_at`, like `ControllerEvent`'s `controller_id` and `occurred_at`. Probe values travel through `watch()`; probe *lifecycle* events
(`Refreshed`, `RefreshFailed`, `BecameStale`) travel through `subscribe`, like
every other utility's events
([RS-013](./decisions.md#rs-013-how-does-probe-publish-its-value)).

## Testing

```rust
use limitful::Probe;
use std::{
    sync::{
        Arc,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};
use tokio::time::Instant;

#[tokio::test(start_paused = true)]
async fn a_failure_keeps_the_last_good_value() -> anyhow::Result<()> {
    let t0 = Instant::now();
    let calls = Arc::new(AtomicU32::new(0));
    let counter = calls.clone();
    let probe = Probe::builder(
        move || {
            let n = counter.fetch_add(1, Ordering::SeqCst);
            async move { if n == 0 { Ok(7_u32) } else { Err(Down) } }
        },
        Duration::from_secs(5),
    )
    .fresh_for(Duration::from_secs(8))
    .spawn()?;

    // Wait on published state, never on a guessed sleep: each step is a barrier.
    let mut updates = probe.watch();
    updates.wait_for(|s| s.generation == 1).await?; // first refresh at t = 0 published 7
    assert_eq!(probe.current(), Some(7));

    updates.wait_for(|s| s.last_failure.is_some()).await?; // second refresh failed
    assert_eq!(t0.elapsed(), Duration::from_secs(5)); // virtual time: exact
    let snapshot = probe.snapshot();
    assert_eq!(snapshot.value, Some(7)); // retained
    assert!(snapshot.is_fresh); // 5 s old < 8 s allowance

    updates.wait_for(|s| !s.is_fresh).await?; // the probe republishes when the value goes stale
    assert_eq!(t0.elapsed(), Duration::from_secs(8));
    assert_eq!(probe.current(), Some(7)); // stale, but still there
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    Ok(())
}

#[derive(Debug, thiserror::Error)]
#[error("source down")]
struct Down;
```

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Rust | Decision |
| --- | --- | --- | --- | --- |
| Create | `createProbe(read, { every, freshFor, timeout })` | `Probe`, `ProbeFactory` | `Probe::builder(read, every).spawn()?` | [RS-004](./decisions.md#rs-004-how-are-utilities-constructed-and-validated) |
| Current value | `{ type: "empty" } \| { type: "value", .. }` | nullable | `current() -> Option<T>` | [RS-013](./decisions.md#rs-013-how-does-probe-publish-its-value) |
| Change notification | `subscribe(listener)` | events | `watch()` → `watch::Receiver<ProbeSnapshot<T>>` for values; `subscribe(listener)` / builder `on_event` for lifecycle events | [RS-013](./decisions.md#rs-013-how-does-probe-publish-its-value) |
| Read timeout | `timeout` | — | `refresh_timeout` (as Go and Python) | [RS-013](./decisions.md#rs-013-how-does-probe-publish-its-value) |
| History | not exposed | — | not exposed; `history_capacity` arrives with a `history()` read | [RS-013](./decisions.md#rs-013-how-does-probe-publish-its-value) |
| Last handle dropped | — | — | Closes the probe | [RS-008](./decisions.md#rs-008-how-do-lifecycle-and-shutdown-work-without-async-drop) |
| Shared scheduling | `ProbeScheduler` | `ProbeFactory` | `ProbeScheduler` | [RS-013](./decisions.md#rs-013-how-does-probe-publish-its-value) |
| First refresh | Next microtask | On start | On `.spawn()` | [RS-004](./decisions.md#rs-004-how-are-utilities-constructed-and-validated) |
