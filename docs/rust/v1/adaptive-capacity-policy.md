# AdaptiveCapacityPolicy

> **Not in Rust v1.** Adaptive capacity ships after v1 ([RS-022](./decisions.md#rs-022-what-ships-in-rust-v1)). This page
> keeps its design for when it does; the builders' `adaptive` option comes with it.

An **opt-in** policy that moves a controller's *effective* capacity in response
to demand and downstream pressure. It proposes; the controller validates,
clamps, and decides. It never raises a hard ceiling and is never on by default
([D-142](../../decisions.md#d-142-adaptive-presets-are-opt-in-and-the-congestion-preset-comes-later),
[D-167](../../decisions.md#d-167-adaptivecapacitypolicy-proposes-controllers-validate-and-clamp)).
Semantics: [AdaptiveCapacityPolicy spec](../../utilities/adaptive-capacity-policy.md).

## Quick start

```rust
use limitful::{DefaultOverclockPolicy, RateController};
use std::time::Duration;

pub fn search_limit() -> anyhow::Result<RateController> {
    // Hard ceiling 30. Normally run at 20; under sustained demand, overclock toward 30.
    let overclock = DefaultOverclockPolicy::builder(30)
        .nominal(20)
        .enter_after(Duration::from_secs(10))
        .exit_after(Duration::from_secs(5))
        .cooldown(Duration::from_secs(60))
        .build()?;
    Ok(RateController::builder(30)
        .max_queued(1_000)
        .adaptive(overclock)
        .build()?)
}
```

Here 30 is a **ceiling** and 20 the nominal. On a `ThroughputController` the
builder number is the *nominal* instead — read
[ceiling or nominal](#ceiling-or-nominal-what-the-builder-number-means) before
attaching a policy to one.

## How it behaves

- No policy, no adaptation. Subscribing to metrics or creating a probe does not
  enable it.
- A policy is a pure function of an immutable [`AdaptiveSample`] and its own
  previous state; it returns a new state and a `CapacityProposal`
  (`Keep`, `Nominal`, or `Set { capacity }`) with a bounded `CapacityReason`.
- The controller clamps every proposal to `[minimum, maximum]` and the hard
  ceiling. A panicking policy, an invalid proposal, or stale safety data
  returns capacity to **nominal** — never to an overclock.
- Evaluation is synchronous and cheap, runs outside scheduling locks, on the
  owning controller's sampling interval. Remote signals come from a
  [`Probe`](./probe.md).
- Callers classify outcomes; Limitful never guesses capacity pressure from an
  error ([D-140](../../decisions.md#d-140-callers-classify-outcomes-the-library-never-infers-capacity-pressure-from-generic-failures)).
  Unclassified failures count as `TransientFailure` (neutral). Cancellation is
  never a capacity signal.
- Effective capacity starts at `nominal` without an event:
  `EffectiveConcurrencyChanged` fires only for later moves, so the first event
  a test sees is the first real change.

[`AdaptiveSample`]: #write-your-own-policy-as-a-pure-function

## Ceiling or nominal: what the builder number means

The shared specification gives the two controllers different envelopes on
purpose ([controller-specific bounds](../../utilities/adaptive-capacity-policy.md#controller-specific-bounds)),
and this binding keeps them
([RS-019](./decisions.md#rs-019-is-a-controllers-builder-number-its-ceiling-when-a-policy-is-attached),
*needs owner decision*):

| | `RateController::builder(concurrency)` | `ThroughputController::builder(limit, per, strategy)` |
| --- | --- | --- |
| The builder number is | the **ceiling** `N`: never more than `N` in flight | the **nominal** rate: what you get with no policy |
| The policy's `nominal` defaults to | `concurrency`, so set `.nominal(..)` lower to leave room to grow | `limit` |
| The policy's `maximum` must be | `≤ concurrency` — `build()` returns `ConfigError::Invalid` otherwise | `≥ nominal`; it may exceed `limit`, and is then the **absolute ceiling** |
| Effective capacity above the builder number | never | only up to the `maximum` you wrote down |
| With no policy | exactly `concurrency` | exactly `limit` |

"Overclock" therefore means two things. On a rate controller it is running
*closer to* a ceiling you already set; on a throughput controller it is running
*above* the nominal rate, up to an absolute maximum you state explicitly.
Neither ever exceeds a number you wrote.

```rust
use limitful::{ConfigError, DefaultOverclockPolicy, RateController};
use std::time::Duration;

/// Rate: the builder number is the ceiling; the policy moves inside it.
pub fn checkout_slots() -> Result<RateController, ConfigError> {
    let policy = DefaultOverclockPolicy::builder(40) // maximum = the ceiling below
        .nominal(24) // normal running point, below the ceiling
        .enter_after(Duration::from_secs(10))
        .exit_after(Duration::from_secs(5))
        .cooldown(Duration::from_secs(60))
        .build()?;
    RateController::builder(40) // ceiling: never more than 40 in flight
        .max_queued(1_000)
        .adaptive(policy)
        .build()
}
```

```rust
use limitful::{ConfigError, DefaultOverclockPolicy, ThroughputController, ThroughputStrategy};
use std::time::Duration;

/// Throughput: the builder number is the nominal rate; the policy's maximum is the ceiling.
pub fn partner_pace() -> Result<ThroughputController, ConfigError> {
    let policy = DefaultOverclockPolicy::builder(150) // absolute maximum: 150/s, stated explicitly
        .enter_after(Duration::from_secs(30))
        .exit_after(Duration::from_secs(10))
        .cooldown(Duration::from_secs(300))
        .build()?; // nominal defaults to the controller's limit, 100
    ThroughputController::builder(
        100,
        Duration::from_secs(1),
        ThroughputStrategy::SlidingWindow,
    ) // nominal
    .max_queued(5_000)
    .adaptive(policy)
    .build()
}
```

To make a throughput controller's builder number a hard ceiling as well, write
it that way: `ThroughputController::builder(150, ..)` with a policy of
`maximum` 150 and `.nominal(100)`. Quota, credit cost, queue bounds, and any
chained controller still win over every policy.

## Recipes

### Classify outcomes where the types are known

```rust
use limitful::{ConfigError, DefaultOverclockPolicy, Error, OutcomeClass, RateController};
use std::time::Duration;

pub fn vendor_limit() -> Result<RateController, ConfigError> {
    let overclock = DefaultOverclockPolicy::builder(40)
        .nominal(25)
        .enter_after(Duration::from_secs(15))
        .exit_after(Duration::from_secs(5))
        .cooldown(Duration::from_secs(90))
        .build()?;
    RateController::builder(40)
        .max_queued(500)
        .adaptive(overclock)
        .build()
}

pub async fn call_vendor(
    limit: &RateController,
    vendor: &Vendor,
    order: Order,
) -> Result<Ack, Error<VendorError>> {
    let submit = limit.wrap(|order: Order| vendor.submit(order)).classify(
        |result: &Result<Ack, VendorError>| match result {
            Ok(_) => OutcomeClass::Success,
            Err(VendorError::TooManyRequests) => OutcomeClass::Throttled, // 429: reduce
            Err(VendorError::Unavailable) => OutcomeClass::Overloaded,    // 503: reduce
            Err(VendorError::BadRequest(_)) => OutcomeClass::CallerError, // our payload: no capacity effect
        },
    );
    submit.call(order).await
}

// --- application types assumed by this example ---
pub struct Vendor;
pub struct Order;
pub struct Ack;
#[derive(Debug, thiserror::Error)]
pub enum VendorError {
    #[error("429 too many requests")]
    TooManyRequests,
    #[error("503 unavailable")]
    Unavailable,
    #[error("400 bad request: {0}")]
    BadRequest(String),
}
impl Vendor {
    async fn submit(&self, order: Order) -> Result<Ack, VendorError> {
        todo!()
    }
}
```

Only `wrap` can classify, because only a wrapper knows the task's `T` and `E`
([controller.md](./controller.md#wrap-a-function-you-call-from-many-places)).

### Overclock a throughput controller up to an explicit maximum

```rust
use limitful::{ConfigError, DefaultOverclockPolicy, ThroughputController, ThroughputStrategy};
use std::time::Duration;

pub fn ingest_pace() -> Result<ThroughputController, ConfigError> {
    // Nominal 100/s (the builder number). The provider allows bursts to 150/s, so
    // the policy's maximum says so explicitly: 150/s is the absolute ceiling.
    let overclock = DefaultOverclockPolicy::builder(150)
        .enter_after(Duration::from_secs(30))
        .exit_after(Duration::from_secs(10))
        .cooldown(Duration::from_secs(300))
        .build()?;
    ThroughputController::builder(
        100,
        Duration::from_secs(1),
        ThroughputStrategy::SlidingWindow,
    )
    .max_queued(5_000)
    .adaptive(overclock)
    .build()
}
```

For a throughput controller, `nominal` defaults to `limit`, and only an
explicit `maximum` above it permits overclock
([ceiling or nominal](#ceiling-or-nominal-what-the-builder-number-means)).
Quota, cost, and queue bounds still win.

### Write your own policy as a pure function

```rust
use limitful::{AdaptiveCapacityPolicy, AdaptiveSample, CapacityProposal, CapacityReason, Safety};

#[derive(Clone, Default)]
pub struct Backoff {
    calm_samples: u32,
}

/// Halve on throttling; creep back up by one after five calm samples.
pub fn throttle_aware(previous: &Backoff, sample: &AdaptiveSample) -> (Backoff, CapacityProposal) {
    if matches!(sample.safety, Safety::Stale) {
        return (
            Backoff::default(),
            CapacityProposal::Nominal {
                reason: CapacityReason::StaleSignal,
            },
        );
    }
    if sample.outcomes.throttled > 0 || sample.outcomes.overloaded > 0 {
        let reduced = (sample.effective / 2).max(sample.minimum);
        return (
            Backoff::default(),
            CapacityProposal::Set {
                capacity: reduced,
                reason: CapacityReason::DownstreamThrottled,
            },
        );
    }
    let calm = previous.calm_samples + 1;
    if calm >= 5 && sample.effective < sample.nominal {
        (
            Backoff { calm_samples: 0 },
            CapacityProposal::Set {
                capacity: sample.effective + 1,
                reason: CapacityReason::Steady,
            },
        )
    } else {
        (
            Backoff { calm_samples: calm },
            CapacityProposal::Keep {
                reason: CapacityReason::Steady,
            },
        )
    }
}

pub fn policy() -> AdaptiveCapacityPolicy {
    AdaptiveCapacityPolicy::from_fn(Backoff::default(), throttle_aware).minimum(2)
}
```

This is the shape of the future congestion preset, which is accepted in
direction but not yet specified.

### Veto overclock with a downstream probe

```rust
use limitful::{ConfigError, DefaultOverclockPolicy, Probe, RateController, Safety};
use std::time::Duration;

pub fn guarded(db_pressure: Probe<f64>) -> Result<RateController, ConfigError> {
    let overclock = DefaultOverclockPolicy::builder(64)
        .nominal(48)
        .enter_after(Duration::from_secs(20))
        .exit_after(Duration::from_secs(5))
        .cooldown(Duration::from_secs(120))
        .safety(move || match db_pressure.snapshot().fresh_value() {
            Some(pressure) => Safety::Fresh {
                pressure: *pressure,
            }, // 0.0 healthy .. 1.0 saturated
            None => Safety::Stale,
        })
        .build()?;
    RateController::builder(64)
        .max_queued(2_000)
        .adaptive(overclock)
        .build()
}
```

## Options and defaults

| Option | Type | Default | Meaning |
| --- | --- | --- | --- |
| `adaptive(policy)` on a controller builder | `AdaptiveCapacityPolicy` | none — **off** | Opt-in only |
| `DefaultOverclockPolicy::builder(maximum)` | `usize` | **required** | Absolute maximum. `RateController`: must be ≤ `concurrency` (the ceiling). `ThroughputController`: must be ≥ nominal and may exceed `limit` ([table](#ceiling-or-nominal-what-the-builder-number-means)) |
| `nominal` | `usize` | `RateController`: `concurrency`; `ThroughputController`: `limit` | Normal effective capacity; must be ≤ `maximum` |
| `enter_after`, `exit_after`, `cooldown` | `Duration` | `Undecided` — **required at `build()`** ([open item](../../utilities/adaptive-capacity-policy.md#open-items)) | Dwell before entering, before exiting, and after exiting |
| `safety` | `Fn() -> Safety` | none (`Safety::Absent`: no veto) | Downstream pressure; `Stale` forces nominal |
| `AdaptiveCapacityPolicy::from_fn(initial, f)` | `S`, `Fn(&S, &AdaptiveSample) -> (S, CapacityProposal)` | — | Custom pure policy |
| `minimum` | `usize` | 1 | Lower clamp |
| `evaluate_every` | `Duration` | the owner's sampling interval (1 s) | Minimum evaluation interval |
| Dead band, stale threshold, hold time | — | `Undecided` | Not exposed until decided |
| Outcome classifier | `Controlled::classify` | none: failures are `TransientFailure` | Caller-owned classification |

## Errors and outcomes

```rust
use limitful::{ConfigError, DefaultOverclockPolicy, RateController};
use std::time::Duration;

pub fn misconfigured() -> String {
    let overclock = DefaultOverclockPolicy::builder(50) // 50 > concurrency 30
        .enter_after(Duration::from_secs(10))
        .exit_after(Duration::from_secs(5))
        .cooldown(Duration::from_secs(60))
        .build();
    let built = overclock.and_then(|policy| {
        RateController::builder(30)
            .max_queued(100)
            .adaptive(policy)
            .build()
    });
    match built {
        Ok(_) => "built".into(),
        Err(ConfigError::Invalid { option, reason }) => format!("{option}: {reason}"), // "adaptive.maximum: exceeds concurrency 30"
        Err(ConfigError::Missing { option }) => format!("missing {option}"),
        Err(other) => other.to_string(),
    }
}
```

At runtime a policy cannot fail a job: a panic or an invalid proposal returns
capacity to nominal and is reported as
`EffectiveConcurrencyChanged { reason: CapacityReason::PolicyFailed, .. }`;
every job keeps its own outcome unchanged.

## Cancellation and deadlines

Cancellation and timeouts are not capacity signals: a cancelled job is not
counted in `AdaptiveSample::outcomes`. Deadlines are unaffected by adaptation —
a lower effective capacity can make a `RateController` deadline expire in the
queue, never cause a submission-time rejection on a guess.

```rust
use limitful::{CancellationToken, Error, JobOptions, RateController, StartDeadline};
use std::time::Duration;

pub async fn bounded(
    limit: &RateController,
    svc: &Svc,
    gone: CancellationToken,
) -> Result<(), Error<SvcError>> {
    // Cancelling this job never lowers capacity for everyone else.
    let options = JobOptions::new()
        .deadline(StartDeadline::within(Duration::from_secs(1)))
        .cancellation(gone);
    limit.run_with(options, svc.call()).await
}

// --- application types assumed by this example ---
pub struct Svc;
#[derive(Debug, thiserror::Error)]
#[error("service error")]
pub struct SvcError;
impl Svc {
    async fn call(&self) -> Result<(), SvcError> {
        todo!()
    }
}
```

## Composition

Retry and adaptation share one vocabulary, `OutcomeClass`
([D-141](../../decisions.md#d-141-one-outcome-classification-vocabulary-is-shared-with-the-retry-predicate)),
so one function can classify for both:

```rust
use limitful::{Error, OutcomeClass, RateController, Retry};
use std::time::Duration;

fn class_of(error: &ApiError) -> OutcomeClass {
    match error {
        ApiError::RateLimited => OutcomeClass::Throttled,
        ApiError::Server => OutcomeClass::Overloaded,
        ApiError::Invalid => OutcomeClass::CallerError,
    }
}

pub async fn fetch(limit: &RateController, api: &Api, id: u64) -> Result<Item, Error<ApiError>> {
    let get = limit
        .wrap(|id: u64| api.get(id))
        .classify(|result: &Result<Item, ApiError>| match result {
            Ok(_) => OutcomeClass::Success,
            Err(error) => class_of(error), // feeds the adaptive policy
        });
    Retry::attempts(3)
        .delay(Duration::from_millis(200))
        .classify(|error| match error {
            Error::Task(error) => class_of(error), // decides retryability
            // QueueFull, a timeout, ...: worth another attempt. Cancelled and Closed
            // never reach this closure: they end the retry first (INV-5).
            _ => OutcomeClass::TransientFailure,
        })
        .run(|| get.call(id))
        .await
}

// --- application types assumed by this example ---
pub struct Api;
pub struct Item;
#[derive(Debug, thiserror::Error)]
pub enum ApiError {
    #[error("rate limited")]
    RateLimited,
    #[error("server error")]
    Server,
    #[error("invalid request")]
    Invalid,
}
impl Api {
    async fn get(&self, id: u64) -> Result<Item, ApiError> {
        todo!()
    }
}
```

Retryability and safe capacity movement stay separate decisions: a
`Throttled` failure is retried *and* reduces capacity; a `CallerError` does
neither.

## Observability

```rust
use limitful::{ControllerEvent, RateController};

pub fn watch_capacity(limit: &RateController) -> limitful::Subscription {
    limit.subscribe(|event| {
        if let ControllerEvent::EffectiveConcurrencyChanged {
            from, to, reason, ..
        } = event
        {
            // `reason` is a bounded enum: safe as a metric label.
            metrics::gauge!("search.effective_concurrency").set(*to as f64); // usize, like snapshot().effective_concurrency
            println!("capacity {from} -> {to} ({reason:?})");
        }
    })
}
```

`snapshot().effective_concurrency` (rate) and `snapshot().effective_limit`
(throughput) show the current value next to the configured one.

## Testing

A policy is a pure function, so the reducer from
[the recipe above](#write-your-own-policy-as-a-pure-function) is tested as
written — every branch, including stale safety — with no runtime and no clock:

```rust
use limitful::{AdaptiveSample, CapacityProposal, CapacityReason, OutcomeCounts, Safety};
use std::time::Duration;

// Copied unchanged from "Write your own policy as a pure function".
#[derive(Clone, Default)]
pub struct Backoff {
    calm_samples: u32,
}

pub fn throttle_aware(previous: &Backoff, sample: &AdaptiveSample) -> (Backoff, CapacityProposal) {
    if matches!(sample.safety, Safety::Stale) {
        return (
            Backoff::default(),
            CapacityProposal::Nominal {
                reason: CapacityReason::StaleSignal,
            },
        );
    }
    if sample.outcomes.throttled > 0 || sample.outcomes.overloaded > 0 {
        let reduced = (sample.effective / 2).max(sample.minimum);
        return (
            Backoff::default(),
            CapacityProposal::Set {
                capacity: reduced,
                reason: CapacityReason::DownstreamThrottled,
            },
        );
    }
    let calm = previous.calm_samples + 1;
    if calm >= 5 && sample.effective < sample.nominal {
        (
            Backoff { calm_samples: 0 },
            CapacityProposal::Set {
                capacity: sample.effective + 1,
                reason: CapacityReason::Steady,
            },
        )
    } else {
        (
            Backoff { calm_samples: calm },
            CapacityProposal::Keep {
                reason: CapacityReason::Steady,
            },
        )
    }
}

fn throttled(count: u64) -> OutcomeCounts {
    OutcomeCounts {
        throttled: count,
        ..OutcomeCounts::default()
    }
}

#[test]
fn stale_safety_returns_to_nominal_and_forgets_progress() {
    let now = tokio::time::Instant::now();
    // Throttled *and* stale: stale wins, because nothing may be trusted.
    let sample = AdaptiveSample::new(now, 20, 10, 30)
        .with_outcomes(throttled(3))
        .with_safety(Safety::Stale);
    let (state, proposal) = throttle_aware(&Backoff { calm_samples: 4 }, &sample);
    assert_eq!(
        proposal,
        CapacityProposal::Nominal {
            reason: CapacityReason::StaleSignal
        }
    );
    assert_eq!(state.calm_samples, 0);
}

#[test]
fn throttling_halves_capacity_but_not_below_the_minimum() {
    let now = tokio::time::Instant::now();
    let sample = AdaptiveSample::new(now, 20, 3, 30)
        .with_minimum(2)
        .with_outcomes(throttled(1));
    let (_, proposal) = throttle_aware(&Backoff::default(), &sample);
    assert_eq!(
        proposal,
        CapacityProposal::Set {
            capacity: 2,
            reason: CapacityReason::DownstreamThrottled
        }
    );
}

#[test]
fn five_calm_samples_creep_back_up_by_one() {
    let start = tokio::time::Instant::now();
    let mut state = Backoff::default();
    for second in 0..4 {
        let calm = AdaptiveSample::new(start + Duration::from_secs(second), 20, 10, 30);
        let (next, proposal) = throttle_aware(&state, &calm);
        assert!(matches!(proposal, CapacityProposal::Keep { .. }));
        state = next;
    }
    let fifth = AdaptiveSample::new(start + Duration::from_secs(4), 20, 10, 30);
    let (state, proposal) = throttle_aware(&state, &fifth);
    assert_eq!(
        proposal,
        CapacityProposal::Set {
            capacity: 11,
            reason: CapacityReason::Steady
        }
    );
    assert_eq!(state.calm_samples, 0);
}
```

Dwell and cooldown belong to the controller's clock, so they are tested end to
end with paused tokio time. Jobs gated on a `CancellationToken` keep the
controller saturated with real queued demand for exactly as long as the test
wants, and the events carry the virtual instant of every capacity change:

```rust
use limitful::{
    CancellationToken, ControllerEvent, DefaultOverclockPolicy, JobHandle, RateController,
};
use std::{convert::Infallible, time::Duration};
use tokio::{sync::mpsc, time::Instant};

/// Saturates the controller: 40 jobs for 20 nominal slots, all held until `release`.
fn saturate(limit: &RateController, release: &CancellationToken) -> Vec<JobHandle<(), Infallible>> {
    (0..40)
        .map(|_| {
            let release = release.clone();
            limit.spawn(async move {
                release.cancelled().await;
                Ok::<_, Infallible>(())
            })
        })
        .collect()
}

#[tokio::test(start_paused = true)]
async fn overclock_respects_dwell_exit_and_cooldown() -> anyhow::Result<()> {
    let overclock = DefaultOverclockPolicy::builder(30)
        .nominal(20)
        .enter_after(Duration::from_secs(10))
        .exit_after(Duration::from_secs(5))
        .cooldown(Duration::from_secs(60))
        .build()?;
    let (changes_tx, mut changes) = mpsc::unbounded_channel();
    let limit = RateController::builder(30)
        .max_queued(100)
        .adaptive(overclock)
        .on_event(move |event| {
            if let ControllerEvent::EffectiveConcurrencyChanged {
                to, occurred_at, ..
            } = event
            {
                changes_tx.send((*to, *occurred_at)).ok();
            }
        })
        .build()?;

    // 1. Sustained demand: no overclock before the 10 s dwell, then straight to the maximum.
    let busy_since = Instant::now();
    let first = CancellationToken::new();
    let jobs = saturate(&limit, &first);
    // Starting at nominal emits nothing, so the first event is the overclock itself.
    let (to, entered_at) = changes.recv().await.expect("overclock entered");
    assert_eq!(to, 30);
    assert!(entered_at - busy_since >= Duration::from_secs(10));

    // 2. Demand ends: back to nominal only after the 5 s exit dwell.
    first.cancel();
    for job in jobs {
        job.await?;
    }
    let idle_since = Instant::now();
    let (to, exited_at) = changes.recv().await.expect("overclock exited");
    assert_eq!(to, 20);
    assert!(exited_at - idle_since >= Duration::from_secs(5));

    // 3. Demand returns at once, but the 60 s cooldown blocks re-entry.
    let second = CancellationToken::new();
    let jobs = saturate(&limit, &second);
    let (to, reentered_at) = changes.recv().await.expect("overclock re-entered");
    assert_eq!(to, 30);
    assert!(reentered_at - exited_at >= Duration::from_secs(60));

    second.cancel();
    for job in jobs {
        job.await?;
    }
    Ok(())
}
```

Waiting on `changes.recv()` — not on a fixed `sleep` — makes the test wait for
the controller's decision, and paused time turns a 75-second scenario into a
few milliseconds of real time. Asserting `>=` on the virtual instants checks
the hysteresis without pinning the exact sampling tick the implementation uses.

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Rust | Decision |
| --- | --- | --- | --- | --- |
| Policy type | Pure function `(state, sample) => { state, proposal }` | Delegate / preset | `AdaptiveCapacityPolicy::from_fn(initial, Fn(&S, &AdaptiveSample) -> (S, CapacityProposal))` | [RS-016](./decisions.md#rs-016-which-effect-ts-ideas-translate-to-rust) |
| Preset | `createDefaultOverclockPolicy({ maximum, .. })` | `DefaultOverclockPolicy` | `DefaultOverclockPolicy::builder(maximum)…build()?` | [RS-004](./decisions.md#rs-004-how-are-utilities-constructed-and-validated) |
| Rate overclock example | 20 → 30 above `concurrency` (flagged by the TS review) | — | `nominal` below `concurrency`; `maximum ≤ concurrency` enforced at `build()` | — |
| Classification | `classify` in retry options | — | `Controlled::classify` and `Retry::classify`, one `OutcomeClass` | [RS-006](./decisions.md#rs-006-how-does-retry-compose-with-a-controller) |
