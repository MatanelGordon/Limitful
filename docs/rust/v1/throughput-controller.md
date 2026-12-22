# ThroughputController

`ThroughputController` limits how much work may **start** per period — "100
requests per second", "90,000 LLM tokens per minute". It does not limit how
many started jobs are still running; compose it with a
[`RateController`](./rate-controller.md) when you need both. Semantics:
[ThroughputController spec](../../utilities/throughput-controller.md).

## Quick start

```rust
use limitful::{ThroughputController, ThroughputStrategy};
use std::time::Duration;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // 100 starts per second. The strategy is explicit: there is no default strategy.
    let pace = ThroughputController::builder(
        100,
        Duration::from_secs(1),
        ThroughputStrategy::SlidingWindow,
    )
    .max_queued(500)
    .build()?;

    let client = reqwest::Client::new();
    // Build the request inside the async block: only its first poll is gated, so
    // nothing (not even reqwest's request setup) runs before a credit is spent.
    let response = pace
        .run(async {
            client
                .post("https://sms.example.com/send")
                .body("hello")
                .send()
                .await
        })
        .await?;
    println!("{}", response.status());
    Ok(())
}
```

## How it behaves

- `builder(limit, per, strategy)`: `limit` credits per `per`, spent by the
  selected strategy — `FixedWindow`, `SlidingWindow`, or `TokenBucket`
  ([D-178](../../decisions.md#d-178-throughputcontroller-ships-caller-selected-throughput-strategies)).
- A job spends its `cost` (default 1) **at launch**, atomically, and the credit
  is never refunded — the side effect may already have happened
  ([D-165](../../decisions.md#d-165-throughputcontroller-spends-time-credits-atomically-at-launch)).
- One timer for the earliest eligibility; credit math is lazy. A late timer
  delays a start; it never creates a catch-up burst
  ([D-166](../../decisions.md#d-166-throughputcontroller-uses-one-bounded-event-driven-scheduler)).
- Queue order is preserved: a cheap job does not overtake an expensive head.
- Eligibility that depends only on time is computable, so `estimated_start_at`
  returns a `Computed` estimate and deadline rejection at submission is sound.
  The exception is a quota that only a person or another system can refill: a
  `Quota::Manual` balance too small for the work ahead changes only through
  `adjust_quota`, so the estimate is `None` (unknown), never an invented
  instant, and a deadline is not rejected up front — it expires in the queue
  instead.
- `update` changes the configuration atomically, staged so that no job ever
  becomes eligible earlier than both the old and the new rules allow;
  `adjust_quota` changes only the quota balance, at once
  ([live changes](#follow-a-providers-limit-changes-at-runtime)).

## Recipes

### Stay under an LLM provider's tokens-per-minute budget

```rust
use limitful::{ConfigError, Error, JobOptions, ThroughputController, ThroughputStrategy};
use std::time::Duration;

/// How the provider documents its limit. Mirror it; do not approximate it.
pub enum ProviderLimit {
    /// "At most N tokens in any 60 seconds": a rolling-minute cap.
    RollingMinute,
    /// "N tokens per minute, refilled continuously, bursts up to `burst`".
    Bucket { burst: u32 },
}

pub struct Llm {
    tokens: ThroughputController,
    tokenizer: Tokenizer,
    client: LlmClient,
}

impl Llm {
    pub fn new(
        client: LlmClient,
        tokenizer: Tokenizer,
        limit: ProviderLimit,
    ) -> Result<Self, ConfigError> {
        let strategy = match limit {
            // A sliding window never admits more than 90,000 in any 60 s window.
            ProviderLimit::RollingMinute => ThroughputStrategy::SlidingWindow,
            // A bucket refills 1,500 tokens/s and lets 20,000 go at once. Start it empty,
            // so a restart cannot spend a fresh burst on top of the provider's own count.
            ProviderLimit::Bucket { burst } => {
                ThroughputStrategy::token_bucket(burst).with_initial_tokens(0)
            }
        };
        let tokens = ThroughputController::builder(90_000, Duration::from_secs(60), strategy)
            .name("llm-tokens")
            .max_queued(1_000)
            .build()?;
        Ok(Self {
            tokens,
            tokenizer,
            client,
        })
    }

    pub async fn complete(
        &self,
        prompt: &str,
        max_output_tokens: u32,
    ) -> Result<String, CompletionError> {
        // Count with the provider's tokenizer: a `len() / 4` guess is 0 for "hi" and
        // undercounts code. The cost is spent at launch and never refunded.
        let cost = u64::try_from(self.tokenizer.count(prompt))
            .ok()
            .and_then(|prompt_tokens| prompt_tokens.checked_add(u64::from(max_output_tokens)))
            .and_then(|total| u32::try_from(total).ok())
            .filter(|&total| total > 0)
            .ok_or(CompletionError::PromptTooLarge)?;
        // A cost above 90,000 can never start: run_with rejects it with InvalidJobOptions.
        let completion = self
            .tokens
            .run_with(
                JobOptions::new().cost(cost),
                self.client.complete(prompt, max_output_tokens),
            )
            .await?;
        Ok(completion)
    }
}

#[derive(Debug, thiserror::Error)]
pub enum CompletionError {
    #[error("prompt plus output budget does not fit a token count")]
    PromptTooLarge,
    #[error(transparent)]
    Limited(#[from] Error<LlmError>),
}

// --- application types assumed by this example ---
pub struct Tokenizer;
impl Tokenizer {
    fn count(&self, text: &str) -> usize {
        todo!()
    }
}
pub struct LlmClient;
#[derive(Debug, thiserror::Error)]
#[error("LLM API error")]
pub struct LlmError;
impl LlmClient {
    async fn complete(&self, prompt: &str, max_output_tokens: u32) -> Result<String, LlmError> {
        todo!()
    }
}
```

The two strategies are not interchangeable. Over any 60 seconds the bucket can
admit a full bucket **plus** a minute of refill — up to 110,000 tokens here —
which a provider enforcing a rolling-minute cap would reject. Use the bucket
only when the provider documents one, and set `with_initial_tokens` explicitly
either way: its default is `Undecided`, so `build()` requires it.

### A daily SMS quota with steady pacing

```rust
use limitful::{ConfigError, Pacing, Quota, ThroughputController, ThroughputStrategy};
use std::time::Duration;

pub fn sms_pace() -> Result<ThroughputController, ConfigError> {
    const DAY: Duration = Duration::from_secs(24 * 60 * 60);
    ThroughputController::builder(10, Duration::from_secs(1), ThroughputStrategy::FixedWindow)
        .pacing(Pacing::Smooth) // one start every 100 ms, not 10 at once
        // The carrier also wants 250 ms between messages: the stricter gate wins,
        // so starts are 250 ms apart (4/s) until the carrier relaxes it.
        .minimum_start_spacing(Duration::from_millis(250))
        // And at most 10,000 per day. Starts at 10,000; each day the balance is
        // replaced, so unused credit is discarded.
        .quota(Quota::Reset {
            capacity: 10_000,
            credits: 10_000,
            every: DAY,
        })
        .max_queued(5_000)
        .build()
}
```

Pacing and quota are independent gates; the stricter one wins for every
start. Quotas are enum variants with named fields, the Rust form of
TypeScript's tagged object:

| Variant | Starting balance | Replenished by |
| --- | --- | --- |
| `Quota::Reset { capacity, credits, every }` | `credits` | Replaced with `credits` every `every`, anchored at activation |
| `Quota::Refill { capacity, initial_credits, credits, every }` | `initial_credits` | `credits` added every `every`, capped at `capacity` |
| `Quota::Manual { capacity, initial_credits }` | `initial_credits` | Only `adjust_quota` |

### Prepaid credits you top up by hand

```rust
use limitful::{
    ConfigError, Quota, ThroughputController, ThroughputStrategy,
    throughput::{QuotaAdjustment, QuotaAdjustmentError},
};
use std::time::Duration;

pub fn prepaid_sms(balance_from_billing: u32) -> Result<ThroughputController, ConfigError> {
    ThroughputController::builder(10, Duration::from_secs(1), ThroughputStrategy::FixedWindow)
        .quota(Quota::Manual {
            capacity: 1_000_000,
            initial_credits: balance_from_billing,
        })
        .queue_wait_timeout(Duration::from_secs(60)) // with no credit, a queued send waits only so long
        .max_queued(5_000)
        .build()
}

pub async fn on_billing_event(
    pace: &ThroughputController,
    event: BillingEvent,
) -> Result<u32, BillingError> {
    let adjustment = match event {
        BillingEvent::Purchased { credits } => QuotaAdjustment::Add(credits), // capped at capacity
        BillingEvent::ChargedBack { credits } => QuotaAdjustment::Subtract(credits), // all or nothing
        BillingEvent::Reconciled { balance } => QuotaAdjustment::Set(balance),
    };
    // The await covers only taking the controller's state lock and, with a
    // synchronization scope, the backend round trip. The change is committed
    // before it returns, queued sends are woken, and a `QuotaAdjusted { balance }`
    // event is emitted; the new balance is returned.
    match pace.adjust_quota(adjustment).await {
        Ok(balance) => Ok(balance),
        // Nothing changed: fewer credits remain than the chargeback asks for.
        // `SubtractAtMost` would take what is left instead; finance decides which.
        Err(QuotaAdjustmentError::InsufficientBalance { balance }) => {
            Err(BillingError::Shortfall { balance })
        }
        Err(QuotaAdjustmentError::NoQuota) => Err(BillingError::NotPrepaid),
        Err(error) => Err(BillingError::Unavailable(error)), // for example, the controller is closed
    }
}

// --- application types assumed by this example ---
pub enum BillingEvent {
    Purchased { credits: u32 },
    ChargedBack { credits: u32 },
    Reconciled { balance: u32 },
}
#[derive(Debug, thiserror::Error)]
pub enum BillingError {
    #[error("chargeback exceeds the remaining {balance} credits")]
    Shortfall { balance: u32 },
    #[error("this controller has no quota to adjust")]
    NotPrepaid,
    #[error("quota unavailable: {0}")]
    Unavailable(QuotaAdjustmentError),
}
```

`adjust_quota` is a balance operation, not a configuration change: it neither
needs nor changes the configuration generation, concurrent adjustments apply
one after another, and an adjustment that races an `update` applies to
whichever quota is in force when it commits (`NoQuota` if the update removed
it). It never creates a negative balance or a balance above `capacity`, and it
never refunds a cost a started job already spent. Whether subtraction should
clamp or fail by default is open
([question 13](../../utilities/throughput-controller.md#unresolved-design-questions)),
so the caller picks: `Subtract` fails atomically, `SubtractAtMost` clamps at
zero.

While a manual balance cannot cover the next queued job, `estimated_start_at`
returns `None` and a `Shutdown::Drain` waits for credit that may never come —
bound it with `queue_wait_timeout`, as above, or call
`close(Shutdown::CancelPending)`, which also ends a drain already in progress
by cancelling what is still queued ([D-241](../../decisions.md#d-241-a-drain-may-escalate-to-cancel-pending-never-the-reverse)).

### Follow a provider's limit changes at runtime

```rust
use limitful::{
    ThroughputController, ThroughputStrategy, ThroughputUpdate, throughput::UpdateError,
};
use std::time::Duration;

/// The provider's response headers announced a new per-second limit.
pub async fn apply_new_limit(pace: &ThroughputController, per_second: u32) -> Result<(), String> {
    let seen = pace.snapshot().generation;
    let update = ThroughputUpdate::new(
        per_second,
        Duration::from_secs(1),
        ThroughputStrategy::SlidingWindow,
    )
    .expected_generation(seen); // optimistic: fail rather than overwrite someone else's newer update
    match pace.update(update).await {
        Ok(generation) => {
            println!("limit {per_second}/s is generation {generation}");
            Ok(())
        }
        // Another task applied an update after we read `seen`. Its configuration stays;
        // re-read the provider's limit before trying again.
        Err(UpdateError::StaleGeneration { current }) => {
            Err(format!("superseded by generation {current}"))
        }
        // Validated before anything changed: a 0 limit leaves the controller as it was.
        Err(UpdateError::Invalid { option, reason }) => Err(format!("rejected {option}: {reason}")),
        Err(other) => Err(other.to_string()), // for example, the controller is closed
    }
}
```

`update(ThroughputUpdate).await` returns `Result<u64, UpdateError>`: the new
configuration generation, or `StaleGeneration { current }`, `Invalid { option,
reason }`, or `Closed`, each of which leaves every setting unchanged.
`ThroughputUpdate::new(limit, per, strategy)` replaces the rate; the optional
`pacing`, `minimum_start_spacing`, `quota` (or `without_quota()`), and
`max_queued` replace those settings when set and keep the current ones when
not. Validation happens first, then one atomic swap; the update wakes the
scheduler immediately, but the new rules are **staged**, so no job becomes
eligible earlier than both the old committed starts and the new rules allow:

| What changed | When the new rule applies |
| --- | --- |
| `FixedWindow` limit or period | From the next window boundary. The current window keeps its allowance and committed count |
| `SlidingWindow` limit or period | From the update, against the trailing window that still contains every committed start. Until one old period has passed, a start must satisfy the old limit too, so a raise never acts retroactively |
| `TokenBucket` rate or capacity | From the update. The current token count is kept (clamped to a smaller capacity); refill continues at the new rate with no credit for time already elapsed |
| Strategy switch | As a window change: from the next boundary of the old strategy, never with a fresh full allowance |
| `pacing`, `minimum_start_spacing` | The next start is spaced by the stricter of the old and new spacing from the last committed start; later starts use the new spacing |
| `quota` | Replenishment rules and anchor from the next quota boundary; a smaller capacity clamps the balance at once |
| `max_queued` | At once. A smaller bound evicts nothing; new submissions fail until the depth falls below it |

An update never revokes a committed start, never creates retroactive credit,
and never evicts queued work. How paced debt reconciles with a changed period
in every case is still open
([question 14](../../utilities/throughput-controller.md#unresolved-design-questions));
the table is this proposal's conservative reading of the spec's "staged for the
next window" rule.

### Shed requests that would wait past the client's timeout

```rust
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
};
use limitful::{EstimateBasis, JobOptions, StartDeadline, ThroughputController};
use std::time::Duration;

pub async fn search(
    State(pace): State<ThroughputController>,
) -> Result<&'static str, (StatusCode, HeaderMap)> {
    // The estimate is advisory and may be stale by the time `run_with` submits.
    // The deadline below is the atomic form: if the start is provably later than
    // 2 s, `run_with` itself refuses with `DeadlineUnreachable`. The estimate only
    // adds a useful `Retry-After`.
    let options = JobOptions::new().deadline(StartDeadline::within(Duration::from_secs(2)));
    if let Some(estimate) = pace.estimated_start_at(&options) {
        if estimate.basis == EstimateBasis::Computed
            && estimate.starts_in() > Duration::from_secs(2)
        {
            // Round up: telling a client to retry after 2 s when the start is 2.9 s away
            // just earns a second 429.
            let wait = estimate.starts_in();
            let seconds = wait
                .as_secs()
                .saturating_add(u64::from(wait.subsec_nanos() > 0))
                .max(1);
            let mut headers = HeaderMap::new();
            headers.insert("retry-after", seconds.into());
            return Err((StatusCode::TOO_MANY_REQUESTS, headers));
        }
    }
    let result = pace
        .run_with(options, async {
            Ok::<_, std::convert::Infallible>("results")
        })
        .await;
    result.map_err(|_| (StatusCode::SERVICE_UNAVAILABLE, HeaderMap::new()))
}
```

## Options and defaults

| Option | Type | Default | Meaning |
| --- | --- | --- | --- |
| `limit` | `u32` (`builder` argument) | **required** | Credits per period: the **nominal** rate. Without a policy it is exact; an `adaptive` policy may raise the effective rate above it only up to the policy's explicit `maximum` ([ceiling or nominal](./adaptive-capacity-policy.md#ceiling-or-nominal-what-the-builder-number-means)) |
| `per` | `Duration` (`builder` argument) | **required** | The period |
| `strategy` | `ThroughputStrategy` (`builder` argument) | **required** — no default strategy | `FixedWindow`, `SlidingWindow`, `TokenBucket { capacity, initial_tokens }` |
| `max_queued` | `usize` | 1,024 ([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)) | Queue capacity |
| `overflow` | `Overflow` | `Reject` | Queue-full behavior |
| `pre_admission_timeout`, `queue_wait_timeout` | `Duration` | not configured | Stage timeouts |
| `execution_timeout` | `Duration` | none ([D-240](../../decisions.md#d-240-the-portable-default-queue-bound-is-1024-and-32-for-a-dynamic-groups-child)) | Drops running work |
| `pacing` | `Pacing` | `Pacing::Burst` (smoothing disabled) | `Smooth` spaces starts at `per / limit` |
| `minimum_start_spacing` | `Duration` | disabled | Minimum gap between two starts |
| `quota` | `Quota` | disabled | `Manual`, `Refill`, or `Reset` stored allowance ([table](#a-daily-sms-quota-with-steady-pacing)) |
| `adaptive` (after v1) | `AdaptiveCapacityPolicy` | off | May move effective throughput. `limit` is the nominal; the policy's `maximum` (≥ nominal, possibly above `limit`) is the absolute ceiling |
| `clock` | `impl Clock` | `TokioClock` | Monotonic time source |
| `synchronization` (v1.1) | `SynchronizationScope` | none | Global rate across instances |
| `name`, `on_event` | — | generated, none | Identity; listener from the first event. Runs synchronously on the admission hot path, outside locks: keep it cheap and hand slow work to a channel ([delivery](./observability.md#delivery-guarantees)) |
| Token-bucket `initial_tokens` | `u32`, via `token_bucket(capacity).with_initial_tokens(n)` | `Undecided` ([question 11](../../utilities/throughput-controller.md#unresolved-design-questions)) — **required at `build()`** for `TokenBucket` (`ConfigError::Missing { option: "initial_tokens" }`) | Tokens in the bucket at activation |

## Errors and outcomes

```rust
use limitful::{Error, JobOptions, StartDeadline, ThroughputController, TimeoutStage};
use std::time::Duration;

pub async fn send(
    pace: &ThroughputController,
    sms: &Sms,
    to: &str,
    segments: u32,
) -> Result<(), String> {
    let options = JobOptions::new()
        .cost(segments)
        .deadline(StartDeadline::within(Duration::from_secs(5)));
    match pace.run_with(options, sms.send(to)).await {
        Ok(()) => Ok(()),
        Err(Error::DeadlineUnreachable) => {
            Err("rate limit: cannot start within 5 s (rejected up front)".into())
        }
        Err(Error::InvalidJobOptions { reason }) => Err(format!("bad cost: {reason}")), // e.g. more than the quota can ever hold
        Err(Error::QueueFull) => Err("rate limit: queue full".into()),
        Err(Error::TimedOut {
            stage: TimeoutStage::QueueWait,
        }) => Err("rate limit: waited too long".into()),
        Err(Error::Task(error)) => Err(format!("provider failed after spending credit: {error}")),
        Err(other) => Err(other.to_string()),
    }
}

// --- application types assumed by this example ---
pub struct Sms;
#[derive(Debug, thiserror::Error)]
#[error("sms provider error")]
pub struct SmsError;
impl Sms {
    async fn send(&self, to: &str) -> Result<(), SmsError> {
        todo!()
    }
}
```

A cost larger than a configured quota can ever hold fails at submission with
`InvalidJobOptions`: accepting work that can never start would break the
queue's reliability guarantee.

## Cancellation and deadlines

Cancellation before launch spends nothing. After launch the credit is spent
whatever happens.

```rust
use limitful::{CancellationToken, Error, JobOptions, StartDeadline, ThroughputController};
use std::time::Duration;

pub async fn crawl(
    pace: &ThroughputController,
    client: &reqwest::Client,
    url: &str,
    stop: CancellationToken,
) -> Result<String, Error<reqwest::Error>> {
    let options = JobOptions::new()
        .deadline(StartDeadline::within(Duration::from_secs(30))) // rejected at once if provably later
        .cancellation(stop); // removed while queued; no credit spent
    pace.run_with(options, async {
        client.get(url).send().await?.text().await
    })
    .await
}
```

## Composition

```rust
use limitful::{
    ConfigError, Error, RateController, Retry, ThroughputController, ThroughputStrategy,
};
use std::time::Duration;

pub struct Geocoder {
    pace: ThroughputController,
    slots: RateController,
    retry: Retry<GeoError>,
}

impl Geocoder {
    pub fn new() -> Result<Self, ConfigError> {
        Ok(Self {
            pace: ThroughputController::builder(
                50,
                Duration::from_secs(1),
                ThroughputStrategy::SlidingWindow,
            )
            .max_queued(1_000)
            .build()?,
            slots: RateController::builder(10).max_queued(1_000).build()?,
            retry: Retry::attempts(4).delay(Duration::from_millis(250)),
        })
    }

    pub async fn geocode(&self, api: &GeoApi, address: &str) -> Result<Point, Error<GeoError>> {
        // retry ( throughput ( concurrency ( call ) ) ): every attempt spends its own credit
        // and takes its own slot; backoff holds neither.
        self.retry
            .run(|| async {
                self.pace
                    .run(self.slots.run(api.lookup(address)))
                    .await
                    .map_err(Error::flatten)
            })
            .await
    }
}

// --- application types assumed by this example ---
pub struct GeoApi;
pub struct Point;
#[derive(Debug, thiserror::Error)]
#[error("geocoder error")]
pub struct GeoError;
impl GeoApi {
    async fn lookup(&self, address: &str) -> Result<Point, GeoError> {
        todo!()
    }
}
```

Throughput outside concurrency means no slot is held while waiting for a
credit; the inner queue can still delay the real start slightly. Putting retry
inside `run` would let later attempts bypass the time gate.

## Observability

```rust
use limitful::{ControllerEvent, ThroughputController};

pub fn watch_credits(pace: &ThroughputController) -> limitful::Subscription {
    pace.subscribe(|event| match event {
        ControllerEvent::CreditsSpent {
            cost, remaining, ..
        } => {
            metrics::counter!("vendor.credits_spent").increment(u64::from(*cost));
            if let Some(remaining) = remaining {
                metrics::gauge!("vendor.quota_remaining").set(f64::from(*remaining));
            }
        }
        ControllerEvent::EligibilityDelayed {
            until, occurred_at, ..
        } => {
            metrics::histogram!("vendor.pacing_delay_seconds")
                .record((*until - *occurred_at).as_secs_f64());
        }
        ControllerEvent::ConfigurationUpdated { to_generation, .. } => {
            println!("limits now generation {to_generation}")
        }
        _ => {}
    })
}

pub fn log_state(pace: &ThroughputController) {
    let s = pace.snapshot();
    println!(
        "{}/{:?} via {:?}: {} credits now, next start in {:?}, {} queued, quota {:?}",
        s.effective_limit,
        s.per,
        s.strategy,
        s.credits_available,
        s.next_eligible_in,
        s.queued,
        s.quota_balance
    );
}
```

## Testing

```rust
use limitful::{ThroughputController, ThroughputStrategy};
use std::{convert::Infallible, time::Duration};
use tokio::time::Instant;

#[tokio::test(start_paused = true)]
async fn third_start_waits_for_the_next_window() -> anyhow::Result<()> {
    let pace =
        ThroughputController::builder(2, Duration::from_secs(1), ThroughputStrategy::FixedWindow)
            .max_queued(10)
            .build()?;
    let t0 = Instant::now();

    let starts = futures::future::join_all(
        (0..3).map(|_| pace.run(async { Ok::<_, Infallible>(Instant::now()) })),
    )
    .await;
    let starts: Vec<Instant> = starts.into_iter().collect::<Result<_, _>>()?;

    assert!(starts[0] - t0 < Duration::from_millis(1));
    assert!(starts[1] - t0 < Duration::from_millis(1));
    assert_eq!(starts[2] - t0, Duration::from_secs(1)); // virtual time: exact, and instant to run
    Ok(())
}
```

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Rust | Decision |
| --- | --- | --- | --- | --- |
| Create | `createThroughputController({ limit, per, strategy, maxQueued })` | `ThroughputController.Create(fn, options)` | `ThroughputController::builder(limit, per, strategy)` | [RS-004](./decisions.md#rs-004-how-are-utilities-constructed-and-validated) |
| Smoothing | `smooth: true` | `Smooth = true` | `pacing(Pacing::Smooth)` | [RS-004](./decisions.md#rs-004-how-are-utilities-constructed-and-validated) |
| Strategy | Tagged object | Strategy type | `ThroughputStrategy` enum | — |
| Update | `update(next)` → `Outcome` | — | `update(ThroughputUpdate).await` → `Result<u64 /* generation */, UpdateError>` | [RS-005](./decisions.md#rs-005-how-are-outcomes-and-errors-represented) |
| Quota | Tagged object with `initialCredits` | — | `Quota::{Manual, Refill, Reset}` with named fields, including `initial_credits` | [RS-004](./decisions.md#rs-004-how-are-utilities-constructed-and-validated) |
| Quota adjustment | `adjustQuota(adjustment)` → `Outcome` | — | `adjust_quota(QuotaAdjustment).await` → `Result<u32 /* balance */, QuotaAdjustmentError>` | [RS-005](./decisions.md#rs-005-how-are-outcomes-and-errors-represented) |
| Estimate | `estimateStart` → `now \| at \| unknown` | `EstimatedStartAt` | `estimated_start_at` → `Option<StartEstimate>`; `None` when a manual quota gates the start | — |
