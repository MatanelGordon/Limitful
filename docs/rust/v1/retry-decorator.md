# Retry (RetryDecorator)

Retry an operation a bounded number of times, with backoff, **outside** any
controller — so every attempt re-enters admission and no slot is held while
waiting. In Rust the RetryDecorator is a reusable policy value, `Retry<E>`,
that runs a closure ([RS-006](./decisions.md#rs-006-how-does-retry-compose-with-a-controller)).
Fire-and-forget retry is the separate [`DeferredRetryQueue`](#fire-and-forget-webhooks-with-deferredretryqueue).
Semantics: [RetryDecorator spec](../../utilities/retry-decorator.md).

## Quick start

```rust
use limitful::{Error, RateController, Retry};
use std::time::Duration;

pub async fn fetch_profile(
    limit: &RateController,
    client: &reqwest::Client,
    url: &str,
) -> Result<String, Error<reqwest::Error>> {
    Retry::attempts(3) // at most 3 executions in total, the first one included
        .delay(Duration::from_millis(100))
        .run(|| {
            limit.run(async {
                client
                    .get(url)
                    .send()
                    .await?
                    .error_for_status()?
                    .text()
                    .await
            })
        })
        .await
}

// Without a controller, lift your error into Limitful's with `Error::Task`.
pub async fn fetch_plain(
    client: &reqwest::Client,
    url: &str,
) -> Result<String, Error<reqwest::Error>> {
    Retry::attempts(3)
        .delay(Duration::from_millis(100))
        .run(|| async { download(client, url).await.map_err(Error::Task) })
        .await
}

async fn download(client: &reqwest::Client, url: &str) -> Result<String, reqwest::Error> {
    client
        .get(url)
        .send()
        .await?
        .error_for_status()?
        .text()
        .await
}
```

A GET is safe to repeat. For anything that changes state, send a stable
idempotency key and classify which failures may repeat
([Cancellation and deadlines](#cancellation-and-deadlines)).

## How it behaves

- `attempts` counts **every** execution, including the first; `attempts(1)`
  means no retry ([D-010](../../decisions.md#d-010-the-retry-budget-is-named-attempts-and-includes-the-initial-execution)).
  There is no `retries` option anywhere.
- `Retry::attempts(n)` returns `limitful::retry::NeedsDelay<E>`, which has only
  `delay`, `backoff`, and `backoff_schedule`. Each returns the runnable
  `Retry<E>`; every other option chains after it. `Retry::attempts(3).run(..)`
  does not compile, because the default delay is `Undecided`.
- Without `classify`, every failure is retried
  ([D-011](../../decisions.md#d-011-retrydecorator-retries-every-ordinary-failure-by-default)) —
  except `Error::Cancelled` and `Error::Closed`, which are terminal before any
  classifier runs and can never be overridden (INV-5).
- The closure creates a fresh future per attempt, so each attempt is a new
  `run`: it re-enters admission and the backoff holds no slot (INV-6,
  [D-015](../../decisions.md#d-015-awaited-retries-re-enter-normal-admission)).
  That is why `Retry::run` takes a **closure** while `controller.run` takes a
  **future**: a future runs to completion once, so a retry needs a way to make
  a new one for every attempt. Passing a future gives "expected closure, found
  future"; wrap it as `|| limit.run(..)`.
- **Name `E` when nothing else does.** `Retry<E>` learns its error type from
  the closure you pass to `run`, which comes last. A `classify` or `backoff`
  that only *matches* `Error::Task(MyError::Variant)` names the type itself,
  but one that calls a method on the error (`e.status()`), or a policy stored
  in a field before use, needs it spelled out —
  `Retry::<reqwest::Error>::attempts(3)` — or rustc reports E0282, "type
  annotations needed" ([recipe](#classify-http-errors-by-status-name-the-error-type)).
- **Cancellation** is a per-call `JobOptions` token passed to
  `policy.run_with(options, |attempt| ..)`. It interrupts a backoff at once
  (the result is `Error::Cancelled { stage: PreAdmission }`), is checked before
  every re-entry, and travels into each attempt through
  `attempt.job_options()`: a queued attempt is withdrawn, and a running attempt
  finishes before the cancellation is reported (D-182,
  [D-012](../../decisions.md#d-012-cancellation-is-terminal-during-retry)).
- **Dropping** the retry future instead (`select!`, `tokio::time::timeout`,
  `CancellationToken::run_until_cancelled`) ends a backoff at once, withdraws a
  queued attempt, and stops polling a running one. A request that attempt
  already sent may still complete on the server, so keep the drop pattern for
  cancellation-safe work such as a GET.
- When attempts run out, the result is `Error::RetryExhausted { errors }` with
  **every** attempt's error in order ([D-017](../../decisions.md#d-017-exhausted-retries-surface-an-aggregated-error)).
  A failure the classifier declines to retry is returned as-is.
- The classifier speaks the shared `OutcomeClass` vocabulary: `Throttled`,
  `Overloaded`, and `TransientFailure` retry; `CallerError` and `Ignore` stop
  ([D-141](../../decisions.md#d-141-one-outcome-classification-vocabulary-is-shared-with-the-retry-predicate)).

## Recipes

### Honor `Retry-After` and never retry caller errors

```rust
use limitful::{Error, OutcomeClass, RateController, Retry};
use std::time::Duration;

pub async fn charge(
    limit: &RateController,
    psp: &Psp,
    payment: &Payment,
) -> Result<Charge, Error<PspError>> {
    Retry::attempts(5)
        .backoff(|ctx| match ctx.error {
            Error::Task(PspError::RateLimited { retry_after }) => *retry_after, // the server said when
            _ => Duration::from_millis(100) * 2u32.pow(ctx.attempt - 1), // 100, 200, 400, 800 ms
        })
        .classify(|error| match error {
            Error::Task(PspError::RateLimited { .. }) => OutcomeClass::Throttled,
            Error::Task(PspError::Unavailable) | Error::QueueFull => OutcomeClass::TransientFailure,
            _ => OutcomeClass::CallerError, // a bad request, or an outcome we cannot judge: stop
        })
        // The same key on every attempt: the provider charges once however often it is sent.
        .run(|| limit.run(psp.charge(payment, &payment.idempotency_key)))
        .await
}

// --- application types assumed by this example ---
pub struct Psp;
pub struct Payment {
    pub idempotency_key: String,
}
pub struct Charge;
#[derive(Debug, thiserror::Error)]
pub enum PspError {
    #[error("rate limited")]
    RateLimited { retry_after: Duration },
    #[error("invalid request: {0}")]
    Invalid(String),
    #[error("provider unavailable")]
    Unavailable,
}
impl Psp {
    async fn charge(&self, payment: &Payment, idempotency_key: &str) -> Result<Charge, PspError> {
        todo!()
    }
}
```

### Classify HTTP errors by status: name the error type

```rust
use limitful::{Error, OutcomeClass, RateController, Retry};
use reqwest::StatusCode;
use std::time::Duration;

pub async fn get_invoice(
    limit: &RateController,
    client: &reqwest::Client,
    url: &str,
) -> Result<String, Error<reqwest::Error>> {
    // `classify` calls `status()` on the error before anything else has fixed `E`,
    // so the turbofish names it; without it rustc stops with E0282.
    let policy = Retry::<reqwest::Error>::attempts(3)
        .delay(Duration::from_millis(200))
        .classify(|error| match error {
            Error::Task(e) if e.status() == Some(StatusCode::TOO_MANY_REQUESTS) => {
                OutcomeClass::Throttled
            }
            Error::Task(e) if e.status().is_some_and(|s| s.is_client_error()) => {
                OutcomeClass::CallerError // 4xx: this request will never succeed
            }
            _ => OutcomeClass::TransientFailure,
        });
    // A GET is safe to repeat.
    policy
        .run(|| {
            limit.run(async {
                client
                    .get(url)
                    .send()
                    .await?
                    .error_for_status()?
                    .text()
                    .await
            })
        })
        .await
}
```

A policy kept in a struct field (`retry: Retry<reqwest::Error>`) is named by
the field's type, so only free-standing policies need the turbofish.

### Exponential backoff with jitter from backon

```rust
use backon::{BackoffBuilder, ExponentialBuilder};
use limitful::{Error, Retry, ThroughputController};
use std::time::Duration;

pub async fn put_object(
    pace: &ThroughputController,
    s3: &ObjectStore,
    key: &str,
    body: &[u8],
) -> Result<(), Error<StoreError>> {
    // backon's builder produces an Iterator<Item = Duration>: no adapter crate needed.
    let policy = Retry::attempts(6).backoff_schedule(|| {
        ExponentialBuilder::default()
            .with_min_delay(Duration::from_millis(50))
            .with_max_delay(Duration::from_secs(5))
            .with_jitter()
            .build()
    });
    // A PUT to the same key overwrites: repeating it cannot duplicate the object.
    policy.run(|| pace.run(s3.put(key, body))).await
}

// --- application types assumed by this example ---
pub struct ObjectStore;
#[derive(Debug, thiserror::Error)]
#[error("object store error")]
pub struct StoreError;
impl ObjectStore {
    async fn put(&self, key: &str, body: &[u8]) -> Result<(), StoreError> {
        todo!()
    }
}
```

If the schedule ends before the attempts do, retrying stops there and the
error is `RetryExhausted`.

### Retry counts that come from configuration

```rust
use limitful::{ConfigError, Retry};
use std::time::Duration;

pub struct Settings {
    pub crm_attempts: u32, // read from a file: 0 is possible
}

pub fn crm_retry(settings: &Settings) -> Result<Retry<CrmError>, ConfigError> {
    // `attempts(0)` panics like `slice::chunks(0)`; `try_attempts` reports it instead.
    Ok(Retry::try_attempts(settings.crm_attempts)?.delay(Duration::from_millis(250)))
}

// --- application types assumed by this example ---
#[derive(Debug, thiserror::Error)]
#[error("crm error")]
pub struct CrmError;
```

### Let retries jump the queue — sometimes

```rust
use limitful::{Error, JobOptions, RateController, Retry, RetryPriority};
use std::time::Duration;

pub async fn sync_account(
    limit: &RateController,
    crm: &Crm,
    account: u64,
) -> Result<(), Error<CrmError>> {
    Retry::attempts(4)
        .delay(Duration::from_millis(250))
        .retry_priority(RetryPriority::Probabilistic(0.25)) // a quarter of repeat attempts go ahead of new work
        .run_with(
            JobOptions::new().id(format!("crm-sync-{account}")),
            |attempt| limit.run_with(attempt.job_options(), crm.sync(account)),
        )
        .await
}

// --- application types assumed by this example ---
pub struct Crm;
#[derive(Debug, thiserror::Error)]
#[error("crm error")]
pub struct CrmError;
impl Crm {
    async fn sync(&self, account: u64) -> Result<(), CrmError> {
        todo!()
    }
}
```

`attempt.job_options()` is the caller's options plus the priority the mode
chose for that attempt ([D-016](../../decisions.md#d-016-retry-scheduling-priority-is-configurable)).
Whether these modes later collapse into `JobOptions::priority` is an open item.

### Fire-and-forget webhooks with `DeferredRetryQueue`

```rust
use limitful::{
    DeferredRetryQueue, Error, JobId, OutcomeClass, RateController, Shutdown,
    retry::DeferredRetryEvent,
};
use std::time::Duration;
use tokio::sync::mpsc;

#[derive(Clone)]
pub struct Webhook {
    pub delivery_id: String, // stable across attempts: the receiver deduplicates on it
    pub url: String,
    pub body: String,
}

/// What the outbox learns about one accepted delivery. Owned, so it can cross a channel.
pub struct Delivered {
    pub job_id: JobId,
    pub outcome: Result<(), String>,
}

pub fn webhook_queue(
    limit: RateController,
    client: reqwest::Client,
    outcomes: mpsc::UnboundedSender<Delivered>,
) -> Result<DeferredRetryQueue<Webhook, reqwest::Error>, limitful::ConfigError> {
    DeferredRetryQueue::builder(move |hook: Webhook| {
        let (limit, client) = (limit.clone(), client.clone());
        async move {
            limit
                .run(async {
                    client
                        .post(&hook.url)
                        .header("Idempotency-Key", &hook.delivery_id)
                        .body(hook.body.clone())
                        .send()
                        .await?
                        .error_for_status()
                        .map(drop)
                })
                .await
        }
    })
    .attempts(8) // the first one included
    .max_queued(10_000) // accepted, unfinished deliveries: waiting, running, or between attempts
    .backoff(|ctx| Duration::from_secs(1) * 2u32.pow(ctx.attempt.min(8)))
    .classify(|error| match error {
        Error::Task(e) if e.status() == Some(reqwest::StatusCode::TOO_MANY_REQUESTS) => {
            OutcomeClass::Throttled
        }
        Error::Task(e) if e.status().is_some_and(|s| s.is_client_error()) => {
            OutcomeClass::CallerError
        } // the receiver refused this payload
        _ => OutcomeClass::TransientFailure,
    })
    // Registered on the builder, so it sees every accepted delivery from the first.
    .on_event(move |event| {
        if let DeferredRetryEvent::Finished {
            job_id, outcome, ..
        } = event
        {
            // The event borrows the error: copy what you need before it leaves the callback.
            let delivered = Delivered {
                job_id: job_id.clone(),
                outcome: outcome.map_err(|e| e.to_string()),
            };
            if outcomes.send(delivered).is_err() {
                eprintln!("outbox consumer is gone; outcome of {job_id} not recorded");
            }
        }
    })
    .build()
}

/// Called by the outbox poller. A refusal goes back to it, so the row stays and is offered again.
pub fn on_order_paid(
    queue: &DeferredRetryQueue<Webhook, reqwest::Error>,
    hook: Webhook,
) -> Result<JobId, Error<reqwest::Error>> {
    // Ok: ownership accepted; the outcome arrives later as a Finished event.
    // Err(QueueFull) or Err(Closed): not accepted, nothing will be sent.
    queue.submit(hook)
}

pub async fn shutdown(queue: &DeferredRetryQueue<Webhook, reqwest::Error>) {
    queue.close(Shutdown::Drain); // no new deliveries; delayed ones still run when due
    queue.closed().await; // resolves after the last Finished event was delivered
}
```

How the queue keeps its promises:

- **What `max_queued` counts:** every accepted delivery that has not finished —
  waiting for its first attempt, running, or delayed between attempts. When it
  is full, `submit` returns `Err(QueueFull)`; after `close`, `Err(Closed)`.
  `submit` is synchronous: `Ok(job_id)` means ownership was accepted.
- **When the driver starts:** `build()` starts nothing. The first `submit`
  spawns the queue's driver task on the current tokio runtime (it panics outside
  one, like `tokio::spawn`). One timer serves the earliest due attempt.
- **Every accepted id ends in exactly one `Finished` event**, success or
  failure, through shutdown ([INV-1](../../architecture.md#invariants)).
  `on_event` on the builder sees all of them; `subscribe` later sees only what
  follows it. The channel above is unbounded on purpose: dropping a `Finished`
  would lose an outcome, and there is at most one per accepted delivery.
- **Without a listener**, outcomes are only counted in `snapshot()`
  (`succeeded`, `failed`, `cancelled`); which delivery failed is lost. Register
  one whenever the outcome matters.
- **Shutdown:** `Drain` refuses new deliveries and runs delayed attempts at
  their due time. `CancelPending` attempts nothing further: a delivery that is
  waiting or delayed finishes with `Err(Cancelled { stage: Queued })`, and a
  running attempt finishes and its result is final (a failure is not retried).

The queue lives in memory: jobs do not survive a restart
([INV-14](../../architecture.md#invariants)). For restart-safe delivery, put
`Retry` inside a durable job system's worker.

## Options and defaults

| Option | Type | Default | When omitted | Meaning |
| --- | --- | --- | --- | --- |
| `attempts` | `u32` (`Retry::attempts` / `Retry::try_attempts` argument) | `Undecided` ([open item](../../utilities/retry-decorator.md#open-items)) | Cannot be omitted. `attempts(0)` panics; `try_attempts(0)` returns `ConfigError::Invalid` | Total executions including the first |
| `delay` / `backoff` / `backoff_schedule` | `Duration` / `Fn(&RetryContext<E>) -> Duration` / `Fn() -> impl Iterator<Item = Duration>` | `Undecided` | Cannot be omitted: only these turn `NeedsDelay<E>` into `Retry<E>` | Wait before each retry |
| `classify` | `Fn(&Error<E>) -> OutcomeClass` | retry every failure | Every failure except `Cancelled`/`Closed` retries | Which failures retry |
| `retry_priority` | `RetryPriority` (`Debug + Clone + Copy + PartialEq`) | `Undecided` | No retry boost: each attempt uses exactly the options your closure passes | `Full`, `None`, `Probabilistic(p)` |
| `random` | `Fn() -> f64` | thread-local RNG | Thread-local RNG | Jitter and probabilistic priority; inject for tests |
| `clock` | `impl Clock` | `TokioClock` | Paused tokio time controls backoff | Backoff timer |
| `on_event` | `Fn(&RetryEvent<'_, E>)` | none | No hook runs | Per-attempt hook: attempt, error, class, elapsed, next delay. Runs synchronously inside the retry loop, before the next attempt: keep it cheap and hand slow work to a channel |
| Per-call options | `JobOptions` (`run_with` argument) | `JobOptions::new()` (`run`) | No cancellation; attempts carry no id or deadline | Token interrupts backoff; copied into every `attempt.job_options()` |
| Slot during backoff | — | released, not configurable | — | INV-6 |
| `DeferredRetryQueue::builder(task)` | `Fn(I) -> Fut` | **required** | — | The delivery; `I: Clone` (re-sent per attempt) |
| `DeferredRetryQueue::attempts` | `u32` | `Undecided` | `build()` returns `ConfigError::Missing`; `attempts(0)` returns `ConfigError::Invalid` | Total executions per item, the first included |
| `DeferredRetryQueue::max_queued` | `usize` | `Undecided` | `build()` returns `ConfigError::Missing` | Accepted, unfinished deliveries |
| `DeferredRetryQueue::backoff` | `Fn(&RetryContext<E>) -> Duration` | `Undecided` | `build()` returns `ConfigError::Missing` | Wait before each retry |
| `DeferredRetryQueue::classify`, `clock` | as above | as above | as above | As for `Retry` |
| `DeferredRetryQueue::on_event` | `Fn(&DeferredRetryEvent<'_, E>)` | none | Outcomes are only counted | The outcome channel. Runs synchronously on the queue's driver task: keep it cheap and hand slow work to a channel, as the recipe does |

A `Retry<E>` is immutable once built; `clone()` it to share it, and build a
new one to change it.

## Errors and outcomes

```rust
use limitful::{Error, RateController, Retry};
use std::time::Duration;

pub async fn refresh_token(limit: &RateController, idp: &Idp) -> anyhow::Result<Token> {
    let result = Retry::attempts(3)
        .delay(Duration::from_millis(50))
        .run(|| limit.run(idp.refresh()))
        .await;
    match result {
        Ok(token) => Ok(token),
        Err(Error::RetryExhausted { errors }) => {
            for (attempt, error) in errors.iter().enumerate() {
                eprintln!("attempt {}: {error}", attempt + 1);
            }
            anyhow::bail!(
                "identity provider unavailable after {} attempts",
                errors.len()
            )
        }
        Err(Error::Cancelled { stage }) => anyhow::bail!("cancelled during {stage:?}; not retried"),
        Err(Error::Closed) => anyhow::bail!("shutting down; not retried"),
        Err(other) => Err(other.into()), // a failure classify declined to retry
    }
}

// --- application types assumed by this example ---
pub struct Idp;
pub struct Token;
#[derive(Debug, thiserror::Error)]
#[error("identity provider error")]
pub struct IdpError;
impl Idp {
    async fn refresh(&self) -> Result<Token, IdpError> {
        todo!()
    }
}
```

`RetryExhausted` does not prove anything ran: every attempt can be a
`QueueFull`. Inspect `errors` to see what each attempt actually got.

## Cancellation and deadlines

Writes need three things a GET does not: cancellation that does not tear a
running write in half, a classifier that repeats only what is safe to repeat,
and a stable idempotency key. Outcomes where a write may or may not have
happened are labelled for reconciliation, not reported as failures.

```rust
use limitful::{
    CancelStage, CancellationToken, Error, JobOptions, OutcomeClass, RateController, Retry,
    StartDeadline, TimeoutStage,
};
use std::time::Duration;
use tokio::time::Instant;

pub enum Stored {
    Yes,
    No(String),
    /// An attempt started and its reply was lost: check the store before writing again.
    Unknown(String),
}

pub async fn store_invoice_pdf(
    limit: &RateController,
    store: &Store,
    pdf: &InvoicePdf,
    shutdown: CancellationToken,
) -> Stored {
    let policy = Retry::attempts(5)
        .delay(Duration::from_secs(1))
        .classify(|error| match error {
            // Safe to repeat because the object key never changes between attempts.
            Error::Task(StoreError::Unavailable)
            | Error::QueueFull
            | Error::TimedOut {
                stage: TimeoutStage::Execution,
            } => OutcomeClass::TransientFailure,
            _ => OutcomeClass::CallerError, // anything else: stop and report it
        });
    let options = JobOptions::new()
        .id(format!("invoice-pdf-{}", pdf.number))
        .deadline(StartDeadline::at(Instant::now() + Duration::from_secs(30))) // no attempt starts after 30 s
        .cancellation(shutdown); // ends a backoff at once; a running PUT finishes first
    let result = policy
        .run_with(options, |attempt| {
            limit.run_with(
                attempt.job_options(),
                store.put(&pdf.object_key, &pdf.bytes),
            )
        })
        .await;
    match result {
        Ok(()) => Stored::Yes,
        Err(error) if write_may_have_happened(&error) => {
            Stored::Unknown(format!("{error}; reconcile {}", pdf.object_key))
        }
        Err(error) => Stored::No(error.to_string()),
    }
}

/// True when some attempt started and its result never reached us.
fn write_may_have_happened(error: &Error<StoreError>) -> bool {
    match error {
        Error::Cancelled {
            stage: CancelStage::Executing,
        }
        | Error::TimedOut {
            stage: TimeoutStage::Execution,
        } => true,
        Error::RetryExhausted { errors } => errors.iter().any(write_may_have_happened),
        _ => false,
    }
}

// --- application types assumed by this example ---
pub struct Store;
pub struct InvoicePdf {
    pub number: u64,
    pub object_key: String,
    pub bytes: Vec<u8>,
}
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    #[error("store unavailable")]
    Unavailable,
    #[error("rejected: {0}")]
    Rejected(String),
}
impl Store {
    async fn put(&self, key: &str, bytes: &[u8]) -> Result<(), StoreError> {
        todo!()
    }
}
```

- The token in `run_with`'s options is checked before every attempt and
  interrupts a backoff at once (`Cancelled { stage: PreAdmission }`). Copied
  into each attempt, it withdraws a queued attempt (`Queued`) and lets a running
  one finish before reporting `Cancelled { stage: Executing }` — the PUT is
  never dropped half-way, but its result is discarded, hence `Unknown`.
- `StartDeadline::at(instant)` is one absolute budget: copied into every
  attempt, it stops any attempt from *starting* after it.
  `StartDeadline::within(d)` is resolved when each attempt is submitted, so it
  bounds each attempt's queue wait separately and restarts per attempt.
  Limitful does not shorten a backoff to meet a deadline.
- A hard bound on the whole operation, running attempts included, is
  `tokio::time::timeout(d, policy.run(..))`. It drops the operation, which is
  right for a GET and wrong for this PUT.

## Composition

```rust
use limitful::{AsyncAccumulator, Batch, ConfigError, Error, RateController, Retry};
use std::time::Duration;

// Recommended: retry ( controller ( call ) ).
pub async fn get_price(
    limit: &RateController,
    api: &Prices,
    sku: &str,
) -> Result<u64, Error<PriceError>> {
    Retry::attempts(3)
        .delay(Duration::from_millis(100))
        .run(|| limit.run(api.price(sku)))
        .await
}

// Retry one caller's item: wrap `submit`. The item may land in a different batch next time.
pub async fn get_price_batched(
    loader: &AsyncAccumulator<String, u64, PriceError>,
    sku: &str,
) -> Result<u64, Error<PriceError>> {
    Retry::attempts(3)
        .delay(Duration::from_millis(100))
        .run(|| loader.submit(sku.to_owned()))
        .await
}

// Retry a whole batch: inside the batch function, around the downstream permit.
pub fn loader(
    api: Prices,
    pricing_api: RateController,
) -> Result<AsyncAccumulator<String, u64, PriceError>, ConfigError> {
    AsyncAccumulator::builder(move |skus: Batch<String>| {
        let (api, pricing_api) = (api.clone(), pricing_api.clone());
        async move {
            let skus = skus.into_vec();
            let retry = Retry::attempts(2).delay(Duration::from_millis(50));
            // Each attempt takes one pricing-API permit and returns it before the backoff (INV-6).
            match retry.run(|| pricing_api.run(api.prices(&skus))).await {
                Ok(prices) => Ok(prices),
                Err(Error::Task(error)) => Err(error),
                Err(other) => Err(PriceError::NotPriced(other.to_string())), // admission failures, exhausted attempts
            }
        }
    })
    .max_batch_size(100)
    .accumulation_interval(Duration::from_millis(10))
    .max_queued(10_000)
    .max_concurrent_batches(2) // batching slots: held by a batch from start to finish, backoff included
    .build() // no `.controller(pricing_api)`: it would hold one permit across every attempt and backoff
}

// --- application types assumed by this example ---
#[derive(Clone)]
pub struct Prices;
#[derive(Debug, Clone, thiserror::Error)]
pub enum PriceError {
    #[error("pricing unavailable")]
    Unavailable,
    #[error("not priced: {0}")]
    NotPriced(String),
}
impl Prices {
    async fn price(&self, sku: &str) -> Result<u64, PriceError> {
        todo!()
    }
    async fn prices(&self, skus: &[String]) -> Result<Vec<Result<u64, PriceError>>, PriceError> {
        todo!()
    }
}
```

A **batching slot** (`max_concurrent_batches`) is the accumulator's own
pipeline depth: a batch holds it until the batch function returns, retries
included, because the batch is still running. A **downstream permit**
(`pricing_api`, shared with every other caller of that API) must be free during
a backoff, so it is taken per attempt inside the retry.

Two counterexamples, both of which hold one permit across every attempt and
every backoff (INV-6):

- `limit.run(async { policy.run(..).await })` — the retry runs inside one job.
- `.controller(pricing_api)` on the accumulator **plus** a retry inside its
  batch function — the controller encloses the whole batch function. Use
  `.controller(..)` only when the batch function does not retry
  ([async-accumulator.md](./async-accumulator.md#share-a-database-budget-between-batches-and-ordinary-queries)).

## Observability

```rust
use limitful::{Error, OutcomeClass, RateController, Retry, RetryEvent};
use std::{
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::mpsc;

/// An owned copy of what a hook saw. `RetryEvent<'_, E>` borrows the attempt's error,
/// so it cannot leave the callback; this can.
#[derive(Debug)]
pub enum RetryNote {
    AttemptFailed {
        attempt: u32,
        class: OutcomeClass,
        next_delay: Option<Duration>,
        error: String,
    },
    Exhausted {
        attempts: u32,
        elapsed: Duration,
    },
}

pub fn instrumented(notes: mpsc::Sender<RetryNote>, dropped: Arc<AtomicU64>) -> Retry<ApiError> {
    Retry::attempts(4)
        .delay(Duration::from_millis(200))
        .on_event(move |event| {
            let note = match event {
                RetryEvent::AttemptFailed {
                    attempt,
                    class,
                    next_delay,
                    error,
                    ..
                } => {
                    metrics::counter!("api.retry_attempts", "class" => format!("{class:?}"))
                        .increment(1);
                    RetryNote::AttemptFailed {
                        attempt: *attempt,
                        class: *class,
                        next_delay: *next_delay,
                        error: error.to_string(),
                    }
                }
                RetryEvent::Exhausted { attempts, elapsed } => RetryNote::Exhausted {
                    attempts: *attempts,
                    elapsed: *elapsed,
                },
                _ => return,
            };
            // Never block inside a hook: a full channel counts the loss instead.
            if notes.try_send(note).is_err() {
                dropped.fetch_add(1, Ordering::Relaxed);
            }
        })
}

pub async fn ping(
    policy: &Retry<ApiError>,
    limit: &RateController,
    api: &Api,
) -> Result<(), Error<ApiError>> {
    policy.run(|| limit.run(api.ping())).await
}

// --- application types assumed by this example ---
pub struct Api;
#[derive(Debug, thiserror::Error)]
#[error("api error")]
pub struct ApiError;
impl Api {
    async fn ping(&self) -> Result<(), ApiError> {
        todo!()
    }
}
```

`RetryEvent<'_, E>` and `DeferredRetryEvent<'_, E>` borrow the attempt's error
for the duration of the call, so hooks allocate nothing unless you do. They are
`Clone`, but a clone still borrows: neither is ever `'static`. Convert what you
need into an owned value, as `RetryNote` and the webhook recipe's `Delivered`
do, before sending it to a channel or a task. `DeferredRetryQueue::snapshot()`
reports `accepted`, `delayed`, and `running` counts and the `succeeded`,
`failed`, and `cancelled` totals.

## Testing

```rust
use limitful::{
    CancelStage, CancellationToken, Error, JobOptions, OutcomeClass, RateController, Retry,
    RetryEvent,
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{sync::oneshot, time::Instant};

#[tokio::test(start_paused = true)]
async fn backoff_holds_no_slot_so_a_competitor_runs_during_the_delay() -> anyhow::Result<()> {
    let limit = RateController::builder(1).max_queued(10).build()?; // exactly one slot
    let log = Arc::new(Mutex::new(Vec::new()));
    let (failed_tx, failed_rx) = oneshot::channel();
    let failed_tx = Mutex::new(Some(failed_tx));
    let policy = Retry::<Flaky>::attempts(2)
        .delay(Duration::from_millis(100))
        .on_event(move |event| {
            if let RetryEvent::AttemptFailed { .. } = event {
                if let Some(tx) = failed_tx.lock().unwrap().take() {
                    let _ = tx.send(());
                }
            }
        });

    let retrying = tokio::spawn({
        let (limit, log) = (limit.clone(), log.clone());
        async move {
            policy
                .run_with(JobOptions::new(), |attempt| {
                    let (log, first) = (log.clone(), attempt.attempt == 1);
                    limit.run_with(attempt.job_options(), async move {
                        log.lock()
                            .unwrap()
                            .push(if first { "attempt 1" } else { "attempt 2" });
                        if first { Err(Flaky) } else { Ok(()) }
                    })
                })
                .await
        }
    });

    failed_rx.await?; // attempt 1 failed: the retry is now inside its 100 ms backoff
    let start = Instant::now();
    let competitor = log.clone();
    limit
        .run(async move {
            competitor.lock().unwrap().push("competitor");
            Ok::<_, Flaky>(())
        })
        .await?;
    assert_eq!(start.elapsed(), Duration::ZERO); // the only slot was free mid-backoff (INV-6)

    retrying.await??;
    assert_eq!(
        *log.lock().unwrap(),
        ["attempt 1", "competitor", "attempt 2"]
    );
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn cancelling_during_a_backoff_returns_at_once() -> anyhow::Result<()> {
    let limit = RateController::builder(1).max_queued(10).build()?;
    let shutdown = CancellationToken::new();
    let policy = Retry::attempts(5).delay(Duration::from_secs(60));
    let start = Instant::now();
    let cancel_after_one_second = {
        let shutdown = shutdown.clone();
        async move {
            tokio::time::sleep(Duration::from_secs(1)).await; // virtual time: inside the first backoff
            shutdown.cancel();
        }
    };

    let (result, ()) = tokio::join!(
        policy.run_with(
            JobOptions::new().cancellation(shutdown.clone()),
            |attempt| { limit.run_with(attempt.job_options(), async { Err::<(), _>(Flaky) }) }
        ),
        cancel_after_one_second,
    );
    assert!(matches!(
        result,
        Err(Error::Cancelled {
            stage: CancelStage::PreAdmission
        })
    ));
    assert_eq!(start.elapsed(), Duration::from_secs(1)); // not 60 s: the backoff was interrupted (D-012)
    Ok(())
}

#[tokio::test(start_paused = true)]
async fn cancellation_is_never_retried_even_if_classify_says_so() -> anyhow::Result<()> {
    let limit = RateController::builder(1).max_queued(10).build()?;
    let token = CancellationToken::new();
    token.cancel();
    let start = Instant::now();

    let result = Retry::attempts(5)
        .delay(Duration::from_millis(10))
        .classify(|_| OutcomeClass::Throttled) // "retry everything" — still ignored for cancellation
        .run(|| {
            limit.run_with(JobOptions::new().cancellation(token.clone()), async {
                Ok::<_, Flaky>(())
            })
        })
        .await;

    assert!(matches!(result, Err(Error::Cancelled { .. })));
    assert_eq!(start.elapsed(), Duration::ZERO); // no backoff was ever waited
    Ok(())
}

#[derive(Debug, thiserror::Error)]
#[error("flaky dependency")]
struct Flaky;
```

The first test proves INV-6 by observation: with one slot, a competing job
runs to completion while the retry waits, which is impossible if the backoff
held the slot. `unwrap()` on a test-local mutex is deliberate. Retry priority
is tested the same way, against an ordinary queued job
([testing.md](./testing.md#make-randomness-and-coordination-deterministic)).

## Differences from TypeScript and C#

| Topic | TypeScript | C# | Rust | Decision |
| --- | --- | --- | --- | --- |
| Shape | `withRetry(fn, options)` returns a function | RetryDecorator wrapper | `Retry` policy value: `policy.run(\|\| ..)`, `policy.run_with(options, \|attempt\| ..)` | [RS-006](./decisions.md#rs-006-how-does-retry-compose-with-a-controller) |
| Attempts | `attempts: number` | `Attempts` | `Retry::attempts(n)` (panics on 0) or `Retry::try_attempts(n)?` | [RS-006](./decisions.md#rs-006-how-does-retry-compose-with-a-controller) |
| Delay | `delay?` optional | — | One of `delay`/`backoff`/`backoff_schedule` required by the type: the default is `Undecided` | [RS-006](./decisions.md#rs-006-how-does-retry-compose-with-a-controller) |
| Backoff context | `RetryContext` | — | `RetryContext<'_, E>` | — |
| Backoff interop | Function | Delegate | Also any `Iterator<Item = Duration>` (backon) | [RS-006](./decisions.md#rs-006-how-does-retry-compose-with-a-controller) |
| Aggregate | `RetryExhaustedError { errors }` | aggregate exception | `Error::RetryExhausted { errors }` | [RS-005](./decisions.md#rs-005-how-are-outcomes-and-errors-represented) |
| Cancellation | Signal | Token | Token in `run_with`'s `JobOptions`: interrupts backoff, flows into each attempt. Dropping the future only for cancellation-safe work | [RS-007](./decisions.md#rs-007-how-does-rust-cancellation-map-onto-d-182) |
| Hook payload | Owned event object | — | Borrowed `RetryEvent<'_, E>`; copy into an owned value to send it | [RS-010](./decisions.md#rs-010-how-are-events-delivered) |
| Deferred | `createDeferredRetryQueue` | — | `DeferredRetryQueue::builder(task).attempts(n)` | [RS-006](./decisions.md#rs-006-how-does-retry-compose-with-a-controller) |
